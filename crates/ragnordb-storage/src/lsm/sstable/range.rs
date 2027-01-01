use super::*;
use crate::key::{decode_row_key, encode_row_key};
use ragnordb_common::ids::RowKey;

const TRIM_SHARE: usize = 8;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TabletRange {
    pub start_key: Vec<u8>,
    pub end_key: Vec<u8>,
    pub epoch: u64,
    pub epoch_session: (u128, u64),
    pub exact: bool,
}

type NamespaceBounds = (RecordNamespace, Option<Vec<u8>>, Option<Vec<u8>>);

#[derive(Debug)]
pub(super) struct RowBounds([NamespaceBounds; 3]);

impl RowBounds {
    pub(super) fn new(table_id: TableId, start_key: &Vec<u8>, end_key: &Vec<u8>) -> Result<Self> {
        let bound = |namespace, key: &Vec<u8>| -> Result<Option<Vec<u8>>> {
            if key.is_empty() {
                return Ok(None);
            }
            let key = encode_row_key(&RowKey {
                table_id,
                primary_key_bytes: key.clone(),
            })?;
            Ok(Some(row_prefix(namespace, &key)))
        };
        let bounds = |namespace| -> Result<_> {
            Ok((
                namespace,
                bound(namespace, start_key)?,
                bound(namespace, end_key)?,
            ))
        };
        Ok(Self([
            bounds(RecordNamespace::Default)?,
            bounds(RecordNamespace::Write)?,
            bounds(RecordNamespace::Lock)?,
        ]))
    }

    fn holds(&self, key: &[u8]) -> Option<bool> {
        self.0
            .iter()
            .find(|(namespace, ..)| key.starts_with(&namespace_prefix(*namespace)))
            .map(|(_, start, end)| {
                start.as_deref().is_none_or(|start| key >= start)
                    && end.as_deref().is_none_or(|end| key < end)
            })
    }

    pub(super) fn excludes(&self, key: &[u8]) -> bool {
        self.holds(key) == Some(false)
    }

    pub(super) fn excludes_version(&self, key: &[u8]) -> bool {
        self.excludes(key) && !key.starts_with(&namespace_prefix(RecordNamespace::Lock))
    }

    pub(super) fn any_outside<'a>(
        &self,
        tables: impl IntoIterator<Item = &'a Arc<Table>>,
    ) -> Result<bool> {
        for table in tables {
            for (namespace, _, end) in &self.0 {
                let prefix = namespace_prefix(*namespace);
                for from in [Some(prefix.as_slice()), end.as_deref()]
                    .into_iter()
                    .flatten()
                {
                    let first = table
                        .iter_with(from, Table::read_block)?
                        .next()
                        .transpose()?;
                    if first.is_some_and(|(key, _)| self.excludes(&key)) {
                        return Ok(true);
                    }
                }
            }
        }
        Ok(false)
    }

    pub(super) fn worth_trimming(&self, tables: &[Arc<Table>]) -> bool {
        let (mut blocks, mut outside) = (0, 0);
        for table in tables {
            blocks += table.index.len;
            outside += (0..table.index.len)
                .filter(|index| self.excludes_version(table.index.entry(*index).0))
                .count();
        }
        outside > 0 && outside * TRIM_SHARE >= blocks
    }
}

impl TabletFiles {
    pub(super) fn trim_bounds(&self, tables: &[Arc<Table>]) -> Result<Option<RowBounds>> {
        let key = (self.identity.raft_group_id, self.identity.replica_id);
        let Some(range) = lock(&self.store.ranges).get(&key).cloned() else {
            return Ok(None);
        };
        if range.start_key.is_empty() && range.end_key.is_empty() {
            return Ok(None);
        }
        let (client_id, session_epoch) = range.epoch_session;
        let floor_key = InternalKeyV1::for_retry_floor(client_id, session_epoch)?.encode()?;
        let mut epoch = 1;
        for table in tables.iter().rev() {
            let Some((key, value)) = table
                .iter_with(&floor_key, Table::read_block)?
                .next()
                .transpose()?
            else {
                continue;
            };
            if key == floor_key {
                if let Some(ValueRecordV1::RetryFloor {
                    acknowledged_through,
                    ..
                }) = value.as_deref().map(decode_value_v1).transpose()?
                {
                    epoch = acknowledged_through;
                }
                break;
            }
        }
        (epoch == range.epoch)
            .then(|| RowBounds::new(self.identity.table_id, &range.start_key, &range.end_key))
            .transpose()
    }

    pub(super) fn exact_range(&self) -> bool {
        lock(&self.store.ranges)
            .get(&(self.identity.raft_group_id, self.identity.replica_id))
            .is_some_and(|range| range.exact)
    }
}

impl TabletFilesOwner {
    pub(crate) fn absorb(
        &self,
        source: &Path,
        checkpoint: &TableCheckpoint,
        [start_key, boundary, end_key]: [&Vec<u8>; 3],
        combine: &mut dyn FnMut(CommandGenerationMetadata) -> CommandGenerationMetadata,
    ) -> Result<CommandGenerationMetadata> {
        let files = &self.0;
        let table_id = files.identity.table_id;
        files.compact(Some(RowBounds::new(table_id, start_key, boundary)?))?;
        let frontier = lock(&files.state)
            .frontier
            .ok_or_else(|| corrupt("tables have no recovery frontier"))?;
        let bounds = RowBounds::new(table_id, boundary, end_key)?;
        let mut staged = Vec::with_capacity(checkpoint.tables.len() + 1);
        for expected in &checkpoint.tables {
            let id = files.store.next_id.fetch_add(1, Ordering::Relaxed);
            let path = table_path(&files.directory, id);
            fs::hard_link(table_path(source, expected.id), &path).map_err(storage)?;
            let table = Arc::new(Table::open(path, id, files.store.cache.clone())?);
            if table.description() != (TableFile { id, ..*expected }) {
                return Err(corrupt("table differs from its checkpoint"));
            }
            staged.push(table);
        }
        if bounds.any_outside(&staged)? {
            staged = staged
                .iter()
                .map(|table| {
                    let kept =
                        files.write_table((table.defaults + table.writes) as usize, |out| {
                            for record in table.iter_with(&[], Table::read_block)? {
                                let (key, value) = record?;
                                if !bounds.excludes(&key) {
                                    out.add(&key, value.as_deref())?;
                                }
                            }
                            Ok(())
                        })?;
                    fs::remove_file(&table.path).map_err(storage)?;
                    Ok(kept)
                })
                .collect::<Result<_>>()?;
        }
        let combined = combine(load_metadata(&staged, files.identity, frontier)?);
        let mut metadata = ImmutableMemtableGeneration::default();
        metadata.command_metadata = Some(combined.clone());
        staged.push(files.write_generation(&metadata)?);
        sync_dir(&files.directory).map_err(storage)?;
        *lock(&files.staged) = staged;
        Ok(combined)
    }
}

impl TableStore {
    pub fn owned_bytes(&self, group: RaftGroupId, replica: ReplicaId) -> Option<u64> {
        let files = lock(&self.tablets)
            .get(&(group, replica))
            .and_then(Weak::upgrade)?;
        let state = lock(&files.state);
        state
            .frontier
            .map(|_| state.tables.iter().map(|table| table.bytes).sum())
    }

    pub fn is_published(&self, group: RaftGroupId, replica: ReplicaId) -> bool {
        lock(&self.tablets)
            .get(&(group, replica))
            .and_then(Weak::upgrade)
            .is_some_and(|files| lock(&files.state).published)
    }

    pub fn is_trimmed(&self, group: RaftGroupId, replica: ReplicaId) -> Result<bool> {
        let Some(files) = lock(&self.tablets)
            .get(&(group, replica))
            .and_then(Weak::upgrade)
        else {
            return Ok(false);
        };
        let tables = lock(&files.state).tables.clone();
        let unbounded = lock(&self.ranges)
            .get(&(group, replica))
            .is_some_and(|range| range.start_key.is_empty() && range.end_key.is_empty());
        match files.trim_bounds(&tables)? {
            Some(bounds) => {
                let outside = bounds.any_outside(&tables)?;
                if outside {
                    let _ = self.compactions.send(files.clone());
                }
                Ok(!outside)
            }
            None => Ok(unbounded),
        }
    }

    pub fn set_range(&self, group: RaftGroupId, replica: ReplicaId, range: TabletRange) {
        let key = (group, replica);
        if lock(&self.ranges).insert(key, range.clone()) == Some(range) {
            return;
        }
        if let Some(files) = lock(&self.tablets).get(&key).and_then(Weak::upgrade) {
            let _ = self.compactions.send(files);
        }
    }

    pub fn split_point(
        &self,
        group: RaftGroupId,
        replica: ReplicaId,
        minimum_bytes: u64,
    ) -> Result<Option<Vec<u8>>> {
        let key = (group, replica);
        let Some(files) = lock(&self.tablets).get(&key).and_then(Weak::upgrade) else {
            return Ok(None);
        };
        let Some(range) = lock(&self.ranges).get(&key).cloned() else {
            return Ok(None);
        };
        let tables = lock(&files.state).tables.clone();
        if tables.iter().map(|table| table.bytes).sum::<u64>() < minimum_bytes {
            return Ok(None);
        }
        let bounds = RowBounds::new(files.identity.table_id, &range.start_key, &range.end_key)?;
        let mut rows = Vec::new();
        for table in &tables {
            for index in 0..table.index.len {
                let key = table.index.entry(index).0;
                if bounds.holds(key) == Some(true)
                    && !key.starts_with(&namespace_prefix(RecordNamespace::Lock))
                {
                    rows.push(row_key_of(split_versioned(key)?.0)?);
                }
            }
        }
        if ((rows.len() * BLOCK_BYTES) as u64) < minimum_bytes {
            return Ok(None);
        }
        rows.sort_unstable();
        let middle = decode_row_key(&rows[rows.len() / 2])?.primary_key_bytes;
        Ok((middle > range.start_key).then_some(middle))
    }
}
