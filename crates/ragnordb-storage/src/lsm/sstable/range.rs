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
}

type NamespaceBounds = (RecordNamespace, Option<Vec<u8>>, Option<Vec<u8>>);

#[derive(Debug)]
pub(super) struct RowBounds([NamespaceBounds; 2]);

impl RowBounds {
    fn new(table_id: TableId, range: &TabletRange) -> Result<Self> {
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
                bound(namespace, &range.start_key)?,
                bound(namespace, &range.end_key)?,
            ))
        };
        Ok(Self([
            bounds(RecordNamespace::Default)?,
            bounds(RecordNamespace::Write)?,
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

    pub(super) fn worth_trimming(&self, tables: &[Arc<Table>]) -> bool {
        let (mut blocks, mut outside) = (0, 0);
        for table in tables {
            blocks += table.index.len;
            outside += (0..table.index.len)
                .filter(|index| self.excludes(table.index.entry(*index).0))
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
        (epoch >= range.epoch)
            .then(|| RowBounds::new(self.identity.table_id, &range))
            .transpose()
    }
}

impl TableStore {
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
        let bounds = RowBounds::new(files.identity.table_id, &range)?;
        let mut rows = Vec::new();
        for table in &tables {
            for index in 0..table.index.len {
                let key = table.index.entry(index).0;
                if bounds.holds(key) == Some(true) {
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
