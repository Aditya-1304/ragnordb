use super::*;

pub(super) const COMPACTION_TABLES: usize = 4;

pub(super) const STALL_TABLES: usize = 16;

pub(super) type WriteVersions = BTreeMap<Timestamp, WriteRecord>;

pub(super) struct Merge<'a> {
    pub(super) newest_first: Vec<(TableIter<'a>, Option<Record>)>,
}

impl<'a> Merge<'a> {
    pub(super) fn new(oldest_first: &'a [Arc<Table>], start: &[u8]) -> Result<Self> {
        let newest_first = oldest_first
            .iter()
            .rev()
            .map(|table| {
                let mut records = table.iter_with(start, Table::read_block)?;
                let head = records.next().transpose()?;
                Ok((records, head))
            })
            .collect::<Result<_>>()?;
        Ok(Self { newest_first })
    }

    fn step(&mut self) -> Result<Option<Record>> {
        let mut newest: Option<usize> = None;
        for index in 0..self.newest_first.len() {
            let Some((key, _)) = &self.newest_first[index].1 else {
                continue;
            };
            if newest
                .and_then(|best| self.newest_first[best].1.as_ref())
                .is_none_or(|(best, _)| key < best)
            {
                newest = Some(index);
            }
        }
        let Some(newest) = newest else {
            return Ok(None);
        };
        let record = self.newest_first[newest].1.take();
        for (records, head) in &mut self.newest_first[newest..] {
            let superseded = match (&*head, &record) {
                (Some((key, _)), Some((winner, _))) => key == winner,
                _ => true,
            };
            if superseded {
                *head = records.next().transpose()?;
            }
        }
        Ok(record)
    }
}

impl Iterator for Merge<'_> {
    type Item = Result<Record>;

    fn next(&mut self) -> Option<Self::Item> {
        self.step().transpose()
    }
}

pub(super) struct VersionGc<'a> {
    boundary: Timestamp,
    pub(super) writes: Peekable<Merge<'a>>,
    ahead: RowHistory,
    pub(super) written: RowHistory,
    collected: BTreeSet<Timestamp>,
}

#[derive(Default)]
pub(super) struct RowHistory {
    pub(super) prefix: Vec<u8>,
    covered: bool,
}

impl RowHistory {
    pub(super) fn collect(
        &mut self,
        boundary: Timestamp,
        key: &[u8],
        value: Option<&[u8]>,
    ) -> Result<Option<Timestamp>> {
        let (prefix, timestamp) = split_versioned(key)?;
        if prefix != self.prefix {
            self.prefix = prefix.to_vec();
            self.covered = false;
        }
        if timestamp > boundary {
            return Ok(None);
        }
        let write = decode_write_value(value.map(<[u8]>::to_vec))?;
        if write.op == WriteKind::Rollback {
            return Ok(None);
        }
        Ok(std::mem::replace(&mut self.covered, true).then_some(write.start_timestamp))
    }
}

impl<'a> VersionGc<'a> {
    pub(super) fn new(tables: &'a [Arc<Table>], boundary: Timestamp) -> Result<Self> {
        Ok(Self {
            boundary,
            writes: Merge::new(tables, &namespace_prefix(RecordNamespace::Write))?.peekable(),
            ahead: RowHistory::default(),
            written: RowHistory::default(),
            collected: BTreeSet::new(),
        })
    }

    fn drops(&mut self, key: &[u8], value: Option<&[u8]>) -> Result<bool> {
        if key.starts_with(&namespace_prefix(RecordNamespace::Write)) {
            return Ok(self.written.collect(self.boundary, key, value)?.is_some());
        }
        if !key.starts_with(&namespace_prefix(RecordNamespace::Default)) {
            return Ok(false);
        }
        let (prefix, start) = split_versioned(key)?;
        self.advance(&prefix[2..])?;
        Ok(self.ahead.prefix.get(2..) == Some(&prefix[2..]) && self.collected.contains(&start))
    }

    fn advance(&mut self, row: &[u8]) -> Result<()> {
        let namespace = namespace_prefix(RecordNamespace::Write);
        while let Some(record) = self.writes.next_if(|record| {
            record.as_ref().map_or(true, |(key, _)| {
                key.starts_with(&namespace)
                    && split_versioned(key).map_or(true, |(prefix, _)| &prefix[2..] <= row)
            })
        }) {
            let (key, value) = record?;
            if !key.starts_with(&self.ahead.prefix) || self.ahead.prefix.is_empty() {
                self.collected.clear();
            }
            self.collected
                .extend(self.ahead.collect(self.boundary, &key, value.as_deref())?);
        }
        Ok(())
    }
}

pub(crate) fn load_generation(tables: &[Arc<Table>]) -> Result<ImmutableMemtableGeneration> {
    let mut generation = ImmutableMemtableGeneration::default();
    for record in Merge::new(tables, &namespace_prefix(RecordNamespace::Default))? {
        let (key, value) = record?;
        if key.as_slice() >= namespace_prefix(RecordNamespace::Lock).as_slice() {
            break;
        }
        let Some(value) = value else { continue };
        let (prefix, timestamp) = split_versioned(&key)?;
        let row_key = row_key_of(prefix)?;
        if key.starts_with(&namespace_prefix(RecordNamespace::Default)) {
            generation
                .default
                .entry(row_key)
                .or_default()
                .insert(timestamp, decode_row_value(&value)?);
        } else {
            generation
                .writes
                .entry(row_key)
                .or_default()
                .insert(timestamp, decode_write_value(Some(value))?);
        }
    }
    for table in tables {
        for key in &table.lock_tombstones {
            generation.locks.remove(key);
        }
        generation.locks.extend(table.locks.clone());
    }
    Ok(generation)
}

pub(super) enum Value<'a> {
    Row(&'a [u8]),
    Encoded(Option<Vec<u8>>),
}

pub(super) fn generation_records(
    generation: &ImmutableMemtableGeneration,
) -> Result<Vec<(Vec<u8>, Value<'_>)>> {
    let mut records = Vec::new();
    let encoded = |value: ValueRecordV1| encode_value_v1(&value).map(Some).map(Value::Encoded);
    for (key, versions) in &generation.default {
        let prefix = row_prefix(RecordNamespace::Default, key);
        for (timestamp, row) in versions {
            records.push((versioned(prefix.clone(), *timestamp), Value::Row(row)));
        }
    }
    for (key, timestamp) in &generation.default_tombstones {
        let prefix = row_prefix(RecordNamespace::Default, key);
        records.push((versioned(prefix, *timestamp), Value::Encoded(None)));
    }
    for (key, versions) in &generation.writes {
        let prefix = row_prefix(RecordNamespace::Write, key);
        for (timestamp, write) in versions {
            records.push((
                versioned(prefix.clone(), *timestamp),
                encoded(ValueRecordV1::Write(write.clone()))?,
            ));
        }
    }
    for (key, record) in &generation.locks {
        records.push((
            row_prefix(RecordNamespace::Lock, key),
            encoded(ValueRecordV1::Lock(record.clone()))?,
        ));
    }
    for key in &generation.lock_tombstones {
        records.push((row_prefix(RecordNamespace::Lock, key), Value::Encoded(None)));
    }
    if let Some(metadata) = &generation.command_metadata {
        for edit in &metadata.transaction_status_edits {
            let (txn_id, value) = match edit {
                TxnStatusEdit::Put { txn_id, status } => (
                    txn_id,
                    encoded(ValueRecordV1::TransactionStatus(status.clone()))?,
                ),
                TxnStatusEdit::Delete { txn_id } => (txn_id, Value::Encoded(None)),
            };
            records.push((
                InternalKeyV1::for_txn_primary_status(*txn_id)?.encode()?,
                value,
            ));
        }
        for edit in &metadata.logical_outcome_edits {
            let (id, value) = match edit {
                LogicalOutcomeEdit::Put { id, outcome } => {
                    (id, encoded(ValueRecordV1::LogicalOutcome(outcome.clone()))?)
                }
                LogicalOutcomeEdit::Delete { id } => (id, Value::Encoded(None)),
            };
            records.push((InternalKeyV1::for_retry_outcome(*id)?.encode()?, value));
        }
        for LegacyOutcomeEdit::Put {
            client_id,
            last_sequence_applied,
            outcome,
        } in &metadata.legacy_outcome_edits
        {
            records.push((
                InternalKeyV1::for_legacy_outcome(*client_id)?.encode()?,
                encoded(ValueRecordV1::LegacyOutcome {
                    last_sequence_applied: *last_sequence_applied,
                    outcome: outcome.clone(),
                })?,
            ));
        }
        for RetryFloorEdit::Advance {
            client_id,
            session_epoch,
            acknowledged_through,
        } in &metadata.retry_floor_edits
        {
            records.push((
                InternalKeyV1::for_retry_floor(*client_id, *session_epoch)?.encode()?,
                encoded(ValueRecordV1::RetryFloor {
                    client_id: *client_id,
                    session_epoch: *session_epoch,
                    acknowledged_through: *acknowledged_through,
                })?,
            ));
        }
    }
    records.sort_by(|left, right| left.0.cmp(&right.0));
    Ok(records)
}

impl TabletFiles {
    pub(super) fn compact(&self, mut required: Option<RowBounds>) -> Result<()> {
        let _compaction = lock(&self.compaction);
        let mut exact = required.is_some() || self.exact_range();
        loop {
            let (tables, published) = {
                let state = lock(&self.state);
                (state.tables.clone(), state.published)
            };
            let bounds = match required.take() {
                Some(bounds) => Some(bounds),
                None => self.trim_bounds(&tables)?,
            };
            let trim = published
                && match &bounds {
                    Some(bounds) if exact => bounds.any_outside(&tables)?,
                    Some(bounds) => bounds.worth_trimming(&tables),
                    None => false,
                };
            exact = false;
            let mut newer = 0;
            let mut start = (trim && !tables.is_empty()).then_some(0);
            for (index, table) in tables.iter().enumerate().rev() {
                if !trim && tables.len() - index >= COMPACTION_TABLES && table.bytes <= newer {
                    start = Some(index);
                }
                newer += table.bytes;
            }
            let Some(start) = start.filter(|_| !lock(&self.state).closed) else {
                return Ok(());
            };
            let inputs = tables[start..].to_vec();
            drop(tables);
            let _space = self
                .store
                .disk
                .try_reserve(inputs.iter().map(|table| table.bytes).sum())?;
            let entries = inputs
                .iter()
                .map(|table| table.defaults + table.writes)
                .sum::<u64>();
            let boundary = Timestamp(self.store.gc_safe_point.load(Ordering::Relaxed));
            let table = self.write_table(entries as usize, |writer| {
                let mut gc = (start == 0 && boundary.0 > 0)
                    .then(|| VersionGc::new(&inputs, boundary))
                    .transpose()?;
                for record in Merge::new(&inputs, &[])? {
                    let (key, value) = record?;
                    if value.is_none() && start == 0
                        || bounds
                            .as_ref()
                            .is_some_and(|bounds| bounds.excludes_version(&key))
                    {
                        continue;
                    }
                    let drops = match &mut gc {
                        Some(gc) => gc.drops(&key, value.as_deref())?,
                        None => false,
                    };
                    if !drops {
                        writer.add(&key, value.as_deref())?;
                    }
                }
                Ok(())
            })?;
            let end = start + inputs.len();
            drop(inputs);
            if !self.publish(
                table,
                |tables, table| tables.splice(start..end, [table]).collect(),
                None,
            )? {
                return Ok(());
            }
        }
    }
}
