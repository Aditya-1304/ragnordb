use super::*;

/// Flat ordered maps used only by the correctness/reference MVCC backend.
#[derive(Debug, Clone, Default)]
pub struct InMemoryMvccBackend {
    pub(super) default: BTreeMap<Vec<u8>, BTreeMap<Timestamp, Vec<u8>>>,
    pub(super) locks: BTreeMap<Vec<u8>, LockRecord>,
    pub(super) writes: BTreeMap<Vec<u8>, BTreeMap<Timestamp, WriteRecord>>,
}

impl InMemoryMvcc {
    /// Reconstruct one table's complete MVCC maps from snapshot entries.
    ///
    /// Duplicate map keys, cross-table row keys, malformed rows, invalid
    /// records, and `Put` writes without their referenced default value are
    /// rejected before the state can enter recovery staging.
    pub(crate) fn from_snapshot_table(
        table_id: TableId,
        table: &snapshot_proto::SnapshotTable,
    ) -> Result<RestoredMvccState> {
        let mut storage = InMemoryMvccBackend::default();
        let mut max_transaction_id = TxnId(0);
        let mut max_timestamp = Timestamp(0);

        for entry in &table.default_values {
            validate_snapshot_row_key(table_id, &entry.key, "default value")?;

            let start_timestamp = entry
                .start_timestamp
                .as_ref()
                .cloned()
                .map(Timestamp::from_proto)
                .ok_or_else(|| {
                    Error::CorruptData(
                        "snapshot default value is missing its start timestamp".to_string(),
                    )
                })?;

            if start_timestamp.0 == 0 {
                return Err(Error::CorruptData(
                    "snapshot default value contains reserved timestamp 0".to_string(),
                ));
            }

            decode_row(&entry.row).map_err(|source| {
                Error::CorruptData(format!(
                    "snapshot default value contains an invalid encoded row: {source}"
                ))
            })?;

            let previous = storage
                .default
                .entry(entry.key.clone())
                .or_default()
                .insert(start_timestamp, entry.row.clone());

            if previous.is_some() {
                return Err(Error::CorruptData(format!(
                    "snapshot contains duplicate default value for table {} at \
                     start timestamp {}",
                    table_id.0, start_timestamp.0
                )));
            }

            max_timestamp = Timestamp(max_timestamp.0.max(start_timestamp.0));
        }

        for entry in &table.locks {
            validate_snapshot_row_key(table_id, &entry.key, "lock")?;

            let record = entry
                .record
                .as_ref()
                .cloned()
                .ok_or_else(|| Error::CorruptData("snapshot lock record is missing".to_string()))
                .and_then(|record| {
                    LockRecord::from_proto(record).map_err(|message| {
                        Error::CorruptData(format!("snapshot lock record is invalid: {message}"))
                    })
                })?;

            if record.txn_id.0 == 0 || record.start_timestamp.0 == 0 {
                return Err(Error::CorruptData(
                    "snapshot lock contains a reserved transaction ID or timestamp 0".to_string(),
                ));
            }

            if storage
                .locks
                .insert(entry.key.clone(), record.clone())
                .is_some()
            {
                return Err(Error::CorruptData(format!(
                    "snapshot contains duplicate lock for table {}",
                    table_id.0
                )));
            }

            max_transaction_id = TxnId(max_transaction_id.0.max(record.txn_id.0));
            max_timestamp = Timestamp(max_timestamp.0.max(record.start_timestamp.0));
        }

        for entry in &table.writes {
            validate_snapshot_row_key(table_id, &entry.key, "write")?;

            let write_timestamp = entry
                .write_timestamp
                .as_ref()
                .cloned()
                .map(Timestamp::from_proto)
                .ok_or_else(|| {
                    Error::CorruptData("snapshot write is missing its write timestamp".to_string())
                })?;
            let record = entry
                .record
                .as_ref()
                .cloned()
                .ok_or_else(|| Error::CorruptData("snapshot write record is missing".to_string()))
                .and_then(|record| {
                    WriteRecord::from_proto(record).map_err(|message| {
                        Error::CorruptData(format!("snapshot write record is invalid: {message}"))
                    })
                })?;

            validate_write_record(write_timestamp, &record)?;

            let previous = storage
                .writes
                .entry(entry.key.clone())
                .or_default()
                .insert(write_timestamp, record.clone());

            if previous.is_some() {
                return Err(Error::CorruptData(format!(
                    "snapshot contains duplicate write for table {} at timestamp {}",
                    table_id.0, write_timestamp.0
                )));
            }

            max_timestamp = Timestamp(
                max_timestamp
                    .0
                    .max(record.start_timestamp.0)
                    .max(write_timestamp.0),
            );
        }

        for (key, versions) in &storage.writes {
            for record in versions.values() {
                if record.op == WriteKind::Put
                    && !storage
                        .default
                        .get(key)
                        .is_some_and(|values| values.contains_key(&record.start_timestamp))
                {
                    return Err(Error::CorruptData(format!(
                        "snapshot Put for table {} references missing default value \
                         at start timestamp {}",
                        table_id.0, record.start_timestamp.0
                    )));
                }
            }
        }

        Ok(RestoredMvccState {
            storage: MvccEngine::with_backend(storage),
            max_transaction_id,
            max_timestamp,
        })
    }
}

impl InMemoryMvcc {
    /// Construct an empty memory-backed MVCC reference engine.
    pub fn new() -> Self {
        Self::with_backend(InMemoryMvccBackend::default())
    }
}

impl MvccReadGeneration for InMemoryMvccBackend {
    fn get_default(&self, key: &[u8], start_ts: Timestamp) -> Result<Option<Vec<u8>>> {
        Ok(self
            .default
            .get(key)
            .and_then(|versions| versions.get(&start_ts))
            .cloned())
    }

    fn get_lock(&self, key: &[u8]) -> Result<Option<LockRecord>> {
        Ok(self.locks.get(key).cloned())
    }

    fn get_write(&self, key: &[u8], write_ts: Timestamp) -> Result<Option<WriteRecord>> {
        Ok(self
            .writes
            .get(key)
            .and_then(|versions| versions.get(&write_ts))
            .cloned())
    }

    fn write_page(
        &self,
        key: &[u8],
        lower: Bound<Timestamp>,
        upper: Bound<Timestamp>,
        resume_after: Option<Timestamp>,
        direction: MvccCursorDirection,
        max_records: usize,
    ) -> Result<MvccWritePage> {
        if max_records == 0 {
            return Err(Error::InvalidArgument(
                "MVCC write cursor max_records must be greater than zero".to_string(),
            ));
        }
        let Some(versions) = self.writes.get(key) else {
            return Ok(MvccWritePage {
                writes: Vec::new(),
                has_more: false,
            });
        };
        let (lower, upper) = match (direction, resume_after) {
            (MvccCursorDirection::Forward, Some(timestamp)) => {
                (max_lower_bound(lower, Excluded(timestamp)), upper)
            }
            (MvccCursorDirection::Reverse, Some(timestamp)) => {
                (lower, min_upper_bound(upper, Excluded(timestamp)))
            }
            (_, None) => (lower, upper),
        };
        if timestamp_range_is_empty(&lower, &upper) {
            return Ok(MvccWritePage {
                writes: Vec::new(),
                has_more: false,
            });
        }
        let page_capacity = max_records.checked_add(1).ok_or_else(|| {
            Error::InvalidArgument("MVCC write cursor page size overflowed".to_string())
        })?;
        let mut writes = Vec::with_capacity(page_capacity);
        match direction {
            MvccCursorDirection::Forward => {
                for (timestamp, write) in versions.range((lower, upper)).take(page_capacity) {
                    writes.push((*timestamp, write.clone()));
                }
            }
            MvccCursorDirection::Reverse => {
                for (timestamp, write) in versions.range((lower, upper)).rev().take(page_capacity) {
                    writes.push((*timestamp, write.clone()));
                }
            }
        }
        let has_more = writes.len() > max_records;
        writes.truncate(max_records);
        Ok(MvccWritePage { writes, has_more })
    }

    fn key_page(
        &self,
        family: MvccKeyFamily,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        resume_after: Option<&[u8]>,
        max_keys: usize,
        reverse: bool,
    ) -> Result<MvccKeyPage> {
        if max_keys == 0 {
            return Err(Error::InvalidArgument(
                "MVCC key cursor max_keys must be greater than zero".to_string(),
            ));
        }
        let (_, upper) = encoded_scan_bounds(start, end)?;
        if let Some(resume_after) = resume_after {
            validate_encoded_key_argument(resume_after, "MVCC key cursor resume key")?;
            if end.is_some_and(|end| resume_after >= end) {
                return Ok(MvccKeyPage {
                    keys: Vec::new(),
                    has_more: false,
                });
            }
        }
        let lower = scan_lower_bound(start, resume_after);
        let page_capacity = max_keys.checked_add(1).ok_or_else(|| {
            Error::InvalidArgument("MVCC key cursor page size overflowed".to_string())
        })?;
        let mut keys = Vec::with_capacity(page_capacity);
        match family {
            MvccKeyFamily::Writes => {
                for (key, _) in directed(self.writes.range((lower, upper)), reverse) {
                    validate_encoded_key_argument(key, "MVCC write cursor key")?;
                    keys.push(key.clone());
                    if keys.len() > max_keys {
                        break;
                    }
                }
            }
            MvccKeyFamily::Locks => {
                for (key, _) in directed(self.locks.range((lower, upper)), reverse) {
                    validate_encoded_key_argument(key, "MVCC lock cursor key")?;
                    keys.push(key.clone());
                    if keys.len() > max_keys {
                        break;
                    }
                }
            }
        }
        let has_more = keys.len() > max_keys;
        keys.truncate(max_keys);
        Ok(MvccKeyPage { keys, has_more })
    }

    fn lock_page(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        resume_after: Option<&[u8]>,
        max_locks: usize,
        max_bytes: usize,
    ) -> Result<IntentScanPage> {
        if max_locks == 0 || max_bytes == 0 {
            return Err(Error::InvalidArgument(
                "MVCC lock cursor limits must be greater than zero".to_string(),
            ));
        }
        let (_, upper) = encoded_scan_bounds(start, end)?;
        if let Some(resume_after) = resume_after {
            validate_encoded_key_argument(resume_after, "MVCC lock cursor resume key")?;
            if end.is_some_and(|end| resume_after >= end) {
                return Ok(IntentScanPage {
                    locks: Vec::new(),
                    has_more: false,
                });
            }
        }
        let lower = scan_lower_bound(start, resume_after);
        let mut locks = Vec::new();
        let mut encoded_bytes = 0usize;
        for (key, lock) in self.locks.range((lower, upper)) {
            if locks.len() >= max_locks {
                return Ok(IntentScanPage {
                    locks,
                    has_more: true,
                });
            }
            let lock_bytes = lock
                .to_proto()
                .map_err(|error| Error::CorruptData(error.to_string()))?
                .encoded_len();
            let entry_bytes = key.len().checked_add(lock_bytes).ok_or_else(|| {
                Error::InvalidArgument("MVCC lock cursor byte count overflowed".to_string())
            })?;
            let next_bytes = encoded_bytes.checked_add(entry_bytes).ok_or_else(|| {
                Error::InvalidArgument("MVCC lock cursor byte count overflowed".to_string())
            })?;
            if next_bytes > max_bytes {
                if locks.is_empty() {
                    return Err(Error::InvalidArgument(
                        "MVCC lock cursor byte budget is smaller than its first record".to_string(),
                    ));
                }
                return Ok(IntentScanPage {
                    locks,
                    has_more: true,
                });
            }
            encoded_bytes = next_bytes;
            locks.push((key.clone(), lock.clone()));
        }
        Ok(IntentScanPage {
            locks,
            has_more: false,
        })
    }

    fn recovery_frontier(&self) -> Result<Option<RecoveryFrontier>> {
        Ok(None)
    }

    fn export_snapshot(&self) -> Result<CapturedMvccState> {
        let default_values = self
            .default
            .iter()
            .flat_map(|(key, versions)| {
                versions.iter().map(move |(start_timestamp, row)| {
                    snapshot_proto::DefaultValueEntry {
                        key: key.clone(),
                        start_timestamp: Some(start_timestamp.to_proto()),
                        row: row.clone(),
                    }
                })
            })
            .collect();
        let locks = self
            .locks
            .iter()
            .map(|(key, record)| {
                record.validate().map_err(|error| {
                    Error::CorruptData(format!("in-memory lock cannot be exported: {error}"))
                })?;
                Ok(snapshot_proto::LockEntry {
                    key: key.clone(),
                    record: Some(record.to_proto().map_err(|error| {
                        Error::CorruptData(format!("in-memory lock cannot be exported: {error}"))
                    })?),
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let writes = self
            .writes
            .iter()
            .flat_map(|(key, versions)| {
                versions.iter().map(move |(write_timestamp, record)| {
                    validate_write_record(*write_timestamp, record)?;
                    Ok(snapshot_proto::WriteEntry {
                        key: key.clone(),
                        write_timestamp: Some(write_timestamp.to_proto()),
                        record: Some(record.to_proto().map_err(|error| {
                            Error::CorruptData(format!(
                                "in-memory write cannot be exported: {error}"
                            ))
                        })?),
                    })
                })
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(CapturedMvccState::new(default_values, locks, writes))
    }
}

impl MvccBackend for InMemoryMvccBackend {
    type PinnedGeneration = Self;

    fn publish_atomic(&mut self, delta: MvccDelta) -> Result<()> {
        validate_mvcc_delta(&delta)?;
        for edit in delta.edits {
            match edit {
                MvccRecordEdit::PutDefault { key, start_ts, row } => {
                    self.default.entry(key).or_default().insert(start_ts, row);
                }
                MvccRecordEdit::DeleteDefault { key, start_ts } => {
                    if let Some(versions) = self.default.get_mut(&key) {
                        versions.remove(&start_ts);
                        if versions.is_empty() {
                            self.default.remove(&key);
                        }
                    }
                }
                MvccRecordEdit::PutLock { key, lock } => {
                    self.locks.insert(key, lock);
                }
                MvccRecordEdit::DeleteLock { key } => {
                    self.locks.remove(&key);
                }
                MvccRecordEdit::PutWrite {
                    key,
                    write_ts,
                    write,
                } => {
                    self.writes.entry(key).or_default().insert(write_ts, write);
                }
            }
        }
        Ok(())
    }

    fn publish_atomic_with_reservation(
        &mut self,
        delta: MvccDelta,
        reservation: Option<MemoryReservation>,
    ) -> Result<()> {
        if reservation.is_some() {
            return Err(Error::InvalidArgument(
                "reference MVCC storage cannot consume a memtable reservation".to_string(),
            ));
        }
        self.publish_atomic(delta)
    }

    fn publish_command_generation_with_reservation(
        &mut self,
        delta: MvccDelta,
        _metadata: CommandGenerationMetadata,
        reservation: Option<MemoryReservation>,
    ) -> Result<()> {
        self.publish_atomic_with_reservation(delta, reservation)
    }

    fn pin_generation(&self) -> Result<Self::PinnedGeneration> {
        Ok(self.clone())
    }

    fn stats(&self) -> MvccStats {
        MvccStats {
            default_keys: self.default.len(),
            default_versions: self.default.values().map(BTreeMap::len).sum(),
            default_version_chains: version_chain_stats(self.default.values().map(BTreeMap::len)),
            locks: self.locks.len(),
            write_keys: self.writes.len(),
            write_records: self.writes.values().map(BTreeMap::len).sum(),
            write_record_chains: version_chain_stats(self.writes.values().map(BTreeMap::len)),
        }
    }

    fn allocator_high_water_marks(&self) -> (TxnId, Timestamp) {
        let mut max_transaction_id = TxnId(0);
        let mut max_timestamp = Timestamp(0);
        for versions in self.default.values() {
            for start_timestamp in versions.keys() {
                max_timestamp = Timestamp(max_timestamp.0.max(start_timestamp.0));
            }
        }
        for lock in self.locks.values() {
            max_transaction_id = TxnId(max_transaction_id.0.max(lock.txn_id.0));
            max_timestamp = Timestamp(max_timestamp.0.max(lock.start_timestamp.0));
        }
        for versions in self.writes.values() {
            for (commit_timestamp, record) in versions {
                max_timestamp = Timestamp(
                    max_timestamp
                        .0
                        .max(commit_timestamp.0)
                        .max(record.start_timestamp.0),
                );
            }
        }
        (max_transaction_id, max_timestamp)
    }
}
