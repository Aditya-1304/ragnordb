use super::*;

/// A validated prewrite delta prepared while the tablet owner is exclusive.
pub(super) struct PreparedPrewrite {
    pub(super) key: Vec<u8>,
    default_value: Option<Vec<u8>>,
    pub(super) lock: LockRecord,
}

/// A validated committed write delta for one intent key.
pub(super) struct PreparedIntentCommit {
    pub(super) key: Vec<u8>,
    pub(super) write: WriteRecord,
}

/// A validated rollback delta for one intent key.
pub(super) struct PreparedIntentRollback {
    pub(super) key: Vec<u8>,
    remove_default_value: bool,
    remove_lock: bool,
}

impl<B: MvccBackend> MvccEngine<B> {
    /// Construct an MVCC engine over one physical record backend.
    pub fn with_backend(backend: B) -> Self {
        Self { backend }
    }

    /// Return allocator maxima represented by committed values and live locks.
    ///
    /// Replicated startup uses these values to seed a node-local SQL allocator
    /// above the tablet state restored from Raft. They are observations, not a
    /// replacement for the future metadata timestamp authority.
    pub fn allocator_high_water_marks(&self) -> (TxnId, Timestamp) {
        self.backend.allocator_high_water_marks()
    }

    /// Pin one immutable generation for bounded reads outside the mutable
    /// owner turn. The returned view shares the same MVCC visibility rules as
    /// the live engine.
    pub fn pin_read_view(&self) -> Result<MvccReadView<B::PinnedGeneration>> {
        Ok(MvccReadView::new(self.backend.pin_generation()?))
    }

    /// clone the complete logical MVCC maps into an immutable snapshot image
    ///
    /// the owning database runtime calls this only while holding its serialized
    /// commit/catalog barrier. Flattening the ordered maps here fixes both the
    /// state image and its deterministic protobuf ordering before that barrier
    /// is released
    pub fn capture_snapshot_state(&self) -> Result<CapturedMvccState> {
        self.pin_read_view()?.capture_snapshot_state()
    }

    /// Return the backend's current recovery boundary without pinning a read
    /// generation or materializing a snapshot of its records.
    pub fn recovery_frontier(&self) -> Result<Option<RecoveryFrontier>> {
        self.backend.recovery_frontier()
    }

    fn overlay_engine<'a>(
        &'a self,
        staged: &'a MvccDelta,
    ) -> MvccEngine<DeltaOverlayBackend<'a, B>> {
        MvccEngine::with_backend(DeltaOverlayBackend {
            base: &self.backend,
            staged,
        })
    }
}

impl<B: MvccBackend> MvccEngine<B> {
    fn validate_mutation(
        &self,
        key: &[u8],
        mutation: &Mutation,
        start_ts: Timestamp,
    ) -> Result<()> {
        validate_encoded_key_argument(key, "mutation key")?;

        match mutation {
            Mutation::Put(row) => {
                decode_row(row).map_err(|error| {
                    Error::InvalidArgument(format!(
                        "Put mutation does not contain a canonical encoded row: {error}"
                    ))
                })?;

                if let Some(existing) = self.backend.get_default(key, start_ts)?
                    && existing != *row
                {
                    return Err(Error::CorruptData(format!(
                        "start timestamp {} already has a different default value",
                        start_ts.0
                    )));
                }
            }

            Mutation::Delete => {
                if self.backend.get_default(key, start_ts)?.is_some() {
                    return Err(Error::CorruptData(format!(
                        "Delete at start timestamp {} conflicts with an existing \
                         default value for the same transaction",
                        start_ts.0
                    )));
                }
            }
        }

        Ok(())
    }

    fn validate_lock(
        &self,
        key: &[u8],
        mutation: &Mutation,
        txn_id: TxnId,
        start_ts: Timestamp,
    ) -> Result<()> {
        let Some(lock) = self.backend.get_lock(key)? else {
            return Ok(());
        };

        if lock.txn_id != txn_id || lock.start_timestamp != start_ts {
            return Err(Error::WriteConflict(format!(
                "row is locked by transaction {} at start timestamp {}",
                lock.txn_id.0, lock.start_timestamp.0
            )));
        }

        if lock.op != mutation.write_kind() {
            return Err(Error::CorruptData(format!(
                "transaction {} has a lock operation inconsistent with its mutation",
                txn_id.0
            )));
        }

        Ok(())
    }

    fn validate_write_history(&self, key: &[u8], start_ts: Timestamp) -> Result<()> {
        // Write records are validated when they are published or restored. A
        // conflict check only needs this transaction's rollback witness and
        // writes newer than its snapshot; scanning older history on every
        // prewrite made steady-state writes slower as chains grew.
        if let Some(write) = self.backend.get_write(key, start_ts)? {
            validate_write_record(start_ts, &write)?;
            if write.op == WriteKind::Rollback && write.start_timestamp == start_ts {
                return Err(Error::WriteConflict(format!(
                    "transaction starting at timestamp {} was already rolled back",
                    start_ts.0
                )));
            }
        }

        let mut resume_after = None;
        loop {
            let page = self.backend.write_page(
                key,
                Excluded(start_ts),
                Unbounded,
                resume_after,
                MvccCursorDirection::Reverse,
                MVCC_WRITE_CURSOR_PAGE_SIZE,
            )?;
            for (write_ts, write) in &page.writes {
                if write.op != WriteKind::Rollback {
                    validate_write_record(*write_ts, write)?;
                    return Err(Error::WriteConflict(format!(
                        "row was modified at timestamp {} after transaction start \
                         timestamp {}",
                        write_ts.0, start_ts.0
                    )));
                }
            }
            if !page.has_more {
                return Ok(());
            }
            resume_after = page.writes.last().map(|(timestamp, _)| *timestamp);
        }
    }

    /// the finalized commit timestamp can be inserted after every existing
    /// write map entry
    ///
    /// snapshot conflicts are checked by `validate_write_history` before timestamp
    /// allocation. This second check protects the physical MVCC ordering invariant
    /// when applying an already finalized durable commit
    fn validate_commit_timestamp(&self, key: &[u8], commit_ts: Timestamp) -> Result<()> {
        let latest = self.backend.write_page(
            key,
            Unbounded,
            Unbounded,
            None,
            MvccCursorDirection::Reverse,
            1,
        )?;

        if let Some((latest_write_ts, _)) = latest.writes.first()
            && *latest_write_ts >= commit_ts
        {
            return Err(Error::WriteConflict(format!(
                "commit timestamp {} does not advance the row's latest write \
             timestamp {}",
                commit_ts.0, latest_write_ts.0
            )));
        }

        Ok(())
    }

    fn is_superseded(&self, key: &[u8], timestamp: Timestamp) -> Result<bool> {
        let mut resume_after = None;
        loop {
            let page = self.backend.write_page(
                key,
                Excluded(timestamp),
                Unbounded,
                resume_after,
                MvccCursorDirection::Reverse,
                1,
            )?;
            let Some((newest, write)) = page.writes.first() else {
                return Ok(false);
            };
            if write.op != WriteKind::Rollback {
                return Ok(true);
            }
            resume_after = Some(*newest);
        }
    }

    fn is_exactly_applied(
        &self,
        key: &[u8],
        mutation: &Mutation,
        start_ts: Timestamp,
        commit_ts: Timestamp,
    ) -> Result<bool> {
        let Some(write) = self.backend.get_write(key, commit_ts)? else {
            return Ok(false);
        };

        validate_write_record(commit_ts, &write)?;

        if write.start_timestamp != start_ts || write.op != mutation.write_kind() {
            return Err(Error::CorruptData(format!(
                "write timestamp {} is already occupied by a different write",
                commit_ts.0
            )));
        }

        if let Mutation::Put(expected_row) = mutation {
            let stored_row = self.backend.get_default(key, start_ts)?.ok_or_else(|| {
                Error::CorruptData(format!(
                    "replayed Put at timestamp {} has no default value",
                    commit_ts.0
                ))
            })?;

            if stored_row != *expected_row {
                return Err(Error::CorruptData(format!(
                    "replayed Put at timestamp {} references different row bytes",
                    commit_ts.0
                )));
            }
        }

        Ok(true)
    }

    fn validate_batch_replay(
        &self,
        mutations: &BTreeMap<Vec<u8>, Mutation>,
        start_ts: Timestamp,
        commit_ts: Timestamp,
    ) -> Result<bool> {
        let mut applied = 0;
        let mut superseded = 0;

        for (key, mutation) in mutations {
            if self.is_superseded(key, commit_ts)? {
                superseded += 1;
            } else if self.is_exactly_applied(key, mutation, start_ts, commit_ts)? {
                applied += 1;
            }
        }

        if applied == 0 {
            return Ok(false);
        }

        if applied + superseded == mutations.len() {
            return Ok(true);
        }

        Err(Error::CorruptData(format!(
            "transaction at start timestamp {} is only partially present at \
             write timestamp {}",
            start_ts.0, commit_ts.0
        )))
    }

    /// Validate one prewrite and return its sparse state delta, if it is not an
    /// exact replay. The owner must remain exclusive until the delta is published.
    fn prepare_prewrite(
        &self,
        txn_id: TxnId,
        start_ts: Timestamp,
        key: &[u8],
        mutation: &Mutation,
        primary_key: &[u8],
        ttl_ms: u64,
    ) -> Result<Option<PreparedPrewrite>> {
        self.validate_mutation(key, mutation, start_ts)?;
        self.validate_write_history(key, start_ts)?;

        let expected_lock = LockRecord {
            txn_id,
            primary_key: primary_key.to_vec(),
            start_timestamp: start_ts,
            ttl_ms,
            op: mutation.write_kind(),
        };

        if let Some(existing_lock) = self.backend.get_lock(key)? {
            if existing_lock.txn_id != txn_id || existing_lock.start_timestamp != start_ts {
                return Err(Error::WriteConflict(format!(
                    "row is locked by transaction {} at start timestamp {}",
                    existing_lock.txn_id.0, existing_lock.start_timestamp.0
                )));
            }

            if existing_lock != expected_lock {
                return Err(Error::CorruptData(format!(
                    "transaction {} replayed prewrite with different lock metadata",
                    txn_id.0
                )));
            }

            if let Mutation::Put(expected_row) = mutation {
                let stored_row = self.backend.get_default(key, start_ts)?.ok_or_else(|| {
                    Error::CorruptData(format!(
                        "transaction {} has a Put lock without its default value",
                        txn_id.0
                    ))
                })?;

                if stored_row != *expected_row {
                    return Err(Error::CorruptData(format!(
                        "transaction {} replayed prewrite with different row bytes",
                        txn_id.0
                    )));
                }
            }

            return Ok(None);
        }

        if self.backend.get_default(key, start_ts)?.is_some() {
            return Err(Error::CorruptData(format!(
                "transaction {} has a default value without its prewrite lock",
                txn_id.0
            )));
        }

        Ok(Some(PreparedPrewrite {
            key: key.to_vec(),
            default_value: match mutation {
                Mutation::Put(row) => Some(row.clone()),
                Mutation::Delete => None,
            },
            lock: expected_lock,
        }))
    }

    /// Publish a prevalidated prewrite delta.
    fn append_prewrite_edit(delta: &mut MvccDelta, prepared: PreparedPrewrite) {
        let PreparedPrewrite {
            key,
            default_value,
            lock,
        } = prepared;

        if let Some(row) = default_value {
            delta.edits.push(MvccRecordEdit::PutDefault {
                key: key.clone(),
                start_ts: lock.start_timestamp,
                row,
            });
        }

        delta.edits.push(MvccRecordEdit::PutLock { key, lock });
    }

    /// Validate one intent commit. An exact replay returns no delta because its
    /// committed write record is already present.
    fn prepare_intent_commit(
        &self,
        txn_id: TxnId,
        start_ts: Timestamp,
        commit_ts: Timestamp,
        key: &[u8],
    ) -> Result<Option<PreparedIntentCommit>> {
        validate_encoded_key_argument(key, "intent commit key")?;

        if let Some(write) = self.backend.get_write(key, commit_ts)? {
            validate_write_record(commit_ts, &write)?;

            let mut resume_after = None;
            loop {
                let page = self.backend.write_page(
                    key,
                    Unbounded,
                    Unbounded,
                    resume_after,
                    MvccCursorDirection::Forward,
                    MVCC_WRITE_CURSOR_PAGE_SIZE,
                )?;
                for (other_write_ts, other) in &page.writes {
                    validate_write_record(*other_write_ts, other)?;

                    if *other_write_ts != commit_ts && other.start_timestamp == start_ts {
                        return Err(Error::CorruptData(format!(
                            "transaction starting at timestamp {} has multiple durable outcomes at write timestamps {} and {}",
                            start_ts.0, commit_ts.0, other_write_ts.0
                        )));
                    }
                }
                if !page.has_more {
                    break;
                }
                resume_after = page.writes.last().map(|(timestamp, _)| *timestamp);
            }

            if write.start_timestamp != start_ts || write.op == WriteKind::Rollback {
                return Err(Error::CorruptData(format!(
                    "write timestamp {} is occupied by another transaction outcome",
                    commit_ts.0
                )));
            }

            if self
                .backend
                .get_lock(key)?
                .is_some_and(|lock| lock.start_timestamp == start_ts)
            {
                return Err(Error::CorruptData(format!(
                    "committed transaction at timestamp {} still has an intent lock",
                    commit_ts.0
                )));
            }

            match write.op {
                WriteKind::Put => {
                    let row = self.backend.get_default(key, start_ts)?.ok_or_else(|| {
                        Error::CorruptData(format!(
                            "committed Put at timestamp {} has no default value",
                            commit_ts.0
                        ))
                    })?;

                    decode_row(&row)?;
                }
                WriteKind::Delete => {
                    if self.backend.get_default(key, start_ts)?.is_some() {
                        return Err(Error::CorruptData(format!(
                            "committed Delete at timestamp {} retains a default value",
                            commit_ts.0
                        )));
                    }
                }
                WriteKind::Rollback => unreachable!("handled above"),
            }

            return Ok(None);
        }

        let lock = self.backend.get_lock(key)?;
        if lock
            .as_ref()
            .is_none_or(|lock| lock.txn_id != txn_id || lock.start_timestamp != start_ts)
            && self.backend.get_write(key, start_ts)?.is_none()
            && self.is_superseded(key, commit_ts)?
        {
            return Ok(None);
        }
        let lock = lock.ok_or_else(|| {
            Error::WriteConflict(format!(
                "transaction {} has no intent to commit at start timestamp {}",
                txn_id.0, start_ts.0
            ))
        })?;

        if lock.txn_id != txn_id || lock.start_timestamp != start_ts {
            return Err(Error::WriteConflict(format!(
                "row is locked by transaction {} at start timestamp {}",
                lock.txn_id.0, lock.start_timestamp.0
            )));
        }

        match lock.op {
            WriteKind::Put => {
                let row = self.backend.get_default(key, start_ts)?.ok_or_else(|| {
                    Error::CorruptData(format!(
                        "transaction {} has a Put lock without its default value",
                        txn_id.0
                    ))
                })?;

                decode_row(&row)?;
            }
            WriteKind::Delete => {
                if self.backend.get_default(key, start_ts)?.is_some() {
                    return Err(Error::CorruptData(format!(
                        "transaction {} has a Delete lock with a default value",
                        txn_id.0
                    )));
                }
            }
            WriteKind::Rollback => {
                return Err(Error::CorruptData(format!(
                    "transaction {} has an invalid Rollback intent lock",
                    txn_id.0
                )));
            }
        }

        self.validate_write_history(key, start_ts)?;
        self.validate_commit_timestamp(key, commit_ts)?;

        Ok(Some(PreparedIntentCommit {
            key: key.to_vec(),
            write: WriteRecord {
                start_timestamp: start_ts,
                commit_timestamp: commit_ts,
                op: lock.op,
            },
        }))
    }

    /// Publish a prevalidated intent commit delta.
    fn append_intent_commit_edit(delta: &mut MvccDelta, prepared: PreparedIntentCommit) {
        let PreparedIntentCommit { key, write } = prepared;
        let commit_ts = write.commit_timestamp;

        delta.edits.push(MvccRecordEdit::PutWrite {
            key: key.clone(),
            write_ts: commit_ts,
            write,
        });
        delta.edits.push(MvccRecordEdit::DeleteLock { key });
    }

    /// Validate one rollback. An existing rollback witness is an exact replay.
    fn prepare_intent_rollback(
        &self,
        txn_id: TxnId,
        start_ts: Timestamp,
        key: &[u8],
    ) -> Result<Option<PreparedIntentRollback>> {
        validate_encoded_key_argument(key, "intent rollback key")?;

        let mut resume_after = None;
        let mut rollback_witness = None;
        let mut newest_commit = None;
        loop {
            let page = self.backend.write_page(
                key,
                Unbounded,
                Unbounded,
                resume_after,
                MvccCursorDirection::Forward,
                MVCC_WRITE_CURSOR_PAGE_SIZE,
            )?;
            for (stored_write_ts, write) in &page.writes {
                validate_write_record(*stored_write_ts, write)?;

                if write.op != WriteKind::Rollback {
                    newest_commit = Some((*stored_write_ts, write.start_timestamp));
                }
                if *stored_write_ts == start_ts {
                    if write.start_timestamp != start_ts || write.op != WriteKind::Rollback {
                        return Err(Error::CorruptData(format!(
                            "write timestamp {} is occupied by a non-rollback outcome",
                            start_ts.0
                        )));
                    }
                    rollback_witness = Some(write.clone());
                }
            }

            if !page.has_more {
                break;
            }
            resume_after = page.writes.last().map(|(timestamp, _)| *timestamp);
        }

        if newest_commit.is_some_and(|(_, newest_start)| newest_start == start_ts) {
            return Err(Error::WriteConflict(format!(
                "transaction starting at timestamp {} is already committed",
                start_ts.0
            )));
        }

        if rollback_witness.is_some() {
            if self
                .backend
                .get_lock(key)?
                .is_some_and(|lock| lock.start_timestamp == start_ts)
                || self.backend.get_default(key, start_ts)?.is_some()
            {
                return Err(Error::CorruptData(format!(
                    "rolled-back transaction at timestamp {} retains intent state",
                    start_ts.0
                )));
            }

            return Ok(None);
        }

        let lock = self.backend.get_lock(key)?;
        let foreign_lock = lock
            .as_ref()
            .is_some_and(|lock| lock.txn_id != txn_id || lock.start_timestamp != start_ts);
        let locked_op = lock.filter(|_| !foreign_lock).map(|lock| lock.op);

        if locked_op.is_none() && newest_commit.is_some_and(|(newest, _)| newest > start_ts) {
            return Ok(None);
        }

        match locked_op {
            Some(WriteKind::Put) => {
                let row = self.backend.get_default(key, start_ts)?.ok_or_else(|| {
                    Error::CorruptData(format!(
                        "transaction {} has a Put lock without its default value",
                        txn_id.0
                    ))
                })?;

                decode_row(&row)?;
            }
            Some(WriteKind::Delete) | None => {
                if self.backend.get_default(key, start_ts)?.is_some() {
                    return Err(Error::CorruptData(format!(
                        "transaction {} has a default value without a matching Put lock",
                        txn_id.0
                    )));
                }
            }
            Some(WriteKind::Rollback) => {
                return Err(Error::CorruptData(format!(
                    "transaction {} has an invalid Rollback intent lock",
                    txn_id.0
                )));
            }
        }

        Ok(Some(PreparedIntentRollback {
            key: key.to_vec(),
            remove_default_value: locked_op == Some(WriteKind::Put),
            remove_lock: !foreign_lock,
        }))
    }

    /// Publish a prevalidated rollback delta and its replay witness.
    fn append_intent_rollback_edit(
        delta: &mut MvccDelta,
        prepared: PreparedIntentRollback,
        start_ts: Timestamp,
    ) {
        let PreparedIntentRollback {
            key,
            remove_default_value,
            remove_lock,
        } = prepared;

        if remove_default_value {
            delta.edits.push(MvccRecordEdit::DeleteDefault {
                key: key.clone(),
                start_ts,
            });
        }

        if remove_lock {
            delta
                .edits
                .push(MvccRecordEdit::DeleteLock { key: key.clone() });
        }
        delta.edits.push(MvccRecordEdit::PutWrite {
            key,
            write_ts: start_ts,
            write: WriteRecord {
                start_timestamp: start_ts,
                commit_timestamp: start_ts,
                op: WriteKind::Rollback,
            },
        });
    }

    /// restore one tablet's complete MVCC state from validated snapshot entries
    ///
    /// the tablet owns its table identity separately from the catalog definition,
    /// so this path intentionally restores only the MVCC records required by the
    /// tablet state machine
    pub fn restore_from_snapshot_entries(
        table_id: TableId,
        default_values: Vec<snapshot_proto::DefaultValueEntry>,
        locks: Vec<snapshot_proto::LockEntry>,
        writes: Vec<snapshot_proto::WriteEntry>,
    ) -> Result<InMemoryMvcc> {
        let table = snapshot_proto::SnapshotTable {
            definition: None,
            default_values,
            locks,
            writes,
        };

        Ok(MvccEngine::<InMemoryMvccBackend>::from_snapshot_table(table_id, &table)?.storage)
    }
}

impl<B: MvccBackend> MvccStorage for MvccEngine<B> {
    fn pin_read_generation(&self) -> Result<Box<dyn MvccReadGeneration + Send + Sync>> {
        Ok(Box::new(self.backend.pin_generation()?))
    }

    fn get_default_record(&self, key: &[u8], start_ts: Timestamp) -> Result<Option<Vec<u8>>> {
        self.backend.get_default(key, start_ts)
    }

    fn get_lock_record(&self, key: &[u8]) -> Result<Option<LockRecord>> {
        self.backend.get_lock(key)
    }

    fn get_write_record(&self, key: &[u8], write_ts: Timestamp) -> Result<Option<WriteRecord>> {
        self.backend.get_write(key, write_ts)
    }

    fn read(&self, key: &[u8], read_ts: Timestamp) -> Result<Option<Vec<u8>>> {
        self.backend.read(key, read_ts)
    }

    fn intent_for_read(&self, key: &[u8], read_ts: Timestamp) -> Result<Option<LockRecord>> {
        self.backend.intent_for_read(key, read_ts)
    }

    fn scan_intent_page(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        resume_after: Option<&[u8]>,
        max_locks: usize,
    ) -> Result<IntentScanPage> {
        self.backend
            .scan_intent_page(start, end, resume_after, max_locks)
    }

    fn scan_conflicting_intents(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        resume_after: Option<&[u8]>,
        read_ts: Timestamp,
        max_locks: usize,
        max_bytes: usize,
    ) -> Result<IntentScanPage> {
        self.backend.scan_conflicting_intents(
            start,
            end,
            resume_after,
            read_ts,
            max_locks,
            max_bytes,
        )
    }

    fn scan(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        read_ts: Timestamp,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        Ok(self
            .scan_page(start, end, None, read_ts, usize::MAX, usize::MAX)?
            .rows)
    }

    fn scan_page(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        resume_after: Option<&[u8]>,
        read_ts: Timestamp,
        max_rows: usize,
        max_bytes: usize,
    ) -> Result<MvccScanPage> {
        self.backend
            .scan_page(start, end, resume_after, read_ts, max_rows, max_bytes)
    }

    fn scan_page_reverse(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        read_ts: Timestamp,
        max_rows: usize,
        max_bytes: usize,
    ) -> Result<MvccScanPage> {
        self.backend
            .scan_page_reverse(start, end, read_ts, max_rows, max_bytes)
    }

    fn validate_commit_batch(
        &self,
        txn_id: TxnId,
        start_ts: Timestamp,
        mutations: &BTreeMap<Vec<u8>, Mutation>,
    ) -> Result<()> {
        validate_commit_preflight_metadata(txn_id, start_ts)?;

        // this will validate the entire representation before consulting conflict state
        for (key, mutation) in mutations {
            self.validate_mutation(key, mutation, start_ts)?;
        }

        for (key, mutation) in mutations {
            self.validate_lock(key, mutation, txn_id, start_ts)?;
            self.validate_write_history(key, start_ts)?;
        }

        Ok(())
    }

    fn commit_batch(
        &mut self,
        txn_id: TxnId,
        start_ts: Timestamp,
        commit_ts: Timestamp,
        mutations: &BTreeMap<Vec<u8>, Mutation>,
    ) -> Result<usize> {
        let applied_writes = mutations.len();
        let delta = self.prepare_commit_batch(txn_id, start_ts, commit_ts, mutations)?;
        self.publish_mvcc_delta(delta)?;
        Ok(applied_writes)
    }

    fn prepare_commit_batch(
        &self,
        txn_id: TxnId,
        start_ts: Timestamp,
        commit_ts: Timestamp,
        mutations: &BTreeMap<Vec<u8>, Mutation>,
    ) -> Result<MvccDelta> {
        validate_commit_metadata(txn_id, start_ts, commit_ts)?;

        // validate persisted representations before considering an idempotent
        // replay; corrupt replay input must never be accepted merely because a
        // matching timestamp exists in the write map
        for (key, mutation) in mutations {
            self.validate_mutation(key, mutation, start_ts)?;
        }

        if mutations.is_empty() {
            return Ok(MvccDelta::default());
        }

        // identical batch is a safe deterministic replay A
        // partially present batch is impossible after atomic application and
        // therefore represents corrupted state
        if self.validate_batch_replay(mutations, start_ts, commit_ts)? {
            return Ok(MvccDelta::default());
        }

        self.validate_commit_batch(txn_id, start_ts, mutations)?;

        // commit timestamps are finalized only after snapshot-conflict
        // preflight; Validate their insertion position before changing any map
        for key in mutations.keys() {
            self.validate_commit_timestamp(key, commit_ts)?;
        }

        // Prepare one sparse backend delta only after every logical validation
        // has succeeded. The caller can combine it with tablet metadata before
        // invoking the single command publication boundary.
        let mut delta = MvccDelta::default();
        for (key, mutation) in mutations {
            match mutation {
                Mutation::Put(row) => {
                    delta.edits.push(MvccRecordEdit::PutDefault {
                        key: key.clone(),
                        start_ts,
                        row: row.clone(),
                    });
                }

                Mutation::Delete => {
                    // Deletes have no default payload. Their committed write
                    // record is the tombstone.
                }
            }

            delta.edits.push(MvccRecordEdit::PutWrite {
                key: key.clone(),
                write_ts: commit_ts,
                write: WriteRecord {
                    start_timestamp: start_ts,
                    commit_timestamp: commit_ts,
                    op: mutation.write_kind(),
                },
            });

            if self
                .backend
                .get_lock(key)?
                .is_some_and(|lock| lock.txn_id == txn_id && lock.start_timestamp == start_ts)
            {
                delta
                    .edits
                    .push(MvccRecordEdit::DeleteLock { key: key.clone() });
            }
        }

        Ok(delta)
    }

    fn stats(&self) -> MvccStats {
        self.backend.stats()
    }

    fn prewrite(
        &mut self,
        txn_id: TxnId,
        start_ts: Timestamp,
        key: &[u8],
        mutation: &Mutation,
        primary_key: &[u8],
        ttl_ms: u64,
    ) -> Result<()> {
        validate_commit_preflight_metadata(txn_id, start_ts)?;
        validate_encoded_key_argument(primary_key, "prewrite primary key")?;

        if ttl_ms == 0 {
            return Err(Error::InvalidArgument(
                "prewrite lock TTL must be non-zero".to_string(),
            ));
        }

        if let Some(prepared) =
            self.prepare_prewrite(txn_id, start_ts, key, mutation, primary_key, ttl_ms)?
        {
            let mut delta = MvccDelta::default();
            Self::append_prewrite_edit(&mut delta, prepared);
            self.backend.publish_atomic(delta)?;
        }

        Ok(())
    }

    fn prewrite_batch(
        &mut self,
        txn_id: TxnId,
        start_ts: Timestamp,
        mutations: &BTreeMap<Vec<u8>, Mutation>,
        primary_key: &[u8],
        ttl_ms: u64,
    ) -> Result<()> {
        let delta =
            self.prepare_prewrite_batch(txn_id, start_ts, mutations, primary_key, ttl_ms)?;
        self.publish_mvcc_delta(delta)
    }

    fn prepare_prewrite_batch(
        &self,
        txn_id: TxnId,
        start_ts: Timestamp,
        mutations: &BTreeMap<Vec<u8>, Mutation>,
        primary_key: &[u8],
        ttl_ms: u64,
    ) -> Result<MvccDelta> {
        if mutations.is_empty() {
            return Err(Error::InvalidArgument(
                "distributed prewrite batch must contain at least one mutation".to_string(),
            ));
        }

        validate_commit_preflight_metadata(txn_id, start_ts)?;
        validate_encoded_key_argument(primary_key, "prewrite primary key")?;

        if ttl_ms == 0 {
            return Err(Error::InvalidArgument(
                "prewrite lock TTL must be non-zero".to_string(),
            ));
        }

        let mut prepared = Vec::with_capacity(mutations.len());
        for (key, mutation) in mutations {
            if let Some(edit) =
                self.prepare_prewrite(txn_id, start_ts, key, mutation, primary_key, ttl_ms)?
            {
                prepared.push(edit);
            }
        }

        let mut delta = MvccDelta::default();
        for prepared in prepared {
            Self::append_prewrite_edit(&mut delta, prepared);
        }
        Ok(delta)
    }

    fn publish_mvcc_delta(&mut self, delta: MvccDelta) -> Result<()> {
        self.backend.publish_atomic(delta)
    }

    fn publish_mvcc_delta_with_reservation(
        &mut self,
        delta: MvccDelta,
        reservation: Option<MemoryReservation>,
    ) -> Result<()> {
        self.backend
            .publish_atomic_with_reservation(delta, reservation)
    }

    fn command_generation_requires_freeze(
        &self,
        delta: &MvccDelta,
        metadata: &CommandGenerationMetadata,
    ) -> Result<bool> {
        self.backend
            .command_generation_requires_freeze(delta, metadata)
    }

    fn publish_command_generation_with_reservation(
        &mut self,
        delta: MvccDelta,
        metadata: CommandGenerationMetadata,
        reservation: Option<MemoryReservation>,
    ) -> Result<()> {
        self.backend
            .publish_command_generation_with_reservation(delta, metadata, reservation)
    }

    fn install_restored_command_metadata(
        &mut self,
        metadata: CommandGenerationMetadata,
    ) -> Result<()> {
        self.backend.install_restored_command_metadata(metadata)
    }

    fn poll_flushed(&mut self) -> Result<()> {
        self.backend.poll_flushed()
    }

    fn flush_tables(&mut self) -> Result<()> {
        self.backend.flush_tables()
    }

    fn absorb_tables(
        &mut self,
        source: &Path,
        checkpoint: &TableCheckpoint,
        bounds: [&Vec<u8>; 3],
        combine: &mut dyn FnMut(CommandGenerationMetadata) -> CommandGenerationMetadata,
    ) -> Result<CommandGenerationMetadata> {
        self.backend
            .absorb_tables(source, checkpoint, bounds, combine)
    }

    fn table_bytes(&self) -> u64 {
        self.backend.table_bytes()
    }

    fn checkpoint_tables(
        &mut self,
        target: &Path,
        minimum_index: u64,
    ) -> Result<Option<TableCheckpoint>> {
        self.backend.checkpoint_tables(target, minimum_index)
    }

    fn memtable_pressure(&self) -> Option<MemtablePressure> {
        self.backend.memtable_pressure()
    }

    fn node_memtable_budget(&self) -> Option<NodeMemtableBudget> {
        self.backend.node_memtable_budget()
    }

    fn commit_intent(
        &mut self,
        txn_id: TxnId,
        start_ts: Timestamp,
        commit_ts: Timestamp,
        key: &[u8],
    ) -> Result<()> {
        validate_commit_metadata(txn_id, start_ts, commit_ts)?;

        if let Some(prepared) = self.prepare_intent_commit(txn_id, start_ts, commit_ts, key)? {
            let mut delta = MvccDelta::default();
            Self::append_intent_commit_edit(&mut delta, prepared);
            self.backend.publish_atomic(delta)?;
        }

        Ok(())
    }

    fn commit_intents_batch(
        &mut self,
        txn_id: TxnId,
        start_ts: Timestamp,
        commit_ts: Timestamp,
        keys: &BTreeSet<Vec<u8>>,
    ) -> Result<()> {
        let delta = self.prepare_commit_intents_batch(txn_id, start_ts, commit_ts, keys)?;
        self.publish_mvcc_delta(delta)
    }

    fn prepare_commit_intents_batch(
        &self,
        txn_id: TxnId,
        start_ts: Timestamp,
        commit_ts: Timestamp,
        keys: &BTreeSet<Vec<u8>>,
    ) -> Result<MvccDelta> {
        if keys.is_empty() {
            return Err(Error::InvalidArgument(
                "distributed commit batch must contain at least one key".to_string(),
            ));
        }

        validate_commit_metadata(txn_id, start_ts, commit_ts)?;

        let mut prepared = Vec::with_capacity(keys.len());
        for key in keys {
            if let Some(delta) = self.prepare_intent_commit(txn_id, start_ts, commit_ts, key)? {
                prepared.push(delta);
            }
        }

        let mut delta = MvccDelta::default();
        for prepared in prepared {
            Self::append_intent_commit_edit(&mut delta, prepared);
        }
        Ok(delta)
    }

    fn rollback_intent(&mut self, txn_id: TxnId, start_ts: Timestamp, key: &[u8]) -> Result<()> {
        validate_commit_preflight_metadata(txn_id, start_ts)?;

        if let Some(prepared) = self.prepare_intent_rollback(txn_id, start_ts, key)? {
            let mut delta = MvccDelta::default();
            Self::append_intent_rollback_edit(&mut delta, prepared, start_ts);
            self.backend.publish_atomic(delta)?;
        }

        Ok(())
    }

    fn rollback_intents_batch(
        &mut self,
        txn_id: TxnId,
        start_ts: Timestamp,
        keys: &BTreeSet<Vec<u8>>,
    ) -> Result<()> {
        let delta = self.prepare_rollback_intents_batch(txn_id, start_ts, keys)?;
        self.publish_mvcc_delta(delta)
    }

    fn prepare_rollback_intents_batch(
        &self,
        txn_id: TxnId,
        start_ts: Timestamp,
        keys: &BTreeSet<Vec<u8>>,
    ) -> Result<MvccDelta> {
        if keys.is_empty() {
            return Err(Error::InvalidArgument(
                "distributed rollback batch must contain at least one key".to_string(),
            ));
        }

        validate_commit_preflight_metadata(txn_id, start_ts)?;

        let mut prepared = Vec::with_capacity(keys.len());
        for key in keys {
            if let Some(delta) = self.prepare_intent_rollback(txn_id, start_ts, key)? {
                prepared.push(delta);
            }
        }

        let mut delta = MvccDelta::default();
        for prepared in prepared {
            Self::append_intent_rollback_edit(&mut delta, prepared, start_ts);
        }
        Ok(delta)
    }

    fn prepare_prewrite_batch_with_overlay(
        &self,
        staged: &MvccDelta,
        txn_id: TxnId,
        start_ts: Timestamp,
        mutations: &BTreeMap<Vec<u8>, Mutation>,
        primary_key: &[u8],
        ttl_ms: u64,
    ) -> Result<MvccDelta> {
        self.overlay_engine(staged).prepare_prewrite_batch(
            txn_id,
            start_ts,
            mutations,
            primary_key,
            ttl_ms,
        )
    }

    fn prepare_commit_batch_with_overlay(
        &self,
        staged: &MvccDelta,
        txn_id: TxnId,
        start_ts: Timestamp,
        commit_ts: Timestamp,
        mutations: &BTreeMap<Vec<u8>, Mutation>,
    ) -> Result<MvccDelta> {
        self.overlay_engine(staged)
            .prepare_commit_batch(txn_id, start_ts, commit_ts, mutations)
    }

    fn prepare_commit_intents_batch_with_overlay(
        &self,
        staged: &MvccDelta,
        txn_id: TxnId,
        start_ts: Timestamp,
        commit_ts: Timestamp,
        keys: &BTreeSet<Vec<u8>>,
    ) -> Result<MvccDelta> {
        self.overlay_engine(staged)
            .prepare_commit_intents_batch(txn_id, start_ts, commit_ts, keys)
    }

    fn prepare_rollback_intents_batch_with_overlay(
        &self,
        staged: &MvccDelta,
        txn_id: TxnId,
        start_ts: Timestamp,
        keys: &BTreeSet<Vec<u8>>,
    ) -> Result<MvccDelta> {
        self.overlay_engine(staged)
            .prepare_rollback_intents_batch(txn_id, start_ts, keys)
    }
}
