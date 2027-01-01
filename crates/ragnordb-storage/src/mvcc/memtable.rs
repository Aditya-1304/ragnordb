use super::*;

const FULL_FLUSH_WAIT: Duration = Duration::from_secs(60);

/// Lazy active and immutable memtable implementation of the MVCC families.
///
/// The shared [`MvccEngine`] owns transaction semantics; this backend owns the
/// tablet-local generation queue, tombstones, and node-budget reservations.
///
/// Production retirement is intentionally unavailable until durable generation
/// publication exists. A nonblocking sink handoff alone does not authorize data
/// removal from serving state.
///
/// ```compile_fail
/// use ragnordb_storage::lsm::NodeMemtableBudget;
/// use ragnordb_storage::mvcc::MemtableMvcc;
///
/// let budget = NodeMemtableBudget::new_with_progress_reserve(4096, 1024).unwrap();
/// let mut storage = MemtableMvcc::with_memtable_budget(budget, 300).unwrap();
/// storage.retire_immutable_generation(1).unwrap();
/// ```
#[derive(Debug, Clone, Default)]
pub struct MemtableMvccBackend {
    /// `row_key -> start_ts -> encoded row`.
    pub(super) default: BTreeMap<Vec<u8>, BTreeMap<Timestamp, Vec<u8>>>,

    /// `row_key -> unresolved lock`.
    ///
    /// Locks participate in reads and commit validation. Public distributed
    /// lock creation and resolution belong to Milestone 6.
    pub(super) locks: BTreeMap<Vec<u8>, LockRecord>,

    /// `row_key -> write_ts -> write record`.
    pub(super) writes: BTreeMap<Vec<u8>, BTreeMap<Timestamp, WriteRecord>>,

    /// Active-generation tombstones prevent deleted immutable records from
    /// becoming visible again when reads traverse older generations.
    default_tombstones: BTreeSet<(Vec<u8>, Timestamp)>,
    lock_tombstones: BTreeSet<Vec<u8>>,

    /// Read-only snapshot-restored base, kept outside the mutable limit and
    /// immutable flush-debt queue until durable storage replaces it.
    restored_base: Option<ImmutableMemtableGeneration>,
    /// Frozen generations remain serving and charged until explicit retirement.
    pub(super) immutable_memtables: VecDeque<Arc<ImmutableMemtableGeneration>>,
    /// Generations accepted by the nonblocking sink, but still owned by serving state.
    handed_off_immutables: BTreeSet<u64>,
    /// Optional nonblocking Stage-4.5 handoff endpoint.
    immutable_sink: Option<Arc<dyn ImmutableMemtableSink>>,
    /// Most recent permanent sink failure; queue-full backpressure is not retained.
    pub(super) last_flush_handoff_error: Option<FlushHandoffError>,
    /// Monotonic identity assigned before each successful immutable freeze.
    next_immutable_generation_id: u64,
    /// Ordered command metadata belonging to the active MVCC generation.
    pub(super) active_command_metadata: Option<ActiveCommandMetadata>,
    /// Metadata for the command currently being published through the tablet
    /// owner. It is consumed only after the MVCC edits have passed validation.
    pending_command_metadata: Option<CommandGenerationMetadata>,
    /// Rollover decision made by the complete tablet-generation owner.
    pending_freeze_decision: Option<bool>,
    /// Once this backend participates in replicated tablet publication, reject
    /// later MVCC-only edits that could separate rows from command metadata.
    command_generation_mode: bool,
    immutable_memtable_bytes: usize,
    immutable_memtable_soft_limit_bytes: usize,
    immutable_memtable_limit_bytes: usize,
    immutable_memtable_soft_count_limit: usize,
    immutable_memtable_count_limit: usize,

    /// Shared node budget used by this tablet's mutable MVCC generation.
    memtable_budget: Option<NodeMemtableBudget>,

    /// Per-tablet upper bound for the active mutable generation.
    memtable_limit_bytes: usize,

    /// RAII charge acquired before the first active record is inserted.
    memtable_charge: Option<MemtableCharge>,

    files: Option<Arc<TabletFilesOwner>>,
    files_version: u64,
    tables: Vec<Arc<Table>>,
}

/// Complete frozen tablet memtable generation. Metadata and its exact frontier
/// are carried with Default, Write, Lock, and tombstone state for future flush.
#[derive(Debug, Clone, Default)]
pub struct ImmutableMemtableGeneration {
    /// Unique per-tablet identity used for exact retirement.
    pub id: u64,
    pub default: BTreeMap<Vec<u8>, BTreeMap<Timestamp, Vec<u8>>>,
    pub locks: BTreeMap<Vec<u8>, LockRecord>,
    pub writes: BTreeMap<Vec<u8>, BTreeMap<Timestamp, WriteRecord>>,
    pub default_tombstones: BTreeSet<(Vec<u8>, Timestamp)>,
    pub lock_tombstones: BTreeSet<Vec<u8>>,
    /// Latest complete command metadata projected into this generation.
    pub command_metadata: Option<CommandGenerationMetadata>,
    /// Greatest processed Raft boundary represented by this generation.
    pub frontier: Option<RecoveryFrontier>,
    _charge: Option<MemtableCharge>,
}

impl ImmutableMemtableGeneration {
    fn read_copy(&self) -> Self {
        Self {
            id: self.id,
            default: self.default.clone(),
            locks: self.locks.clone(),
            writes: self.writes.clone(),
            default_tombstones: self.default_tombstones.clone(),
            lock_tombstones: self.lock_tombstones.clone(),
            command_metadata: self.command_metadata.clone(),
            frontier: self.frontier,
            _charge: None,
        }
    }

    /// Return the exact immutable identity used by the retirement boundary.
    pub fn id(&self) -> u64 {
        self.id
    }

    /// Return the highest replicated boundary represented by this generation.
    pub fn recovery_frontier(&self) -> Option<RecoveryFrontier> {
        self.frontier
    }

    /// Return the managed bytes still charged to this generation.
    pub fn charged_bytes(&self) -> usize {
        self._charge.as_ref().map_or(0, MemtableCharge::bytes)
    }
}

/// Fixed managed-byte allowance for each ordered memtable record and index
/// entry. Encoded key/value bytes are charged in addition to this allowance.
pub(crate) const MEMTABLE_INDEX_ENTRY_OVERHEAD_BYTES: usize = 128;

fn immutable_memtable_limits(active_bytes: usize) -> Result<(usize, usize)> {
    let soft = active_bytes
        .checked_mul(DEFAULT_TABLET_IMMUTABLE_SOFT_COUNT)
        .ok_or_else(|| {
            Error::InvalidArgument("immutable soft byte limit overflowed".to_string())
        })?;
    let hard = active_bytes
        .checked_mul(DEFAULT_TABLET_IMMUTABLE_HARD_COUNT)
        .ok_or_else(|| {
            Error::InvalidArgument("immutable hard byte limit overflowed".to_string())
        })?;
    Ok((soft, hard))
}

impl MemtableMvcc {
    /// Construct a lazily grown tablet memtable engine with node and
    /// tablet-local bounds for the active generation.
    pub fn with_memtable_budget(
        budget: NodeMemtableBudget,
        max_active_bytes: usize,
    ) -> Result<Self> {
        Ok(Self::with_backend(
            MemtableMvccBackend::with_memtable_budget(budget, max_active_bytes)?,
        ))
    }

    /// Move a restored reference snapshot into a read-only, node-accounted base
    /// generation with an empty lazy mutable generation above it.
    pub fn from_restored(
        restored: InMemoryMvcc,
        budget: NodeMemtableBudget,
        max_active_bytes: usize,
    ) -> Result<Self> {
        let InMemoryMvccBackend {
            default,
            locks,
            writes,
        } = restored.backend;
        let mut backend = MemtableMvccBackend {
            default,
            locks,
            writes,
            ..MemtableMvccBackend::default()
        };
        backend.bind_memtable_budget(budget, max_active_bytes)?;
        Ok(Self::with_backend(backend))
    }

    pub fn recover(
        budget: NodeMemtableBudget,
        max_active_bytes: usize,
        raft_group_id: RaftGroupId,
        replica_id: ReplicaId,
        minimum_index: u64,
    ) -> Result<Option<(Self, CommandGenerationMetadata)>> {
        let Some(store) = budget.table_store().cloned() else {
            return Ok(None);
        };
        let Some((files, metadata)) = store.recover(raft_group_id, replica_id, minimum_index)?
        else {
            return Ok(None);
        };
        let mut storage = Self::with_memtable_budget(budget, max_active_bytes)?;
        storage.backend.attach_files(files);
        storage.backend.command_generation_mode = true;
        Ok(Some((storage, metadata)))
    }

    pub fn open_checkpoint(
        budget: NodeMemtableBudget,
        max_active_bytes: usize,
        identity: TabletStorageIdentity,
        checkpoint: &TableCheckpoint,
        source: &Path,
    ) -> Result<(Self, CommandGenerationMetadata)> {
        let store = budget
            .table_store()
            .cloned()
            .ok_or_else(|| Error::Configuration("node has no table store".to_string()))?;
        let (files, metadata) = store.adopt(identity, checkpoint, source)?;
        let mut storage = Self::with_memtable_budget(budget, max_active_bytes)?;
        storage.backend.attach_files(files);
        storage.backend.command_generation_mode = true;
        Ok((storage, metadata))
    }

    pub fn discard_tables(&self) {
        if let Some(files) = &self.backend.files {
            files.discard();
        }
    }

    /// Bind an existing restored reference snapshot to the node budget.
    pub fn bind_memtable_budget(
        &mut self,
        budget: NodeMemtableBudget,
        max_active_bytes: usize,
    ) -> Result<()> {
        self.backend.bind_memtable_budget(budget, max_active_bytes)
    }

    /// Return managed bytes charged to the active mutable generation.
    pub fn active_memtable_bytes(&self) -> usize {
        self.backend
            .memtable_charge
            .as_ref()
            .map_or(0, MemtableCharge::bytes)
    }

    /// Return this tablet's configured active-generation byte limit.
    pub fn active_memtable_limit_bytes(&self) -> Option<usize> {
        self.backend
            .memtable_budget
            .as_ref()
            .map(|_| self.backend.memtable_limit_bytes)
    }

    /// Return active and immutable generation pressure.
    pub fn memtable_pressure(&self) -> Option<MemtablePressure> {
        self.backend.memtable_pressure()
    }

    /// Return the shared node budget used by this storage instance.
    pub fn node_memtable_budget(&self) -> Option<NodeMemtableBudget> {
        self.backend.memtable_budget.clone()
    }

    /// Attach a nonblocking immutable-generation handoff endpoint.
    pub fn set_immutable_memtable_sink(&mut self, sink: Arc<dyn ImmutableMemtableSink>) {
        self.backend.set_immutable_memtable_sink(sink);
    }

    /// Retry nonblocking handoff for immutable generations not yet accepted.
    pub fn try_handoff_pending_immutables(
        &mut self,
    ) -> std::result::Result<usize, FlushHandoffError> {
        self.backend.try_handoff_pending_immutables()
    }

    /// Return the most recent permanent immutable-handoff failure, if any.
    pub fn last_flush_handoff_error(&self) -> Option<FlushHandoffError> {
        self.backend.last_flush_handoff_error.clone()
    }

    /// Return immutable generations still retained for serving reads.
    pub fn immutable_memtable_generations(&self) -> Vec<Arc<ImmutableMemtableGeneration>> {
        self.backend.immutable_generations()
    }

    /// Test-only hook for exercising immutable charge retirement.
    ///
    /// A fake sink handoff is not a durable publication proof. Production
    /// retirement will be introduced with the Stage 4.6 publication boundary.
    #[cfg(test)]
    pub(super) fn retire_immutable_generation_for_test(
        &mut self,
        generation_id: u64,
    ) -> Result<()> {
        self.backend
            .retire_immutable_generation_for_test(generation_id)
    }

    /// Bytes held by the restored read-only base, outside the active cap.
    pub fn restored_base_bytes(&self) -> usize {
        self.backend
            .restored_base
            .as_ref()
            .map_or(0, ImmutableMemtableGeneration::charged_bytes)
    }
}

impl MvccReadGeneration for MemtableMvccBackend {
    fn get_default(&self, key: &[u8], start_ts: Timestamp) -> Result<Option<Vec<u8>>> {
        self.visible_default(key, start_ts)
    }

    fn get_lock(&self, key: &[u8]) -> Result<Option<LockRecord>> {
        Ok(self.visible_lock(key).cloned())
    }

    fn get_write(&self, key: &[u8], write_ts: Timestamp) -> Result<Option<WriteRecord>> {
        if let Some(write) = self.visible_write(key, write_ts) {
            return Ok(Some(write.clone()));
        }
        let at = Included(write_ts);
        let versions = self.table_versions(key, at, at, true, 1)?;
        Ok(versions
            .into_iter()
            .find_map(|mut versions| versions.remove(&write_ts)))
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
        let newest_first = direction == MvccCursorDirection::Reverse;
        let stored = self.table_versions(key, lower, upper, newest_first, page_capacity)?;
        let versions = self
            .write_generations()
            .filter_map(|writes| writes.get(key))
            .chain(&stored)
            .map(|versions| versions.range((lower, upper)));
        let mut writes: Vec<_> = match direction {
            MvccCursorDirection::Forward => merge_generations(versions, false)
                .take(page_capacity)
                .map(|(timestamp, write)| (*timestamp, write.clone()))
                .collect(),
            MvccCursorDirection::Reverse => merge_generations(versions.map(Iterator::rev), true)
                .take(page_capacity)
                .map(|(timestamp, write)| (*timestamp, write.clone()))
                .collect(),
        };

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
                let stored = self
                    .tables
                    .iter()
                    .map(|table| {
                        if reverse {
                            table.last_write_keys(start, end, page_capacity)
                        } else {
                            table.write_keys(&lower, &upper, page_capacity)
                        }
                    })
                    .collect::<Result<Vec<_>>>()?;
                let ranges = self.write_generations().chain(&stored).map(|writes| {
                    let range = writes.range::<Vec<u8>, _>((lower.as_ref(), upper.as_ref()));
                    directed(range, reverse)
                });
                for (key, _) in merge_generations(ranges, reverse) {
                    validate_encoded_key_argument(key, "MVCC write cursor key")?;
                    keys.push(key.clone());
                    if keys.len() > max_keys {
                        break;
                    }
                }
            }
            MvccKeyFamily::Locks => {
                for (key, _) in self.visible_locks(&lower, &upper, reverse) {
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
        for (key, lock) in self.visible_locks(&lower, &upper, false) {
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
        let ImmutableMemtableGeneration {
            default: materialized_default,
            locks: materialized_locks,
            writes: materialized_writes,
            ..
        } = self.materialize(load_generation(&self.tables)?);
        let default_values = materialized_default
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

        let locks = materialized_locks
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

        let writes = materialized_writes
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

impl MemtableMvccBackend {
    pub(super) fn with_memtable_budget(
        budget: NodeMemtableBudget,
        max_active_bytes: usize,
    ) -> Result<Self> {
        if max_active_bytes == 0 {
            return Err(Error::InvalidArgument(
                "tablet active memtable limit must be greater than zero".to_string(),
            ));
        }

        let (soft_bytes, hard_bytes) = immutable_memtable_limits(max_active_bytes)?;
        Ok(Self {
            memtable_budget: Some(budget),
            memtable_limit_bytes: max_active_bytes,
            immutable_memtable_soft_limit_bytes: soft_bytes,
            immutable_memtable_limit_bytes: hard_bytes,
            immutable_memtable_soft_count_limit: DEFAULT_TABLET_IMMUTABLE_SOFT_COUNT,
            immutable_memtable_count_limit: DEFAULT_TABLET_IMMUTABLE_HARD_COUNT,
            next_immutable_generation_id: 1,
            ..Self::default()
        })
    }

    fn bind_memtable_budget(
        &mut self,
        budget: NodeMemtableBudget,
        max_active_bytes: usize,
    ) -> Result<()> {
        if max_active_bytes == 0 {
            return Err(Error::InvalidArgument(
                "tablet active memtable limit must be greater than zero".to_string(),
            ));
        }
        if self.memtable_budget.is_some() || self.memtable_charge.is_some() {
            return Err(Error::InvalidArgument(
                "MVCC storage already has an active memtable budget".to_string(),
            ));
        }

        let current_bytes = self.current_memtable_bytes()?;
        let (soft_bytes, hard_bytes) = immutable_memtable_limits(max_active_bytes)?;
        let charge = if current_bytes == 0 || budget.table_store().is_some() {
            None
        } else {
            Some(
                budget
                    .reserve(MemoryClass::Progress, current_bytes)?
                    .commit()?,
            )
        };

        let restored_base = Some(ImmutableMemtableGeneration {
            id: 0,
            default: std::mem::take(&mut self.default),
            locks: std::mem::take(&mut self.locks),
            writes: std::mem::take(&mut self.writes),
            default_tombstones: std::mem::take(&mut self.default_tombstones),
            lock_tombstones: std::mem::take(&mut self.lock_tombstones),
            command_metadata: self
                .active_command_metadata
                .take()
                .map(ActiveCommandMetadata::into_metadata),
            frontier: None,
            _charge: charge,
        });
        self.memtable_budget = Some(budget);
        self.memtable_limit_bytes = max_active_bytes;
        self.immutable_memtable_soft_limit_bytes = soft_bytes;
        self.immutable_memtable_limit_bytes = hard_bytes;
        self.immutable_memtable_soft_count_limit = DEFAULT_TABLET_IMMUTABLE_SOFT_COUNT;
        self.immutable_memtable_count_limit = DEFAULT_TABLET_IMMUTABLE_HARD_COUNT;
        self.restored_base = restored_base;
        self.memtable_charge = None;
        Ok(())
    }

    pub(super) fn memtable_pressure(&self) -> Option<MemtablePressure> {
        let budget = self.memtable_budget.as_ref()?;
        Some(MemtablePressure {
            active_bytes: self
                .memtable_charge
                .as_ref()
                .map_or(0, MemtableCharge::bytes),
            active_limit_bytes: self.memtable_limit_bytes,
            immutable_memtable_bytes: self.immutable_memtable_bytes,
            immutable_memtable_limit_bytes: self.immutable_memtable_soft_limit_bytes,
            immutable_memtable_hard_limit_bytes: self.immutable_memtable_limit_bytes,
            immutable_memtable_count: self.immutable_memtables.len(),
            immutable_memtable_count_limit: self.immutable_memtable_soft_count_limit,
            immutable_memtable_hard_count_limit: self.immutable_memtable_count_limit,
            node_used_bytes: budget.used_bytes(),
            node_limit_bytes: budget.limit_bytes(),
            node_user_used_bytes: budget.user_used_bytes(),
            node_user_limit_bytes: budget.user_limit_bytes(),
        })
    }

    pub(super) fn command_generation_requires_freeze(
        &self,
        delta: &MvccDelta,
        metadata: &CommandGenerationMetadata,
    ) -> Result<bool> {
        if self.memtable_budget.is_none() {
            return Ok(false);
        }
        Ok(
            self.projected_generation_bytes(delta, Some(metadata), false)?
                > self.memtable_limit_bytes,
        )
    }

    pub(super) fn set_immutable_memtable_sink(&mut self, sink: Arc<dyn ImmutableMemtableSink>) {
        self.immutable_sink = Some(sink);
    }

    fn immutable_generations(&self) -> Vec<Arc<ImmutableMemtableGeneration>> {
        self.immutable_memtables.iter().cloned().collect()
    }

    pub(super) fn try_handoff_pending_immutables(
        &mut self,
    ) -> std::result::Result<usize, FlushHandoffError> {
        let Some(sink) = self.immutable_sink.clone() else {
            return Ok(0);
        };
        let pending = self
            .immutable_memtables
            .iter()
            .filter(|generation| !self.handed_off_immutables.contains(&generation.id))
            .cloned()
            .collect::<Vec<_>>();
        let mut submitted = 0usize;
        for generation in pending {
            if let Err(error) = sink.try_submit(Arc::clone(&generation)) {
                match error {
                    FlushHandoffError::Full => return Err(FlushHandoffError::Full),
                    permanent @ (FlushHandoffError::Closed | FlushHandoffError::Rejected(_)) => {
                        self.last_flush_handoff_error = Some(permanent.clone());
                        return Err(permanent);
                    }
                }
            }
            self.handed_off_immutables.insert(generation.id);
            submitted = submitted.checked_add(1).ok_or_else(|| {
                FlushHandoffError::Rejected("handoff submission count overflowed".to_string())
            })?;
        }
        self.last_flush_handoff_error = None;
        Ok(submitted)
    }

    #[cfg(test)]
    pub(super) fn retire_immutable_generation_for_test(
        &mut self,
        generation_id: u64,
    ) -> Result<()> {
        let index = self
            .immutable_memtables
            .iter()
            .position(|generation| generation.id == generation_id)
            .ok_or_else(|| {
                Error::InvalidArgument(format!(
                    "immutable memtable generation {generation_id} is not retained"
                ))
            })?;
        if !self.handed_off_immutables.contains(&generation_id) {
            return Err(Error::InvalidArgument(format!(
                "immutable memtable generation {generation_id} has not been handed off"
            )));
        }
        let generation = &self.immutable_memtables[index];
        let charge = generation._charge.as_ref().ok_or_else(|| {
            Error::CorruptData("retained immutable generation has no memory charge".to_string())
        })?;
        let bytes = charge.bytes();
        let next_bytes = self
            .immutable_memtable_bytes
            .checked_sub(bytes)
            .ok_or_else(|| Error::CorruptData("immutable memtable debt underflowed".to_string()))?;
        charge.release()?;
        self.immutable_memtables.remove(index);
        self.handed_off_immutables.remove(&generation_id);
        self.immutable_memtable_bytes = next_bytes;
        Ok(())
    }

    fn immutable_has_default(&self, key: &[u8], start_ts: Timestamp) -> bool {
        for memtable in self.immutable_memtables.iter().rev() {
            let identity = (key.to_vec(), start_ts);
            if memtable.default_tombstones.contains(&identity) {
                return false;
            }
            if memtable
                .default
                .get(key)
                .is_some_and(|versions| versions.contains_key(&start_ts))
            {
                return true;
            }
        }
        if let Some(base) = &self.restored_base {
            let identity = (key.to_vec(), start_ts);
            if base.default_tombstones.contains(&identity) {
                return false;
            }
            if base
                .default
                .get(key)
                .is_some_and(|versions| versions.contains_key(&start_ts))
            {
                return true;
            }
        }
        if self.tables.is_empty() {
            return false;
        }
        let prefix = row_prefix(RecordNamespace::Default, key);
        self.tables.iter().any(|table| table.may_contain(&prefix))
    }

    fn has_default(&self, key: &[u8], start_ts: Timestamp) -> bool {
        !self.default_tombstones.contains(&(key.to_vec(), start_ts))
            && (self
                .default
                .get(key)
                .is_some_and(|versions| versions.contains_key(&start_ts))
                || self.immutable_has_default(key, start_ts))
    }

    fn immutable_has_lock(&self, key: &[u8]) -> bool {
        for memtable in self.immutable_memtables.iter().rev() {
            if memtable.lock_tombstones.contains(key) {
                return false;
            }
            if memtable.locks.contains_key(key) {
                return true;
            }
        }
        self.stored_lock(key).is_some()
    }

    fn visible_default(&self, key: &[u8], start_ts: Timestamp) -> Result<Option<Vec<u8>>> {
        if self.default_tombstones.contains(&(key.to_vec(), start_ts)) {
            return Ok(None);
        }
        if let Some(row) = self
            .default
            .get(key)
            .and_then(|versions| versions.get(&start_ts))
        {
            return Ok(Some(row.clone()));
        }
        for memtable in self.immutable_memtables.iter().rev() {
            if memtable
                .default_tombstones
                .contains(&(key.to_vec(), start_ts))
            {
                return Ok(None);
            }
            if let Some(row) = memtable
                .default
                .get(key)
                .and_then(|versions| versions.get(&start_ts))
            {
                return Ok(Some(row.clone()));
            }
        }
        if let Some(base) = &self.restored_base
            && let Some(row) = base
                .default
                .get(key)
                .and_then(|versions| versions.get(&start_ts))
        {
            return Ok(Some(row.clone()));
        }
        if self.tables.is_empty() {
            return Ok(None);
        }
        let prefix = row_prefix(RecordNamespace::Default, key);
        for table in self.tables.iter().rev() {
            if let Some(row) = table.default(&prefix, start_ts)? {
                return Ok(row);
            }
        }
        Ok(None)
    }

    fn visible_lock(&self, key: &[u8]) -> Option<&LockRecord> {
        if self.lock_tombstones.contains(key) {
            return None;
        }
        if let Some(lock) = self.locks.get(key) {
            return Some(lock);
        }
        for memtable in self.immutable_memtables.iter().rev() {
            if memtable.lock_tombstones.contains(key) {
                return None;
            }
            if let Some(lock) = memtable.locks.get(key) {
                return Some(lock);
            }
        }
        self.stored_lock(key)
    }

    fn stored_lock(&self, key: &[u8]) -> Option<&LockRecord> {
        if let Some(lock) = self
            .restored_base
            .as_ref()
            .and_then(|base| base.locks.get(key))
        {
            return Some(lock);
        }
        self.tables
            .iter()
            .rev()
            .find(|table| table.locks.contains_key(key) || table.lock_tombstones.contains(key))
            .and_then(|table| table.locks.get(key))
    }

    fn table_versions(
        &self,
        key: &[u8],
        lower: Bound<Timestamp>,
        upper: Bound<Timestamp>,
        newest_first: bool,
        limit: usize,
    ) -> Result<Vec<BTreeMap<Timestamp, WriteRecord>>> {
        if self.tables.is_empty() {
            return Ok(Vec::new());
        }
        let prefix = row_prefix(RecordNamespace::Write, key);
        self.tables
            .iter()
            .map(|table| table.write_versions(&prefix, lower, upper, newest_first, limit))
            .collect()
    }

    fn visible_write(&self, key: &[u8], write_ts: Timestamp) -> Option<&WriteRecord> {
        if let Some(write) = self
            .writes
            .get(key)
            .and_then(|versions| versions.get(&write_ts))
        {
            return Some(write);
        }
        self.immutable_memtables
            .iter()
            .rev()
            .find_map(|memtable| {
                memtable
                    .writes
                    .get(key)
                    .and_then(|versions| versions.get(&write_ts))
            })
            .or_else(|| {
                self.restored_base
                    .as_ref()?
                    .writes
                    .get(key)
                    .and_then(|versions| versions.get(&write_ts))
            })
    }

    fn write_generations(
        &self,
    ) -> impl Iterator<Item = &BTreeMap<Vec<u8>, BTreeMap<Timestamp, WriteRecord>>> {
        std::iter::once(&self.writes)
            .chain(self.immutable_memtables.iter().rev().map(|g| &g.writes))
            .chain(self.restored_base.as_ref().map(|base| &base.writes))
    }

    fn visible_locks<'a>(
        &'a self,
        lower: &'a Bound<Vec<u8>>,
        upper: &'a Bound<Vec<u8>>,
        reverse: bool,
    ) -> impl Iterator<Item = (&'a Vec<u8>, &'a LockRecord)> {
        let ranges = std::iter::once(&self.locks)
            .chain(self.immutable_memtables.iter().rev().map(|g| &g.locks))
            .chain(self.restored_base.as_ref().map(|base| &base.locks))
            .chain(self.tables.iter().rev().map(|table| &table.locks))
            .map(move |locks| {
                let range = locks.range::<Vec<u8>, _>((lower.as_ref(), upper.as_ref()));
                directed(range, reverse)
            });
        merge_generations(ranges, reverse)
            .filter_map(|(key, _)| self.visible_lock(key).map(|lock| (key, lock)))
    }

    fn projected_generation_bytes(
        &self,
        delta: &MvccDelta,
        incoming_metadata: Option<&CommandGenerationMetadata>,
        after_freeze: bool,
    ) -> Result<usize> {
        let mut projected = if after_freeze {
            self.projected_after_freeze(delta)?
        } else {
            self.projected_memtable_bytes(delta)?
        };
        let active = self.active_command_metadata.as_ref();
        let current_metadata_bytes = active.map_or(0, ActiveCommandMetadata::charge);
        let next_metadata_bytes = match (incoming_metadata, active) {
            (Some(incoming), Some(active)) if !after_freeze => active.projected_charge(incoming),
            (Some(incoming), _) => incoming.charge(),
            (None, _) if after_freeze => 0,
            (None, _) => current_metadata_bytes,
        };
        if !after_freeze {
            projected = projected
                .checked_sub(current_metadata_bytes)
                .ok_or_else(|| {
                    Error::CorruptData("active command metadata charge underflowed".to_string())
                })?;
        }
        projected
            .checked_add(next_metadata_bytes)
            .ok_or_else(|| Error::TabletUnavailable {
                reason: "active command metadata byte accounting overflowed".to_string(),
            })
    }

    fn projected_after_freeze(&self, delta: &MvccDelta) -> Result<usize> {
        let mut projected = 0usize;
        for edit in &delta.edits {
            match edit {
                MvccRecordEdit::PutDefault { key, row, .. } => {
                    add_memtable_record_charge(&mut projected, key.len(), row.len())?;
                }
                MvccRecordEdit::DeleteDefault { key, start_ts } => {
                    if self.has_default(key, *start_ts) {
                        add_memtable_record_charge(&mut projected, key.len(), 0)?;
                    }
                }
                MvccRecordEdit::PutLock { key, lock } => {
                    add_memtable_record_charge(
                        &mut projected,
                        key.len(),
                        memtable_lock_payload_size(lock)?,
                    )?;
                }
                MvccRecordEdit::DeleteLock { key } => {
                    if self.visible_lock(key).is_some() {
                        add_memtable_record_charge(&mut projected, key.len(), 0)?;
                    }
                }
                MvccRecordEdit::PutWrite { key, write, .. } => {
                    add_memtable_record_charge(
                        &mut projected,
                        key.len(),
                        memtable_write_payload_size(write)?,
                    )?;
                }
            }
        }
        Ok(projected)
    }

    fn validate_freeze_capacity(&self, bytes: usize) -> Result<usize> {
        let next_bytes = self
            .immutable_memtable_bytes
            .checked_add(bytes)
            .ok_or_else(|| Error::TabletUnavailable {
                reason: "immutable memtable byte accounting overflowed".to_string(),
            })?;
        if self.immutable_memtables.len() >= self.immutable_memtable_count_limit
            || next_bytes > self.immutable_memtable_limit_bytes
        {
            return Err(Error::TabletUnavailable {
                reason: "immutable memtable hard progress capacity is exhausted".to_string(),
            });
        }
        Ok(next_bytes)
    }

    fn await_freeze_capacity(&mut self, bytes: usize) -> Result<usize> {
        let deadline = Instant::now() + FLUSH_WAIT;
        loop {
            self.retire_flushed()?;
            let capacity = self.validate_freeze_capacity(bytes);
            let remaining = deadline.saturating_duration_since(Instant::now());
            match &self.files {
                Some(files) if capacity.is_err() && !remaining.is_zero() => {
                    files.wait_past(self.files_version, remaining);
                }
                _ => return capacity,
            }
        }
    }

    fn attach_files(&mut self, files: TabletFilesOwner) {
        if let Some(update) = files.update_since(u64::MAX) {
            self.files_version = update.version;
            self.tables = update.tables;
        }
        let files = Arc::new(files);
        self.immutable_sink = Some(files.clone());
        self.files = Some(files);
    }

    fn retire_flushed(&mut self) -> Result<()> {
        let Some(files) = self.files.clone() else {
            return Ok(());
        };
        let Some(update) = files.update_since(self.files_version) else {
            return Ok(());
        };
        self.files_version = update.version;
        self.tables = update.tables;
        while let Some(generation) = self
            .immutable_memtables
            .pop_front_if(|generation| Some(generation.id) <= update.flushed_generation)
        {
            self.handed_off_immutables.remove(&generation.id);
            self.immutable_memtable_bytes -= generation.charged_bytes();
            if let Some(charge) = &generation._charge {
                charge.release()?;
            }
            files.release(generation);
        }
        Ok(())
    }

    pub(super) fn poll_flushed(&mut self) -> Result<()> {
        self.retire_flushed()?;
        let Some(budget) = &self.memtable_budget else {
            return Ok(());
        };
        if self.immutable_memtables.is_empty()
            && budget.table_store().is_some()
            && self.active_command_metadata.is_some()
            && budget.used_bytes() >= budget.user_limit_bytes() / 2
            && self
                .memtable_charge
                .as_ref()
                .is_some_and(|charge| charge.bytes() >= EARLY_FREEZE_BYTES)
        {
            self.freeze_active_memtable()?;
        }
        if self.handed_off_immutables.len() < self.immutable_memtables.len() {
            let _ = self.try_handoff_pending_immutables();
        }
        match self.files.as_ref().and_then(|files| files.take_error()) {
            Some(reason) => Err(Error::TabletUnavailable { reason }),
            None => Ok(()),
        }
    }

    fn freeze_active_memtable(&mut self) -> Result<()> {
        let bytes = self
            .memtable_charge
            .as_ref()
            .map_or(0, MemtableCharge::bytes);
        if bytes == 0 {
            return Ok(());
        }
        let next_bytes = self.validate_freeze_capacity(bytes)?;
        let next_id = self
            .next_immutable_generation_id
            .checked_add(1)
            .ok_or_else(|| Error::TabletUnavailable {
                reason: "immutable memtable generation identity overflowed".to_string(),
            })?;
        let command_metadata = self
            .active_command_metadata
            .take()
            .map(ActiveCommandMetadata::into_metadata);
        let frontier = command_metadata.as_ref().map(|metadata| metadata.frontier);
        if self.files.is_none()
            && let Some(metadata) = &command_metadata
            && let Some(store) = self
                .memtable_budget
                .as_ref()
                .and_then(NodeMemtableBudget::table_store)
        {
            let files = store.create(metadata.storage_identity);
            self.attach_files(files);
        }
        let frozen = Arc::new(ImmutableMemtableGeneration {
            id: self.next_immutable_generation_id,
            default: std::mem::take(&mut self.default),
            locks: std::mem::take(&mut self.locks),
            writes: std::mem::take(&mut self.writes),
            default_tombstones: std::mem::take(&mut self.default_tombstones),
            lock_tombstones: std::mem::take(&mut self.lock_tombstones),
            command_metadata,
            frontier,
            _charge: self.memtable_charge.take(),
        });
        self.immutable_memtable_bytes = next_bytes;
        self.next_immutable_generation_id = next_id;
        self.immutable_memtables.push_back(frozen);
        Ok(())
    }

    fn materialize(&self, mut records: ImmutableMemtableGeneration) -> ImmutableMemtableGeneration {
        let frozen = self
            .restored_base
            .iter()
            .chain(self.immutable_memtables.iter().map(Arc::as_ref))
            .map(|generation| {
                (
                    &generation.default,
                    &generation.default_tombstones,
                    &generation.locks,
                    &generation.lock_tombstones,
                    &generation.writes,
                )
            });
        let active = (
            &self.default,
            &self.default_tombstones,
            &self.locks,
            &self.lock_tombstones,
            &self.writes,
        );
        for (default, default_tombstones, locks, lock_tombstones, writes) in
            frozen.chain(std::iter::once(active))
        {
            apply_default_generation(&mut records.default, default, default_tombstones);
            for key in lock_tombstones {
                records.locks.remove(key);
            }
            records.locks.extend(locks.clone());
            merge_write_generation(&mut records.writes, writes);
        }
        records
    }

    fn projected_memtable_bytes(&self, delta: &MvccDelta) -> Result<usize> {
        let mut projected = self
            .memtable_charge
            .as_ref()
            .map_or(0, MemtableCharge::bytes);

        for edit in &delta.edits {
            match edit {
                MvccRecordEdit::PutDefault { key, start_ts, row } => {
                    let previous = self
                        .default
                        .get(key)
                        .and_then(|versions| versions.get(start_ts))
                        .map(Vec::len);
                    replace_memtable_record_charge(
                        &mut projected,
                        key.len(),
                        previous,
                        Some(row.len()),
                    )?;
                    if self.default_tombstones.contains(&(key.clone(), *start_ts)) {
                        replace_memtable_record_charge(&mut projected, key.len(), Some(0), None)?;
                    }
                }
                MvccRecordEdit::DeleteDefault { key, start_ts } => {
                    let previous = self
                        .default
                        .get(key)
                        .and_then(|versions| versions.get(start_ts))
                        .map(Vec::len);
                    replace_memtable_record_charge(&mut projected, key.len(), previous, None)?;
                    if self.immutable_has_default(key, *start_ts)
                        && !self.default_tombstones.contains(&(key.clone(), *start_ts))
                    {
                        add_memtable_record_charge(&mut projected, key.len(), 0)?;
                    }
                }
                MvccRecordEdit::PutLock { key, lock } => {
                    let previous = self
                        .locks
                        .get(key)
                        .map(memtable_lock_payload_size)
                        .transpose()?;
                    replace_memtable_record_charge(
                        &mut projected,
                        key.len(),
                        previous,
                        Some(memtable_lock_payload_size(lock)?),
                    )?;
                    if self.lock_tombstones.contains(key) {
                        replace_memtable_record_charge(&mut projected, key.len(), Some(0), None)?;
                    }
                }
                MvccRecordEdit::DeleteLock { key } => {
                    let previous = self
                        .locks
                        .get(key)
                        .map(memtable_lock_payload_size)
                        .transpose()?;
                    replace_memtable_record_charge(&mut projected, key.len(), previous, None)?;
                    if self.immutable_has_lock(key) && !self.lock_tombstones.contains(key) {
                        add_memtable_record_charge(&mut projected, key.len(), 0)?;
                    }
                }
                MvccRecordEdit::PutWrite {
                    key,
                    write_ts,
                    write,
                } => {
                    let previous = self
                        .writes
                        .get(key)
                        .and_then(|versions| versions.get(write_ts))
                        .map(memtable_write_payload_size)
                        .transpose()?;
                    replace_memtable_record_charge(
                        &mut projected,
                        key.len(),
                        previous,
                        Some(memtable_write_payload_size(write)?),
                    )?;
                }
            }
        }

        Ok(projected)
    }

    fn current_memtable_bytes(&self) -> Result<usize> {
        let mut bytes = 0usize;
        for (key, versions) in &self.default {
            for row in versions.values() {
                add_memtable_record_charge(&mut bytes, key.len(), row.len())?;
            }
        }
        for (key, lock) in &self.locks {
            add_memtable_record_charge(&mut bytes, key.len(), memtable_lock_payload_size(lock)?)?;
        }
        for (key, versions) in &self.writes {
            for write in versions.values() {
                add_memtable_record_charge(
                    &mut bytes,
                    key.len(),
                    memtable_write_payload_size(write)?,
                )?;
            }
        }
        for (key, _) in &self.default_tombstones {
            add_memtable_record_charge(&mut bytes, key.len(), 0)?;
        }
        for key in &self.lock_tombstones {
            add_memtable_record_charge(&mut bytes, key.len(), 0)?;
        }
        if let Some(metadata) = &self.active_command_metadata {
            bytes =
                bytes
                    .checked_add(metadata.charge())
                    .ok_or_else(|| Error::TabletUnavailable {
                        reason: "active command metadata byte accounting overflowed".to_string(),
                    })?;
        }
        Ok(bytes)
    }

    fn publish_memtable_charge(
        &mut self,
        next_bytes: usize,
        growth_bytes: usize,
        reservation: Option<MemoryReservation>,
    ) -> Result<()> {
        let current_bytes = self
            .memtable_charge
            .as_ref()
            .map_or(0, MemtableCharge::bytes);
        match (self.memtable_charge.as_ref(), reservation) {
            (Some(charge), Some(reservation)) => {
                reservation.commit_into_amount(charge, growth_bytes)?;
            }
            (None, Some(reservation)) => {
                self.memtable_charge = reservation.commit_amount(growth_bytes)?;
            }
            (Some(charge), None) if next_bytes < current_bytes => {
                charge.try_shrink(current_bytes - next_bytes)?;
            }
            _ => {}
        }

        if next_bytes == 0 {
            self.memtable_charge = None;
        }
        Ok(())
    }
}

pub(super) fn directed<I: DoubleEndedIterator>(
    mut range: I,
    reverse: bool,
) -> impl Iterator<Item = I::Item> {
    std::iter::from_fn(move || {
        if reverse {
            range.next_back()
        } else {
            range.next()
        }
    })
}

fn merge_generations<'a, K, V, I>(
    newest_first: impl Iterator<Item = I>,
    reverse: bool,
) -> impl Iterator<Item = (&'a K, &'a V)>
where
    K: Ord + 'a,
    V: 'a,
    I: Iterator<Item = (&'a K, &'a V)>,
{
    let mut sources: Vec<_> = newest_first.map(Iterator::peekable).collect();
    std::iter::from_fn(move || {
        let keys = sources
            .iter_mut()
            .filter_map(|source| source.peek().map(|(key, _)| *key));
        let key = if reverse { keys.max() } else { keys.min() }?;
        sources
            .iter_mut()
            .filter_map(|source| source.next_if(|(next, _)| *next == key))
            .reduce(|newest, _| newest)
    })
}

fn replace_memtable_record_charge(
    total: &mut usize,
    key_bytes: usize,
    previous_value_bytes: Option<usize>,
    next_value_bytes: Option<usize>,
) -> Result<()> {
    if let Some(value_bytes) = previous_value_bytes {
        let previous = memtable_record_charge(key_bytes, value_bytes)?;
        *total = total.checked_sub(previous).ok_or_else(|| {
            Error::CorruptData("active memtable byte accounting underflowed".to_string())
        })?;
    }
    if let Some(value_bytes) = next_value_bytes {
        *total = total
            .checked_add(memtable_record_charge(key_bytes, value_bytes)?)
            .ok_or_else(|| Error::TabletUnavailable {
                reason: "active memtable byte accounting overflowed".to_string(),
            })?;
    }
    Ok(())
}

fn add_memtable_record_charge(
    total: &mut usize,
    key_bytes: usize,
    value_bytes: usize,
) -> Result<()> {
    *total = total
        .checked_add(memtable_record_charge(key_bytes, value_bytes)?)
        .ok_or_else(|| Error::TabletUnavailable {
            reason: "active memtable byte accounting overflowed".to_string(),
        })?;
    Ok(())
}

fn memtable_record_charge(key_bytes: usize, value_bytes: usize) -> Result<usize> {
    key_bytes
        .checked_add(value_bytes)
        .and_then(|bytes| bytes.checked_add(MEMTABLE_INDEX_ENTRY_OVERHEAD_BYTES))
        .ok_or_else(|| Error::TabletUnavailable {
            reason: "active memtable record charge overflowed".to_string(),
        })
}

impl MvccBackend for MemtableMvccBackend {
    type PinnedGeneration = Self;

    fn publish_atomic(&mut self, delta: MvccDelta) -> Result<()> {
        self.publish_atomic_with_reservation(delta, None)
    }

    fn publish_atomic_with_reservation(
        &mut self,
        delta: MvccDelta,
        mut admission_reservation: Option<MemoryReservation>,
    ) -> Result<()> {
        if self.command_generation_mode && self.pending_command_metadata.is_none() {
            return Err(Error::InvalidArgument(
                "replicated tablet MVCC edits must publish with complete command metadata"
                    .to_string(),
            ));
        }
        match (&self.memtable_budget, &admission_reservation) {
            (Some(budget), Some(reservation)) if !reservation.belongs_to(budget) => {
                return Err(Error::InvalidArgument(
                    "memtable admission reservation belongs to another node budget".to_string(),
                ));
            }
            (None, Some(_)) => {
                return Err(Error::InvalidArgument(
                    "unbudgeted memtable storage cannot consume an admission reservation"
                        .to_string(),
                ));
            }
            _ => {}
        }

        validate_mvcc_delta(&delta)?;

        let (next_memtable_bytes, required_growth_bytes, freeze_active, requires_freeze) = if self
            .memtable_budget
            .is_some()
        {
            let incoming_metadata = self.pending_command_metadata.as_ref();
            let next_bytes = self.projected_generation_bytes(&delta, incoming_metadata, false)?;
            if next_bytes > self.memtable_limit_bytes {
                let fresh_bytes =
                    self.projected_generation_bytes(&delta, incoming_metadata, true)?;
                if fresh_bytes > self.memtable_limit_bytes {
                    return Err(Error::TabletUnavailable {
                        reason: format!(
                            "tablet command needs {fresh_bytes} active memtable bytes with a {}-byte limit",
                            self.memtable_limit_bytes
                        ),
                    });
                }
                let current_bytes = self
                    .memtable_charge
                    .as_ref()
                    .map_or(0, MemtableCharge::bytes);
                if current_bytes > 0 {
                    self.await_freeze_capacity(current_bytes)?;
                }
                (fresh_bytes, fresh_bytes, current_bytes > 0, true)
            } else {
                let current_bytes = self
                    .memtable_charge
                    .as_ref()
                    .map_or(0, MemtableCharge::bytes);
                let growth = if next_bytes >= current_bytes {
                    next_bytes.checked_sub(current_bytes).ok_or_else(|| {
                        Error::CorruptData(
                            "active memtable growth calculation underflowed".to_string(),
                        )
                    })?
                } else {
                    0
                };
                (next_bytes, growth, false, false)
            }
        } else {
            (0, 0, false, false)
        };

        let freeze_active = if let Some(owner_decision) = self.pending_freeze_decision {
            if owner_decision != requires_freeze {
                return Err(Error::InvalidArgument(
                    "tablet generation freeze decision changed after projection".to_string(),
                ));
            }
            owner_decision && freeze_active
        } else {
            freeze_active
        };

        let growth_reservation = if required_growth_bytes == 0 {
            // A deterministic rejection or metadata-only command consumes no
            // MVCC capacity; its proposal lease ends at this publication.
            admission_reservation.take();
            None
        } else if let Some(reservation) = admission_reservation.take() {
            if reservation.bytes() < required_growth_bytes {
                return Err(Error::TabletUnavailable {
                    reason: format!(
                        "committed memtable edit needs {required_growth_bytes} bytes but its retained admission reservation holds {}",
                        reservation.bytes()
                    ),
                });
            }
            Some(reservation)
        } else if let Some(budget) = &self.memtable_budget {
            Some(budget.reserve(MemoryClass::Progress, required_growth_bytes)?)
        } else {
            None
        };

        if freeze_active {
            self.freeze_active_memtable()?;
            match self.try_handoff_pending_immutables() {
                Ok(_) | Err(FlushHandoffError::Full) => {}
                Err(FlushHandoffError::Closed | FlushHandoffError::Rejected(_)) => {
                    // The command publication is valid even if background
                    // handoff is unavailable. The backend retains this failure
                    // for diagnostics and later retry without rolling back data.
                }
            }
        }

        if self.memtable_budget.is_some() {
            self.publish_memtable_charge(
                next_memtable_bytes,
                required_growth_bytes,
                growth_reservation,
            )?;
        }

        // All fallible checks and memory ownership transfers precede the first
        // row-family map change; the complete CommandDelta remains one publication.
        for edit in delta.edits {
            match edit {
                MvccRecordEdit::PutDefault { key, start_ts, row } => {
                    self.default_tombstones.remove(&(key.clone(), start_ts));
                    self.default.entry(key).or_default().insert(start_ts, row);
                }
                MvccRecordEdit::DeleteDefault { key, start_ts } => {
                    let remove_key = if let Some(versions) = self.default.get_mut(&key) {
                        versions.remove(&start_ts);
                        versions.is_empty()
                    } else {
                        false
                    };
                    if remove_key {
                        self.default.remove(&key);
                    }
                    if self.immutable_has_default(&key, start_ts) {
                        self.default_tombstones.insert((key, start_ts));
                    } else {
                        self.default_tombstones.remove(&(key, start_ts));
                    }
                }
                MvccRecordEdit::PutLock { key, lock } => {
                    self.lock_tombstones.remove(&key);
                    self.locks.insert(key, lock);
                }
                MvccRecordEdit::DeleteLock { key } => {
                    self.locks.remove(&key);
                    if self.immutable_has_lock(&key) {
                        self.lock_tombstones.insert(key);
                    } else {
                        self.lock_tombstones.remove(&key);
                    }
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

        if let Some(metadata) = self.pending_command_metadata.take() {
            if let Some(active) = &mut self.active_command_metadata {
                active.absorb(metadata);
            } else {
                self.active_command_metadata = Some(ActiveCommandMetadata::new(metadata));
            }
            self.command_generation_mode = true;
        }
        self.pending_freeze_decision = None;

        Ok(())
    }

    fn command_generation_requires_freeze(
        &self,
        delta: &MvccDelta,
        metadata: &CommandGenerationMetadata,
    ) -> Result<bool> {
        MemtableMvccBackend::command_generation_requires_freeze(self, delta, metadata)
    }

    fn publish_command_generation_with_reservation(
        &mut self,
        delta: MvccDelta,
        metadata: CommandGenerationMetadata,
        reservation: Option<MemoryReservation>,
    ) -> Result<()> {
        let freeze_active = self.command_generation_requires_freeze(&delta, &metadata)?;
        if self.pending_command_metadata.is_some() {
            return Err(Error::InvalidArgument(
                "another tablet command generation is already being published".to_string(),
            ));
        }
        if self
            .active_command_metadata
            .as_ref()
            .is_some_and(|active| active.metadata().storage_identity != metadata.storage_identity)
        {
            return Err(Error::InvalidArgument(
                "tablet command metadata changed replica identity within one active generation"
                    .to_string(),
            ));
        }

        self.pending_command_metadata = Some(metadata);
        self.pending_freeze_decision = Some(freeze_active);
        let result = self.publish_atomic_with_reservation(delta, reservation);
        if result.is_err() {
            self.pending_command_metadata.take();
            self.pending_freeze_decision = None;
        }
        result
    }

    fn install_restored_command_metadata(
        &mut self,
        metadata: CommandGenerationMetadata,
    ) -> Result<()> {
        let Some(budget) = self.memtable_budget.as_ref() else {
            return Ok(());
        };
        if let Some(store) = budget.table_store() {
            let files = store.create(metadata.storage_identity);
            let mut base = self.restored_base.take().unwrap_or_default();
            base.frontier = Some(metadata.frontier);
            base.command_metadata = Some(metadata);
            files.ingest(&base)?;
            self.attach_files(files);
            self.command_generation_mode = true;
            return Ok(());
        }
        let bytes = metadata.charge();
        let reservation = budget.reserve(MemoryClass::Progress, bytes)?;
        let base = self
            .restored_base
            .get_or_insert_with(ImmutableMemtableGeneration::default);
        if base.command_metadata.is_some() {
            return Err(Error::InvalidArgument(
                "restored base already owns command metadata".to_string(),
            ));
        }
        match base._charge.as_ref() {
            Some(charge) => reservation.commit_into_amount(charge, bytes)?,
            None => base._charge = reservation.commit_amount(bytes)?,
        }
        base.frontier = Some(metadata.frontier);
        base.command_metadata = Some(metadata);
        self.command_generation_mode = true;
        Ok(())
    }

    fn poll_flushed(&mut self) -> Result<()> {
        MemtableMvccBackend::poll_flushed(self)
    }

    fn flush_tables(&mut self) -> Result<()> {
        let give_up = Instant::now() + FULL_FLUSH_WAIT;
        loop {
            let error = MemtableMvccBackend::poll_flushed(self).err();
            if self.immutable_memtables.is_empty() {
                self.freeze_active_memtable()?;
                if self.immutable_memtables.is_empty() {
                    return Ok(());
                }
                continue;
            }
            if Instant::now() >= give_up {
                return Err(error.unwrap_or_else(|| Error::TabletUnavailable {
                    reason: "memtable flush did not finish in time".to_string(),
                }));
            }
            if let Some(files) = &self.files {
                files.wait_past(self.files_version, Duration::from_millis(100));
            }
        }
    }

    fn absorb_tables(
        &mut self,
        source: &Path,
        checkpoint: &TableCheckpoint,
        bounds: [&Vec<u8>; 3],
        combine: &mut dyn FnMut(CommandGenerationMetadata) -> CommandGenerationMetadata,
    ) -> Result<CommandGenerationMetadata> {
        MvccBackend::flush_tables(self)?;
        let files = self.files.clone().ok_or_else(|| Error::TabletUnavailable {
            reason: "tablet has no table files to merge into".to_string(),
        })?;
        files.absorb(source, checkpoint, bounds, combine)
    }

    fn table_bytes(&self) -> u64 {
        self.tables.iter().map(|table| table.bytes).sum()
    }

    fn checkpoint_tables(
        &mut self,
        target: &Path,
        minimum_index: u64,
    ) -> Result<Option<TableCheckpoint>> {
        let checkpoint = match &self.files {
            Some(files) => files.checkpoint(target, minimum_index)?,
            None => None,
        };
        if checkpoint.is_none() && self.immutable_memtables.is_empty() {
            self.freeze_active_memtable()?;
        }
        Ok(checkpoint)
    }

    fn memtable_pressure(&self) -> Option<MemtablePressure> {
        MemtableMvccBackend::memtable_pressure(self)
    }

    fn node_memtable_budget(&self) -> Option<NodeMemtableBudget> {
        self.memtable_budget.clone()
    }

    fn pin_generation(&self) -> Result<Self::PinnedGeneration> {
        // Pinned readers own detached copies of the active and immutable
        // records. These read generations do not share or release serving charges.
        Ok(Self {
            default: self.default.clone(),
            locks: self.locks.clone(),
            writes: self.writes.clone(),
            default_tombstones: self.default_tombstones.clone(),
            lock_tombstones: self.lock_tombstones.clone(),
            restored_base: self
                .restored_base
                .as_ref()
                .map(ImmutableMemtableGeneration::read_copy),
            active_command_metadata: self.active_command_metadata.clone(),
            pending_command_metadata: None,
            pending_freeze_decision: None,
            command_generation_mode: self.command_generation_mode,
            immutable_memtables: self
                .immutable_memtables
                .iter()
                .map(|generation| Arc::new(generation.read_copy()))
                .collect(),
            handed_off_immutables: BTreeSet::new(),
            immutable_sink: None,
            last_flush_handoff_error: None,
            next_immutable_generation_id: self.next_immutable_generation_id,
            immutable_memtable_bytes: 0,
            immutable_memtable_soft_limit_bytes: 0,
            immutable_memtable_limit_bytes: 0,
            immutable_memtable_soft_count_limit: 0,
            immutable_memtable_count_limit: 0,
            memtable_budget: None,
            memtable_limit_bytes: 0,
            memtable_charge: None,
            files: None,
            files_version: 0,
            tables: self.tables.clone(),
        })
    }

    fn stats(&self) -> MvccStats {
        self.compute_stats()
    }

    fn allocator_high_water_marks(&self) -> (TxnId, Timestamp) {
        self.compute_allocator_high_water_marks()
    }
}

impl MemtableMvccBackend {
    fn compute_stats(&self) -> MvccStats {
        let ImmutableMemtableGeneration {
            default,
            locks,
            writes,
            ..
        } = self.materialize(self.stored_locks());
        let stored = |count: fn(&Table) -> u64| {
            self.tables.iter().map(|table| count(table)).sum::<u64>() as usize
        };
        MvccStats {
            default_keys: default.len(),
            default_versions: default.values().map(BTreeMap::len).sum::<usize>()
                + stored(|table| table.defaults),
            default_version_chains: version_chain_stats(default.values().map(BTreeMap::len)),
            locks: locks.len(),
            write_keys: writes.len(),
            write_records: writes.values().map(BTreeMap::len).sum::<usize>()
                + stored(|table| table.writes),
            write_record_chains: version_chain_stats(writes.values().map(BTreeMap::len)),
        }
    }

    fn stored_locks(&self) -> ImmutableMemtableGeneration {
        let mut stored = ImmutableMemtableGeneration::default();
        for table in &self.tables {
            for key in &table.lock_tombstones {
                stored.locks.remove(key);
            }
            stored.locks.extend(table.locks.clone());
        }
        stored
    }

    fn compute_allocator_high_water_marks(&self) -> (TxnId, Timestamp) {
        let mut max_transaction_id = TxnId(0);
        let mut max_timestamp = self
            .tables
            .iter()
            .map(|table| table.max_timestamp)
            .max()
            .unwrap_or(Timestamp(0));
        let records = self.materialize(self.stored_locks());

        for versions in records.default.values() {
            for start_timestamp in versions.keys() {
                max_timestamp = Timestamp(max_timestamp.0.max(start_timestamp.0));
            }
        }
        for lock in records.locks.values() {
            max_transaction_id = TxnId(max_transaction_id.0.max(lock.txn_id.0));
            max_timestamp = Timestamp(max_timestamp.0.max(lock.start_timestamp.0));
        }
        for versions in records.writes.values() {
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

fn apply_default_generation(
    target: &mut BTreeMap<Vec<u8>, BTreeMap<Timestamp, Vec<u8>>>,
    source: &BTreeMap<Vec<u8>, BTreeMap<Timestamp, Vec<u8>>>,
    tombstones: &BTreeSet<(Vec<u8>, Timestamp)>,
) {
    for (key, timestamp) in tombstones {
        let remove_key = if let Some(versions) = target.get_mut(key) {
            versions.remove(timestamp);
            versions.is_empty()
        } else {
            false
        };
        if remove_key {
            target.remove(key);
        }
    }
    for (key, versions) in source {
        let target_versions = target.entry(key.clone()).or_default();
        for (timestamp, row) in versions {
            target_versions.insert(*timestamp, row.clone());
        }
    }
}

fn merge_write_generation(
    target: &mut BTreeMap<Vec<u8>, BTreeMap<Timestamp, WriteRecord>>,
    source: &BTreeMap<Vec<u8>, BTreeMap<Timestamp, WriteRecord>>,
) {
    for (key, versions) in source {
        let target_versions = target.entry(key.clone()).or_default();
        for (timestamp, write) in versions {
            target_versions.insert(*timestamp, write.clone());
        }
    }
}

fn memtable_lock_payload_size(lock: &LockRecord) -> Result<usize> {
    lock.primary_key
        .len()
        .checked_add(std::mem::size_of::<LockRecord>())
        .ok_or_else(|| Error::TabletUnavailable {
            reason: "active memtable lock charge overflowed".to_string(),
        })
}

fn memtable_write_payload_size(_write: &WriteRecord) -> Result<usize> {
    Ok(std::mem::size_of::<WriteRecord>())
}
