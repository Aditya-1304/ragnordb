use super::*;

/// Reference backend that owns one complete tablet generation: MVCC records,
/// transaction status, retry outcomes/floors, and its processed Raft frontier.
#[derive(Debug)]
pub struct InMemoryTabletStateBackend<S = InMemoryMvcc> {
    pub(super) tablet: Tablet<S>,
    pub(super) storage_identity: TabletStorageIdentity,
    pub(super) recovery_frontier: Option<RecoveryFrontier>,
    // V2 intentionally retains one outcome per client without time-based
    // eviction. Durable GC requires a protocol-level retry horizon and snapshot
    // watermark; deleting entries earlier could permit an old acknowledged
    // request to execute twice after restart.
    pub(super) client_deduplication: BTreeMap<ClientDeduplicationKey, ClientDeduplicationState>,
    pub(super) logical_command_deduplication: BTreeMap<LogicalCommandId, ClientDeduplicationState>,
    /// Durable V2 retry floors keyed by client session. The floor remains
    /// after outcome compaction so an acknowledged request cannot be mistaken
    /// for a new command after a restart or tablet move.
    pub(super) logical_client_retry_horizons: BTreeMap<(u128, u64), u64>,
    /// Authoritative transaction decisions for transactions whose primary key
    /// is owned by this tablet. This state is replicated and snapshotted with
    /// the primary intent transitions.
    pub(super) transaction_statuses: BTreeMap<ragnordb_common::ids::TxnId, TxnStatusRecord>,
}

/// Read contract for one complete tablet generation. All metadata accessors
/// and MVCC reads are served from the same pinned publication.
pub trait TabletReadGeneration: MvccReadGeneration + Send + Sync {
    fn storage_identity(&self) -> TabletStorageIdentity;
    fn transaction_status(&self, txn_id: ragnordb_common::ids::TxnId) -> Option<&TxnStatusRecord>;
    fn logical_outcome(&self, id: &LogicalCommandId) -> Option<&CachedTabletCommandOutcome>;
    fn legacy_outcome(&self, client_id: u128) -> Option<(u64, &CachedTabletCommandOutcome)>;
    fn retry_floor(&self, client_id: u128, session_epoch: u64) -> Option<u64>;
    fn processed_frontier(&self) -> Option<RecoveryFrontier>;
}

/// Complete publication boundary for tablet state. Persistent implementations
/// can replace the reference backend without changing command preparation.
pub(super) trait TabletStateBackend {
    type PinnedGeneration: TabletReadGeneration + Send + Sync + 'static;

    fn publish_command_delta(
        &mut self,
        delta: CommandDelta,
        reservation: Option<MemoryReservation>,
    ) -> Result<(), TabletCommandApplyError>;
    fn pin_generation(&self) -> Result<Self::PinnedGeneration, TabletCommandApplyError>;
    fn recovery_frontier(&self) -> Option<RecoveryFrontier>;
}

/// Immutable complete generation retained by a reader or snapshot operation.
pub struct PinnedTabletStateGeneration {
    pub(super) mvcc: Box<dyn MvccReadGeneration + Send + Sync>,
    pub(super) storage_identity: TabletStorageIdentity,
    pub(super) transaction_statuses: BTreeMap<ragnordb_common::ids::TxnId, TxnStatusRecord>,
    pub(super) client_deduplication: BTreeMap<ClientDeduplicationKey, ClientDeduplicationState>,
    pub(super) logical_command_deduplication: BTreeMap<LogicalCommandId, ClientDeduplicationState>,
    pub(super) logical_client_retry_horizons: BTreeMap<(u128, u64), u64>,
    pub(super) recovery_frontier: Option<RecoveryFrontier>,
}

impl<S: MvccStorage> InMemoryTabletStateBackend<S> {
    fn validate_mvcc_record_links(
        &self,
        delta: &CommandDelta,
    ) -> Result<(), TabletCommandApplyError> {
        use ragnordb_common::codec::WriteKind;
        use ragnordb_storage::mvcc::MvccRecordEdit;

        let writes = delta
            .mvcc
            .edits
            .iter()
            .filter_map(|edit| match edit {
                MvccRecordEdit::PutWrite {
                    key,
                    write_ts,
                    write,
                } => Some((key.as_slice(), *write_ts, write)),
                _ => None,
            })
            .collect::<Vec<_>>();

        let mut touched_lock_keys = BTreeSet::new();
        for edit in &delta.mvcc.edits {
            match edit {
                MvccRecordEdit::PutLock { key, .. } | MvccRecordEdit::DeleteLock { key } => {
                    touched_lock_keys.insert(key.clone());
                }
                MvccRecordEdit::PutWrite { key, .. } => {
                    touched_lock_keys.insert(key.clone());
                }
                _ => {}
            }
        }

        // An existing intent may be removed or replaced only when this same
        // delta publishes a Write for its start timestamp. Checking the
        // resulting lock edit as well prevents a direct backend caller from
        // committing a Write while leaving the old intent visible.
        for key in touched_lock_keys {
            let Some(existing_lock) = self
                .tablet
                .storage
                .get_lock_record(&key)
                .map_err(map_database_error)?
            else {
                continue;
            };
            let has_lock_transition = delta.mvcc.edits.iter().any(|edit| {
                matches!(
                    edit,
                    MvccRecordEdit::PutLock { key: edit_key, .. }
                        | MvccRecordEdit::DeleteLock { key: edit_key }
                        if edit_key == &key
                )
            });
            let resolves_existing_intent = writes.iter().any(|(write_key, _, write)| {
                *write_key == key && write.start_timestamp == existing_lock.start_timestamp
            });
            let only_fences_other_transactions = !has_lock_transition
                && writes
                    .iter()
                    .filter(|(write_key, _, _)| *write_key == key)
                    .all(|(_, _, write)| {
                        write.op == WriteKind::Rollback
                            && write.start_timestamp != existing_lock.start_timestamp
                    });
            if !only_fences_other_transactions
                && (!has_lock_transition || !resolves_existing_intent)
            {
                return Err(TabletCommandApplyError::CorruptState {
                    reason: "existing intent transition lacks its matching Write and lock edit"
                        .into(),
                });
            }
        }

        for edit in &delta.mvcc.edits {
            match edit {
                MvccRecordEdit::DeleteLock { key }
                    if !writes.iter().any(|(write_key, _, _)| *write_key == key) =>
                {
                    return Err(TabletCommandApplyError::CorruptState {
                        reason: "lock deletion has no matching write or rollback witness".into(),
                    });
                }
                MvccRecordEdit::DeleteDefault { key, start_ts }
                    if !writes.iter().any(|(write_key, _, write)| {
                        *write_key == key
                            && write.start_timestamp == *start_ts
                            && write.op == WriteKind::Rollback
                    }) =>
                {
                    return Err(TabletCommandApplyError::CorruptState {
                        reason: "default deletion has no matching rollback witness".into(),
                    });
                }
                MvccRecordEdit::PutWrite {
                    key,
                    write_ts: _,
                    write,
                } => match write.op {
                    WriteKind::Put => {
                        if self
                            .default_after_delta(delta, key, write.start_timestamp)?
                            .is_none()
                        {
                            return Err(TabletCommandApplyError::CorruptState {
                                reason:
                                    "committed Put has no default value in the resulting generation"
                                        .into(),
                            });
                        }
                    }
                    WriteKind::Delete => {
                        if self
                            .default_after_delta(delta, key, write.start_timestamp)?
                            .is_some()
                        {
                            return Err(TabletCommandApplyError::CorruptState {
                                reason: "committed Delete retains a default value".into(),
                            });
                        }
                    }
                    WriteKind::Rollback => {
                        let removes_or_replaces_lock =
                            delta.mvcc.edits.iter().any(|candidate| match candidate {
                                MvccRecordEdit::DeleteLock { key: lock_key } => lock_key == key,
                                MvccRecordEdit::PutLock {
                                    key: lock_key,
                                    lock,
                                } => {
                                    lock_key == key && lock.start_timestamp != write.start_timestamp
                                }
                                _ => false,
                            });
                        if !removes_or_replaces_lock
                            && self
                                .tablet
                                .storage
                                .get_lock_record(key)
                                .map_err(map_database_error)?
                                .is_none_or(|lock| lock.start_timestamp == write.start_timestamp)
                        {
                            return Err(TabletCommandApplyError::CorruptState {
                                reason: "rollback witness is not atomic with intent removal".into(),
                            });
                        }
                    }
                },
                _ => {}
            }
        }
        Ok(())
    }

    fn default_after_delta(
        &self,
        delta: &CommandDelta,
        key: &[u8],
        start_ts: ragnordb_common::ids::Timestamp,
    ) -> Result<Option<Vec<u8>>, TabletCommandApplyError> {
        use ragnordb_storage::mvcc::MvccRecordEdit;
        for edit in delta.mvcc.edits.iter().rev() {
            match edit {
                MvccRecordEdit::PutDefault {
                    key: edit_key,
                    start_ts: edit_ts,
                    row,
                } if edit_key == key && *edit_ts == start_ts => return Ok(Some(row.clone())),
                MvccRecordEdit::DeleteDefault {
                    key: edit_key,
                    start_ts: edit_ts,
                } if edit_key == key && *edit_ts == start_ts => return Ok(None),
                _ => {}
            }
        }
        self.tablet
            .storage
            .get_default_record(key, start_ts)
            .map_err(map_database_error)
    }

    fn publish_generation(
        &mut self,
        delta: CommandDelta,
        reservation: Option<MemoryReservation>,
    ) -> Result<(), TabletCommandApplyError> {
        delta
            .validate(
                self.storage_identity,
                self.recovery_frontier,
                &self.logical_client_retry_horizons,
            )
            .map_err(|error| TabletCommandApplyError::CorruptState {
                reason: format!("prepared command delta failed validation: {error}"),
            })?;
        self.validate_mvcc_record_links(&delta)?;

        let CommandDelta {
            mvcc,
            transaction_status_edits,
            logical_outcome_edits,
            legacy_outcome_edits,
            retry_floor_edits,
            frontier,
        } = delta;
        let frontier = frontier.expect("validated command delta has a frontier");
        let metadata = CommandGenerationMetadata {
            storage_identity: self.storage_identity,
            transaction_status_edits: transaction_status_edits.clone(),
            logical_outcome_edits: logical_outcome_edits.clone(),
            legacy_outcome_edits: legacy_outcome_edits.clone(),
            retry_floor_edits: retry_floor_edits.clone(),
            frontier,
        };
        // One complete command publication owns both rollover planning and
        // publication, so MVCC records cannot freeze apart from metadata/frontier.
        self.tablet
            .storage
            .publish_command_generation_with_reservation(mvcc, metadata, reservation)
            .map_err(map_publication_error)?;

        self.absorb_metadata(CommandGenerationMetadata {
            storage_identity: self.storage_identity,
            transaction_status_edits,
            logical_outcome_edits,
            legacy_outcome_edits,
            retry_floor_edits,
            frontier,
        });
        Ok(())
    }

    pub(super) fn absorb_metadata(&mut self, metadata: CommandGenerationMetadata) {
        for edit in metadata.transaction_status_edits {
            match edit {
                TxnStatusEdit::Put { txn_id, status } => {
                    self.transaction_statuses.insert(txn_id, status);
                }
                TxnStatusEdit::Delete { txn_id } => {
                    self.transaction_statuses.remove(&txn_id);
                }
            }
        }
        for edit in metadata.logical_outcome_edits {
            match edit {
                LogicalOutcomeEdit::Put { id, outcome } => {
                    self.logical_command_deduplication.insert(
                        id,
                        ClientDeduplicationState {
                            last_sequence_applied: 1,
                            cached_outcome: outcome,
                        },
                    );
                }
                LogicalOutcomeEdit::Delete { id } => {
                    self.logical_command_deduplication.remove(&id);
                }
            }
        }
        for edit in metadata.legacy_outcome_edits {
            match edit {
                LegacyOutcomeEdit::Put {
                    client_id,
                    last_sequence_applied,
                    outcome,
                } => {
                    self.client_deduplication.insert(
                        ClientDeduplicationKey {
                            client_id,
                            raft_group_id: self.storage_identity.raft_group_id,
                        },
                        ClientDeduplicationState {
                            last_sequence_applied,
                            cached_outcome: outcome,
                        },
                    );
                }
            }
        }
        for edit in metadata.retry_floor_edits {
            match edit {
                RetryFloorEdit::Advance {
                    client_id,
                    session_epoch,
                    acknowledged_through,
                } => {
                    self.logical_client_retry_horizons
                        .insert((client_id, session_epoch), acknowledged_through);
                }
            }
        }
        self.recovery_frontier = Some(metadata.frontier);
    }

    fn pin_complete_generation(
        &self,
    ) -> Result<PinnedTabletStateGeneration, TabletCommandApplyError> {
        let mvcc = self
            .tablet
            .storage
            .pin_read_generation()
            .map_err(map_database_error)?;
        Ok(PinnedTabletStateGeneration {
            mvcc,
            storage_identity: self.storage_identity,
            transaction_statuses: self.transaction_statuses.clone(),
            client_deduplication: self.client_deduplication.clone(),
            logical_command_deduplication: self.logical_command_deduplication.clone(),
            logical_client_retry_horizons: self.logical_client_retry_horizons.clone(),
            recovery_frontier: self.recovery_frontier,
        })
    }
}

impl<S: MvccStorage> TabletStateBackend for InMemoryTabletStateBackend<S> {
    type PinnedGeneration = PinnedTabletStateGeneration;

    fn publish_command_delta(
        &mut self,
        delta: CommandDelta,
        reservation: Option<MemoryReservation>,
    ) -> Result<(), TabletCommandApplyError> {
        self.publish_generation(delta, reservation)
    }

    fn pin_generation(&self) -> Result<Self::PinnedGeneration, TabletCommandApplyError> {
        self.pin_complete_generation()
    }

    fn recovery_frontier(&self) -> Option<RecoveryFrontier> {
        self.recovery_frontier
    }
}

impl MvccReadGeneration for PinnedTabletStateGeneration {
    fn get_default(
        &self,
        key: &[u8],
        start_ts: ragnordb_common::ids::Timestamp,
    ) -> ragnordb_common::Result<Option<Vec<u8>>> {
        self.mvcc.get_default(key, start_ts)
    }

    fn get_lock(
        &self,
        key: &[u8],
    ) -> ragnordb_common::Result<Option<ragnordb_common::codec::LockRecord>> {
        self.mvcc.get_lock(key)
    }

    fn get_write(
        &self,
        key: &[u8],
        write_ts: ragnordb_common::ids::Timestamp,
    ) -> ragnordb_common::Result<Option<ragnordb_common::codec::WriteRecord>> {
        self.mvcc.get_write(key, write_ts)
    }

    fn write_page(
        &self,
        key: &[u8],
        lower: std::ops::Bound<ragnordb_common::ids::Timestamp>,
        upper: std::ops::Bound<ragnordb_common::ids::Timestamp>,
        resume_after: Option<ragnordb_common::ids::Timestamp>,
        direction: ragnordb_storage::mvcc::MvccCursorDirection,
        max_records: usize,
    ) -> ragnordb_common::Result<ragnordb_storage::mvcc::MvccWritePage> {
        self.mvcc
            .write_page(key, lower, upper, resume_after, direction, max_records)
    }

    fn key_page(
        &self,
        family: ragnordb_storage::mvcc::MvccKeyFamily,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        resume_after: Option<&[u8]>,
        max_keys: usize,
        reverse: bool,
    ) -> ragnordb_common::Result<ragnordb_storage::mvcc::MvccKeyPage> {
        self.mvcc
            .key_page(family, start, end, resume_after, max_keys, reverse)
    }

    fn lock_page(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        resume_after: Option<&[u8]>,
        max_locks: usize,
        max_bytes: usize,
    ) -> ragnordb_common::Result<ragnordb_storage::mvcc::IntentScanPage> {
        self.mvcc
            .lock_page(start, end, resume_after, max_locks, max_bytes)
    }

    fn recovery_frontier(&self) -> ragnordb_common::Result<Option<RecoveryFrontier>> {
        Ok(self.recovery_frontier)
    }

    fn export_snapshot(
        &self,
    ) -> ragnordb_common::Result<ragnordb_storage::checkpoint::CapturedMvccState> {
        self.mvcc.export_snapshot()
    }
}

impl TabletReadGeneration for PinnedTabletStateGeneration {
    fn storage_identity(&self) -> TabletStorageIdentity {
        self.storage_identity
    }

    fn transaction_status(&self, txn_id: ragnordb_common::ids::TxnId) -> Option<&TxnStatusRecord> {
        self.transaction_statuses.get(&txn_id)
    }

    fn logical_outcome(&self, id: &LogicalCommandId) -> Option<&CachedTabletCommandOutcome> {
        self.logical_command_deduplication
            .get(id)
            .map(|state| &state.cached_outcome)
    }

    fn legacy_outcome(&self, client_id: u128) -> Option<(u64, &CachedTabletCommandOutcome)> {
        self.client_deduplication
            .get(&ClientDeduplicationKey {
                client_id,
                raft_group_id: self.storage_identity.raft_group_id,
            })
            .map(|state| (state.last_sequence_applied, &state.cached_outcome))
    }

    fn retry_floor(&self, client_id: u128, session_epoch: u64) -> Option<u64> {
        self.logical_client_retry_horizons
            .get(&(client_id, session_epoch))
            .copied()
    }

    fn processed_frontier(&self) -> Option<RecoveryFrontier> {
        self.recovery_frontier
    }
}

impl PinnedTabletStateGeneration {
    /// Encode command metadata from this exact pinned generation for inclusion
    /// beside its exported MVCC records in a tablet snapshot.
    pub fn encode_snapshot_state(
        &self,
        tablet_id: TabletId,
        tablet_epoch: u64,
        raft_group_id: RaftGroupId,
    ) -> Result<Vec<u8>, TabletStateMachineSnapshotError> {
        let clients = self
            .client_deduplication
            .iter()
            .map(|(key, state)| {
                debug_assert_eq!(key.raft_group_id, raft_group_id);
                (
                    key.client_id,
                    ClientDeduplicationSnapshot {
                        last_sequence_applied: state.last_sequence_applied,
                        cached_outcome: state.cached_outcome.clone(),
                    },
                )
            })
            .collect();
        let logical_commands = self
            .logical_command_deduplication
            .iter()
            .map(|(id, state)| {
                (
                    *id,
                    ragnordb_common::command_codec::ClientDeduplicationSnapshot {
                        last_sequence_applied: state.last_sequence_applied,
                        cached_outcome: state.cached_outcome.clone(),
                    },
                )
            })
            .collect();

        TabletStateMachineSnapshot::new_with_logical_commands_and_horizons_and_transaction_statuses(
            tablet_id,
            tablet_epoch,
            raft_group_id,
            clients,
            logical_commands,
            self.logical_client_retry_horizons.clone(),
            self.transaction_statuses.clone(),
        )?
        .encode()
    }
}
