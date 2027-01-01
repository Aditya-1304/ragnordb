use super::*;

impl<S: MvccStorage> TabletStateMachine<S> {
    /// Create a local reference tablet bound to the reserved replica-1 identity.
    /// Replicated production replicas must use `new_with_replica` with their
    /// authoritative replica descriptor.
    pub fn new_local_reference(
        tablet: Tablet<S>,
        epoch: u64,
        raft_group_id: RaftGroupId,
    ) -> Result<Self, TabletCommandApplyError> {
        Self::new_with_replica(tablet, epoch, raft_group_id, ReplicaId(1))
    }

    /// Bind the state machine to the exact tablet replica lifetime whose Raft
    /// applied frontier will be published with each command delta.
    pub fn new_with_replica(
        tablet: Tablet<S>,
        epoch: u64,
        raft_group_id: RaftGroupId,
        replica_id: ReplicaId,
    ) -> Result<Self, TabletCommandApplyError> {
        if epoch == 0 {
            return Err(TabletCommandApplyError::ZeroTabletEpoch);
        }
        if raft_group_id.0 == 0 {
            return Err(TabletCommandApplyError::ZeroRaftGroupId);
        }
        if replica_id.0 == 0 {
            return Err(TabletCommandApplyError::ZeroReplicaId);
        }

        let storage_identity = TabletStorageIdentity {
            tablet_id: tablet.id(),
            table_id: tablet.table_id(),
            raft_group_id,
            replica_id,
        };

        Ok(Self {
            backend: InMemoryTabletStateBackend {
                tablet,
                storage_identity,
                recovery_frontier: None,
                client_deduplication: BTreeMap::new(),
                logical_command_deduplication: BTreeMap::new(),
                logical_client_retry_horizons: BTreeMap::new(),
                transaction_statuses: BTreeMap::new(),
            },
            epoch,
            raft_group_id,
            staged_command_delta: None,
            pending_memtable_reservation: None,
        })
    }

    pub fn recover(
        tablet: Tablet<S>,
        epoch: u64,
        metadata: CommandGenerationMetadata,
    ) -> Result<Self, TabletCommandApplyError> {
        let identity = metadata.storage_identity;
        let mut recovered =
            Self::new_with_replica(tablet, epoch, identity.raft_group_id, identity.replica_id)?;
        if recovered.storage_identity != identity {
            return Err(TabletCommandApplyError::CorruptState {
                reason: format!("stored tables belong to {identity:?}"),
            });
        }
        recovered.backend.absorb_metadata(metadata);
        Ok(recovered)
    }

    pub fn checkpoint_tables(
        &mut self,
        target: &std::path::Path,
        minimum_index: u64,
    ) -> ragnordb_common::Result<Option<ragnordb_storage::lsm::TableCheckpoint>> {
        self.backend
            .tablet
            .storage
            .checkpoint_tables(target, minimum_index)
    }

    pub fn absorb_tables(
        &mut self,
        source: &std::path::Path,
        checkpoint: &ragnordb_storage::lsm::TableCheckpoint,
        bounds: [&Vec<u8>; 3],
    ) -> ragnordb_common::Result<()> {
        let backend = &mut self.backend;
        let (statuses, outcomes, floors, clients) = (
            &backend.transaction_statuses,
            &backend.logical_command_deduplication,
            &backend.logical_client_retry_horizons,
            &backend.client_deduplication,
        );
        let combined = backend.tablet.storage.absorb_tables(
            source,
            checkpoint,
            bounds,
            &mut |mut metadata| {
                metadata
                    .transaction_status_edits
                    .retain(|edit| !statuses.contains_key(&status_edit_txn_id(edit)));
                metadata
                    .transaction_status_edits
                    .extend(statuses.iter().map(|(txn_id, status)| TxnStatusEdit::Put {
                        txn_id: *txn_id,
                        status: status.clone(),
                    }));
                metadata.logical_outcome_edits.retain(|edit| {
                    let (LogicalOutcomeEdit::Put { id, .. } | LogicalOutcomeEdit::Delete { id }) =
                        edit;
                    !outcomes.contains_key(id)
                });
                metadata
                    .logical_outcome_edits
                    .extend(outcomes.iter().map(|(id, state)| LogicalOutcomeEdit::Put {
                        id: *id,
                        outcome: state.cached_outcome.clone(),
                    }));
                let known = clients
                    .keys()
                    .map(|key| key.client_id)
                    .collect::<BTreeSet<_>>();
                metadata.legacy_outcome_edits.retain(|edit| {
                    let LegacyOutcomeEdit::Put { client_id, .. } = edit;
                    !known.contains(client_id)
                });
                metadata
                    .legacy_outcome_edits
                    .extend(clients.iter().map(|(key, state)| LegacyOutcomeEdit::Put {
                        client_id: key.client_id,
                        last_sequence_applied: state.last_sequence_applied,
                        outcome: state.cached_outcome.clone(),
                    }));
                let mut merged = floors.clone();
                for RetryFloorEdit::Advance {
                    client_id,
                    session_epoch,
                    acknowledged_through,
                } in std::mem::take(&mut metadata.retry_floor_edits)
                {
                    let session = (client_id, session_epoch);
                    if session != TABLET_EPOCH_SESSION && session != ABSORBED_INDEX_SESSION {
                        let floor = merged.entry(session).or_default();
                        *floor = (*floor).max(acknowledged_through);
                    }
                }
                merged.entry(TABLET_EPOCH_SESSION).or_insert(self.epoch);
                metadata.retry_floor_edits = merged
                    .into_iter()
                    .map(|((client_id, session_epoch), acknowledged_through)| {
                        RetryFloorEdit::Advance {
                            client_id,
                            session_epoch,
                            acknowledged_through,
                        }
                    })
                    .collect();
                metadata
            },
        )?;
        backend.absorb_metadata(combined);
        Ok(())
    }

    pub fn flush_tables(&mut self) -> ragnordb_common::Result<()> {
        self.backend.tablet.storage.flush_tables()
    }

    pub fn poll_flushed(&mut self) -> ragnordb_common::Result<()> {
        self.backend.tablet.storage.poll_flushed()
    }

    /// Encode replicated command metadata that must accompany a tablet snapshot.
    ///
    /// MVCC data is intentionally owned by the surrounding tablet snapshot. This
    /// image contains the tablet generation, retry-deduplication state, and
    /// primary transaction decisions needed to interpret restored intents.
    pub fn encode_snapshot_state(&self) -> Result<Vec<u8>, TabletStateMachineSnapshotError> {
        let clients = self
            .client_deduplication
            .iter()
            .map(|(key, state)| {
                debug_assert_eq!(key.raft_group_id, self.raft_group_id);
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
            .clone()
            .into_iter()
            .map(|(logical_command_id, state)| {
                (
                    logical_command_id,
                    ragnordb_common::command_codec::ClientDeduplicationSnapshot {
                        last_sequence_applied: state.last_sequence_applied,
                        cached_outcome: state.cached_outcome,
                    },
                )
            })
            .collect();

        TabletStateMachineSnapshot::new_with_logical_commands_and_horizons_and_transaction_statuses(
            self.tablet.id(),
            self.epoch,
            self.raft_group_id,
            clients,
            logical_commands,
            self.logical_client_retry_horizons.clone(),
            self.transaction_statuses.clone(),
        )?
        .encode()
    }

    /// Restore command metadata for the explicitly local replica-1 reference.
    /// Production recovery must supply the authoritative identity through
    /// `restore_from_snapshot_with_replica`.
    pub fn restore_from_snapshot_for_local_reference(
        tablet: Tablet<S>,
        bytes: &[u8],
    ) -> Result<Self, TabletStateMachineRestoreError> {
        Self::restore_from_snapshot_with_replica(tablet, bytes, ReplicaId(1))
    }

    /// Restore command metadata under the receiving replica's local storage
    /// lifetime. Snapshot source replica identity is not reused when a tablet
    /// is installed as a replacement replica.
    pub fn restore_from_snapshot_with_replica(
        tablet: Tablet<S>,
        bytes: &[u8],
        replica_id: ReplicaId,
    ) -> Result<Self, TabletStateMachineRestoreError> {
        if replica_id.0 == 0 {
            return Err(TabletStateMachineRestoreError::InvalidSnapshot(
                TabletStateMachineSnapshotError::InvalidTxnStatus(
                    "restored tablet replica ID must be non-zero",
                ),
            ));
        }
        let snapshot = TabletStateMachineSnapshot::decode(bytes)?;
        let local_tablet_id = tablet.id();

        if snapshot.tablet_id != local_tablet_id {
            return Err(TabletStateMachineRestoreError::TabletIdMismatch {
                local_tablet_id,
                snapshot_tablet_id: snapshot.tablet_id,
            });
        }

        for status in snapshot.transaction_statuses.values() {
            let primary_row_key = decode_row_key(&status.primary_key).map_err(|_| {
                TabletStateMachineRestoreError::InvalidSnapshot(
                    TabletStateMachineSnapshotError::InvalidTxnStatus(
                        "transaction primary key is not a valid encoded row key",
                    ),
                )
            })?;
            if primary_row_key.table_id != tablet.table_id() {
                return Err(TabletStateMachineRestoreError::InvalidSnapshot(
                    TabletStateMachineSnapshotError::InvalidTxnStatus(
                        "transaction primary key belongs to a different table",
                    ),
                ));
            }
        }

        let client_deduplication = snapshot
            .clients
            .into_iter()
            .map(|(client_id, state)| {
                (
                    ClientDeduplicationKey {
                        client_id,
                        raft_group_id: snapshot.raft_group_id,
                    },
                    ClientDeduplicationState {
                        last_sequence_applied: state.last_sequence_applied,
                        cached_outcome: state.cached_outcome,
                    },
                )
            })
            .collect();

        let logical_command_deduplication = snapshot
            .logical_commands
            .into_iter()
            .map(|(logical_command_id, state)| {
                (
                    logical_command_id,
                    ClientDeduplicationState {
                        last_sequence_applied: state.last_sequence_applied,
                        cached_outcome: state.cached_outcome,
                    },
                )
            })
            .collect();

        let storage_identity = TabletStorageIdentity {
            tablet_id: tablet.id(),
            table_id: tablet.table_id(),
            raft_group_id: snapshot.raft_group_id,
            replica_id,
        };

        Ok(Self {
            backend: InMemoryTabletStateBackend {
                tablet,
                storage_identity,
                recovery_frontier: None,
                client_deduplication,
                logical_command_deduplication,
                logical_client_retry_horizons: snapshot.logical_client_retry_horizons,
                transaction_statuses: snapshot.transaction_statuses,
            },
            epoch: snapshot.tablet_epoch,
            raft_group_id: snapshot.raft_group_id,
            staged_command_delta: None,
            pending_memtable_reservation: None,
        })
    }

    /// Attach the verified snapshot's exact applied position before any suffix
    /// replay. The outer snapshot envelope owns the Raft position; this setter
    /// binds it to the restored tablet generation and local replica lifetime.
    pub fn restore_recovery_frontier(
        &mut self,
        applied_index: u64,
        applied_term: u64,
    ) -> Result<(), TabletCommandApplyError> {
        let frontier = RecoveryFrontier::ReplicatedTablet {
            raft_group_id: self.storage_identity.raft_group_id,
            replica_id: self.storage_identity.replica_id,
            applied_index,
            applied_term,
        };
        frontier
            .validate()
            .map_err(|error| TabletCommandApplyError::CorruptState {
                reason: format!("restored Raft frontier is invalid: {error}"),
            })?;
        if applied_index == 0 || applied_term == 0 {
            return Err(TabletCommandApplyError::CorruptState {
                reason: "restored tablet snapshot must have a non-zero applied frontier"
                    .to_string(),
            });
        }
        let metadata = CommandGenerationMetadata {
            storage_identity: self.storage_identity,
            transaction_status_edits: self
                .transaction_statuses
                .iter()
                .map(|(txn_id, status)| TxnStatusEdit::Put {
                    txn_id: *txn_id,
                    status: status.clone(),
                })
                .collect(),
            logical_outcome_edits: self
                .logical_command_deduplication
                .iter()
                .map(|(id, state)| LogicalOutcomeEdit::Put {
                    id: *id,
                    outcome: state.cached_outcome.clone(),
                })
                .collect(),
            legacy_outcome_edits: self
                .client_deduplication
                .iter()
                .filter(|(key, _)| key.raft_group_id == self.storage_identity.raft_group_id)
                .map(|(key, state)| LegacyOutcomeEdit::Put {
                    client_id: key.client_id,
                    last_sequence_applied: state.last_sequence_applied,
                    outcome: state.cached_outcome.clone(),
                })
                .collect(),
            retry_floor_edits: self
                .logical_client_retry_horizons
                .iter()
                .map(
                    |((client_id, session_epoch), acknowledged_through)| RetryFloorEdit::Advance {
                        client_id: *client_id,
                        session_epoch: *session_epoch,
                        acknowledged_through: *acknowledged_through,
                    },
                )
                .collect(),
            frontier,
        };
        self.tablet
            .storage
            .install_restored_command_metadata(metadata)
            .map_err(map_publication_error)?;
        self.recovery_frontier = Some(frontier);
        Ok(())
    }
}
