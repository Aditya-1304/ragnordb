use super::*;

impl<S: MvccStorage> TabletStateMachine<S> {
    /// Publish progress for an applied Raft entry that carries no tablet
    /// command, such as a configuration change. Raft remains the owner of the
    /// configuration itself; the tablet generation records only that its
    /// state-machine prefix is complete through this exact entry.
    pub fn apply_frontier_only_at(
        &mut self,
        applied_index: u64,
        applied_term: u64,
    ) -> Result<(), TabletCommandApplyError> {
        if applied_index == 0 || applied_term == 0 {
            return Err(TabletCommandApplyError::InvalidRaftPosition {
                index: applied_index,
                term: applied_term,
            });
        }
        if self.staged_command_delta.is_some() {
            return Err(TabletCommandApplyError::CorruptState {
                reason: "frontier-only entry cannot publish during a staged command batch"
                    .to_string(),
            });
        }

        let frontier = RecoveryFrontier::ReplicatedTablet {
            raft_group_id: self.storage_identity.raft_group_id,
            replica_id: self.storage_identity.replica_id,
            applied_index,
            applied_term,
        };
        self.publish_command_delta(CommandDelta::frontier_only(frontier))
    }

    /// Test-only adapter for exercising committed apply without a Raft harness.
    ///
    /// It assigns the next contiguous position from the current frontier and
    /// delegates all state mutation to `apply_committed_at`; production builds
    /// expose no position-free tablet command mutation API.
    #[cfg(test)]
    pub(super) fn apply(
        &mut self,
        envelope: TabletCommandEnvelope,
    ) -> Result<TabletCommandApplyOutcome, TabletCommandApplyError> {
        let (index, term) = match self.recovery_frontier() {
            Some(RecoveryFrontier::ReplicatedTablet {
                applied_index,
                applied_term,
                ..
            }) => (applied_index.saturating_add(1), applied_term),
            _ => (1, 1),
        };
        self.apply_committed_at(envelope, index, term)
    }

    /// Apply one committed Raft command as a complete tablet storage delta.
    ///
    /// The caller passes the exact applied `(index, term)` captured from the
    /// committed proposal position. Command validation and MVCC preparation
    /// remain read-only; row edits, status, retry metadata, cached outcome, and
    /// the recovery frontier cross one owner-local publication boundary.
    ///
    /// This compile-fail example guards the API boundary: production callers
    /// cannot invoke replicated apply without supplying a committed position.
    ///
    /// ```compile_fail
    /// use ragnordb_common::{
    ///     command_codec::{NoopCommand, TabletCommand, TabletCommandEnvelope},
    ///     ids::{RaftGroupId, ReplicaId, RequestId, TableId, TabletId},
    /// };
    /// use ragnordb_tablet::{Tablet, command::TabletStateMachine};
    ///
    /// let tablet_id = TabletId(1);
    /// let group_id = RaftGroupId(1);
    /// let mut state_machine = TabletStateMachine::new_with_replica(
    ///     Tablet::new(tablet_id, TableId(1)).unwrap(),
    ///     1,
    ///     group_id,
    ///     ReplicaId(1),
    /// )
    /// .unwrap();
    /// let envelope = TabletCommandEnvelope::new(
    ///     RequestId { client_id: 1, sequence: 1, raft_group_id: group_id },
    ///     tablet_id,
    ///     1,
    ///     TabletCommand::Noop(NoopCommand),
    /// )
    /// .unwrap();
    /// let _ = state_machine.apply(envelope);
    /// ```
    pub fn apply_committed_at(
        &mut self,
        envelope: TabletCommandEnvelope,
        applied_index: u64,
        applied_term: u64,
    ) -> Result<TabletCommandApplyOutcome, TabletCommandApplyError> {
        if applied_index == 0 || applied_term == 0 {
            return Err(TabletCommandApplyError::InvalidRaftPosition {
                index: applied_index,
                term: applied_term,
            });
        }

        let frontier = RecoveryFrontier::ReplicatedTablet {
            raft_group_id: self.storage_identity.raft_group_id,
            replica_id: self.storage_identity.replica_id,
            applied_index,
            applied_term,
        };
        let mut delta = CommandDelta::frontier_only(frontier);

        if let Err(error) = self.validate_proposal(&envelope) {
            self.publish_command_delta(delta)?;
            return Err(error);
        }

        let logical_command_id = envelope.logical_command_id;
        if let Some(id) = logical_command_id {
            if let Err(error) =
                self.prepare_retry_horizon_edits(&mut delta, id, envelope.acknowledged_through)
            {
                self.publish_command_delta(delta)?;
                return Err(error);
            }
            let session = (
                id.client_request_id.client_id,
                id.client_request_id.session_epoch,
            );
            let floor = envelope
                .acknowledged_through
                .or_else(|| self.retry_floor(session));
            if let Some(acknowledged_through) = floor
                && id.client_request_id.request_sequence <= acknowledged_through
            {
                let error = TabletCommandApplyError::RequestIdExpired {
                    client_id: session.0,
                    session_epoch: session.1,
                    sequence: id.client_request_id.request_sequence,
                    acknowledged_through,
                };
                self.publish_command_delta(delta)?;
                return Err(error);
            }

            if let Some(outcome) = self.logical_outcome(&id) {
                self.publish_command_delta(delta)?;
                return outcome_result(outcome);
            }
            if let Some(error) = self.transaction_retry_expired(&id, &envelope.command) {
                self.publish_command_delta(delta)?;
                return Err(error);
            }
        } else {
            let key = ClientDeduplicationKey {
                client_id: envelope.request_id.client_id,
                raft_group_id: envelope.request_id.raft_group_id,
            };
            let sequence = envelope.request_id.sequence;
            if let Some(state) = self.legacy_outcome(key.client_id) {
                if sequence == state.last_sequence_applied {
                    let outcome = state.cached_outcome.clone();
                    self.publish_command_delta(delta)?;
                    return outcome_result(outcome);
                }
                if sequence < state.last_sequence_applied {
                    let error = TabletCommandApplyError::StaleRequestSequence {
                        last_sequence_applied: state.last_sequence_applied,
                        received_sequence: sequence,
                    };
                    self.publish_command_delta(delta)?;
                    return Err(error);
                }
                let expected = state.last_sequence_applied.checked_add(1).ok_or(
                    TabletCommandApplyError::RequestSequenceExhausted {
                        client_id: envelope.request_id.client_id,
                    },
                );
                let expected = match expected {
                    Ok(expected) => expected,
                    Err(error) => {
                        self.publish_command_delta(delta)?;
                        return Err(error);
                    }
                };
                if sequence != expected {
                    let error = TabletCommandApplyError::RequestSequenceGap {
                        last_sequence_applied: state.last_sequence_applied,
                        expected_sequence: expected,
                        received_sequence: sequence,
                    };
                    self.publish_command_delta(delta)?;
                    return Err(error);
                }
            } else if sequence != 1 {
                let error = TabletCommandApplyError::RequestSequenceGap {
                    last_sequence_applied: 0,
                    expected_sequence: 1,
                    received_sequence: sequence,
                };
                self.publish_command_delta(delta)?;
                return Err(error);
            }
        }

        let prepared = match self.prepare_command(envelope.command, applied_index) {
            Ok(prepared) => prepared,
            Err(error) => {
                if let Some(rejection) = cached_rejection_from_error(&error) {
                    let outcome = CachedTabletCommandOutcome::Rejected(rejection);
                    if let Some(id) = logical_command_id {
                        delta
                            .logical_outcome_edits
                            .push(LogicalOutcomeEdit::Put { id, outcome });
                    } else {
                        delta.legacy_outcome_edits.push(LegacyOutcomeEdit::Put {
                            client_id: envelope.request_id.client_id,
                            last_sequence_applied: envelope.request_id.sequence,
                            outcome,
                        });
                    }
                    self.publish_command_delta(delta)?;
                } else {
                    // Corruption and storage failures do not advance the
                    // durable frontier: the same committed command must be
                    // retried after the underlying fault is repaired.
                    return Err(error);
                }
                return Err(error);
            }
        };

        delta.mvcc = prepared.mvcc;
        delta
            .transaction_status_edits
            .extend(prepared.transaction_status_edits);
        delta.retry_floor_edits.extend(prepared.retry_floor_edits);
        delta
            .logical_outcome_edits
            .extend(prepared.logical_outcome_edits);
        let result = prepared.result;
        let outcome = CachedTabletCommandOutcome::Applied(result.into());
        if let Some(id) = logical_command_id {
            delta
                .logical_outcome_edits
                .push(LogicalOutcomeEdit::Put { id, outcome });
        } else {
            delta.legacy_outcome_edits.push(LegacyOutcomeEdit::Put {
                client_id: envelope.request_id.client_id,
                last_sequence_applied: envelope.request_id.sequence,
                outcome,
            });
        }

        self.publish_command_delta(delta)?;
        Ok(TabletCommandApplyOutcome::applied(result))
    }

    /// Apply one committed command using capacity retained before local
    /// proposal. Followers and recovery use `apply_committed_at` instead.
    pub fn apply_committed_at_with_reservation(
        &mut self,
        envelope: TabletCommandEnvelope,
        applied_index: u64,
        applied_term: u64,
        reservation: Option<MemoryReservation>,
    ) -> Result<TabletCommandApplyOutcome, TabletCommandApplyError> {
        if self.pending_memtable_reservation.is_some() {
            return Err(TabletCommandApplyError::CorruptState {
                reason: "a memtable reservation is already attached to tablet apply".to_string(),
            });
        }
        self.pending_memtable_reservation = reservation;
        let result = self.apply_committed_at(envelope, applied_index, applied_term);
        self.pending_memtable_reservation.take();
        result
    }

    /// Prepare all subcommands against one private sparse overlay and publish
    /// the entry's complete state once at its shared Raft position.
    pub fn apply_committed_batch_at(
        &mut self,
        envelopes: Vec<TabletCommandEnvelope>,
        applied_index: u64,
        applied_term: u64,
    ) -> Result<
        Vec<Result<TabletCommandApplyOutcome, TabletCommandApplyError>>,
        TabletCommandApplyError,
    > {
        if applied_index == 0 || applied_term == 0 {
            return Err(TabletCommandApplyError::InvalidRaftPosition {
                index: applied_index,
                term: applied_term,
            });
        }
        if self.staged_command_delta.is_some() {
            return Err(TabletCommandApplyError::CorruptState {
                reason: "nested tablet command batch publication is not supported".to_string(),
            });
        }

        let frontier = RecoveryFrontier::ReplicatedTablet {
            raft_group_id: self.storage_identity.raft_group_id,
            replica_id: self.storage_identity.replica_id,
            applied_index,
            applied_term,
        };
        self.staged_command_delta = Some(CommandDelta::frontier_only(frontier));

        let mut outcomes = Vec::with_capacity(envelopes.len());
        for envelope in envelopes {
            match self.apply_committed_at(envelope, applied_index, applied_term) {
                Ok(outcome) => outcomes.push(Ok(outcome)),
                Err(error) if is_deterministic_apply_rejection(&error) => {
                    outcomes.push(Err(error));
                }
                Err(error) => {
                    self.staged_command_delta = None;
                    return Err(error);
                }
            }
        }

        let delta = self
            .staged_command_delta
            .take()
            .expect("batch staging remains installed until publication");
        self.publish_command_delta(delta)?;
        Ok(outcomes)
    }

    /// Apply one committed batch using the leader's retained reservation for
    /// its shared Raft entry.
    pub fn apply_committed_batch_at_with_reservation(
        &mut self,
        envelopes: Vec<TabletCommandEnvelope>,
        applied_index: u64,
        applied_term: u64,
        reservation: Option<MemoryReservation>,
    ) -> Result<
        Vec<Result<TabletCommandApplyOutcome, TabletCommandApplyError>>,
        TabletCommandApplyError,
    > {
        if self.pending_memtable_reservation.is_some() {
            return Err(TabletCommandApplyError::CorruptState {
                reason: "a memtable reservation is already attached to tablet apply".to_string(),
            });
        }
        self.pending_memtable_reservation = reservation;
        let result = self.apply_committed_batch_at(envelopes, applied_index, applied_term);
        self.pending_memtable_reservation.take();
        result
    }

    pub(super) fn publish_command_delta(
        &mut self,
        delta: CommandDelta,
    ) -> Result<(), TabletCommandApplyError> {
        if let Some(staged) = &mut self.staged_command_delta {
            merge_command_delta(staged, delta)?;
            return Ok(());
        }
        self.backend
            .publish_command_delta(delta, self.pending_memtable_reservation.take())
    }
}
