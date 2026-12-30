use super::*;

/// Error reported by an individual hosted group.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum HostedGroupError {
    #[error("the shared Raft WAL requires recovery")]
    RecoveryRequired,

    /// The group crossed a correctness boundary and must not execute again
    /// until process restart/recovery.
    #[error("hosted Raft group failed: {0}")]
    Group(String),

    /// The operation was valid to attempt but could not complete now. The
    /// group remains healthy and may retry its pending Ready lifecycle later.
    #[error("hosted Raft group operation is retryable: {0}")]
    Retryable(String),

    /// The operation was rejected without damaging the group's runtime state,
    /// such as proposing to a follower.
    #[error("hosted Raft group rejected the operation: {0}")]
    Rejected(String),
}

/// Concrete adapter that drives the existing Ready runtime and its application
/// dependencies as one host-managed group.
pub struct ReadyLoopHostedGroup<W, LS, SS, SM, SF>
where
    W: RaftWal,
    LS: LogStore<Vec<u8>>,
    SS: StableStore,
    SM: RaftReadyStateMachine,
    SF: RaftSnapshotStore,
{
    ready_loop: RaftReadyLoop<W, LS, SS>,
    state_machine: SM,
    snapshot_store: SF,
    /// Read states already completed by a direct compatibility operation.
    /// Those operations predate [`HostedGroupTurn`] and cannot return read
    /// states themselves, so retain them until the bounded host turn can
    /// publish the group-tagged completion without dropping it.
    deferred_read_states: Vec<ReadState>,
    courier: Option<Box<dyn SnapshotCourier>>,
}

const COMPACTION_INTERVAL_ENTRIES: u64 = 8192;

/// Remove compatibility-path ReadStates which no longer belong to the exact
/// local leader term. Direct host operations can finish a Ready generation
/// before a later bounded host turn publishes the state; a leadership change
/// in that gap must therefore invalidate the adapter-owned queue as well as
/// the Raft core's pending ReadIndex state.
pub(super) fn retain_current_leader_read_states(
    states: &mut Vec<ReadState>,
    local_id: raft::types::NodeId,
    leader_id: Option<raft::types::NodeId>,
    current_term: Term,
) {
    states.retain(|state| state.term == current_term && leader_id == Some(local_id));
}

impl<W, LS, SS, SM, SF> ReadyLoopHostedGroup<W, LS, SS, SM, SF>
where
    W: RaftWal,
    LS: LogStore<Vec<u8>>,
    SS: StableStore,
    SM: RaftReadyStateMachine,
    SF: RaftSnapshotStore,
{
    pub fn new(
        ready_loop: RaftReadyLoop<W, LS, SS>,
        state_machine: SM,
        snapshot_store: SF,
    ) -> Self {
        Self {
            ready_loop,
            state_machine,
            snapshot_store,
            deferred_read_states: Vec::new(),
            courier: None,
        }
    }

    pub fn with_snapshot_courier(mut self, courier: Option<Box<dyn SnapshotCourier>>) -> Self {
        self.courier = courier;
        self
    }

    fn dispatch_snapshots(&self, outbound: Vec<RaftMessageEnvelope>) -> Vec<RaftMessageEnvelope> {
        if let Some(courier) = &self.courier
            && let Some(snapshot) = self.ready_loop.raft().latest_snapshot()
        {
            for message in &outbound {
                if matches!(message.msg, Message::InstallSnapshot(_)) {
                    courier.send(message.to, snapshot);
                }
            }
        }
        outbound
    }

    fn maintain_log(&mut self) -> Result<(), HostedGroupError> {
        let Some(courier) = &mut self.courier else {
            return Ok(());
        };
        if let Some(snapshot) = courier.receive() {
            self.ready_loop
                .offer_snapshot(snapshot)
                .map_err(classify_ready_error)?;
        }
        self.ready_loop
            .compact_log(
                &self.state_machine,
                &mut self.snapshot_store,
                COMPACTION_INTERVAL_ENTRIES,
            )
            .map_err(classify_apply_error)?;
        self.ready_loop.reclaim_wal().map_err(classify_ready_error)
    }

    pub fn ready_loop(&self) -> &RaftReadyLoop<W, LS, SS> {
        &self.ready_loop
    }

    fn drain_ready(&mut self) -> Result<HostedGroupTurn, HostedGroupError> {
        let progress = self
            .ready_loop
            .persist_and_apply_next_ready_budgeted(
                &mut self.snapshot_store,
                &mut self.state_machine,
                MultiRaftTurnBudget::default(),
            )
            .map_err(classify_apply_error)?;

        Ok(HostedGroupTurn {
            outbound: self.dispatch_snapshots(
                progress
                    .persistence_safe_messages
                    .into_iter()
                    .chain(progress.apply_dependent_messages)
                    .collect(),
            ),
            read_states: progress.read_states,
            ready_generations: progress.ready_generations,
            apply_entries: progress.apply_entries,
            snapshot_bytes: progress.snapshot_bytes,
            persistence: None,
        })
    }

    fn defer_read_states(&mut self, turn: &mut HostedGroupTurn) {
        self.deferred_read_states.append(&mut turn.read_states);
    }

    fn drain_ready_budgeted(
        &mut self,
        budget: MultiRaftTurnBudget,
    ) -> Result<HostedGroupTurn, HostedGroupError> {
        let progress = self
            .ready_loop
            .persist_and_apply_next_ready_budgeted(
                &mut self.snapshot_store,
                &mut self.state_machine,
                budget,
            )
            .map_err(classify_apply_error)?;

        Ok(HostedGroupTurn {
            outbound: self.dispatch_snapshots(
                progress
                    .persistence_safe_messages
                    .into_iter()
                    .chain(progress.apply_dependent_messages)
                    .collect(),
            ),
            read_states: progress.read_states,
            ready_generations: progress.ready_generations,
            apply_entries: progress.apply_entries,
            snapshot_bytes: progress.snapshot_bytes,
            persistence: None,
        })
    }

    fn prepare_ready_budgeted(
        &mut self,
        budget: MultiRaftTurnBudget,
    ) -> Result<HostedGroupTurn, HostedGroupError> {
        if !self.deferred_read_states.is_empty() {
            let raft = self.ready_loop.raft();
            retain_current_leader_read_states(
                &mut self.deferred_read_states,
                raft.id(),
                raft.leader_id(),
                raft.hard_state().current_term,
            );
        }

        if !self.deferred_read_states.is_empty() {
            return Ok(HostedGroupTurn {
                read_states: std::mem::take(&mut self.deferred_read_states),
                ..HostedGroupTurn::default()
            });
        }

        if self.ready_loop.has_pending_persistence() {
            let progress = self
                .ready_loop
                .prepare_next_ready_for_batch(&mut self.snapshot_store, budget)
                .map_err(classify_apply_error)?;

            return Ok(HostedGroupTurn {
                outbound: Vec::new(),
                read_states: Vec::new(),
                ready_generations: progress.ready_generations,
                apply_entries: 0,
                snapshot_bytes: progress.snapshot_bytes,
                persistence: progress
                    .request
                    .map(|request| HostedPersistenceBatch::new(request.records)),
            });
        }

        if self.ready_loop.has_pending_apply() {
            if self.ready_loop.apply_backlog_full() {
                return self.drain_ready_budgeted(budget);
            }

            let progress = match self
                .ready_loop
                .prepare_next_ready_for_batch(&mut self.snapshot_store, budget)
            {
                Ok(progress) => progress,
                Err(ReadyApplyError::ApplyBacklogFull { .. }) => {
                    return self.drain_ready_budgeted(budget);
                }
                Err(error) => return Err(classify_apply_error(error)),
            };

            if progress.request.is_some() {
                return Ok(HostedGroupTurn {
                    outbound: Vec::new(),
                    read_states: Vec::new(),
                    ready_generations: progress.ready_generations,
                    apply_entries: 0,
                    snapshot_bytes: progress.snapshot_bytes,
                    persistence: progress
                        .request
                        .map(|request| HostedPersistenceBatch::new(request.records)),
                });
            }

            return self.drain_ready_budgeted(budget);
        }

        let progress = self
            .ready_loop
            .prepare_next_ready_for_batch(&mut self.snapshot_store, budget)
            .map_err(classify_apply_error)?;

        Ok(HostedGroupTurn {
            outbound: Vec::new(),
            read_states: Vec::new(),
            ready_generations: progress.ready_generations,
            apply_entries: 0,
            snapshot_bytes: progress.snapshot_bytes,
            persistence: progress
                .request
                .map(|request| HostedPersistenceBatch::new(request.records)),
        })
    }
}

impl<W, LS, SS, SM, SF> HostedRaftGroup for ReadyLoopHostedGroup<W, LS, SS, SM, SF>
where
    W: RaftWal + Send,
    LS: LogStore<Vec<u8>> + Send,
    SS: StableStore + Send,
    SM: RaftReadyStateMachine + Send,
    SF: RaftSnapshotStore + Send,
{
    fn identity(&self) -> RaftReplicaIdentity {
        self.ready_loop.persistence().log_view().identity()
    }

    fn status(&self) -> MultiRaftGroupStatus {
        let raft = self.ready_loop.raft();
        let identity = self.identity();
        let replication_inflight_bytes = raft
            .conf_state()
            .replication_targets()
            .into_iter()
            .filter_map(|replica_id| raft.progress(replica_id))
            .map(|progress| progress.inflight_bytes)
            .sum();
        let replica_inflight_bytes = raft
            .conf_state()
            .replication_targets()
            .into_iter()
            .filter_map(|replica_id| {
                raft.progress(replica_id)
                    .map(|progress| (ReplicaId::from_raft(replica_id), progress.inflight_bytes))
            })
            .collect();
        let apply_backlog = self.ready_loop.apply_backlog_status();

        MultiRaftGroupStatus {
            identity,
            role: Some((*raft.role()).into()),
            leader_replica_id: raft.leader_id().map(ReplicaId::from_raft),
            term: raft.hard_state().current_term,
            commit_index: raft.commit_index(),
            last_log_index: raft.last_log_index(),
            applied_index: raft.last_applied(),
            snapshot_index: raft.first_log_index().saturating_sub(1),
            uncommitted_bytes: raft.uncommitted_bytes(),
            replication_inflight_bytes,
            pending_work: self.has_pending_work(),
            pending_proposals: 0,
            apply_backlog_entries: apply_backlog.entries,
            apply_backlog_bytes: apply_backlog.bytes,
            apply_backlog_age_ms: apply_backlog.age_ms,
            apply_backlog_generations: apply_backlog.generations,
            pending_messages: 0,
            pending_message_bytes: 0,
            quarantine_reason: None,
            conf_state_version: Some(raft.conf_state().version),
            joining: raft.is_joining(),
            voters: raft
                .conf_state()
                .voters
                .iter()
                .copied()
                .map(ReplicaId::from_raft)
                .collect(),
            learners: raft
                .conf_state()
                .learners
                .iter()
                .copied()
                .map(ReplicaId::from_raft)
                .collect(),
            outgoing_voters: raft
                .conf_state()
                .outgoing_voters
                .iter()
                .copied()
                .map(ReplicaId::from_raft)
                .collect(),
            replica_match_indices: raft
                .replication_match_indices()
                .into_iter()
                .map(|(replica_id, index)| (ReplicaId::from_raft(replica_id), index))
                .collect(),
            replica_inflight_bytes,
            tablet_state_diagnostics: None,
            state_diagnostics_sample_unix_nanos: None,
            pending_conf_change_index: raft.pending_conf_change_index(),
            last_conf_change: raft.last_applied_conf_change(),
            last_removed_replica: raft.last_removed_replica().map(
                |(replica_id, index, term, version)| {
                    (ReplicaId::from_raft(replica_id), index, term, version)
                },
            ),
        }
    }

    fn has_pending_work(&self) -> bool {
        self.ready_loop.has_pending_work() || !self.deferred_read_states.is_empty()
    }

    fn is_leader(&self) -> bool {
        *self.ready_loop.raft().role() == Role::Leader
    }

    fn next_timer_delay_ticks(&self) -> Option<u64> {
        let raft = self.ready_loop.raft();
        if raft.is_joining() {
            return None;
        }

        Some(match raft.role() {
            Role::Leader => 3,
            Role::Follower | Role::Candidate => raft.current_election_timeout().max(1),
        })
    }

    fn has_only_deferred_read_states(&self) -> bool {
        !self.ready_loop.has_pending_work() && !self.deferred_read_states.is_empty()
    }

    fn activate_read_index(&mut self, term: Term) -> Result<(), HostedGroupError> {
        if self.has_pending_work() {
            return Err(HostedGroupError::Retryable(
                "a previous Ready generation is still pending".to_string(),
            ));
        }

        self.ready_loop
            .activate_read_index(term)
            .map_err(classify_ready_error)
    }

    fn read_index(&mut self, context: Vec<u8>) -> Result<(), HostedGroupError> {
        if self.has_pending_work() {
            return Err(HostedGroupError::Retryable(
                "a previous Ready generation is still pending".to_string(),
            ));
        }

        self.ready_loop
            .read_index(context)
            .map_err(classify_ready_error)
    }

    fn propose_conf_change(
        &mut self,
        change: ConfChange,
    ) -> Result<(LogIndex, Vec<RaftMessageEnvelope>), HostedGroupError> {
        if self.ready_loop.has_pending_persistence() {
            return Err(HostedGroupError::Retryable(
                "a shared-WAL batch is still awaiting completion".to_string(),
            ));
        }

        let mut turn = self.drain_ready()?;
        self.defer_read_states(&mut turn);

        if self.ready_loop.has_pending_work() {
            return Err(HostedGroupError::Retryable(
                "a previous Ready generation is still being resumed".to_string(),
            ));
        }

        let index = self
            .ready_loop
            .propose_conf_change(change)
            .map_err(classify_ready_error)?;
        let mut after_proposal = self.drain_ready()?;
        self.defer_read_states(&mut after_proposal);
        turn.outbound.extend(after_proposal.outbound);

        Ok((index, turn.outbound))
    }

    fn transfer_leadership(
        &mut self,
        target: ReplicaId,
        timeout_ticks: u64,
    ) -> Result<(LeadershipTransferStatus, Vec<RaftMessageEnvelope>), HostedGroupError> {
        if self.ready_loop.has_pending_persistence() {
            return Err(HostedGroupError::Retryable(
                "a shared-WAL batch is still awaiting completion".to_string(),
            ));
        }

        let mut turn = self.drain_ready()?;
        self.defer_read_states(&mut turn);

        if self.ready_loop.has_pending_work() {
            return Err(HostedGroupError::Retryable(
                "a previous Ready generation is still being resumed".to_string(),
            ));
        }

        let target = target.to_raft().map_err(|reason| {
            HostedGroupError::Rejected(format!("invalid leadership-transfer target: {reason}"))
        })?;
        let status = self
            .ready_loop
            .transfer_leadership(target, timeout_ticks)
            .map_err(classify_ready_error)?;

        let mut after_transfer = self.drain_ready()?;
        self.defer_read_states(&mut after_transfer);
        turn.outbound.extend(after_transfer.outbound);

        Ok((status, turn.outbound))
    }

    fn tick_and_drain(&mut self, ticks: u64) -> Result<Vec<RaftMessageEnvelope>, HostedGroupError> {
        if self.ready_loop.has_pending_persistence() {
            return Err(HostedGroupError::Retryable(
                "a shared-WAL batch is still awaiting completion".to_string(),
            ));
        }

        // A previous retryable persistence operation may have left a Ready
        // generation pending. Finish it before mutating Raft again.
        let mut turn = self.drain_ready()?;
        self.defer_read_states(&mut turn);

        if turn.ready_generations > 0 || self.ready_loop.has_pending_work() {
            return Ok(turn.outbound);
        }

        self.ready_loop.tick(ticks).map_err(classify_ready_error)?;

        let mut after_tick = self.drain_ready()?;
        self.defer_read_states(&mut after_tick);
        turn.outbound.extend(after_tick.outbound);

        Ok(turn.outbound)
    }

    fn step_and_drain(
        &mut self,
        message: RaftMessageEnvelope,
    ) -> Result<Vec<RaftMessageEnvelope>, HostedGroupError> {
        if self.ready_loop.has_pending_persistence() {
            return Err(HostedGroupError::Retryable(
                "a shared-WAL batch is still awaiting completion".to_string(),
            ));
        }

        let mut turn = self.drain_ready()?;
        self.defer_read_states(&mut turn);

        if self.ready_loop.has_pending_work() {
            return Err(HostedGroupError::Retryable(
                "a previous Ready generation is still being resumed".to_string(),
            ));
        }

        self.ready_loop
            .step(message)
            .map_err(classify_ready_error)?;

        let mut after_step = self.drain_ready()?;
        self.defer_read_states(&mut after_step);
        turn.outbound.extend(after_step.outbound);

        Ok(turn.outbound)
    }

    fn propose_and_drain(
        &mut self,
        command: Vec<u8>,
        encoded_len: usize,
    ) -> Result<(LogIndex, Vec<RaftMessageEnvelope>), HostedGroupError> {
        if self.ready_loop.has_pending_persistence() {
            return Err(HostedGroupError::Retryable(
                "a shared-WAL batch is still awaiting completion".to_string(),
            ));
        }

        let mut turn = self.drain_ready()?;
        self.defer_read_states(&mut turn);

        if self.ready_loop.has_pending_work() {
            return Err(HostedGroupError::Retryable(
                "a previous Ready generation is still being resumed".to_string(),
            ));
        }

        let index = self
            .ready_loop
            .propose(command, encoded_len)
            .map_err(classify_ready_error)?;

        let mut after_proposal = self.drain_ready()?;
        self.defer_read_states(&mut after_proposal);
        turn.outbound.extend(after_proposal.outbound);

        Ok((index, turn.outbound))
    }

    fn tick_and_prepare_budgeted(
        &mut self,
        ticks: u64,
        budget: MultiRaftTurnBudget,
    ) -> Result<HostedGroupTurn, HostedGroupError> {
        let mut turn = self.prepare_ready_budgeted(budget)?;

        if !turn.read_states.is_empty()
            || turn.persistence.is_some()
            || turn.ready_generations > 0
            || self.ready_loop.has_pending_work()
        {
            // A deferred ReadState is valid only for the leadership term that
            // produced it. Do not advance the clock after selecting it: a
            // same-turn check-quorum transition could otherwise invalidate
            // the state after it has already been returned to the host.
            return Ok(turn);
        }

        self.maintain_log()?;
        if self.ready_loop.has_pending_work() {
            return self.prepare_ready_budgeted(budget);
        }

        self.ready_loop.tick(ticks).map_err(classify_ready_error)?;
        let after_tick = self.prepare_ready_budgeted(budget);
        match after_tick {
            Ok(after_tick) => {
                turn.outbound.extend(after_tick.outbound);
                turn.read_states.extend(after_tick.read_states);
                turn.ready_generations += after_tick.ready_generations;
                turn.apply_entries += after_tick.apply_entries;
                turn.snapshot_bytes += after_tick.snapshot_bytes;
                turn.persistence = after_tick.persistence;
                Ok(turn)
            }
            Err(error) => Err(error),
        }
    }

    fn step_and_prepare_budgeted(
        &mut self,
        message: RaftMessageEnvelope,
        budget: MultiRaftTurnBudget,
    ) -> Result<HostedGroupTurn, HostedGroupError> {
        self.step_and_prepare_budgeted_with_receive_time(message, budget, None)
    }

    fn step_and_prepare_budgeted_with_receive_time(
        &mut self,
        message: RaftMessageEnvelope,
        budget: MultiRaftTurnBudget,
        transport_received_at: Option<Instant>,
    ) -> Result<HostedGroupTurn, HostedGroupError> {
        // A direct compatibility operation may have completed a ReadIndex and
        // retained its state for publication by the next bounded host turn.
        // Process the queued Raft message before exposing that state: a higher
        // term or a new leader can invalidate it, and publishing it first
        // would make a same-turn stale-read result observable.
        if !self.ready_loop.has_pending_work() && !self.deferred_read_states.is_empty() {
            self.ready_loop
                .step_with_transport_receive_time(message, transport_received_at)
                .map_err(classify_ready_error)?;
            return self.prepare_ready_budgeted(budget);
        }

        let mut turn = self.prepare_ready_budgeted(budget)?;

        if turn.persistence.is_some()
            || turn.ready_generations > 0
            || self.ready_loop.has_pending_work()
        {
            return Ok(turn);
        }

        self.maintain_log()?;
        if self.ready_loop.has_pending_work() {
            return Err(HostedGroupError::Retryable(
                "log maintenance produced a Ready generation".to_string(),
            ));
        }

        self.ready_loop
            .step_with_transport_receive_time(message, transport_received_at)
            .map_err(classify_ready_error)?;
        let after_step = self.prepare_ready_budgeted(budget)?;
        turn.outbound.extend(after_step.outbound);
        turn.read_states.extend(after_step.read_states);
        turn.ready_generations += after_step.ready_generations;
        turn.apply_entries += after_step.apply_entries;
        turn.snapshot_bytes += after_step.snapshot_bytes;
        turn.persistence = after_step.persistence;
        Ok(turn)
    }

    fn complete_persistence(
        &mut self,
        outcome: Result<BatchAppendResult, BatchAppendFailure>,
        budget: MultiRaftTurnBudget,
    ) -> Result<HostedGroupTurn, HostedGroupError> {
        let progress = self
            .ready_loop
            .complete_prepared_ready(outcome, &mut self.state_machine, budget)
            .map_err(classify_apply_error)?;

        Ok(HostedGroupTurn {
            outbound: self.dispatch_snapshots(
                progress
                    .persistence_safe_messages
                    .into_iter()
                    .chain(progress.apply_dependent_messages)
                    .collect(),
            ),
            read_states: progress.read_states,
            ready_generations: 0,
            apply_entries: progress.apply_entries,
            snapshot_bytes: progress.snapshot_bytes,
            persistence: None,
        })
    }
}

/// Convert one Ready-loop failure into the physical host failure domain.
///
/// Recovery-required variants are matched recursively because the Raft core
/// can report the same irreversible condition through tick, step, proposal,
/// snapshot-install, or Ready acknowledgement APIs.
pub fn classify_ready_error(error: ReadyLoopError) -> HostedGroupError {
    match error {
        ReadyLoopError::RecoveryRequired
        | ReadyLoopError::Tick(RaftError::RecoveryRequired)
        | ReadyLoopError::Step(StepError::RecoveryRequired)
        | ReadyLoopError::Proposal(ProposeError::RecoveryRequired)
        | ReadyLoopError::LeadershipTransfer(LeadershipTransferError::RecoveryRequired)
        | ReadyLoopError::ReadIndex(ReadIndexError::RecoveryRequired)
        | ReadyLoopError::SnapshotInstall(SnapshotInstallError::RecoveryRequired)
        | ReadyLoopError::Advance(AdvanceError::RecoveryRequired) => {
            HostedGroupError::RecoveryRequired
        }

        ReadyLoopError::PendingReady | ReadyLoopError::RetryablePersistence(_) => {
            HostedGroupError::Retryable(error.to_string())
        }

        ReadyLoopError::LeadershipTransfer(
            LeadershipTransferError::JointConsensusInProgress
            | LeadershipTransferError::ConfigurationChangePending
            | LeadershipTransferError::TransferInProgress { .. }
            | LeadershipTransferError::TargetProgressUnavailable(_)
            | LeadershipTransferError::TargetNotCaughtUp { .. },
        ) => HostedGroupError::Retryable(error.to_string()),

        ReadyLoopError::Proposal(_)
        | ReadyLoopError::LeadershipTransfer(_)
        | ReadyLoopError::ReadIndex(_)
        | ReadyLoopError::Step(_) => HostedGroupError::Rejected(error.to_string()),

        other => HostedGroupError::Group(other.to_string()),
    }
}

fn classify_apply_error(error: ReadyApplyError) -> HostedGroupError {
    match error {
        ReadyApplyError::Ready(error) => classify_ready_error(error),

        ReadyApplyError::ApplyBacklogFull { .. } => HostedGroupError::Retryable(error.to_string()),

        // Snapshot verification/restoration, application, or committed-entry
        // ordering errors occur after a durable consensus boundary and isolate
        // this replica until restart/recovery.
        other => HostedGroupError::Group(other.to_string()),
    }
}
