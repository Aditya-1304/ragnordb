use super::*;

pub(crate) struct ReplicatedTabletGroupProxy {
    pub(super) identity: RaftReplicaIdentity,
    pub(super) control: ByteBoundedSender<RaftHostControl>,
    pub(super) status: Arc<RwLock<ReplicatedTabletStatus>>,
    pub(super) pending:
        Option<mpsc::Receiver<std::result::Result<RaftHostControlResult, HostedGroupError>>>,
}

impl ReplicatedTabletGroupProxy {
    fn control_unavailable() -> HostedGroupError {
        HostedGroupError::Group("replicated tablet reactor has stopped".to_string())
    }

    fn next_timer_delay_ticks(&self) -> Option<u64> {
        let status = self
            .status
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());

        if status.joining {
            return None;
        }

        let delay = match status.role {
            Some(MultiRaftRole::Leader) => HEARTBEAT_INTERVAL_TICKS,
            Some(MultiRaftRole::Follower | MultiRaftRole::Candidate) => {
                status.current_election_timeout_ticks.max(1)
            }
            None => 1,
        };
        Some(delay)
    }

    fn poll_pending(&mut self) -> std::result::Result<Option<HostedGroupTurn>, HostedGroupError> {
        let Some(response) = self.pending.as_ref() else {
            return Ok(None);
        };

        match response.try_recv() {
            Ok(result) => {
                self.pending = None;
                result.map(|_| Some(HostedGroupTurn::default()))
            }
            Err(mpsc::TryRecvError::Empty) => Ok(Some(HostedGroupTurn::default())),
            Err(mpsc::TryRecvError::Disconnected) => {
                self.pending = None;
                Err(Self::control_unavailable())
            }
        }
    }

    fn submit_budgeted(
        &mut self,
        control: impl FnOnce(
            mpsc::SyncSender<std::result::Result<RaftHostControlResult, HostedGroupError>>,
        ) -> RaftHostControl,
    ) -> std::result::Result<HostedGroupTurn, HostedGroupError> {
        if let Some(turn) = self.poll_pending()? {
            return Ok(turn);
        }

        let (reply, response) = mpsc::sync_channel(1);
        match self.control.try_send(control(reply)) {
            Ok(()) => {
                self.pending = Some(response);
                Ok(HostedGroupTurn::default())
            }
            Err(mpsc::TrySendError::Full(_)) => Err(HostedGroupError::Retryable(
                "replicated tablet host-control queue is full".to_string(),
            )),
            Err(mpsc::TrySendError::Disconnected(_)) => Err(Self::control_unavailable()),
        }
    }

    fn submit_direct(
        &self,
        control: RaftHostControl,
    ) -> std::result::Result<RaftHostControlResult, HostedGroupError> {
        let (reply, response) = mpsc::sync_channel(1);
        let control = match control {
            RaftHostControl::Tick { ticks, .. } => RaftHostControl::Tick { ticks, reply },
            RaftHostControl::Step {
                message,
                transport_received_at,
                ..
            } => RaftHostControl::Step {
                message,
                transport_received_at,
                reply,
            },
            RaftHostControl::Propose {
                command,
                encoded_len,
                ..
            } => RaftHostControl::Propose {
                command,
                encoded_len,
                reply,
            },
            RaftHostControl::ProposeConfChange { change, .. } => {
                RaftHostControl::ProposeConfChange { change, reply }
            }
            RaftHostControl::TransferLeadership {
                target,
                timeout_ticks,
                ..
            } => RaftHostControl::TransferLeadership {
                target,
                timeout_ticks,
                reply,
            },
        };

        self.control
            .try_send(control)
            .map_err(|error| match error {
                mpsc::TrySendError::Full(_) => HostedGroupError::Retryable(
                    "replicated tablet host-control queue is full".to_string(),
                ),
                mpsc::TrySendError::Disconnected(_) => Self::control_unavailable(),
            })?;
        response.recv().map_err(|_| Self::control_unavailable())?
    }
}

impl HostedRaftGroup for ReplicatedTabletGroupProxy {
    fn identity(&self) -> RaftReplicaIdentity {
        self.identity
    }

    fn status(&self) -> MultiRaftGroupStatus {
        let status = self
            .status
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone();

        MultiRaftGroupStatus {
            identity: self.identity,
            role: status.role,
            leader_replica_id: status.leader_replica_id.map(ReplicaId),
            term: status.term,
            commit_index: status.commit_index,
            last_log_index: status.last_log_index,
            applied_index: status.applied_index,
            snapshot_index: status.snapshot_index,
            uncommitted_bytes: status.uncommitted_bytes,
            replication_inflight_bytes: status.replication_inflight_bytes,
            pending_proposals: status.pending_proposals,
            apply_backlog_entries: status.apply_backlog_entries,
            apply_backlog_bytes: status.apply_backlog_bytes,
            apply_backlog_age_ms: status.apply_backlog_age_ms,
            apply_backlog_generations: status.apply_backlog_generations,
            pending_work: self.has_pending_work(),
            pending_messages: 0,
            pending_message_bytes: 0,
            quarantine_reason: status.runtime_error,
            conf_state_version: status.conf_state_version,
            joining: status.joining,
            voters: status.voters.into_iter().map(ReplicaId).collect(),
            learners: status.learners.into_iter().map(ReplicaId).collect(),
            outgoing_voters: status.outgoing_voters.into_iter().map(ReplicaId).collect(),
            replica_match_indices: status
                .replica_match_indices
                .into_iter()
                .map(|(replica_id, index)| (ReplicaId(replica_id), index))
                .collect(),
            replica_inflight_bytes: status
                .replica_inflight_bytes
                .into_iter()
                .map(|(replica_id, bytes)| (ReplicaId(replica_id), bytes))
                .collect(),
            tablet_state_diagnostics: status.tablet_state_diagnostics,
            state_diagnostics_sample_unix_nanos: status.state_diagnostics_sample_unix_nanos,
            pending_conf_change_index: status.pending_conf_change_index,
            last_conf_change: status.last_conf_change,
            last_removed_replica: status.last_removed_replica.map(
                |(replica_id, index, term, version)| (ReplicaId(replica_id), index, term, version),
            ),
        }
    }

    fn has_pending_work(&self) -> bool {
        self.pending.is_some()
    }

    fn next_timer_delay_ticks(&self) -> Option<u64> {
        Self::next_timer_delay_ticks(self)
    }

    fn is_leader(&self) -> bool {
        self.status
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .role
            == Some(MultiRaftRole::Leader)
    }

    fn tick_and_drain(
        &mut self,
        ticks: u64,
    ) -> std::result::Result<Vec<RaftMessageEnvelope>, HostedGroupError> {
        if self.pending.is_some() {
            return Err(HostedGroupError::Retryable(
                "replicated tablet operation is still pending".to_string(),
            ));
        }
        self.submit_direct(RaftHostControl::Tick {
            ticks,
            reply: mpsc::sync_channel(1).0,
        })?;

        // The tablet reactor sends its Ready messages through its
        // group-scoped view of the one physical node transport.
        Ok(Vec::new())
    }

    fn step_and_drain(
        &mut self,
        message: RaftMessageEnvelope,
    ) -> std::result::Result<Vec<RaftMessageEnvelope>, HostedGroupError> {
        if self.pending.is_some() {
            return Err(HostedGroupError::Retryable(
                "replicated tablet operation is still pending".to_string(),
            ));
        }
        self.submit_direct(RaftHostControl::Step {
            message,
            transport_received_at: None,
            reply: mpsc::sync_channel(1).0,
        })?;

        Ok(Vec::new())
    }

    fn propose_and_drain(
        &mut self,
        command: Vec<u8>,
        encoded_len: usize,
    ) -> std::result::Result<(LogIndex, Vec<RaftMessageEnvelope>), HostedGroupError> {
        if self.pending.is_some() {
            return Err(HostedGroupError::Retryable(
                "replicated tablet operation is still pending".to_string(),
            ));
        }
        let result = self.submit_direct(RaftHostControl::Propose {
            command,
            encoded_len,
            reply: mpsc::sync_channel(1).0,
        })?;
        let RaftHostControlResult::Proposed(index) = result else {
            return Err(HostedGroupError::Group(
                "tablet proposal control returned a non-proposal result".to_string(),
            ));
        };

        Ok((index, Vec::new()))
    }

    fn propose_conf_change(
        &mut self,
        change: ConfChange,
    ) -> std::result::Result<(LogIndex, Vec<RaftMessageEnvelope>), HostedGroupError> {
        if self.pending.is_some() {
            return Err(HostedGroupError::Retryable(
                "replicated tablet operation is still pending".to_string(),
            ));
        }
        let result = self.submit_direct(RaftHostControl::ProposeConfChange {
            change,
            reply: mpsc::sync_channel(1).0,
        })?;
        let RaftHostControlResult::Proposed(index) = result else {
            return Err(HostedGroupError::Group(
                "tablet membership proposal control returned a non-proposal result".to_string(),
            ));
        };

        Ok((index, Vec::new()))
    }

    fn transfer_leadership(
        &mut self,
        target: ReplicaId,
        timeout_ticks: u64,
    ) -> std::result::Result<(LeadershipTransferStatus, Vec<RaftMessageEnvelope>), HostedGroupError>
    {
        if self.pending.is_some() {
            return Err(HostedGroupError::Retryable(
                "replicated tablet operation is still pending".to_string(),
            ));
        }

        let target = target.to_raft().map_err(|reason| {
            HostedGroupError::Rejected(format!("invalid leadership-transfer target: {reason}"))
        })?;
        let result = self.submit_direct(RaftHostControl::TransferLeadership {
            target,
            timeout_ticks,
            reply: mpsc::sync_channel(1).0,
        })?;
        let RaftHostControlResult::Transferred(status) = result else {
            return Err(HostedGroupError::Group(
                "tablet leadership-transfer control returned a non-transfer result".to_string(),
            ));
        };

        // The worker owns transport publication. Returning an empty envelope
        // list prevents the physical host from publishing the same control
        // message a second time while still exposing the transfer status.
        Ok((status, Vec::new()))
    }

    fn tick_and_prepare_budgeted(
        &mut self,
        ticks: u64,
        _budget: MultiRaftTurnBudget,
    ) -> std::result::Result<HostedGroupTurn, HostedGroupError> {
        self.submit_budgeted(|reply| RaftHostControl::Tick { ticks, reply })
    }

    fn step_and_prepare_budgeted(
        &mut self,
        message: RaftMessageEnvelope,
        budget: MultiRaftTurnBudget,
    ) -> std::result::Result<HostedGroupTurn, HostedGroupError> {
        self.step_and_prepare_budgeted_with_receive_time(message, budget, None)
    }

    fn step_and_prepare_budgeted_with_receive_time(
        &mut self,
        message: RaftMessageEnvelope,
        _budget: MultiRaftTurnBudget,
        transport_received_at: Option<Instant>,
    ) -> std::result::Result<HostedGroupTurn, HostedGroupError> {
        self.submit_budgeted(|reply| RaftHostControl::Step {
            message,
            transport_received_at,
            reply,
        })
    }
}
