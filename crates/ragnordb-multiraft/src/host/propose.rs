use super::*;

impl<W> MultiRaftHost<W>
where
    W: RaftWal + Send + 'static,
{
    pub fn propose(
        &mut self,
        raft_group_id: RaftGroupId,
        command: Vec<u8>,
        encoded_len: usize,
    ) -> Result<HostedProposal, MultiRaftHostError> {
        self.ensure_active()?;

        if encoded_len > self.config.max_proposal_bytes {
            return Err(MultiRaftHostError::ProposalTooLarge {
                raft_group_id,
                encoded_len,
                max_bytes: self.config.max_proposal_bytes,
            });
        }

        if let Some(reason) = self.quarantined.get(&raft_group_id) {
            return Err(MultiRaftHostError::GroupQuarantined {
                raft_group_id,
                reason: reason.clone(),
            });
        }

        let result = {
            let group = self
                .groups
                .get_mut(&raft_group_id)
                .ok_or(MultiRaftHostError::UnknownGroup(raft_group_id))?;

            group.propose_and_drain(command, encoded_len)
        };

        self.finish_group_proposal(raft_group_id, result)
    }

    /// Proposes one typed membership transition through the group-owned Ready
    /// lifecycle. Configuration entries are not exposed as SQL/tablet
    /// commands and become authoritative only after the same shared-WAL and
    /// applied-frontier acknowledgements used for all Raft entries.
    pub fn propose_conf_change(
        &mut self,
        raft_group_id: RaftGroupId,
        change: ConfChange,
    ) -> Result<HostedProposal, MultiRaftHostError> {
        self.ensure_active()?;

        const CONFIGURATION_ENTRY_BYTES: usize = 24;
        if CONFIGURATION_ENTRY_BYTES > self.config.max_proposal_bytes {
            return Err(MultiRaftHostError::ProposalTooLarge {
                raft_group_id,
                encoded_len: CONFIGURATION_ENTRY_BYTES,
                max_bytes: self.config.max_proposal_bytes,
            });
        }

        if let Some(reason) = self.quarantined.get(&raft_group_id) {
            return Err(MultiRaftHostError::GroupQuarantined {
                raft_group_id,
                reason: reason.clone(),
            });
        }

        let result = {
            let group = self
                .groups
                .get_mut(&raft_group_id)
                .ok_or(MultiRaftHostError::UnknownGroup(raft_group_id))?;

            group.propose_conf_change(change)
        };

        self.finish_group_proposal(raft_group_id, result)
    }

    /// Requests a bounded leadership transfer for one local Raft group.
    ///
    /// Transfer is deliberately kept separate from proposal admission: it
    /// does not allocate a log index or create a database record. The hosted
    /// group still completes any direct Ready work before returning, and the
    /// host retains the same recovery/quarantine/error-isolation policy used
    /// by other direct group operations.
    pub fn transfer_leadership(
        &mut self,
        raft_group_id: RaftGroupId,
        target: ReplicaId,
        timeout_ticks: u64,
    ) -> Result<HostedLeadershipTransfer, MultiRaftHostError> {
        self.ensure_active()?;

        if let Some(reason) = self.quarantined.get(&raft_group_id) {
            return Err(MultiRaftHostError::GroupQuarantined {
                raft_group_id,
                reason: reason.clone(),
            });
        }

        let result = {
            let group = self
                .groups
                .get_mut(&raft_group_id)
                .ok_or(MultiRaftHostError::UnknownGroup(raft_group_id))?;

            group.transfer_leadership(target, timeout_ticks)
        };

        let (status, messages) = match result {
            Ok(result) => result,

            Err(HostedGroupError::RecoveryRequired) => {
                self.state = HostState::RecoveryRequired;
                return Err(MultiRaftHostError::RecoveryRequired);
            }

            Err(HostedGroupError::Group(reason)) => {
                if self.node_wal.recovery_required() {
                    self.state = HostState::RecoveryRequired;
                    return Err(MultiRaftHostError::RecoveryRequired);
                }

                self.quarantined.insert(raft_group_id, reason.clone());
                return Err(MultiRaftHostError::Group {
                    raft_group_id,
                    reason,
                });
            }

            Err(HostedGroupError::Retryable(reason)) => {
                if self.node_wal.recovery_required() {
                    self.state = HostState::RecoveryRequired;
                    return Err(MultiRaftHostError::RecoveryRequired);
                }

                return Err(MultiRaftHostError::GroupRetryable {
                    raft_group_id,
                    reason,
                });
            }

            Err(HostedGroupError::Rejected(reason)) => {
                if self.node_wal.recovery_required() {
                    self.state = HostState::RecoveryRequired;
                    return Err(MultiRaftHostError::RecoveryRequired);
                }

                return Err(MultiRaftHostError::GroupRejected {
                    raft_group_id,
                    reason,
                });
            }
        };

        self.ensure_shared_wal_healthy()?;
        self.reschedule_after_turn(raft_group_id, false);

        Ok(HostedLeadershipTransfer {
            status,
            outbound: messages
                .into_iter()
                .map(|envelope| RoutedRaftMessage {
                    raft_group_id,
                    envelope,
                    diagnostics: RoutedRaftMessageDiagnostics::default(),
                })
                .collect(),
        })
    }

    /// Propose one planner-produced membership action only if the group still
    /// exposes the exact ConfState version that was observed by reconciliation.
    /// The check is repeated immediately before Raft admission; a stale
    /// scheduler action therefore becomes a replan outcome instead of mutating
    /// a newer membership lifetime.
    pub fn propose_reconcile_action(
        &mut self,
        raft_group_id: RaftGroupId,
        action: MetadataReconcileAction,
    ) -> Result<HostedProposal, MultiRaftHostError> {
        self.ensure_active()?;

        let status = self
            .groups
            .get(&raft_group_id)
            .ok_or(MultiRaftHostError::UnknownGroup(raft_group_id))?
            .status();
        let observed_version =
            status
                .conf_state_version
                .ok_or_else(|| MultiRaftHostError::GroupRetryable {
                    raft_group_id,
                    reason: "membership ConfState is not published yet".to_string(),
                })?;
        if observed_version != action.expected_conf_state_version {
            return Err(MultiRaftHostError::StaleMembershipObservation {
                raft_group_id,
                expected: action.expected_conf_state_version,
                observed: observed_version,
            });
        }
        if let MetadataReconcileActionKind::RemoveReplica { replica_id } = action.kind
            && status.leader_replica_id == Some(replica_id)
        {
            return Err(MultiRaftHostError::LeaderTransferRequired {
                raft_group_id,
                replica_id,
            });
        }

        let voters = status
            .voters
            .iter()
            .map(|replica_id| {
                replica_id
                    .to_raft()
                    .map_err(|reason| MultiRaftHostError::InvalidMessage(reason.to_string()))
            })
            .collect::<Result<Vec<_>, _>>()?;
        let learners = status
            .learners
            .iter()
            .map(|replica_id| {
                replica_id
                    .to_raft()
                    .map_err(|reason| MultiRaftHostError::InvalidMessage(reason.to_string()))
            })
            .collect::<Result<Vec<_>, _>>()?;
        let mut observed = ConfState::new(observed_version, voters, learners)
            .map_err(|error| MultiRaftHostError::InvalidMessage(format!("{error:?}")))?;
        observed.outgoing_voters = status
            .outgoing_voters
            .iter()
            .map(|replica_id| {
                replica_id
                    .to_raft()
                    .map_err(|reason| MultiRaftHostError::InvalidMessage(reason.to_string()))
            })
            .collect::<Result<_, _>>()?;
        let change = conf_change_for_action(&action, &observed).map_err(|error| {
            MultiRaftHostError::StaleMembershipAction {
                raft_group_id,
                reason: error.to_string(),
            }
        })?;
        self.propose_conf_change(raft_group_id, change)
    }

    fn finish_group_proposal(
        &mut self,
        raft_group_id: RaftGroupId,
        result: Result<(LogIndex, Vec<RaftMessageEnvelope>), HostedGroupError>,
    ) -> Result<HostedProposal, MultiRaftHostError> {
        let (index, messages) = match result {
            Ok(result) => result,

            Err(HostedGroupError::RecoveryRequired) => {
                self.state = HostState::RecoveryRequired;
                return Err(MultiRaftHostError::RecoveryRequired);
            }

            Err(HostedGroupError::Group(reason)) => {
                if self.node_wal.recovery_required() {
                    self.state = HostState::RecoveryRequired;
                    return Err(MultiRaftHostError::RecoveryRequired);
                }

                self.quarantined.insert(raft_group_id, reason.clone());
                return Err(MultiRaftHostError::Group {
                    raft_group_id,
                    reason,
                });
            }

            Err(HostedGroupError::Retryable(reason)) => {
                if self.node_wal.recovery_required() {
                    self.state = HostState::RecoveryRequired;
                    return Err(MultiRaftHostError::RecoveryRequired);
                }

                return Err(MultiRaftHostError::GroupRetryable {
                    raft_group_id,
                    reason,
                });
            }

            Err(HostedGroupError::Rejected(reason)) => {
                if self.node_wal.recovery_required() {
                    self.state = HostState::RecoveryRequired;
                    return Err(MultiRaftHostError::RecoveryRequired);
                }

                return Err(MultiRaftHostError::GroupRejected {
                    raft_group_id,
                    reason,
                });
            }
        };

        self.ensure_shared_wal_healthy()?;
        self.reschedule_after_turn(raft_group_id, false);

        Ok(HostedProposal {
            index,
            outbound: messages
                .into_iter()
                .map(|envelope| RoutedRaftMessage {
                    raft_group_id,
                    envelope,
                    diagnostics: RoutedRaftMessageDiagnostics::default(),
                })
                .collect(),
        })
    }

    pub(super) fn finish_group_admission(
        &mut self,
        raft_group_id: RaftGroupId,
        result: Result<(), HostedGroupError>,
    ) -> Result<(), MultiRaftHostError> {
        match result {
            Ok(()) => {
                self.ensure_shared_wal_healthy()?;
                self.reschedule_after_turn(raft_group_id, false);
                Ok(())
            }

            Err(HostedGroupError::RecoveryRequired) => {
                self.state = HostState::RecoveryRequired;
                Err(MultiRaftHostError::RecoveryRequired)
            }

            Err(HostedGroupError::Group(reason)) => {
                if self.node_wal.recovery_required() {
                    self.state = HostState::RecoveryRequired;
                    return Err(MultiRaftHostError::RecoveryRequired);
                }

                self.quarantined.insert(raft_group_id, reason.clone());
                Err(MultiRaftHostError::Group {
                    raft_group_id,
                    reason,
                })
            }

            Err(HostedGroupError::Retryable(reason)) => {
                if self.node_wal.recovery_required() {
                    self.state = HostState::RecoveryRequired;
                    return Err(MultiRaftHostError::RecoveryRequired);
                }

                Err(MultiRaftHostError::GroupRetryable {
                    raft_group_id,
                    reason,
                })
            }

            Err(HostedGroupError::Rejected(reason)) => {
                if self.node_wal.recovery_required() {
                    self.state = HostState::RecoveryRequired;
                    return Err(MultiRaftHostError::RecoveryRequired);
                }

                Err(MultiRaftHostError::GroupRejected {
                    raft_group_id,
                    reason,
                })
            }
        }
    }
}
