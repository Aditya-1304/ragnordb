use super::*;

impl TabletLifecycleManager {
    /// Reconcile the node-level drain workflow from durable metadata and the
    /// local committed Raft observations. Placement edits are submitted through
    /// the asynchronous metadata client, so a follower node never blocks its
    /// own host loop while forwarding a control-plane proposal.
    pub(super) fn reconcile_node_drain(
        &mut self,
        host: &mut MultiRaftHost<LocalWal>,
        metadata: &MetadataRuntimeHandle,
        metadata_replica_to_node: &BTreeMap<ReplicaId, NodeId>,
    ) -> Result<()> {
        let state = metadata.state_snapshot();
        let Some(node) = state.node(self.config.node_id) else {
            return Ok(());
        };
        if node.lifecycle == NodeLifecycle::Active {
            return Ok(());
        }

        self.ensure_drain_jobs(&state)?;
        let host_status = host.status();
        for job in self.drain_jobs.records()? {
            if job.node_id != self.config.node_id || job.stage == DrainReplicaJobStage::Complete {
                continue;
            }
            self.reconcile_drain_job(&job, &state, &host_status)?;
        }

        if node.lifecycle == NodeLifecycle::Decommissioning
            && self
                .drain_jobs
                .records()?
                .iter()
                .all(|job| job.stage == DrainReplicaJobStage::Complete)
            && !state.tablets().any(|tablet| {
                state
                    .desired_placement(tablet.tablet_id)
                    .is_some_and(|placement| {
                        placement
                            .replicas
                            .iter()
                            .any(|replica| replica.node_id == self.config.node_id)
                    })
            })
        {
            self.reconcile_metadata_group_removal(host, &state, metadata_replica_to_node)?;
        }

        let status = crate::node_lifecycle::compute_node_drain_status(
            &state,
            Some(&host_status),
            self.config.node_id,
        );
        match node.lifecycle {
            NodeLifecycle::Decommissioning if status.ready_for_decommissioned => {
                self.submit_node_retirement();
            }
            _ => {}
        }
        Ok(())
    }

    fn ensure_drain_jobs(&mut self, state: &MetadataState) -> Result<()> {
        for descriptor in state.tablets() {
            let Some(placement) = state.desired_placement(descriptor.tablet_id) else {
                continue;
            };
            for source in placement
                .replicas
                .iter()
                .filter(|replica| replica.node_id == self.config.node_id)
            {
                if self
                    .drain_jobs
                    .record(descriptor.raft_group_id, source.replica_id)?
                    .is_some()
                {
                    continue;
                }
                let replacement = if source.role == DesiredReplicaRole::Voter {
                    let Some(replacement) = self.select_replacement(state, placement) else {
                        tracing::debug!(
                            raft_group_id = descriptor.raft_group_id.0,
                            "no eligible replacement for a draining replica",
                        );
                        continue;
                    };
                    Some(replacement)
                } else {
                    None
                };
                self.drain_jobs.ensure(DrainReplicaJobRecord {
                    cluster_id: self.config.cluster_id.clone().unwrap_or_default(),
                    node_id: self.config.node_id,
                    raft_group_id: descriptor.raft_group_id,
                    tablet_id: descriptor.tablet_id,
                    source_replica_id: source.replica_id,
                    replacement_node_id: replacement.map(|(node_id, _)| node_id),
                    replacement_replica_id: replacement.map(|(_, replica_id)| replica_id),
                    stage: DrainReplicaJobStage::Planned,
                })?;
            }
        }
        Ok(())
    }

    fn select_replacement(
        &self,
        state: &MetadataState,
        placement: &DesiredReplicaPlacement,
    ) -> Option<(NodeId, ReplicaId)> {
        let node_id = eligible_replacement_nodes(state, placement, self.config.node_id)
            .into_iter()
            .next()?;
        let next = state.next_replica_id()?.0;
        let owner = self.config.node_id.0 % REPLACEMENT_ID_STRIDE;
        let offset =
            (owner + REPLACEMENT_ID_STRIDE - next % REPLACEMENT_ID_STRIDE) % REPLACEMENT_ID_STRIDE;
        Some((node_id, ReplicaId(next.checked_add(offset)?)))
    }

    fn reconcile_drain_job(
        &mut self,
        job: &DrainReplicaJobRecord,
        state: &MetadataState,
        host_status: &MultiRaftHostStatus,
    ) -> Result<()> {
        let Some(current) = state.desired_placement(job.tablet_id) else {
            return Ok(());
        };
        let source_desired = current
            .replicas
            .iter()
            .any(|replica| replica.replica_id == job.source_replica_id);
        let replacement = job.replacement_node_id.zip(job.replacement_replica_id);
        match job.stage {
            DrainReplicaJobStage::Planned | DrainReplicaJobStage::ReplacementDesired
                if !source_desired =>
            {
                self.drain_jobs
                    .advance(job.key(), DrainReplicaJobStage::SourceRemovalDesired)?;
            }
            DrainReplicaJobStage::Planned => match replacement {
                Some((node_id, replica_id))
                    if !current.replicas.iter().any(|replica| {
                        replica.replica_id == replica_id && replica.node_id == node_id
                    }) =>
                {
                    let Some(selected) = self.select_replacement(state, current) else {
                        return Ok(());
                    };
                    if selected != (node_id, replica_id) {
                        return self.drain_jobs.replace_planned(DrainReplicaJobRecord {
                            replacement_node_id: Some(selected.0),
                            replacement_replica_id: Some(selected.1),
                            ..job.clone()
                        });
                    }
                    let mut next = current.clone();
                    next.placement_policy.replication_factor += 1;
                    next.replicas.push(DesiredReplica {
                        replica_id,
                        node_id,
                        role: DesiredReplicaRole::Voter,
                    });
                    next.replicas.sort_by_key(|replica| replica.replica_id);
                    self.submit_drain_placement(job, next);
                }
                _ => self
                    .drain_jobs
                    .advance(job.key(), DrainReplicaJobStage::ReplacementDesired)?,
            },
            DrainReplicaJobStage::ReplacementDesired => {
                if self.replacement_is_ready(job, current, host_status) {
                    let mut next = current.clone();
                    if replacement.is_some() {
                        next.placement_policy.replication_factor -= 1;
                    }
                    next.replicas
                        .retain(|replica| replica.replica_id != job.source_replica_id);
                    self.submit_drain_placement(job, next);
                }
            }
            DrainReplicaJobStage::SourceRemovalDesired => {
                if state.is_replica_retired(job.raft_group_id, job.source_replica_id) {
                    self.drain_jobs
                        .advance(job.key(), DrainReplicaJobStage::Retired)?;
                }
            }
            DrainReplicaJobStage::Retired => {
                let still_hosted = host_status.groups.iter().any(|group| {
                    group.identity.raft_group_id == job.raft_group_id
                        && group.identity.replica_id == job.source_replica_id
                });
                if !still_hosted {
                    self.drain_jobs
                        .advance(job.key(), DrainReplicaJobStage::Complete)?;
                }
            }
            DrainReplicaJobStage::Complete => {}
        }
        Ok(())
    }

    fn replacement_is_ready(
        &self,
        job: &DrainReplicaJobRecord,
        placement: &DesiredReplicaPlacement,
        host_status: &MultiRaftHostStatus,
    ) -> bool {
        host_status
            .groups
            .iter()
            .find(|group| {
                group.identity.raft_group_id == job.raft_group_id
                    && group.identity.replica_id == job.source_replica_id
            })
            .is_some_and(|group| {
                group.outgoing_voters.is_empty()
                    && placement.replicas.iter().all(|replica| {
                        replica.replica_id == job.source_replica_id
                            || replica.role != DesiredReplicaRole::Voter
                            || group.voters.contains(&replica.replica_id)
                    })
            })
    }

    fn reconcile_metadata_group_removal(
        &mut self,
        host: &mut MultiRaftHost<LocalWal>,
        state: &MetadataState,
        metadata_replica_to_node: &BTreeMap<ReplicaId, NodeId>,
    ) -> Result<()> {
        let Some(node) = state.node(self.config.node_id) else {
            return Ok(());
        };
        if node.lifecycle != NodeLifecycle::Decommissioning {
            return Ok(());
        }
        let Some(status) = host
            .status()
            .groups
            .into_iter()
            .find(|group| group.identity.raft_group_id == METADATA_RAFT_GROUP_ID)
        else {
            return Ok(());
        };
        let local_replica_id = status.identity.replica_id;
        let local_in_conf_state = status.voters.contains(&local_replica_id)
            || status.learners.contains(&local_replica_id)
            || status.outgoing_voters.contains(&local_replica_id);
        if !local_in_conf_state
            || !status.outgoing_voters.is_empty()
            || status.pending_conf_change_index.is_some()
            || status.voters.len() <= 1
        {
            return Ok(());
        }

        let active_voters = status
            .voters
            .iter()
            .filter(|replica_id| **replica_id != local_replica_id)
            .filter(|replica_id| {
                metadata_replica_to_node
                    .get(replica_id)
                    .and_then(|node_id| state.node(*node_id))
                    .is_some_and(|node| node.lifecycle == NodeLifecycle::Active)
            })
            .count();
        if active_voters <= (status.voters.len() - 1) / 2 {
            return Ok(());
        }

        let expected_version =
            status
                .conf_state_version
                .ok_or_else(|| Error::ProposalUnavailable {
                    reason: "metadata membership version is not published".into(),
                })?;
        self.submit_metadata_group_removal(local_replica_id, expected_version);
        Ok(())
    }

    fn submit_metadata_group_removal(&self, replica_id: ReplicaId, expected_version: u64) {
        let Some(metadata_control) = self.metadata_control.clone() else {
            return;
        };
        let key = (replica_id, expected_version);
        let mut pending = self
            .pending_metadata_membership_removals
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if !pending.insert(key) {
            return;
        }
        drop(pending);

        let pending_removals = Arc::clone(&self.pending_metadata_membership_removals);
        let _ = thread::Builder::new()
            .name("ragnordb-metadata-removal".to_string())
            .spawn(move || {
                let result = metadata_control.remove_metadata_replica(
                    replica_id,
                    expected_version,
                    Duration::from_secs(30),
                );
                if let Err(error) = result {
                    tracing::debug!(
                        replica_id = replica_id.0,
                        expected_version,
                        %error,
                        "metadata membership removal will be retried"
                    );
                }
                pending_removals
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .remove(&key);
            });
    }

    fn submit_drain_placement(
        &self,
        job: &DrainReplicaJobRecord,
        mut placement: DesiredReplicaPlacement,
    ) {
        let Some(metadata_control) = self.metadata_control.clone() else {
            return;
        };
        let pending_key = (job.raft_group_id, job.source_replica_id, 1);
        if !self
            .pending_drain_proposals
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(pending_key)
        {
            return;
        }
        placement.configuration_epoch += 1;
        placement
            .placement_policy
            .preferred_leader_nodes
            .retain(|node_id| *node_id != self.config.node_id);
        let pending_requests = Arc::clone(&self.pending_drain_proposals);
        let _ = thread::Builder::new()
            .name("ragnordb-drain-proposal".to_string())
            .spawn(move || {
                match metadata_control
                    .set_desired_replica_placement(placement, Duration::from_secs(2))
                {
                    Ok(MetadataApplyOutcome::Rejected(rejection)) => {
                        tracing::debug!(?rejection, "node-drain placement was rejected");
                        thread::sleep(PROPOSAL_RETRY_INTERVAL);
                    }
                    Ok(_) => {}
                    Err(error) => {
                        tracing::debug!(%error, "node-drain placement proposal will be retried");
                    }
                }
                pending_requests
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .remove(&pending_key);
            });
    }

    fn submit_node_retirement(&self) {
        let Some(metadata_control) = self.metadata_control.clone() else {
            return;
        };
        let pending_key = (RaftGroupId(0), ReplicaId(self.config.node_id.0), 4);
        let mut pending = self
            .pending_drain_proposals
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if !pending.insert(pending_key) {
            return;
        }
        let pending_requests = Arc::clone(&self.pending_drain_proposals);
        let node_id = self.config.node_id;
        let _ = thread::Builder::new()
            .name("ragnordb-drain-lifecycle".to_string())
            .spawn(move || {
                let result = [NodeLifecycle::Decommissioned, NodeLifecycle::Tombstoned]
                    .into_iter()
                    .try_for_each(|lifecycle| {
                        metadata_control
                            .set_node_lifecycle(node_id, lifecycle, Duration::from_secs(2))
                            .map(drop)
                    });
                let Err(error) = result else {
                    return;
                };
                tracing::debug!(%error, "node-drain lifecycle proposal will be retried");
                pending_requests
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .remove(&pending_key);
            });
    }

    pub(super) fn remove_decommissioned_voter(
        &self,
        host: &mut MultiRaftHost<LocalWal>,
        state: &MetadataState,
        status: &MultiRaftGroupStatus,
        replica_to_node: &BTreeMap<ReplicaId, NodeId>,
    ) -> Result<()> {
        let Some(expected_conf_state_version) = status.conf_state_version else {
            return Ok(());
        };
        if !status.outgoing_voters.is_empty()
            || status.pending_conf_change_index.is_some()
            || status.voters.len() <= 1
        {
            return Ok(());
        }
        let Some(replica_id) = status.voters.iter().copied().find(|replica_id| {
            *replica_id != status.identity.replica_id
                && replica_to_node
                    .get(replica_id)
                    .and_then(|node_id| state.node(*node_id))
                    .is_some_and(|node| {
                        !matches!(
                            node.lifecycle,
                            NodeLifecycle::Active | NodeLifecycle::Draining
                        )
                    })
        }) else {
            return Ok(());
        };
        let action = MetadataReconcileAction {
            metadata_configuration_epoch: 1,
            expected_conf_state_version,
            kind: MetadataReconcileActionKind::RemoveReplica { replica_id },
        };
        match host.propose_reconcile_action(status.identity.raft_group_id, action) {
            Ok(proposal) => send_outbound(&self.transport, proposal.outbound),
            Err(MultiRaftHostError::RecoveryRequired) => {
                return Err(host_error(MultiRaftHostError::RecoveryRequired));
            }
            Err(error) => tracing::debug!(%error, "voter removal will be retried"),
        }
        Ok(())
    }
}
