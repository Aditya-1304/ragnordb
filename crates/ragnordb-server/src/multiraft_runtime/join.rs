use super::*;

impl TabletLifecycleManager {
    pub(super) fn recover_replica_join(
        &mut self,
        host: &mut MultiRaftHost<LocalWal>,
        metadata: &MetadataRuntimeHandle,
        record: &JoiningReplicaRecord,
        active: bool,
    ) -> Result<()> {
        let identity = RaftReplicaIdentity::new(record.raft_group_id, record.replica_id)
            .map_err(|source| Error::Configuration(source.to_string()))?;
        if self.runtimes.contains_key(&identity)
            || matches!(
                record.lifecycle,
                JoiningReplicaLifecycle::Removed | JoiningReplicaLifecycle::Retired
            )
        {
            return Ok(());
        }
        let request = join_request_from_record(record);
        match self.admit_replica_join(host, metadata, self.config.node_id, &request, active, true) {
            Err(Error::ProposalUnavailable { reason }) => {
                tracing::debug!(reason, "joining replica recovery will be retried");
                Ok(())
            }
            result => result,
        }
    }

    /// Admit one post-bootstrap replica request on the host owner thread.
    ///
    /// Every node that receives the control-plane request installs the target
    /// route, while the target node additionally persists its joining lifetime
    /// and constructs the passive Ready owner. Consequently a leader cannot
    /// emit `AppendEntries` or a snapshot for a new replica until the target
    /// has a durable identity, route, WAL writer, and runtime.
    pub(super) fn admit_replica_join(
        &mut self,
        host: &mut MultiRaftHost<LocalWal>,
        metadata: &MetadataRuntimeHandle,
        source_node_id: NodeId,
        request: &ragnordb_common::proto::rpc::ReplicaJoinRequest,
        active: bool,
        recovery: bool,
    ) -> Result<()> {
        let cluster_id = request.cluster_id.as_str();
        let group_id = request
            .raft_group_id
            .map(ragnordb_common::ids::RaftGroupId::from_proto)
            .ok_or_else(|| Error::InvalidArgument("join request has no Raft group".into()))?;
        let tablet_id = request
            .tablet_id
            .map(ragnordb_common::ids::TabletId::from_proto)
            .ok_or_else(|| Error::InvalidArgument("join request has no tablet".into()))?;
        let replica_id = request
            .replica_id
            .map(ragnordb_common::ids::ReplicaId::from_proto)
            .ok_or_else(|| Error::InvalidArgument("join request has no replica".into()))?;
        let node_id = request
            .physical_node_id
            .map(ragnordb_common::ids::NodeId::from_proto)
            .ok_or_else(|| Error::InvalidArgument("join request has no physical node".into()))?;
        if cluster_id != self.config.cluster_id.as_deref().unwrap_or_default() {
            return Err(Error::Configuration(
                "joining request belongs to another cluster".to_string(),
            ));
        }
        let state = metadata.state_snapshot();
        if state.cluster_id() != Some(cluster_id) {
            return Err(Error::Configuration(
                "joining request does not match committed metadata cluster".to_string(),
            ));
        }
        if !recovery
            && state
                .node(node_id)
                .is_none_or(|node| node.lifecycle != NodeLifecycle::Active)
        {
            return Err(Error::ProposalUnavailable {
                reason: format!(
                    "joining target node {} is not an active metadata node",
                    node_id.0
                ),
            });
        }
        if source_node_id.0 == 0 || state.node(source_node_id).is_none() {
            return Err(Error::ProposalUnavailable {
                reason: format!(
                    "joining request source node {} is not a metadata node",
                    source_node_id.0
                ),
            });
        }
        if state.is_replica_retired(group_id, replica_id) {
            return Err(Error::InvalidArgument(format!(
                "replica {} of group {} is permanently retired",
                replica_id.0, group_id.0
            )));
        }
        let descriptor = state.tablet(tablet_id).ok_or_else(|| {
            Error::CorruptData(format!(
                "join request references unknown tablet {}",
                tablet_id.0
            ))
        })?;
        if descriptor.raft_group_id != group_id || descriptor.tablet_epoch != request.tablet_epoch {
            return Err(Error::StaleTabletEpoch {
                current_epoch: descriptor.tablet_epoch,
                expected_epoch: request.tablet_epoch,
            });
        }
        let placement = state.desired_placement(tablet_id).ok_or_else(|| {
            Error::CorruptData(format!("tablet {} has no desired placement", tablet_id.0))
        })?;
        let desired = placement
            .replicas
            .iter()
            .find(|replica| replica.replica_id == replica_id && replica.node_id == node_id);
        if desired.is_none() && !recovery {
            return Err(Error::ProposalUnavailable {
                reason: format!(
                    "replica {} on node {} is not in current desired placement",
                    replica_id.0, node_id.0
                ),
            });
        }
        if request.expected_current_conf_state_version == 0
            || request.committed_membership_version != request.expected_current_conf_state_version
        {
            return Err(Error::InvalidArgument(
                "join request has inconsistent membership witness version".to_string(),
            ));
        }
        let voters = request
            .voters
            .iter()
            .cloned()
            .map(ragnordb_common::ids::ReplicaId::from_proto)
            .collect::<std::collections::BTreeSet<_>>();
        let learners = request
            .learners
            .iter()
            .cloned()
            .map(ragnordb_common::ids::ReplicaId::from_proto)
            .collect::<std::collections::BTreeSet<_>>();
        let outgoing_voters = request
            .outgoing_voters
            .iter()
            .cloned()
            .map(ragnordb_common::ids::ReplicaId::from_proto)
            .collect::<std::collections::BTreeSet<_>>();
        if voters.len() != request.voters.len()
            || learners.len() != request.learners.len()
            || outgoing_voters.len() != request.outgoing_voters.len()
        {
            return Err(Error::InvalidArgument(
                "join request membership witness contains duplicate identities".to_string(),
            ));
        }
        let witness = JoiningMembershipWitness {
            version: request.committed_membership_version,
            voters,
            learners,
            outgoing_voters,
        };
        let witness_conf_state = witness.to_core()?;
        let witness = JoiningMembershipWitness::from_core(&witness_conf_state)?;

        if node_id != self.config.node_id {
            // Non-target nodes only install the route. The target persists its
            // Creating record first so a crash cannot leave an addressable
            // replica identity with no durable lifetime fence.
            self.transport
                .register_dynamic_route(group_id, replica_id, node_id)
                .map_err(|error| {
                    Error::Configuration(format!("register joining route: {error}"))
                })?;
            return Ok(());
        }

        let existing = self.joins.record(group_id, replica_id)?;
        let identity = RaftReplicaIdentity::new(group_id, replica_id)
            .map_err(|error| Error::Configuration(error.to_string()))?;
        if existing.is_none()
            && (witness.voters.contains(&replica_id) || witness.learners.contains(&replica_id))
        {
            if self.runtimes.contains_key(&identity) {
                return Ok(());
            }
            let recovery_failed = |reason: String| Error::RecoveryFailed { reason };
            let store = FileBootstrapStore::open(self.config.data_dir.join("raft-bootstrap"))
                .map_err(|source| recovery_failed(source.to_string()))?;
            let bootstrapped = load_durable_group_bootstrap(&store, group_id)
                .map_err(|source| recovery_failed(source.to_string()))?
                .is_some();
            if bootstrapped || self.recovered.replica(identity).is_some() {
                return Err(Error::ProposalUnavailable {
                    reason: format!(
                        "replica {} of group {} already has local state",
                        replica_id.0, group_id.0
                    ),
                });
            }
        }
        if existing.as_ref().is_some_and(|record| {
            matches!(
                record.lifecycle,
                JoiningReplicaLifecycle::Removed | JoiningReplicaLifecycle::Retired
            )
        }) {
            return Err(Error::InvalidArgument(format!(
                "replica {} of group {} has a terminal joining lifetime",
                replica_id.0, group_id.0
            )));
        }
        let record = match existing {
            Some(record) => record,
            None => {
                let record = JoiningReplicaRecord {
                    cluster_id: cluster_id.to_string(),
                    raft_group_id: group_id,
                    tablet_id,
                    tablet_epoch: descriptor.tablet_epoch,
                    replica_id,
                    physical_node_id: node_id,
                    expected_current_conf_state_version: request
                        .expected_current_conf_state_version,
                    committed_membership_witness: witness,
                    lifecycle: JoiningReplicaLifecycle::Creating,
                };
                self.joins.ensure(record.clone())?;
                record
            }
        };
        if record.tablet_epoch != descriptor.tablet_epoch || record.physical_node_id != node_id {
            return Err(Error::InvalidArgument(format!(
                "joining replica {} of group {} conflicts with its existing lifetime",
                replica_id.0, group_id.0
            )));
        }
        let witness_conf_state = record.committed_membership_witness.to_core()?;

        let local_record = LocalReplicaRecord::new(
            group_id,
            replica_id,
            tablet_id,
            descriptor.table_id,
            descriptor.tablet_epoch,
            ReplicaLifecycle::Creating,
        );
        self.registry.ensure_replica(local_record)?;

        // All configured voters learn the dynamic route. This is deliberately
        // separate from target materialization: a later leader must still be
        // able to send to the learner after leadership changes.
        self.transport
            .register_dynamic_route(group_id, replica_id, node_id)
            .map_err(|error| Error::Configuration(format!("register joining route: {error}")))?;

        if self.runtimes.contains_key(&identity) {
            self.joins.advance(
                group_id,
                replica_id,
                JoiningReplicaLifecycle::RouteRegistered,
            )?;
            if request.require_caught_up {
                self.verify_join_caught_up(identity, request.leader_commit_index)?;
                self.joins.advance(
                    group_id,
                    replica_id,
                    JoiningReplicaLifecycle::ReadyToPromote,
                )?;
            }
            return Ok(());
        }
        if self
            .runtimes
            .keys()
            .any(|existing| existing.raft_group_id == group_id)
        {
            return Err(Error::ProposalUnavailable {
                reason: format!(
                    "node {} still hosts another lifetime of group {}",
                    self.config.node_id.0, group_id.0
                ),
            });
        }

        let durability_gate = self
            .database
            .try_lock()
            .map_err(|_| Error::ProposalUnavailable {
                reason: "database is busy during replica join".into(),
            })?
            .durability_gate();
        let group_wal = if active {
            host.issue_group_writer_after_activation(identity)
                .map_err(host_error)?
        } else {
            host.issue_group_writer(identity).map_err(host_error)?
        };
        let retention_writer = group_wal.clone();
        let group_transport = self
            .transport
            .register_dynamic_group(group_id, replica_id, node_id)
            .map_err(|error| {
                Error::Configuration(format!("register joining group route: {error}"))
            })?;
        let snapshot_endpoint = self
            .snapshot_transport
            .register_dynamic_group(group_id, replica_id, self.snapshot_store.clone())
            .map_err(|error| {
                Error::Configuration(format!("register joining snapshot route: {error}"))
            })?;
        let target = TabletSnapshotInstallTarget {
            cluster_id: self.config.cluster_id.clone().unwrap_or_default(),
            raft_group_id: group_id,
            replica_id,
            tablet_id,
            table_id: descriptor.table_id,
            tablet_epoch: descriptor.tablet_epoch,
        };
        let runtime = ReplicatedTabletRuntime::start_hosted_joining_tablet_from_shared_recovery(
            &self.config,
            self.wal.clone(),
            self.database.clone(),
            replica_id,
            witness_conf_state,
            target,
            group_wal,
            group_transport,
            self.snapshot_store.clone(),
            self.snapshot_work.clone(),
            snapshot_endpoint,
            &self.recovered,
            self.start_gate.clone(),
            self.reactors.clone(),
            Some(durability_gate),
            self.memtable_budget.clone(),
        )?;
        let recovered = self.recovered.replica(identity).is_some();
        if active {
            host.register_active_group(Box::new(runtime.hosted_group()))
                .map_err(host_error)?;
        } else if recovered {
            host.register_recovered_group(Box::new(runtime.hosted_group()))
                .map_err(host_error)?;
        } else {
            host.register_new_group(Box::new(runtime.hosted_group()))
                .map_err(host_error)?;
        }
        self.runtimes.insert(identity, runtime);
        self.tablet_handles
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(group_id, self.runtimes[&identity].handle());
        self.writers.insert(identity, retention_writer);
        self.joins.advance(
            group_id,
            replica_id,
            JoiningReplicaLifecycle::RouteRegistered,
        )?;
        if request.require_caught_up {
            self.verify_join_caught_up(identity, request.leader_commit_index)?;
            self.joins.advance(
                group_id,
                replica_id,
                JoiningReplicaLifecycle::ReadyToPromote,
            )?;
        }
        Ok(())
    }

    fn verify_join_caught_up(
        &self,
        identity: RaftReplicaIdentity,
        leader_commit: u64,
    ) -> Result<()> {
        let status = self
            .runtimes
            .get(&identity)
            .ok_or_else(|| Error::ProposalUnavailable {
                reason: "joining runtime is not materialized".to_string(),
            })?
            .handle()
            .status();
        if status.runtime_error.is_some()
            || status.snapshot_install_pending
            || status.replica_in_conf_state != Some(true)
            || status.applied_index < raft::types::promotion_floor(leader_commit)
        {
            return Err(Error::ProposalUnavailable {
                reason: format!(
                    "joining replica {} is not locally caught up: applied={}, commit={}, snapshot_pending={}, in_conf_state={:?}",
                    identity.replica_id.0,
                    status.applied_index,
                    leader_commit,
                    status.snapshot_install_pending,
                    status.replica_in_conf_state,
                ),
            });
        }
        Ok(())
    }
}
