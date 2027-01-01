use super::*;
use ragnordb_common::metadata_codec::PartitionSpec;
use ragnordb_storage::lsm::TabletRange;
use ragnordb_tablet::command::TABLET_EPOCH_SESSION;

/// Owns metadata-driven tablet reactor registrations for the lifetime of the node host.
///
/// The metadata Raft state machine is the placement authority; this controller
/// only materializes replicas assigned to the local physical node. Every
/// identity is persisted as `Creating` before bootstrap. Recovered lifetimes
/// are promoted to `Active` after their Ready owner is registered; a fresh
/// group can remain `Creating` until it has emitted a recovery-visible WAL
/// frontier. The map of runtime guards is also the in-process idempotency
/// fence: a committed metadata replay cannot spawn a second reactor owner for the
/// same replica lifetime.
pub(super) struct TabletLifecycleManager {
    pub(super) config: NodeConfig,
    pub(super) wal: LocalWal,
    pub(super) database: SharedLocalDatabase,
    pub(super) transport: NodeRaftTransport,
    pub(super) snapshot_store: Arc<FileTabletSnapshotStore>,
    pub(super) snapshot_work: SnapshotWorkController,
    pub(super) snapshot_transport: NodeSnapshotTransport,
    pub(super) registry: LocalReplicaRegistry,
    pub(super) joins: JoiningReplicaRegistry,
    pub(super) recovered: RecoveredRaftStorage,
    pub(super) start_gate: Arc<AtomicBool>,
    pub(super) reactors: Arc<FixedReactorSet>,
    pub(super) memtable_budget: ragnordb_storage::lsm::NodeMemtableBudget,
    pub(super) runtimes: BTreeMap<RaftReplicaIdentity, ReplicatedTabletRuntime>,
    /// Retention handles outlive a detached runtime until its safe WAL floor
    /// has been published. Keeping them here also makes interrupted cleanup
    /// restartable without reopening a second writer for the same identity.
    pub(super) writers: BTreeMap<RaftReplicaIdentity, NodeRaftWalHandle<LocalWal>>,
    pub(super) tablet_handles: SharedTabletHandleRegistry,
    pub(super) pending_retirements: Arc<Mutex<BTreeSet<(RaftGroupId, ReplicaId)>>>,
    join_retry_at: BTreeMap<RaftGroupId, Instant>,
    announce_retry_at: BTreeMap<(RaftGroupId, ReplicaId), Instant>,
    pub(super) cleaned_retirements: BTreeSet<RaftReplicaIdentity>,
    pub(super) bootstrap_store: FileBootstrapStore,
    pub(super) bootstraps: BTreeMap<RaftGroupId, RaftGroupBootstrap>,
    pub(super) drain_jobs: DrainJobRegistry,
    pub(super) metadata_control: Option<MetadataProposalClient>,
    pub(super) pending_drain_proposals: Arc<Mutex<BTreeSet<(RaftGroupId, ReplicaId, u8)>>>,
    pub(super) pending_metadata_membership_removals: Arc<Mutex<BTreeSet<(ReplicaId, u64)>>>,
}

impl TabletLifecycleManager {
    #[allow(clippy::too_many_arguments)]
    pub(super) fn new(
        config: NodeConfig,
        wal: LocalWal,
        database: SharedLocalDatabase,
        transport: NodeRaftTransport,
        snapshot_store: Arc<FileTabletSnapshotStore>,
        snapshot_work: SnapshotWorkController,
        snapshot_transport: NodeSnapshotTransport,
        registry: LocalReplicaRegistry,
        joins: JoiningReplicaRegistry,
        recovered: RecoveredRaftStorage,
        start_gate: Arc<AtomicBool>,
        reactors: Arc<FixedReactorSet>,
        memtable_budget: ragnordb_storage::lsm::NodeMemtableBudget,
        tablet_handles: SharedTabletHandleRegistry,
    ) -> Result<Self> {
        let cluster_id = config.cluster_id.as_deref().ok_or_else(|| {
            Error::Configuration("drain jobs require a configured cluster ID".to_string())
        })?;
        let drain_jobs =
            DrainJobRegistry::open(config.data_dir.join("node-drain-jobs.json"), cluster_id)?;
        let bootstrap_store = FileBootstrapStore::open(config.data_dir.join("raft-bootstrap"))
            .map_err(|source| Error::RecoveryFailed {
                reason: source.to_string(),
            })?;
        Ok(Self {
            config,
            wal,
            database,
            transport,
            snapshot_store,
            snapshot_work,
            snapshot_transport,
            registry,
            joins,
            recovered,
            start_gate,
            reactors,
            memtable_budget,
            runtimes: BTreeMap::new(),
            writers: BTreeMap::new(),
            tablet_handles,
            pending_retirements: Arc::default(),
            join_retry_at: BTreeMap::new(),
            announce_retry_at: BTreeMap::new(),
            cleaned_retirements: BTreeSet::new(),
            bootstrap_store,
            bootstraps: BTreeMap::new(),
            drain_jobs,
            metadata_control: None,
            pending_drain_proposals: Arc::new(Mutex::new(BTreeSet::new())),
            pending_metadata_membership_removals: Arc::new(Mutex::new(BTreeSet::new())),
        })
    }

    pub(super) fn install_metadata_control(&mut self, metadata_control: MetadataProposalClient) {
        self.metadata_control = Some(metadata_control);
    }

    fn publish_resources(&self) {
        let unflushed = self.memtable_budget.used_bytes();
        crate::metrics::gauge_set("ragnordb_memory_memtable_used_bytes", unflushed as f64);
        let Some(store) = self.memtable_budget.table_store() else {
            return;
        };
        let disk = store.disk();
        let previous = disk.state();
        if let Err(error) = disk.refresh(unflushed as u64) {
            tracing::warn!(error = %error, "free disk space could not be read");
        }
        let state = disk.state();
        if state != previous {
            tracing::warn!(
                previous = previous.as_str(),
                state = state.as_str(),
                available_bytes = disk.available(),
                "node disk state changed"
            );
        }
        crate::metrics::gauge_set("ragnordb_disk_available_bytes", disk.available() as f64);
        crate::metrics::gauge_set("ragnordb_disk_reserved_bytes", disk.reserved() as f64);
        crate::metrics::gauge_set("ragnordb_disk_state", f64::from(state as u8));
    }

    /// Materialize all currently desired local tablet replicas.
    ///
    /// Startup calls this while the host is still registering recovered
    /// identities. Subsequent calls run on the host owner thread after
    /// metadata apply and use the active-registration APIs. A failure is
    /// returned to the host loop rather than silently leaving metadata ahead
    /// of the local durable execution state.
    pub(super) fn reconcile(
        &mut self,
        host: &mut MultiRaftHost<LocalWal>,
        metadata: &MetadataRuntimeHandle,
        active: bool,
    ) -> Result<()> {
        self.publish_resources();
        for (identity, runtime) in &self.runtimes {
            let status = runtime.handle().status();
            let key = LocalReplicaKey {
                raft_group_id: identity.raft_group_id,
                replica_id: identity.replica_id,
            };
            let snapshot_frontier = (status.snapshot_index > 0 && status.snapshot_term > 0)
                .then(|| DurableFrontier::new(status.snapshot_index, status.snapshot_term));
            let apply_frontier = (status.applied_index > 0 && status.applied_term > 0)
                .then(|| DurableFrontier::new(status.applied_index, status.applied_term));
            let existing = self.registry.record(key)?.ok_or_else(|| {
                Error::CorruptData(format!(
                    "tablet runtime {:?} has no local registry record",
                    identity
                ))
            })?;
            // Applied indexes advance on every Raft entry. Persisting that
            // diagnostic frontier on every host turn rewrites and fsyncs the
            // complete registry JSON in the steady state. Snapshot creation
            // is the coarse durability checkpoint: retain the last applied
            // frontier in the registry only when a newer durable snapshot
            // boundary is observed.
            let snapshot_checkpoint =
                snapshot_frontier.filter(|frontier| existing.snapshot_frontier != Some(*frontier));
            if snapshot_checkpoint.is_some() {
                self.registry.update_frontiers(
                    key,
                    snapshot_checkpoint,
                    apply_frontier.or(existing.apply_frontier),
                )?;
            }
            if status.last_log_index > 0 || status.applied_index > 0 {
                self.registry.mark_active(key)?;
            }
            if let Some(join) = self
                .joins
                .record(identity.raft_group_id, identity.replica_id)?
            {
                match (join.lifecycle, status.replica_in_conf_state) {
                    (
                        JoiningReplicaLifecycle::Creating
                        | JoiningReplicaLifecycle::RouteRegistered,
                        Some(false),
                    ) if status
                        .last_removed_replica
                        .is_none_or(|(removed, ..)| removed != identity.replica_id.0) => {}
                    (
                        JoiningReplicaLifecycle::Creating
                        | JoiningReplicaLifecycle::RouteRegistered
                        | JoiningReplicaLifecycle::AddLearnerCommitted
                        | JoiningReplicaLifecycle::CatchingUp
                        | JoiningReplicaLifecycle::ReadyToPromote,
                        Some(false),
                    ) => {
                        // A committed removal is the only transition that can
                        // move a live join lifetime to Removed. Retain the
                        // record until metadata records the exact removal
                        // proof and the tombstone cleanup completes.
                        self.joins.advance(
                            join.raft_group_id,
                            join.replica_id,
                            JoiningReplicaLifecycle::Removed,
                        )?;
                    }
                    (_, Some(true)) => {
                        if status.learners.contains(&identity.replica_id.0) {
                            self.joins.advance(
                                join.raft_group_id,
                                join.replica_id,
                                JoiningReplicaLifecycle::AddLearnerCommitted,
                            )?;
                            if status.applied_index < status.commit_index
                                || status.snapshot_install_pending
                                || status.runtime_error.is_some()
                            {
                                self.joins.advance(
                                    join.raft_group_id,
                                    join.replica_id,
                                    JoiningReplicaLifecycle::CatchingUp,
                                )?;
                            }
                        }
                        if status.applied_index >= status.commit_index
                            && !status.snapshot_install_pending
                            && status.runtime_error.is_none()
                        {
                            self.joins.advance(
                                join.raft_group_id,
                                join.replica_id,
                                JoiningReplicaLifecycle::ReadyToPromote,
                            )?;
                        }
                    }
                    _ => {}
                }
            }
        }

        let state = metadata.state_snapshot();
        if let Some(store) = self.memtable_budget.table_store() {
            store.advance_gc_safe_point(state.gc_safe_point());
        }
        if state.cluster_id() != Some(self.config.cluster_id.as_deref().unwrap_or_default()) {
            return Ok(());
        }

        self.reconcile_retired(host, &state, active)?;

        // A placement edit can remove a local dynamic replica before the
        // committed RemoveReplica entry reaches it. If its recovered WAL
        // still contains that lifetime, materialize it from the durable join
        // witness so it can apply the removal and expose the exact proof.
        for record in self.joins.records()? {
            if record.physical_node_id != self.config.node_id
                || matches!(
                    record.lifecycle,
                    JoiningReplicaLifecycle::Removed | JoiningReplicaLifecycle::Retired
                )
            {
                continue;
            }
            let identity = RaftReplicaIdentity::new(record.raft_group_id, record.replica_id)
                .map_err(|source| Error::Configuration(source.to_string()))?;
            if self.recovered.replica(identity).is_none()
                || state.is_replica_retired(record.raft_group_id, record.replica_id)
            {
                continue;
            }
            let desired_contains_lifetime =
                state
                    .desired_placement(record.tablet_id)
                    .is_some_and(|placement| {
                        placement.replicas.iter().any(|replica| {
                            replica.replica_id == record.replica_id
                                && replica.node_id == record.physical_node_id
                        })
                    });
            if desired_contains_lifetime {
                continue;
            }
            self.recover_replica_join(host, metadata, &record, active)?;
        }

        let descriptors = state.tablets().cloned().collect::<Vec<_>>();
        for descriptor in descriptors {
            let Some(placement) = state.desired_placement(descriptor.tablet_id).cloned() else {
                return Err(Error::CorruptData(format!(
                    "tablet {} has no desired replica placement",
                    descriptor.tablet_id.0
                )));
            };
            if placement.configuration_epoch != 1 {
                for replica in &placement.replicas {
                    if let Err(error) = self.transport.register_dynamic_route(
                        descriptor.raft_group_id,
                        replica.replica_id,
                        replica.node_id,
                    ) {
                        tracing::warn!(%error, "tablet replica route was not registered");
                    }
                }
            }
            if let (Some(store), PartitionSpec::Range { start_key, end_key }) =
                (self.memtable_budget.table_store(), &descriptor.partition)
                && let Some(local) = placement
                    .replicas
                    .iter()
                    .find(|replica| replica.node_id == self.config.node_id)
            {
                store.set_range(
                    descriptor.raft_group_id,
                    local.replica_id,
                    TabletRange {
                        start_key: start_key.clone(),
                        end_key: end_key.clone(),
                        epoch: descriptor.tablet_epoch,
                        epoch_session: TABLET_EPOCH_SESSION,
                        exact: state.tablet_merge(descriptor.tablet_id).is_some(),
                    },
                );
            }
            let requested_bootstrap = metadata_tablet_bootstrap(
                self.config.cluster_id.as_deref().unwrap_or_default(),
                &descriptor,
                &placement,
            )?;
            let bootstrap = match self.bootstraps.get(&descriptor.raft_group_id) {
                Some(bootstrap) => Some(bootstrap.clone()),
                None => {
                    let loaded = load_durable_group_bootstrap(
                        &self.bootstrap_store,
                        descriptor.raft_group_id,
                    )
                    .map_err(|source| Error::RecoveryFailed {
                        reason: source.to_string(),
                    })?;
                    if let Some(bootstrap) = &loaded {
                        self.bootstraps
                            .insert(descriptor.raft_group_id, bootstrap.clone());
                    }
                    loaded
                }
            };

            let desired_local = placement
                .replicas
                .iter()
                .find(|replica| replica.node_id == self.config.node_id);
            let durable_local_replica = bootstrap
                .as_ref()
                .and_then(|bootstrap| bootstrap.replica_on_node(self.config.node_id));

            // A later placement epoch may assign this physical node a new
            // replica lifetime. Such a lifetime is admitted only through the
            // durable join registry; it must never be represented by editing
            // the immutable initial bootstrap.
            if let Some(desired_local) = desired_local {
                let dynamic_join = self
                    .joins
                    .record(descriptor.raft_group_id, desired_local.replica_id)?;
                if durable_local_replica != Some(desired_local.replica_id) {
                    if let Some(record) = dynamic_join {
                        self.recover_replica_join(host, metadata, &record, active)?;
                        continue;
                    }
                    if durable_local_replica.is_none()
                        && placement.configuration_epoch != 1
                        && let Some(seed) = self
                            .snapshot_store
                            .latest_snapshot(
                                descriptor.raft_group_id,
                                desired_local.replica_id,
                                descriptor.tablet_id,
                            )
                            .map_err(|error| Error::RecoveryFailed {
                                reason: error.to_string(),
                            })?
                    {
                        let conf_state = seed.metadata.conf_state;
                        let record = JoiningReplicaRecord {
                            cluster_id: self.config.cluster_id.clone().unwrap_or_default(),
                            raft_group_id: descriptor.raft_group_id,
                            tablet_id: descriptor.tablet_id,
                            tablet_epoch: INITIAL_TABLET_EPOCH,
                            replica_id: desired_local.replica_id,
                            physical_node_id: self.config.node_id,
                            expected_current_conf_state_version: conf_state.configuration_version,
                            committed_membership_witness: JoiningMembershipWitness {
                                version: conf_state.configuration_version,
                                voters: conf_state.voters.into_iter().collect(),
                                learners: conf_state.learners.into_iter().collect(),
                                outgoing_voters: conf_state.outgoing_voters.into_iter().collect(),
                            },
                            lifecycle: JoiningReplicaLifecycle::Creating,
                        };
                        self.joins.ensure(record.clone())?;
                        self.recover_replica_join(host, metadata, &record, active)?;
                        continue;
                    }
                    if durable_local_replica.is_some() || placement.configuration_epoch != 1 {
                        continue;
                    }
                }
            } else if let Some(local_replica_id) = durable_local_replica {
                let identity = RaftReplicaIdentity::new(descriptor.raft_group_id, local_replica_id)
                    .map_err(|source| Error::Configuration(source.to_string()))?;
                let still_committed = self.runtimes.contains_key(&identity)
                    || self
                        .recovered
                        .replica(identity)
                        .and_then(|replica| replica.conf_state())
                        .is_some_and(|conf_state| {
                            conf_state.contains(
                                local_replica_id
                                    .to_raft()
                                    .expect("validated bootstrap replica IDs are non-zero"),
                            )
                        });
                if !still_committed {
                    // The committed removal proof may already be visible in
                    // recovered ConfState while metadata retirement is still
                    // propagating. The later retirement pass owns cleanup.
                    continue;
                }
            } else {
                continue;
            }
            // Once written, the initial bootstrap is immutable historical
            // authority. New desired members are handled by the join record
            // above and by committed ConfState transitions; they must not make
            // this original file appear to have changed.
            let bootstrap = bootstrap.unwrap_or(requested_bootstrap);

            let local_replica_id =
                bootstrap
                    .replica_on_node(self.config.node_id)
                    .ok_or_else(|| {
                        Error::Configuration(format!(
                            "tablet group {} has no local replica assignment",
                            descriptor.raft_group_id.0
                        ))
                    })?;
            if desired_local.is_some_and(|desired| desired.replica_id != local_replica_id) {
                return Err(Error::RecoveryFailed {
                    reason: format!(
                        "metadata placement for tablet {} disagrees with durable local replica {}",
                        descriptor.tablet_id.0, local_replica_id.0
                    ),
                });
            }

            // SQL executes CREATE TABLE while holding the database owner lock
            // and waits for metadata apply. Do not start a tablet reactor from
            // that same critical section: a non-blocking probe lets the
            // metadata response complete, after which the next host turn can
            // safely install the local storage mirror.
            let durability_gate = match self.database.try_lock() {
                Ok(database) => database.durability_gate(),
                Err(_) => continue,
            };

            // From this point onward construction uses the already-acquired
            // gate, so the ordinary SQL owner-lock race cannot leave an issued
            // writer or transport route behind a failed retry. Any later
            // error is a durable/configuration failure and is intentionally
            // surfaced to the host instead of being retried against unknown
            // state.

            let identity = RaftReplicaIdentity::new(descriptor.raft_group_id, local_replica_id)
                .map_err(|source| Error::Configuration(source.to_string()))?;
            if self.runtimes.contains_key(&identity) {
                continue;
            }

            let record = LocalReplicaRecord::new(
                descriptor.raft_group_id,
                local_replica_id,
                descriptor.tablet_id,
                descriptor.table_id,
                INITIAL_TABLET_EPOCH,
                ReplicaLifecycle::Creating,
            );
            self.registry.ensure_replica(record)?;

            let group_wal = if active {
                host.issue_group_writer_after_activation(identity)
                    .map_err(host_error)?
            } else {
                host.issue_group_writer(identity).map_err(host_error)?
            };
            let retention_writer = group_wal.clone();
            let group_transport = self
                .transport
                .register_group(&bootstrap)
                .map_err(|source| {
                    Error::Configuration(format!("register tablet Raft transport: {source}"))
                })?;
            let snapshot_endpoint = self
                .snapshot_transport
                .register_group(
                    descriptor.raft_group_id,
                    local_replica_id,
                    self.snapshot_store.clone(),
                )
                .map_err(|source| {
                    Error::Configuration(format!("register tablet snapshot route: {source}"))
                })?;
            let target = TabletSnapshotInstallTarget {
                cluster_id: self.config.cluster_id.clone().unwrap_or_default(),
                raft_group_id: descriptor.raft_group_id,
                replica_id: local_replica_id,
                tablet_id: descriptor.tablet_id,
                table_id: descriptor.table_id,
                tablet_epoch: INITIAL_TABLET_EPOCH,
            };
            // Materialize the replicated tablet state machine without
            // reacquiring the SQL owner lock while CREATE TABLE completes.
            // The gateway reads this runtime through the shared handle registry
            // after the lifecycle owner has registered the group.
            let runtime = ReplicatedTabletRuntime::start_hosted_tablet_from_shared_recovery(
                &self.config,
                self.wal.clone(),
                self.database.clone(),
                bootstrap,
                target,
                group_wal,
                group_transport,
                self.snapshot_store.clone(),
                self.snapshot_work.clone(),
                snapshot_endpoint,
                &self.recovered,
                self.start_gate.clone(),
                self.reactors.clone(),
                false,
                Some(durability_gate),
                self.memtable_budget.clone(),
            )?;
            let recovered = self.recovered.replica(identity).is_some();
            let hosted_group = Box::new(runtime.hosted_group());
            if active {
                host.register_active_group(hosted_group)
                    .map_err(host_error)?;
            } else if recovered {
                host.register_recovered_group(hosted_group)
                    .map_err(host_error)?;
            } else {
                host.register_new_group(hosted_group).map_err(host_error)?;
            }
            // A freshly bootstrapped Raft group may have an empty initial
            // Ready generation and therefore no shared-WAL record yet. Keep
            // its durable intent in `Creating` until the first recovery-visible
            // frontier exists; this lets restart replay the exact bootstrap
            // authority without falsely claiming an active WAL lifetime.
            if recovered {
                self.registry.mark_active(LocalReplicaKey {
                    raft_group_id: identity.raft_group_id,
                    replica_id: identity.replica_id,
                })?;
            }
            self.runtimes.insert(identity, runtime);
            self.tablet_handles
                .write()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .insert(identity.raft_group_id, self.runtimes[&identity].handle());
            self.writers.insert(identity, retention_writer);
        }
        Ok(())
    }

    /// Execute at most one fresh metadata-to-Raft membership transition for
    /// each local leader. The target-preparation RPC is repeated from the
    /// current observation on every pass, so route loss, leadership changes,
    /// and desired-placement edits naturally produce a retry/replan rather
    /// than applying a stale action.
    fn announce_silent_members(
        &mut self,
        replica_join_rpc: &ReplicaJoinRpcClient,
        descriptor: &TabletDescriptor,
        desired: &ragnordb_common::metadata_codec::DesiredReplicaPlacement,
        status: &MultiRaftGroupStatus,
    ) {
        if desired.configuration_epoch == 1 || !status.outgoing_voters.is_empty() {
            return;
        }
        let group_id = status.identity.raft_group_id;
        for replica in &desired.replicas {
            let key = (group_id, replica.replica_id);
            let silent = replica.node_id != self.config.node_id
                && (status.voters.contains(&replica.replica_id)
                    || status.learners.contains(&replica.replica_id))
                && status
                    .replica_match_indices
                    .iter()
                    .any(|(id, matched)| *id == replica.replica_id && *matched == 0);
            if !silent {
                self.announce_retry_at.remove(&key);
                continue;
            }
            let now = Instant::now();
            if self.announce_retry_at.get(&key).is_some_and(|at| now < *at) {
                continue;
            }
            self.announce_retry_at
                .insert(key, now + Duration::from_secs(1));
            let request = join_request_from_status(
                self.config.cluster_id.as_deref().unwrap_or_default(),
                descriptor,
                status,
                replica.replica_id,
                replica.node_id,
                false,
            );
            if let Err(error) = replica_join_rpc.announce(replica.node_id, request) {
                tracing::debug!(%error, "silent replica was not announced");
            }
        }
    }

    pub(super) fn reconcile_membership(
        &mut self,
        host: &mut MultiRaftHost<LocalWal>,
        metadata: &MetadataRuntimeHandle,
        replica_join_rpc: &ReplicaJoinRpcClient,
        metadata_replica_to_node: &BTreeMap<ReplicaId, NodeId>,
    ) -> Result<()> {
        let state = metadata.state_snapshot();
        if state.cluster_id() != Some(self.config.cluster_id.as_deref().unwrap_or_default()) {
            return Ok(());
        }
        let host_status = host.status();
        for group_status in host_status.groups {
            if group_status.role != Some(ragnordb_multiraft::host::MultiRaftRole::Leader) {
                continue;
            }
            if group_status.identity.raft_group_id == TABLET_RAFT_GROUP_ID {
                self.remove_decommissioned_voter(
                    host,
                    &state,
                    &group_status,
                    metadata_replica_to_node,
                )?;
                continue;
            }
            let Some(descriptor) = state.tablet_for_raft_group(group_status.identity.raft_group_id)
            else {
                continue;
            };
            let Some(desired) = state.desired_placement(descriptor.tablet_id).cloned() else {
                continue;
            };
            self.announce_silent_members(replica_join_rpc, descriptor, &desired, &group_status);
            if let Some((removed_replica, _, _, _)) = group_status.last_removed_replica
                && !state.is_replica_retired(group_status.identity.raft_group_id, removed_replica)
            {
                // Keep one removal proof outstanding per group. The Raft
                // core exposes the latest exact removal tuple; proposing a
                // second removal before metadata durably records this one
                // could overwrite the only proof needed to retire the first
                // local lifetime after a crash.
                continue;
            }
            let observed = status_conf_state(&group_status)?;
            let action = match ragnordb_multiraft::meta::next_reconcile_action(&desired, &observed)
            {
                Ok(Some(action)) => action,
                Ok(None)
                | Err(ragnordb_multiraft::meta::MetadataReconcileError::JointConsensusInProgress) =>
                {
                    continue;
                }
                Err(error) => return Err(Error::Configuration(error.to_string())),
            };
            let mut target_prepared = BTreeMap::new();
            let mut target_snapshot_pending = BTreeMap::new();
            let mut target_quarantined = BTreeMap::new();
            let mut target_apply_indices = BTreeMap::new();

            let target = match &action.kind {
                MetadataReconcileActionKind::AddLearner {
                    replica_id,
                    node_id,
                }
                | MetadataReconcileActionKind::PromoteLearner {
                    replica_id,
                    node_id,
                } => Some((*replica_id, *node_id)),
                MetadataReconcileActionKind::RemoveReplica { .. } => None,
            };
            if let Some((target_replica, target_node)) = target {
                let require_caught_up = matches!(
                    &action.kind,
                    MetadataReconcileActionKind::PromoteLearner { .. }
                );
                let request = join_request_from_status(
                    self.config.cluster_id.as_deref().unwrap_or_default(),
                    descriptor,
                    &group_status,
                    target_replica,
                    target_node,
                    require_caught_up,
                );
                let group_id = group_status.identity.raft_group_id;
                if self
                    .join_retry_at
                    .get(&group_id)
                    .is_some_and(|retry_at| Instant::now() < *retry_at)
                {
                    continue;
                }
                let started_at = Instant::now();
                let result = if target_node == self.config.node_id {
                    self.admit_replica_join(host, metadata, target_node, &request, true, false)
                } else {
                    replica_join_rpc.prepare(target_node, request, Duration::from_millis(250))
                };
                let prepared = result.is_ok();
                if let Err(error) = result {
                    tracing::debug!(%error, "joining replica is not prepared");
                    let backoff = (started_at.elapsed() * 4).max(TICK_INTERVAL);
                    self.join_retry_at
                        .insert(group_id, Instant::now() + backoff);
                } else {
                    self.join_retry_at.remove(&group_id);
                }
                target_prepared.insert(target_replica, prepared);
                target_snapshot_pending.insert(target_replica, false);
                target_quarantined.insert(target_replica, !prepared);
                if prepared && require_caught_up {
                    target_apply_indices.insert(target_replica, group_status.commit_index);
                }
            }

            let observation = MembershipObservation {
                desired,
                observed,
                local_replica_id: group_status.identity.replica_id,
                leader_replica_id: group_status.leader_replica_id,
                commit_index: group_status.commit_index,
                replica_match_indices: group_status.replica_match_indices.iter().copied().collect(),
                target_apply_indices,
                target_prepared,
                target_snapshot_pending,
                target_quarantined,
                same_replica_lifetime: group_status
                    .voters
                    .iter()
                    .chain(group_status.learners.iter())
                    .copied()
                    .map(|replica_id| {
                        (
                            replica_id,
                            !state.is_replica_retired(
                                group_status.identity.raft_group_id,
                                replica_id,
                            ),
                        )
                    })
                    .collect(),
            };
            // Remote preparation can take long enough for metadata placement
            // or node lifecycle to change. Re-read both authorities before
            // proposing; the host performs the final ConfState-version check.
            let latest_state = metadata.state_snapshot();
            if latest_state.tablet(descriptor.tablet_id) != Some(descriptor)
                || latest_state.desired_placement(descriptor.tablet_id)
                    != Some(&observation.desired)
                || target.is_some_and(|(_, node_id)| {
                    latest_state
                        .node(node_id)
                        .is_none_or(|node| node.lifecycle != NodeLifecycle::Active)
                })
            {
                continue;
            }
            match plan_membership_reconciliation(&observation)
                .map_err(|error| Error::Configuration(error.to_string()))?
            {
                MembershipDecision::Action(action) => {
                    match host.propose_reconcile_action(group_status.identity.raft_group_id, action)
                    {
                        Ok(proposal) => send_outbound(&self.transport, proposal.outbound),
                        Err(MultiRaftHostError::GroupRejected { .. })
                        | Err(MultiRaftHostError::GroupRetryable { .. })
                        | Err(MultiRaftHostError::StaleMembershipObservation { .. })
                        | Err(MultiRaftHostError::StaleMembershipAction { .. }) => {}
                        Err(MultiRaftHostError::LeaderTransferRequired { .. }) => {
                            let latest_routes = replica_routes_for_group(
                                &latest_state,
                                group_status.identity.raft_group_id,
                                metadata_replica_to_node,
                            );
                            request_leadership_transfer(
                                host,
                                &self.transport,
                                &group_status,
                                &latest_routes,
                                &active_node_ids(&latest_state),
                                "membership removal",
                            )?;
                        }
                        Err(error) => return Err(host_error(error)),
                    }
                }
                MembershipDecision::WaitForCatchUp { .. }
                | MembershipDecision::PausedJointConsensus
                | MembershipDecision::Noop => {}
                MembershipDecision::LeaderTransferRequired { .. } => {
                    let latest_routes = replica_routes_for_group(
                        &latest_state,
                        group_status.identity.raft_group_id,
                        metadata_replica_to_node,
                    );
                    request_leadership_transfer(
                        host,
                        &self.transport,
                        &group_status,
                        &latest_routes,
                        &active_node_ids(&latest_state),
                        "membership removal",
                    )?;
                }
            }
        }
        Ok(())
    }
}

/// Return whether a durable Raft configuration has completely removed a
/// replica, including the outgoing voter set used during joint consensus.
pub(super) fn conf_state_excludes_replica(
    conf_state: &raft::types::ConfState,
    replica_id: ReplicaId,
) -> bool {
    let Ok(replica_id) = replica_id.to_raft() else {
        return false;
    };
    !conf_state.voters.contains(&replica_id)
        && !conf_state.learners.contains(&replica_id)
        && !conf_state.outgoing_voters.contains(&replica_id)
}

pub(super) fn status_conf_state(status: &MultiRaftGroupStatus) -> Result<raft::types::ConfState> {
    let voters = status
        .voters
        .iter()
        .map(|replica_id| {
            replica_id
                .to_raft()
                .map_err(|reason| Error::CorruptData(reason.to_string()))
        })
        .collect::<Result<Vec<_>>>()?;
    let learners = status
        .learners
        .iter()
        .map(|replica_id| {
            replica_id
                .to_raft()
                .map_err(|reason| Error::CorruptData(reason.to_string()))
        })
        .collect::<Result<Vec<_>>>()?;
    let mut state = raft::types::ConfState::new(
        status
            .conf_state_version
            .ok_or_else(|| Error::RecoveryFailed {
                reason: "group status has no ConfState version".to_string(),
            })?,
        voters,
        learners,
    )
    .map_err(|error| Error::CorruptData(format!("invalid group ConfState: {error:?}")))?;
    state.outgoing_voters = status
        .outgoing_voters
        .iter()
        .map(|replica_id| {
            replica_id
                .to_raft()
                .map_err(|reason| Error::CorruptData(reason.to_string()))
        })
        .collect::<Result<_>>()?;
    state
        .validate()
        .map_err(|error| Error::CorruptData(format!("invalid group ConfState: {error:?}")))?;
    Ok(state)
}

fn join_request_from_status(
    cluster_id: &str,
    descriptor: &TabletDescriptor,
    status: &MultiRaftGroupStatus,
    target_replica_id: ReplicaId,
    target_node_id: NodeId,
    require_caught_up: bool,
) -> ragnordb_common::proto::rpc::ReplicaJoinRequest {
    ragnordb_common::proto::rpc::ReplicaJoinRequest {
        rpc_attempt_id: None,
        cluster_id: cluster_id.to_string(),
        raft_group_id: Some(status.identity.raft_group_id.to_proto()),
        tablet_id: Some(descriptor.tablet_id.to_proto()),
        tablet_epoch: INITIAL_TABLET_EPOCH,
        replica_id: Some(target_replica_id.to_proto()),
        physical_node_id: Some(target_node_id.to_proto()),
        expected_current_conf_state_version: status.conf_state_version.unwrap_or_default(),
        committed_membership_version: status.conf_state_version.unwrap_or_default(),
        voters: status.voters.iter().map(ReplicaId::to_proto).collect(),
        learners: status.learners.iter().map(ReplicaId::to_proto).collect(),
        outgoing_voters: status
            .outgoing_voters
            .iter()
            .map(ReplicaId::to_proto)
            .collect(),
        leader_commit_index: if require_caught_up {
            status.commit_index
        } else {
            0
        },
        require_caught_up,
    }
}

pub(super) fn join_request_from_record(
    record: &JoiningReplicaRecord,
) -> ragnordb_common::proto::rpc::ReplicaJoinRequest {
    ragnordb_common::proto::rpc::ReplicaJoinRequest {
        rpc_attempt_id: None,
        cluster_id: record.cluster_id.clone(),
        raft_group_id: Some(record.raft_group_id.to_proto()),
        tablet_id: Some(record.tablet_id.to_proto()),
        tablet_epoch: record.tablet_epoch,
        replica_id: Some(record.replica_id.to_proto()),
        physical_node_id: Some(record.physical_node_id.to_proto()),
        expected_current_conf_state_version: record.expected_current_conf_state_version,
        committed_membership_version: record.committed_membership_witness.version,
        voters: record
            .committed_membership_witness
            .voters
            .iter()
            .map(ReplicaId::to_proto)
            .collect(),
        learners: record
            .committed_membership_witness
            .learners
            .iter()
            .map(ReplicaId::to_proto)
            .collect(),
        outgoing_voters: record
            .committed_membership_witness
            .outgoing_voters
            .iter()
            .map(ReplicaId::to_proto)
            .collect(),
        leader_commit_index: 0,
        require_caught_up: false,
    }
}

/// Derive a stable metadata request identity for one drain phase. The
/// namespace is separate from client/admin requests; replaying the same phase
/// therefore hits metadata deduplication instead of creating another edit.
pub(super) fn metadata_tablet_bootstrap(
    cluster_id: &str,
    descriptor: &TabletDescriptor,
    placement: &ragnordb_common::metadata_codec::DesiredReplicaPlacement,
) -> Result<RaftGroupBootstrap> {
    if descriptor.tablet_id != placement.tablet_id {
        return Err(Error::CorruptData(format!(
            "tablet {} placement references tablet {}",
            descriptor.tablet_id.0, placement.tablet_id.0
        )));
    }
    let mut replica_to_node = BTreeMap::new();
    let mut voters = std::collections::BTreeSet::new();
    let mut learners = std::collections::BTreeSet::new();
    for replica in &placement.replicas {
        if replica_to_node
            .insert(replica.replica_id, replica.node_id)
            .is_some()
        {
            return Err(Error::CorruptData(format!(
                "tablet {} placement repeats replica {}",
                descriptor.tablet_id.0, replica.replica_id.0
            )));
        }
        match replica.role {
            DesiredReplicaRole::Voter => {
                voters.insert(replica.replica_id);
            }
            DesiredReplicaRole::Learner => {
                learners.insert(replica.replica_id);
            }
        }
    }
    RaftGroupBootstrap::new(
        cluster_id.to_string(),
        descriptor.raft_group_id,
        placement.configuration_epoch,
        replica_to_node,
        voters,
        learners,
    )
    .map_err(|source| Error::Configuration(source.to_string()))
}
