use super::*;

pub(super) struct ReadyOwner<W, LS, SS>
where
    W: RaftWal,
    LS: LogStore<Vec<u8>>,
    SS: StableStore,
{
    pub(super) ready_loop: RaftReadyLoop<W, LS, SS>,
    pub(super) tablet: TabletCommandApplier<MemtableMvcc>,
    pub(super) initial_ready: Option<Ready<Vec<u8>, Vec<u8>>>,
    pub(super) transport: GroupRaftTransport,
    pub(super) host_control: ByteBoundedReceiver<RaftHostControl>,
    pub(super) requests: ByteBoundedReceiver<HostRequest>,
    pub(super) database: SharedLocalDatabase,
    pub(super) status: Arc<RwLock<ReplicatedTabletStatus>>,
    pub(super) shutdown: Arc<AtomicBool>,
    pub(super) start_gate: Arc<AtomicBool>,
    pub(super) snapshot_store: Arc<FileTabletSnapshotStore>,
    pub(super) snapshot_work: SnapshotWorkController,
    pub(super) snapshot_endpoint: GroupSnapshotEndpoint,
    pub(super) cluster_id: String,
    pub(super) identity: TabletRuntimeIdentity,
    pub(super) catalog_cache: Arc<dyn CatalogCacheWriter>,
    pub(super) snapshot_policy: SnapshotPolicy,
    pub(super) ownership: ReactorOwnership,
    pub(super) registry: ProposalRegistry<TabletCommandApplyOutcome, TabletCommandApplyError>,
    pub(super) clients: Vec<PendingClient>,
    pending_requests: VecDeque<PendingTabletRequest>,
    pub(super) internal_barrier_allocator: InternalBarrierAllocator,
    was_leader: bool,
    leader_activation: Option<ragnordb_multiraft::proposal::ProposalPosition>,
    pub(super) pending_read_barriers: Vec<PendingReadBarrier>,
    pub(super) pending_read_states: Vec<ReadState>,
    pub(super) next_read_index_context: u64,
    pub(super) latest_snapshot: Option<TabletSnapshotImage>,
    pub(super) last_snapshot_index: u64,
    pub(super) last_snapshot_at: Instant,
    pub(super) last_state_diagnostics_sample_at: Instant,
    expected_snapshot_install: Option<SnapshotMetadata>,
    pending_snapshot_install: Option<PendingIncomingSnapshotInstall>,
    pub(super) pending_local_snapshot: Option<PendingLocalSnapshotPublication>,
}

impl<W, LS, SS> Drop for ReadyOwner<W, LS, SS>
where
    W: RaftWal,
    LS: LogStore<Vec<u8>>,
    SS: StableStore,
{
    fn drop(&mut self) {
        let stopped = || Error::ProposalUnavailable {
            reason: "replicated tablet runtime has stopped".to_string(),
        };
        while let Ok(request) = self.requests.try_recv() {
            reply_error(request, stopped());
        }
        let mut replies = Vec::new();
        for request in self.pending_requests.drain(..) {
            match request {
                PendingTabletRequest::Raw(request) => reply_error(*request, stopped()),
                PendingTabletRequest::Prepared(request) => replies.push(request.reply),
            }
        }
        for client in self.clients.drain(..) {
            replies.push(client.reply);
            replies.extend(client.followers);
        }
        for barrier in self.pending_read_barriers.drain(..) {
            replies.extend(barrier.waiters.into_iter().map(|waiter| waiter.reply));
        }
        for reply in replies {
            send_client_error(reply, stopped());
        }
    }
}

impl<W, LS, SS> ReadyOwner<W, LS, SS>
where
    W: RaftWal,
    LS: LogStore<Vec<u8>>,
    SS: StableStore,
{
    #[allow(clippy::too_many_arguments)]
    pub(super) fn new(
        ready_loop: RaftReadyLoop<W, LS, SS>,
        tablet: TabletCommandApplier<MemtableMvcc>,
        initial_ready: Option<Ready<Vec<u8>, Vec<u8>>>,
        transport: GroupRaftTransport,
        host_control: ByteBoundedReceiver<RaftHostControl>,
        requests: ByteBoundedReceiver<HostRequest>,
        database: SharedLocalDatabase,
        status: Arc<RwLock<ReplicatedTabletStatus>>,
        shutdown: Arc<AtomicBool>,
        start_gate: Arc<AtomicBool>,
        snapshot_store: Arc<FileTabletSnapshotStore>,
        snapshot_work: SnapshotWorkController,
        snapshot_endpoint: GroupSnapshotEndpoint,
        cluster_id: String,
        identity: TabletRuntimeIdentity,
        catalog_cache: Arc<dyn CatalogCacheWriter>,
        snapshot_policy: SnapshotPolicy,
        ownership: ReactorOwnership,
    ) -> Result<Self> {
        let latest_snapshot = ready_loop
            .persistence()
            .snapshot()
            .map(|pointer| snapshot_store.load_verified_by_name(&pointer.file_name))
            .transpose()
            .map_err(|error| Error::RecoveryFailed {
                reason: error.to_string(),
            })?;
        let last_snapshot_index = latest_snapshot
            .as_ref()
            .map(|image| image.metadata.last_included_index)
            .unwrap_or(0);

        Ok(Self {
            ready_loop,
            tablet,
            initial_ready,
            transport,
            host_control,
            requests,
            database,
            status,
            shutdown,
            start_gate,
            snapshot_store,
            snapshot_work,
            snapshot_endpoint,
            cluster_id,
            identity,
            catalog_cache,
            snapshot_policy,
            ownership,
            registry: ProposalRegistry::new(),
            clients: Vec::new(),
            pending_requests: VecDeque::new(),
            internal_barrier_allocator: InternalBarrierAllocator::default(),
            was_leader: false,
            leader_activation: None,
            pending_read_barriers: Vec::new(),
            pending_read_states: Vec::new(),
            next_read_index_context: 0,
            latest_snapshot,
            last_snapshot_index,
            last_snapshot_at: Instant::now(),
            last_state_diagnostics_sample_at: Instant::now(),
            expected_snapshot_install: None,
            pending_snapshot_install: None,
            pending_local_snapshot: None,
        })
    }

    fn fail_with(&mut self, reason: String) {
        self.shutdown.store(true, Ordering::Release);
        self.status
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .runtime_error = Some(reason);
    }

    pub(super) fn turn(&mut self) -> std::result::Result<bool, String> {
        if !self.start_gate.load(Ordering::Acquire) {
            return Ok(false);
        }

        if let Some(ready) = self.initial_ready.take() {
            send_messages(
                &self.transport,
                &self.snapshot_endpoint,
                &self.latest_snapshot,
                ready.messages,
            );
        }

        self.run_turn()?;
        Ok(self.should_run_again())
    }

    fn should_run_again(&self) -> bool {
        self.host_control.has_pending()
            || self.requests.has_pending()
            || !self.pending_requests.is_empty()
            || self.initial_ready.is_some()
            || self.pending_snapshot_install.is_some()
            || self.pending_local_snapshot.is_some()
    }
}

impl<W, LS, SS> ReactorGroup for ReadyOwner<W, LS, SS>
where
    W: RaftWal + Send + 'static,
    LS: LogStore<Vec<u8>> + Send + 'static,
    SS: StableStore + Send + 'static,
{
    fn identity(&self) -> RaftReplicaIdentity {
        self.ready_loop.persistence().log_view().identity()
    }

    fn ownership(&self) -> ReactorOwnership {
        self.ownership
    }

    fn is_shutdown(&self) -> bool {
        self.shutdown.load(Ordering::Acquire)
    }

    fn turn(&mut self) -> std::result::Result<bool, String> {
        ReadyOwner::turn(self)
    }

    fn fail(&mut self, reason: String) {
        self.fail_with(reason);
    }
}

impl<W, LS, SS> ReadyOwner<W, LS, SS>
where
    W: RaftWal,
    LS: LogStore<Vec<u8>>,
    SS: StableStore,
{
    #[allow(clippy::needless_borrow, clippy::too_many_arguments)]
    fn run_turn(&mut self) -> std::result::Result<(), String> {
        let Self {
            ready_loop,
            tablet,
            transport,
            host_control,
            requests,
            database,
            status,
            shutdown,
            start_gate: _,
            snapshot_store,
            snapshot_work,
            snapshot_endpoint,
            cluster_id,
            identity,
            catalog_cache,
            snapshot_policy,
            ownership,
            registry,
            clients,
            pending_requests,
            internal_barrier_allocator,
            was_leader,
            leader_activation,
            pending_read_barriers,
            pending_read_states,
            next_read_index_context,
            latest_snapshot,
            last_snapshot_index,
            last_snapshot_at,
            last_state_diagnostics_sample_at,
            expected_snapshot_install,
            pending_snapshot_install,
            pending_local_snapshot,
            initial_ready: _,
        } = self;

        // The destructuring above yields mutable references to the owner's fields.
        // Rebinding the references as mutable locals permits repeated reborrows while
        // preserving the single-reactor ownership boundary for the complete turn.
        let mut ready_loop = ready_loop;
        let mut tablet = tablet;
        let mut registry = registry;
        let mut clients = clients;
        let mut internal_barrier_allocator = internal_barrier_allocator;
        let mut leader_activation = leader_activation;
        let mut pending_read_barriers = pending_read_barriers;
        let mut pending_read_states = pending_read_states;
        let mut next_read_index_context = next_read_index_context;
        let mut latest_snapshot = latest_snapshot;
        let mut last_snapshot_index = last_snapshot_index;
        let mut last_snapshot_at = last_snapshot_at;
        let mut pending_local_snapshot = pending_local_snapshot;

        if shutdown.load(Ordering::Acquire) {
            return Ok(());
        }

        if let Err(error) = tablet.state_machine_mut().poll_flushed() {
            tracing::warn!(%error, "memtable flush failed and will be retried");
        }

        if pending_local_snapshot.is_some() {
            // This snapshot candidate owns a fixed state-machine frontier. Host
            // operations must not mutate the group until its boundary is resolved,
            // but they must receive a Retryable response so this replica cannot stall
            // the physical MultiRaft host.
            reject_snapshot_blocked_host_controls(
                &host_control,
                "local snapshot durability boundary is awaiting retry",
            );
        }
        // A locally generated snapshot whose immutable image has already been
        // published owns a stable state-machine frontier until its A-WAL boundary is
        // resolved.
        //
        // Do not admit Raft messages, ticks, proposals, or SQL work while this
        // candidate is waiting on a retryable persistence result. Advancing applied
        // state before retry would make the retained snapshot stale and could turn
        // benign WAL backpressure into an applied-index regression.
        if pending_local_snapshot.is_some() {
            match maybe_publish_snapshot(
                &mut ready_loop,
                &mut tablet,
                &mut registry,
                &database,
                &transport,
                &snapshot_endpoint,
                &snapshot_store,
                &snapshot_work,
                &cluster_id,
                &mut latest_snapshot,
                &mut pending_local_snapshot,
                &mut last_snapshot_index,
                catalog_cache.as_ref(),
                &snapshot_policy,
                &mut last_snapshot_at,
                &identity,
                &mut pending_read_states,
            ) {
                Ok(()) => {
                    debug_assert!(
                        pending_local_snapshot.is_none(),
                        "successful local snapshot publication must consume the retained candidate",
                    );
                }

                Err(HostedGroupError::Retryable(error))
                | Err(HostedGroupError::Rejected(error)) => {
                    tracing::debug!(
                        error = %error,
                        "retained local snapshot boundary remains retryable",
                    );

                    return Ok(());
                }

                Err(error) => return Err(error.to_string()),
            }
        }
        // A completed external snapshot owns the outstanding Ready generation.
        // That generation can only be retried with its already-durable snapshot
        // pointer. No tick, step, or proposal may enter generic drain_ready() until
        // this Ready has crossed its exact persistence acknowledgement boundary.
        let post_snapshot_ready_pending = snapshot_phase_blocks_host_control(
            pending_snapshot_install
                .as_ref()
                .map(PendingIncomingSnapshotInstall::phase),
        );

        if post_snapshot_ready_pending {
            reject_snapshot_blocked_host_controls(
                &host_control,
                "post-snapshot Ready persistence is awaiting retry",
            );
        } else {
            let mut serviced_controls = 0;
            while serviced_controls < TABLET_CONTROL_BUDGET {
                let Ok(control) = host_control.try_recv() else {
                    break;
                };
                serviced_controls += 1;

                match control {
                    RaftHostControl::Tick { ticks, reply } => {
                        let result: std::result::Result<(), HostedGroupError> = (|| {
                            let had_pending_ready = ready_loop.has_pending_work();
                            if let Some(metadata) = drain_ready(
                                &mut ready_loop,
                                &mut tablet,
                                &mut registry,
                                &database,
                                &transport,
                                &snapshot_endpoint,
                                &latest_snapshot,
                                catalog_cache.as_ref(),
                                &snapshot_policy,
                                &identity,
                                &mut pending_read_states,
                            )? {
                                *expected_snapshot_install = Some(metadata);
                                *pending_snapshot_install = None;
                            }
                            if had_pending_ready {
                                return Ok(());
                            }
                            ready_loop.tick(ticks).map_err(classify_ready_error)?;
                            if let Some(metadata) = drain_ready(
                                &mut ready_loop,
                                &mut tablet,
                                &mut registry,
                                &database,
                                &transport,
                                &snapshot_endpoint,
                                &latest_snapshot,
                                catalog_cache.as_ref(),
                                &snapshot_policy,
                                &identity,
                                &mut pending_read_states,
                            )? {
                                *expected_snapshot_install = Some(metadata);
                                *pending_snapshot_install = None;
                            }
                            Ok(())
                        })(
                        );

                        let fatal_reason = fatal_host_control_reason(&result);
                        let _ = reply.send(result.map(|()| RaftHostControlResult::Completed));
                        if let Some(reason) = fatal_reason {
                            return Err(reason);
                        }
                    }

                    RaftHostControl::Step {
                        message,
                        transport_received_at,
                        reply,
                    } => {
                        let result: std::result::Result<(), HostedGroupError> = (|| {
                            let had_pending_ready = ready_loop.has_pending_work();
                            if let Some(metadata) = drain_ready(
                                &mut ready_loop,
                                &mut tablet,
                                &mut registry,
                                &database,
                                &transport,
                                &snapshot_endpoint,
                                &latest_snapshot,
                                catalog_cache.as_ref(),
                                &snapshot_policy,
                                &identity,
                                &mut pending_read_states,
                            )? {
                                *expected_snapshot_install = Some(metadata);
                                *pending_snapshot_install = None;
                            }
                            if had_pending_ready {
                                return Err(HostedGroupError::Retryable(
                                    "a previous Ready generation is still being resumed"
                                        .to_string(),
                                ));
                            }
                            ready_loop
                                .step_with_transport_receive_time(message, transport_received_at)
                                .map_err(classify_ready_error)?;
                            if let Some(metadata) = drain_ready(
                                &mut ready_loop,
                                &mut tablet,
                                &mut registry,
                                &database,
                                &transport,
                                &snapshot_endpoint,
                                &latest_snapshot,
                                catalog_cache.as_ref(),
                                &snapshot_policy,
                                &identity,
                                &mut pending_read_states,
                            )? {
                                *expected_snapshot_install = Some(metadata);
                                *pending_snapshot_install = None;
                            }
                            Ok(())
                        })(
                        );

                        let fatal_reason = fatal_host_control_reason(&result);
                        let _ = reply.send(result.map(|()| RaftHostControlResult::Completed));
                        if let Some(reason) = fatal_reason {
                            return Err(reason);
                        }
                    }

                    RaftHostControl::Propose {
                        command,
                        encoded_len,
                        reply,
                    } => {
                        let result: std::result::Result<LogIndex, HostedGroupError> = (|| {
                            let had_pending_ready = ready_loop.has_pending_work();
                            if let Some(metadata) = drain_ready(
                                &mut ready_loop,
                                &mut tablet,
                                &mut registry,
                                &database,
                                &transport,
                                &snapshot_endpoint,
                                &latest_snapshot,
                                catalog_cache.as_ref(),
                                &snapshot_policy,
                                &identity,
                                &mut pending_read_states,
                            )? {
                                *expected_snapshot_install = Some(metadata);
                                *pending_snapshot_install = None;
                            }
                            if had_pending_ready {
                                return Err(HostedGroupError::Retryable(
                                    "a previous Ready generation is still being resumed"
                                        .to_string(),
                                ));
                            }
                            let admission =
                                validate_raw_command_delta_admission(&tablet, &command)?;
                            let admission = admission
                                .map(|(class, bytes)| {
                                    reserve_memtable_admission(&tablet, bytes, class)
                                })
                                .transpose()
                                .map_err(|error| HostedGroupError::Retryable(error.to_string()))?
                                .flatten();
                            let index = ready_loop
                                .propose(command, encoded_len)
                                .map_err(classify_ready_error)?;
                            tablet.retain_memtable_admission(
                                ragnordb_multiraft::proposal::ProposalPosition {
                                    term: ready_loop.raft().hard_state().current_term,
                                    index,
                                },
                                admission,
                            );
                            if let Some(metadata) = drain_ready(
                                &mut ready_loop,
                                &mut tablet,
                                &mut registry,
                                &database,
                                &transport,
                                &snapshot_endpoint,
                                &latest_snapshot,
                                catalog_cache.as_ref(),
                                &snapshot_policy,
                                &identity,
                                &mut pending_read_states,
                            )? {
                                *expected_snapshot_install = Some(metadata);
                                *pending_snapshot_install = None;
                            }
                            Ok(index)
                        })(
                        );

                        let fatal_reason = fatal_host_control_reason(&result);
                        let _ = reply.send(result.map(RaftHostControlResult::Proposed));
                        if let Some(reason) = fatal_reason {
                            return Err(reason);
                        }
                    }

                    RaftHostControl::ProposeConfChange { change, reply } => {
                        let result: std::result::Result<LogIndex, HostedGroupError> = (|| {
                            let had_pending_ready = ready_loop.has_pending_work();
                            if let Some(metadata) = drain_ready(
                                &mut ready_loop,
                                &mut tablet,
                                &mut registry,
                                &database,
                                &transport,
                                &snapshot_endpoint,
                                &latest_snapshot,
                                catalog_cache.as_ref(),
                                &snapshot_policy,
                                &identity,
                                &mut pending_read_states,
                            )? {
                                *expected_snapshot_install = Some(metadata);
                                *pending_snapshot_install = None;
                            }
                            if had_pending_ready {
                                return Err(HostedGroupError::Retryable(
                                    "a previous Ready generation is still being resumed"
                                        .to_string(),
                                ));
                            }

                            // Membership entries are handled by the Raft core
                            // and Ready persistence boundary. They deliberately
                            // never pass through the tablet command decoder.
                            let index = ready_loop
                                .propose_conf_change(change)
                                .map_err(classify_ready_error)?;
                            if let Some(metadata) = drain_ready(
                                &mut ready_loop,
                                &mut tablet,
                                &mut registry,
                                &database,
                                &transport,
                                &snapshot_endpoint,
                                &latest_snapshot,
                                catalog_cache.as_ref(),
                                &snapshot_policy,
                                &identity,
                                &mut pending_read_states,
                            )? {
                                *expected_snapshot_install = Some(metadata);
                                *pending_snapshot_install = None;
                            }
                            Ok(index)
                        })(
                        );

                        let fatal_reason = fatal_host_control_reason(&result);
                        let _ = reply.send(result.map(RaftHostControlResult::Proposed));
                        if let Some(reason) = fatal_reason {
                            return Err(reason);
                        }
                    }

                    RaftHostControl::TransferLeadership {
                        target,
                        timeout_ticks,
                        reply,
                    } => {
                        let result: std::result::Result<
                            LeadershipTransferStatus,
                            HostedGroupError,
                        > = (|| {
                            let had_pending_ready = ready_loop.has_pending_work();
                            if let Some(metadata) = drain_ready(
                                &mut ready_loop,
                                &mut tablet,
                                &mut registry,
                                &database,
                                &transport,
                                &snapshot_endpoint,
                                &latest_snapshot,
                                catalog_cache.as_ref(),
                                &snapshot_policy,
                                &identity,
                                &mut pending_read_states,
                            )? {
                                *expected_snapshot_install = Some(metadata);
                                *pending_snapshot_install = None;
                            }
                            if had_pending_ready {
                                return Err(HostedGroupError::Retryable(
                                    "a previous Ready generation is still being resumed"
                                        .to_string(),
                                ));
                            }

                            // Leadership transfer is a control-plane action;
                            // it emits TimeoutNow through the normal Ready
                            // message path but creates no database entry.
                            let status = ready_loop
                                .transfer_leadership(target, timeout_ticks)
                                .map_err(classify_ready_error)?;
                            if let Some(metadata) = drain_ready(
                                &mut ready_loop,
                                &mut tablet,
                                &mut registry,
                                &database,
                                &transport,
                                &snapshot_endpoint,
                                &latest_snapshot,
                                catalog_cache.as_ref(),
                                &snapshot_policy,
                                &identity,
                                &mut pending_read_states,
                            )? {
                                *expected_snapshot_install = Some(metadata);
                                *pending_snapshot_install = None;
                            }
                            Ok(status)
                        })();

                        let fatal_reason = fatal_host_control_reason(&result);
                        let _ = reply.send(result.map(RaftHostControlResult::Transferred));
                        if let Some(reason) = fatal_reason {
                            return Err(reason);
                        }
                    }
                }
            }
        }

        // Snapshot inbound correlation and state machine (retryable, exact metadata)
        {
            let mut inbound_valid: Option<ReceivedTabletSnapshot> = None;
            while let Ok(received) = snapshot_endpoint.inbound.try_recv() {
                let Some(expected) = expected_snapshot_install.as_ref() else {
                    tracing::debug!(
                        snapshot_id = received.metadata.snapshot_id,
                        "discarding snapshot bytes without an accepted Raft install"
                    );
                    continue;
                };
                let actual = match raft_metadata_for_tablet(&received.metadata) {
                    Ok(m) => m,
                    Err(error) => {
                        tracing::warn!(
                            error = %error,
                            "discarding invalid incoming snapshot metadata"
                        );
                        continue;
                    }
                };
                if &actual != expected {
                    tracing::warn!(
                        expected_snapshot_id = expected.snapshot_id,
                        received_snapshot_id = actual.snapshot_id,
                        "discarding snapshot bytes that do not match the accepted Raft install"
                    );
                    continue;
                }
                if pending_snapshot_install.is_some() || inbound_valid.is_some() {
                    tracing::debug!(
                        "discarding extra snapshot bytes while pending install in progress"
                    );
                    continue;
                }
                inbound_valid = Some(received);
            }
            if let Some(received) = inbound_valid {
                let expected = expected_snapshot_install.clone().expect("validated");
                *pending_snapshot_install =
                    Some(PendingIncomingSnapshotInstall::Received { expected, received });
            }
        }

        // Drive pending snapshot install: Received -> BoundaryPending -> ReadyPending -> publish
        if let Some(PendingIncomingSnapshotInstall::Received { expected, received }) =
            pending_snapshot_install.take()
        {
            let install_permit = match snapshot_work.acquire(SnapshotWorkKind::Install) {
                Ok(p) => p,
                Err(SnapshotWorkError::LimitReached { .. }) => {
                    tracing::debug!("snapshot install backpressure: LimitReached, will retry");
                    *pending_snapshot_install =
                        Some(PendingIncomingSnapshotInstall::Received { expected, received });
                    return Ok(());
                }
                Err(error) => return Err(error.to_string()),
            };
            let target = TabletSnapshotInstallTarget {
                cluster_id: identity.target.cluster_id.clone(),
                raft_group_id: identity.target.raft_group_id,
                replica_id: identity.target.replica_id,
                tablet_id: identity.target.tablet_id,
                table_id: identity.target.table_id,
                tablet_epoch: identity.target.tablet_epoch,
            };
            let budget = tablet
                .state_machine()
                .tablet()
                .storage()
                .node_memtable_budget()
                .ok_or_else(|| {
                    "production tablet is missing its node memtable budget".to_string()
                })?;
            let prepared_install = prepare_incoming_tablet_snapshot_with_memtable_budget(
                snapshot_store.as_ref(),
                received.session,
                &target,
                install_permit,
                budget,
                ragnordb_storage::lsm::DEFAULT_TABLET_ACTIVE_MEMTABLE_BYTES,
            );
            match prepared_install {
                Ok(prepared) => {
                    *pending_snapshot_install =
                        Some(PendingIncomingSnapshotInstall::BoundaryPending {
                            expected,
                            prepared,
                        });
                }
                Err(error) => {
                    let is_remote = matches!(
                        &error,
                        TabletSnapshotIntegrationError::Install(install_err) if matches!(
                            install_err,
                            ragnordb_tablet::snapshot::TabletSnapshotInstallError::TargetClusterMismatch { .. }
                                | ragnordb_tablet::snapshot::TabletSnapshotInstallError::TargetGroupMismatch { .. }
                                | ragnordb_tablet::snapshot::TabletSnapshotInstallError::TargetTabletMismatch { .. }
                                | ragnordb_tablet::snapshot::TabletSnapshotInstallError::TargetEpochMismatch { .. }
                                | ragnordb_tablet::snapshot::TabletSnapshotInstallError::PayloadDecode(_)
                                | ragnordb_tablet::snapshot::TabletSnapshotInstallError::UnsupportedPayloadVersion(_)
                                | ragnordb_tablet::snapshot::TabletSnapshotInstallError::MissingPayloadTableId
                                | ragnordb_tablet::snapshot::TabletSnapshotInstallError::TableMismatch { .. }
                                | ragnordb_tablet::snapshot::TabletSnapshotInstallError::StateMachineIdentityMismatch
                                | ragnordb_tablet::snapshot::TabletSnapshotInstallError::StateMachineDecode(_)
                                | ragnordb_tablet::snapshot::TabletSnapshotInstallError::MvccRestore(_)
                                | ragnordb_tablet::snapshot::TabletSnapshotInstallError::TabletRestore(_)
                                | ragnordb_tablet::snapshot::TabletSnapshotInstallError::StateMachineRestore(_)
                                | ragnordb_tablet::snapshot::TabletSnapshotInstallError::InvalidTarget(_)
                                | ragnordb_tablet::snapshot::TabletSnapshotInstallError::Receive(_)
                        )
                    );
                    if is_remote {
                        tracing::warn!(error = %error, "rejecting malformed remote snapshot without quarantine");
                    } else {
                        let classified = classify_snapshot_integration_error(error);
                        match classified {
                            HostedGroupError::Retryable(reason) => {
                                tracing::debug!(error = %reason, "snapshot prepare retryable, awaiting retransmission");
                            }
                            HostedGroupError::RecoveryRequired => {
                                return Err(classified.to_string());
                            }
                            HostedGroupError::Group(reason) => return Err(reason),
                            HostedGroupError::Rejected(reason) => {
                                tracing::warn!(reason = %reason, "snapshot prepare rejected");
                            }
                        }
                    }
                }
            }
        }

        if let Some(PendingIncomingSnapshotInstall::BoundaryPending { expected, prepared }) =
            pending_snapshot_install.take()
        {
            // HardState belongs to the current Raft state, not to the lifetime of the
            // transferred image. A retry may occur after a higher term or vote has
            // already been observed, so recompute it immediately before WAL admission.
            let hard_state =
                snapshot_boundary_hard_state(ready_loop.raft().hard_state(), prepared.frontier());
            match persist_tablet_snapshot_boundary_via_ready_loop(
                &mut ready_loop,
                prepared.pointer(),
                prepared.frontier(),
                hard_state,
            ) {
                Ok(_) => {
                    let image = match snapshot_store.load_verified(prepared.pointer()) {
                        Ok(img) => img,
                        Err(error) => {
                            return Err(HostedGroupError::Group(error.to_string()).to_string());
                        }
                    };
                    let core_snapshot = match TabletSnapshotTransfer::from_image(image.clone()) {
                        Ok(t) => t.into_core_snapshot(),
                        Err(error) => {
                            return Err(HostedGroupError::Group(error.to_string()).to_string());
                        }
                    };
                    match ready_loop.complete_snapshot_install(core_snapshot) {
                        Ok(()) => {
                            let identity = ready_loop.persistence().log_view().identity();
                            let raft_pointer =
                                match raft_pointer_for_tablet(identity, prepared.pointer()) {
                                    Ok(p) => p,
                                    Err(error) => {
                                        return Err(
                                            HostedGroupError::Group(error.to_string()).to_string()
                                        );
                                    }
                                };
                            *pending_snapshot_install =
                                Some(PendingIncomingSnapshotInstall::ReadyPending {
                                    expected,
                                    prepared,
                                    image,
                                    raft_pointer,
                                });
                        }
                        Err(error) => {
                            let classified = classify_ready_error(error);
                            match classified {
                                HostedGroupError::RecoveryRequired => {
                                    return Err(classified.to_string());
                                }
                                HostedGroupError::Retryable(reason) => {
                                    tracing::debug!(error = %reason, "complete_snapshot_install retryable");
                                    *pending_snapshot_install =
                                        Some(PendingIncomingSnapshotInstall::BoundaryPending {
                                            expected,
                                            prepared,
                                        });
                                    return Ok(());
                                }
                                HostedGroupError::Group(reason) => return Err(reason),
                                HostedGroupError::Rejected(reason) => {
                                    tracing::warn!(reason = %reason, "complete_snapshot_install rejected");
                                    return Err(reason);
                                }
                            }
                        }
                    }
                }
                Err(error) => {
                    let classified = classify_snapshot_integration_error(error);
                    match classified {
                        HostedGroupError::RecoveryRequired => return Err(classified.to_string()),
                        HostedGroupError::Retryable(reason) => {
                            tracing::debug!(error = %reason, "snapshot boundary persist retryable");
                            *pending_snapshot_install =
                                Some(PendingIncomingSnapshotInstall::BoundaryPending {
                                    expected,
                                    prepared,
                                });
                            return Ok(());
                        }
                        HostedGroupError::Group(reason) => return Err(reason),
                        HostedGroupError::Rejected(reason) => {
                            tracing::warn!(reason = %reason, "snapshot boundary rejected, discarding pending");
                        }
                    }
                }
            }
        }

        if let Some(PendingIncomingSnapshotInstall::ReadyPending {
            expected,
            prepared,
            image,
            raft_pointer,
        }) = pending_snapshot_install.take()
        {
            match ready_loop.persist_ready_after_snapshot_boundary(&raft_pointer) {
                Ok(Some(ready)) => {
                    let installed = prepared.into_installed();
                    // Finalize: install tablet, apply suffix, advance frontier, publish
                    let mut replacement = TabletCommandApplier::new(installed.state_machine);
                    replacement.inherit_memtable_admissions(tablet);
                    tablet.state_machine().tablet().storage().discard_tables();
                    *tablet = replacement;
                    if identity.sql_mirror_enabled {
                        let storage = reference_storage_mirror(
                            tablet.state_machine().tablet().storage(),
                            identity.target.table_id,
                        )
                        .map_err(|error| error.to_string())?;
                        database
                            .blocking_lock()
                            .install_replicated_storage(identity.target.table_id, storage)
                            .map_err(|e| e.to_string())?;
                    }
                    let classified_messages = classify_ready_messages(ready.messages);
                    send_messages(
                        &transport,
                        &snapshot_endpoint,
                        &latest_snapshot,
                        classified_messages.persistence_safe,
                    );
                    let mut frontier = AppliedRaftFrontier::new(
                        image.metadata.last_included_index,
                        image.metadata.last_included_term,
                    );
                    let mut committed_outcomes = Vec::with_capacity(ready.committed_entries.len());
                    for entry in &ready.committed_entries {
                        frontier = AppliedRaftFrontier::new(entry.index, entry.term);
                        let EntryPayload::Normal(bytes) = &entry.payload else {
                            tablet
                                .state_machine_mut()
                                .apply_frontier_only_at(entry.index, entry.term)
                                .map_err(|error| error.to_string())?;
                            continue;
                        };
                        let dispositions = tablet
                            .apply_committed_entry(
                                ragnordb_multiraft::proposal::ProposalPosition {
                                    term: entry.term,
                                    index: entry.index,
                                },
                                bytes,
                            )
                            .map_err(|e| e.to_string())?;
                        snapshot_policy.note_applied(bytes.len());
                        publish_committed_entry(
                            bytes,
                            dispositions.clone(),
                            &mut registry,
                            &database,
                            catalog_cache.as_ref(),
                            &identity,
                        )
                        .map_err(|e| e.to_string())?;
                        committed_outcomes.push(dispositions);
                    }
                    registry.advance_applied_frontier(frontier.index);
                    ready_loop
                        .advance_applied_frontier(frontier)
                        .map_err(|e| e.to_string())?;
                    tablet.release_memtable_admissions_through(frontier.index);
                    for outcomes in committed_outcomes {
                        resolve_committed_entry_outcomes(
                            outcomes,
                            ready_loop.applied_frontier(),
                            tablet.state_machine().recovery_frontier(),
                            &mut registry,
                        )
                        .map_err(|error| error.to_string())?;
                    }
                    *latest_snapshot = Some(image.clone());
                    snapshot_policy.reset();
                    send_messages(
                        &transport,
                        &snapshot_endpoint,
                        &latest_snapshot,
                        classified_messages.apply_dependent,
                    );
                    release_replica_retention(&mut ready_loop).map_err(|e| e.to_string())?;
                    snapshot_store
                        .prune_older_snapshots(&installed.pointer)
                        .map_err(|e| e.to_string())?;
                    *expected_snapshot_install = None;
                    internal_barrier_allocator.clear();
                    *last_snapshot_index = latest_snapshot
                        .as_ref()
                        .map(|img| img.metadata.last_included_index)
                        .unwrap_or(*last_snapshot_index);
                }
                Ok(None) => {
                    return Err(
                        "completed snapshot install produced no Ready generation".to_string()
                    );
                }
                Err(error) => {
                    let classified = classify_ready_error(error);
                    match classified {
                        HostedGroupError::RecoveryRequired => return Err(classified.to_string()),
                        HostedGroupError::Retryable(reason) => {
                            tracing::debug!(error = %reason, "post-snapshot Ready persist retryable");
                            *pending_snapshot_install =
                                Some(PendingIncomingSnapshotInstall::ReadyPending {
                                    expected,
                                    prepared,
                                    image,
                                    raft_pointer,
                                });
                            return Ok(());
                        }
                        other => return Err(other.to_string()),
                    }
                }
            }
        }

        // If a ReadyPending is still pending (retryable), service it before generic drains
        if pending_snapshot_install
            .as_ref()
            .is_some_and(|p| matches!(p, PendingIncomingSnapshotInstall::ReadyPending { .. }))
        {
            return Ok(());
        }

        match refresh_leader_activation(
            &mut ready_loop,
            &mut tablet,
            &mut registry,
            &database,
            &transport,
            &snapshot_endpoint,
            &latest_snapshot,
            catalog_cache.as_ref(),
            &snapshot_policy,
            &mut leader_activation,
            &mut internal_barrier_allocator,
            &identity,
            &mut pending_read_states,
        ) {
            Ok(()) => {}
            Err(HostedGroupError::Retryable(error)) | Err(HostedGroupError::Rejected(error)) => {
                tracing::debug!(
                    error = %error,
                    "leader activation refresh is retryable; will retry on next turn"
                );
            }
            Err(error) => return Err(error.to_string()),
        }
        let serving_leader = ready_loop.raft().leader_id() == Some(ready_loop.raft().id())
            && leader_activation.is_some_and(|activation| {
                activation.term == ready_loop.raft().hard_state().current_term
                    && ready_loop
                        .applied_frontier()
                        .is_some_and(|frontier| frontier.index >= activation.index)
            });

        // P1: drain pending Ready before next SQL admission
        match drain_ready(
            &mut ready_loop,
            &mut tablet,
            &mut registry,
            &database,
            &transport,
            &snapshot_endpoint,
            &latest_snapshot,
            catalog_cache.as_ref(),
            &snapshot_policy,
            &identity,
            &mut pending_read_states,
        ) {
            Ok(Some(metadata)) => {
                *expected_snapshot_install = Some(metadata);
                *pending_snapshot_install = None;
                return Ok(());
            }
            Ok(None) => {}
            Err(HostedGroupError::Retryable(error)) | Err(HostedGroupError::Rejected(error)) => {
                tracing::debug!(
                    error = %error,
                    "pending Ready remains blocked before client admission"
                );
                return Ok(());
            }
            Err(error) => return Err(error.to_string()),
        }

        process_pending_read_states(
            &ready_loop,
            &tablet,
            serving_leader,
            &identity,
            &mut pending_read_states,
            &mut pending_read_barriers,
            Instant::now(),
        );
        fallback_pending_read_barriers(
            &mut ready_loop,
            &tablet,
            &mut registry,
            &mut clients,
            serving_leader,
            &mut internal_barrier_allocator,
            &identity,
            &mut pending_read_barriers,
            &mut pending_read_states,
        );

        let mut admitted_requests = 0;
        while admitted_requests < TABLET_REQUEST_BUDGET {
            let request = if let Some(request) = pending_requests.pop_front() {
                request
            } else {
                let Ok(request) = requests.try_recv() else {
                    break;
                };
                PendingTabletRequest::Raw(Box::new(request))
            };
            admitted_requests += 1;

            let Some(request) = prepare_pending_request(
                request,
                &tablet,
                serving_leader,
                ready_loop.raft().leader_id().map(|id| id.get()),
                ready_loop.raft().id().get(),
                &identity,
            ) else {
                continue;
            };

            match request {
                PendingTabletRequest::Prepared(first) => {
                    let mut batch = vec![*first];
                    let mut batch_encoded_bytes: Option<usize> = None;
                    let now = Instant::now();
                    let batch_started = now;
                    if batch[0].deadline > now + TABLET_BATCH_DEADLINE_GRACE {
                        while batch.len() < MAX_TABLET_COMMAND_BATCH_COMMANDS
                            && admitted_requests < TABLET_REQUEST_BUDGET
                            && batch_started.elapsed() < TABLET_BATCH_MAX_DELAY
                        {
                            let next = if let Some(request) = pending_requests.pop_front() {
                                Some(request)
                            } else {
                                requests
                                    .try_recv()
                                    .ok()
                                    .map(|request| PendingTabletRequest::Raw(Box::new(request)))
                            };
                            let Some(next) = next else {
                                break;
                            };
                            admitted_requests += 1;
                            let Some(next) = prepare_pending_request(
                                next,
                                &tablet,
                                serving_leader,
                                ready_loop.raft().leader_id().map(|id| id.get()),
                                ready_loop.raft().id().get(),
                                &identity,
                            ) else {
                                continue;
                            };

                            let PendingTabletRequest::Prepared(next) = next else {
                                pending_requests.push_front(next);
                                break;
                            };
                            if !next.compatible_with(&batch[0])
                                || batch.iter().any(|queued| next.duplicates(queued))
                                || next.deadline <= Instant::now() + TABLET_BATCH_DEADLINE_GRACE
                            {
                                pending_requests.push_front(PendingTabletRequest::Prepared(next));
                                break;
                            }

                            let had_encoded_bytes = batch_encoded_bytes.is_some();
                            let candidate_fits = if let Some(current_bytes) = batch_encoded_bytes {
                                next.envelope.encode().is_ok_and(|encoded| {
                                    let candidate_bytes = current_bytes
                                        .saturating_add(1)
                                        .saturating_add(protobuf_varint_len(encoded.len()))
                                        .saturating_add(encoded.len());
                                    candidate_bytes <= MAX_TABLET_COMMAND_BATCH_BYTES
                                })
                            } else {
                                TabletCommandBatchEnvelope::new(vec![
                                    batch[0].envelope.clone(),
                                    next.envelope.clone(),
                                ])
                                .and_then(|batch| batch.encode())
                                .inspect(|encoded| {
                                    batch_encoded_bytes = Some(encoded.len());
                                })
                                .is_ok()
                            };
                            if !candidate_fits {
                                pending_requests.push_front(PendingTabletRequest::Prepared(next));
                                break;
                            }
                            batch.push(*next);
                            if had_encoded_bytes {
                                let current_bytes = batch_encoded_bytes
                                    .expect("an encoded batch size exists after the first member");
                                let encoded = batch
                                    .last()
                                    .expect("the accepted batch member exists")
                                    .envelope
                                    .encode()
                                    .expect("prepared batch member remains encodable");
                                batch_encoded_bytes = Some(
                                    current_bytes
                                        .saturating_add(1)
                                        .saturating_add(protobuf_varint_len(encoded.len()))
                                        .saturating_add(encoded.len()),
                                );
                            }
                        }
                    }

                    if batch.len() == 1 {
                        admit_prepared_command(
                            batch.pop().expect("single batch item exists"),
                            &tablet,
                            &mut ready_loop,
                            &mut registry,
                            &mut clients,
                            serving_leader,
                            batch_started,
                        );
                    } else {
                        admit_prepared_batch(
                            batch,
                            &tablet,
                            &mut ready_loop,
                            &mut registry,
                            &mut clients,
                            batch_started,
                        );
                    }
                }
                PendingTabletRequest::Raw(request) => match *request {
                    HostRequest::ReadPoint {
                        request,
                        reply,
                        deadline,
                    } => admit_read_request(
                        request,
                        &tablet,
                        serving_leader,
                        ready_loop.raft().leader_id().map(|id| id.get()),
                        &identity,
                        reply,
                        deadline,
                    ),
                    HostRequest::TransactionStatus {
                        request,
                        reply,
                        deadline,
                    } => admit_transaction_status_request(
                        request,
                        &tablet,
                        serving_leader,
                        ready_loop.raft().leader_id().map(|id| id.get()),
                        &identity,
                        reply,
                        deadline,
                    ),
                    HostRequest::Scan {
                        request,
                        reply,
                        deadline,
                    } => {
                        let _ = reply.send(evaluate_scan_request(
                            request,
                            &tablet,
                            serving_leader,
                            ready_loop.raft().leader_id().map(|id| id.get()),
                            &identity,
                            deadline,
                        ));
                    }
                    HostRequest::OutcomeQuery {
                        request,
                        reply,
                        deadline,
                    } => admit_outcome_query(
                        request,
                        &tablet,
                        serving_leader,
                        ready_loop.raft().leader_id().map(|id| id.get()),
                        reply,
                        deadline,
                    ),
                    HostRequest::RpcReadPoint {
                        request,
                        completion,
                        token,
                        deadline,
                    } => admit_read_barrier(
                        ClientReply::RpcReadPoint {
                            token,
                            completion,
                            request,
                            deadline,
                        },
                        deadline,
                        &ready_loop,
                        &tablet,
                        serving_leader,
                        &mut pending_read_barriers,
                    ),
                    HostRequest::RpcTransactionStatus {
                        request,
                        completion,
                        token,
                        deadline,
                    } => admit_read_barrier(
                        ClientReply::RpcTransactionStatus {
                            token,
                            completion,
                            request,
                            deadline,
                        },
                        deadline,
                        &ready_loop,
                        &tablet,
                        serving_leader,
                        &mut pending_read_barriers,
                    ),
                    HostRequest::RpcPointInspection {
                        request,
                        completion,
                        token,
                        deadline,
                    } => admit_read_barrier(
                        ClientReply::RpcPointInspection {
                            token,
                            completion,
                            request,
                            deadline,
                        },
                        deadline,
                        &ready_loop,
                        &tablet,
                        serving_leader,
                        &mut pending_read_barriers,
                    ),
                    HostRequest::RpcScan {
                        request,
                        completion,
                        token,
                        deadline,
                    } => admit_read_barrier(
                        ClientReply::RpcScan {
                            token,
                            completion,
                            request,
                            deadline,
                        },
                        deadline,
                        &ready_loop,
                        &tablet,
                        serving_leader,
                        &mut pending_read_barriers,
                    ),
                    HostRequest::RpcOutcomeQuery {
                        request,
                        completion,
                        token,
                        deadline,
                    } => admit_rpc_outcome_query(
                        request,
                        &tablet,
                        serving_leader,
                        ready_loop.raft().leader_id().map(|id| id.get()),
                        &identity,
                        completion,
                        token,
                        deadline,
                    ),
                    HostRequest::Campaign => {
                        if ready_loop.raft().leader_id().is_none() {
                            let _ = ready_loop.tick(2 * ELECTION_TIMEOUT_TICKS);
                        }
                    }
                    HostRequest::Flush => {
                        if let Err(error) = tablet.state_machine_mut().flush_tables() {
                            tracing::warn!(%error, "tablet did not flush");
                        }
                    }
                    HostRequest::TransferLeader { target } => {
                        if let Err(error) =
                            ready_loop.transfer_leadership(target, 2 * ELECTION_TIMEOUT_TICKS)
                        {
                            tracing::debug!(%error, "leadership did not move");
                        }
                    }
                    HostRequest::Barrier { reply, deadline } => admit_read_barrier(
                        reply,
                        deadline,
                        &ready_loop,
                        &tablet,
                        serving_leader,
                        &mut pending_read_barriers,
                    ),
                    request => admit_request(
                        request,
                        &mut ready_loop,
                        &tablet,
                        &mut registry,
                        &mut clients,
                        serving_leader,
                        &mut internal_barrier_allocator,
                        &identity,
                    ),
                },
            }
            match drain_ready(
                &mut ready_loop,
                &mut tablet,
                &mut registry,
                &database,
                &transport,
                &snapshot_endpoint,
                &latest_snapshot,
                catalog_cache.as_ref(),
                &snapshot_policy,
                &identity,
                &mut pending_read_states,
            ) {
                Ok(_) => {}
                Err(HostedGroupError::Retryable(error))
                | Err(HostedGroupError::Rejected(error)) => {
                    tracing::debug!(
                        error = %error,
                        "drain after client admit is retryable; will retry pending Ready"
                    );
                    break;
                }
                Err(error) => return Err(error.to_string()),
            }
        }

        if send_read_barrier(
            &mut ready_loop,
            &tablet,
            &mut registry,
            &mut clients,
            serving_leader,
            &mut internal_barrier_allocator,
            &identity,
            &mut pending_read_barriers,
            &mut next_read_index_context,
        ) {
            match drain_ready(
                &mut ready_loop,
                &mut tablet,
                &mut registry,
                &database,
                &transport,
                &snapshot_endpoint,
                &latest_snapshot,
                catalog_cache.as_ref(),
                &snapshot_policy,
                &identity,
                &mut pending_read_states,
            ) {
                Ok(_)
                | Err(HostedGroupError::Retryable(_))
                | Err(HostedGroupError::Rejected(_)) => {}
                Err(error) => return Err(error.to_string()),
            }
        }

        process_pending_read_states(
            &ready_loop,
            &tablet,
            serving_leader,
            &identity,
            &mut pending_read_states,
            &mut pending_read_barriers,
            Instant::now(),
        );

        let now = Instant::now();
        registry.expire_deadlines(now);
        let is_leader = ready_loop.raft().leader_id() == Some(ready_loop.raft().id());
        if *was_leader && !is_leader {
            registry.mark_leadership_lost(ready_loop.raft().hard_state().current_term);
            *leader_activation = None;
            internal_barrier_allocator.clear();
            reject_pending_read_barriers(
                &mut pending_read_barriers,
                &mut pending_read_states,
                ready_loop.raft().leader_id().map(|id| id.get()),
            );
        }
        *was_leader = is_leader;
        let serving_leader = is_leader
            && leader_activation.is_some_and(|activation| {
                activation.term == ready_loop.raft().hard_state().current_term
                    && ready_loop
                        .applied_frontier()
                        .is_some_and(|frontier| frontier.index >= activation.index)
            });
        forward_completions(
            &mut clients,
            &tablet,
            &database,
            serving_leader,
            ready_loop.raft().leader_id().map(|id| id.get()),
            &identity,
        );
        if serving_leader
            || (!is_leader
                && expected_snapshot_install.is_none()
                && pending_snapshot_install.is_none()
                && ready_loop
                    .raft()
                    .conf_state()
                    .contains(ready_loop.raft().id()))
        {
            match maybe_publish_snapshot(
                &mut ready_loop,
                &mut tablet,
                &mut registry,
                &database,
                &transport,
                &snapshot_endpoint,
                &snapshot_store,
                &snapshot_work,
                &cluster_id,
                &mut latest_snapshot,
                &mut pending_local_snapshot,
                &mut last_snapshot_index,
                catalog_cache.as_ref(),
                &snapshot_policy,
                &mut last_snapshot_at,
                &identity,
                &mut pending_read_states,
            ) {
                Ok(()) => {}
                Err(HostedGroupError::Retryable(error))
                | Err(HostedGroupError::Rejected(error)) => {
                    tracing::debug!(
                        error = %error,
                        "snapshot publication drain is retryable; will retry"
                    );
                }
                Err(error) => return Err(error.to_string()),
            }
        }
        match ready_loop.reclaim_wal().map_err(classify_ready_error) {
            Ok(()) | Err(HostedGroupError::Retryable(_)) => {}
            Err(error) => return Err(error.to_string()),
        }
        publish_status(
            &ready_loop,
            ReactorStatusContext {
                serving_leader,
                snapshot: latest_snapshot
                    .as_ref()
                    .map(|image| {
                        (
                            image.metadata.last_included_index,
                            image.metadata.last_included_term,
                        )
                    })
                    .unwrap_or((0, 0)),
                snapshot_install_pending: pending_snapshot_install.is_some()
                    || pending_local_snapshot.is_some(),
                pending_proposals: registry.pending_count(),
                tablet,
                last_state_diagnostics_sample_at,
                ownership: *ownership,
                status: &status,
            },
        );
        Ok(())
    }
}

/// Allocates no-op identities for read barriers owned by this local Raft host.
///
/// Tablet command deduplication requires every client sequence to be strictly
/// contiguous. The allocator therefore advances only after Raft has accepted a
/// proposal into its log. Its client identity is scoped to a Raft term, so an
/// uncommitted entry discarded during a leadership change cannot leave a gap
/// for a future leader on this host.
#[derive(Debug, Default)]
pub(super) struct InternalBarrierAllocator {
    pub(super) term: Option<u64>,
    epoch: u64,
    next_sequence: Option<u64>,
}

impl InternalBarrierAllocator {
    pub(super) fn candidate(
        &mut self,
        term: u64,
        tablet: &TabletCommandApplier<impl MvccStorage>,
        raft_group_id: RaftGroupId,
    ) -> std::result::Result<RequestId, TabletCommandApplyError> {
        let epoch = tablet.state_machine().epoch();
        if self.term != Some(term) || self.epoch != epoch {
            let client_id = internal_barrier_client_id(term);
            self.term = Some(term);
            self.epoch = epoch;
            self.next_sequence = Some(tablet.state_machine().next_sequence_for_client(client_id)?);
        }

        self.candidate_for_group(raft_group_id)
    }

    #[cfg(test)]
    pub(super) fn candidate_for_active_term(
        &self,
    ) -> std::result::Result<RequestId, TabletCommandApplyError> {
        self.candidate_for_group(TABLET_RAFT_GROUP_ID)
    }

    fn candidate_for_group(
        &self,
        raft_group_id: RaftGroupId,
    ) -> std::result::Result<RequestId, TabletCommandApplyError> {
        let term = self
            .term
            .expect("barrier allocator must select a term before a candidate");
        let client_id = internal_barrier_client_id(term);
        let sequence = self
            .next_sequence
            .ok_or(TabletCommandApplyError::RequestSequenceExhausted { client_id })?;
        Ok(RequestId {
            client_id,
            sequence,
            raft_group_id,
        })
    }

    /// Record that the candidate was admitted into the Raft log. This must run
    /// only after `RaftReadyLoop::propose` succeeds; rejected proposals have no
    /// log entry and must retain their candidate sequence for a retry.
    pub(super) fn record_admission(&mut self, sequence: u64) {
        debug_assert_eq!(self.next_sequence, Some(sequence));
        self.next_sequence = sequence.checked_add(1);
    }

    pub(super) fn clear(&mut self) {
        self.term = None;
        self.next_sequence = None;
    }

    #[cfg(test)]
    pub(super) fn activate_term_for_test(&mut self, term: u64, next_sequence: u64) {
        self.term = Some(term);
        self.next_sequence = Some(next_sequence);
    }
}

pub(super) const fn internal_barrier_client_id(term: u64) -> u128 {
    (INTERNAL_BARRIER_CLIENT_NAMESPACE as u128) << 64 | term as u128
}

/// Commit an entry in the newly elected leader's term before exposing it to
/// SQL traffic. This both proves a live quorum and publishes any durable
/// old-term prefix that followers had not learned was committed when the
/// previous leader failed.
#[allow(clippy::too_many_arguments)]
fn refresh_leader_activation<W, LS, SS>(
    ready_loop: &mut RaftReadyLoop<W, LS, SS>,
    tablet: &mut TabletCommandApplier<impl MvccStorage>,
    registry: &mut ProposalRegistry<TabletCommandApplyOutcome, TabletCommandApplyError>,
    database: &SharedLocalDatabase,
    transport: &GroupRaftTransport,
    snapshot_endpoint: &GroupSnapshotEndpoint,
    latest_snapshot: &Option<TabletSnapshotImage>,
    catalog_cache: &dyn CatalogCacheWriter,
    snapshot_policy: &SnapshotPolicy,
    activation: &mut Option<ragnordb_multiraft::proposal::ProposalPosition>,
    internal_barrier_allocator: &mut InternalBarrierAllocator,
    identity: &TabletRuntimeIdentity,
    pending_read_states: &mut Vec<ReadState>,
) -> std::result::Result<(), HostedGroupError>
where
    W: RaftWal,
    LS: LogStore<Vec<u8>>,
    SS: StableStore,
{
    let local_id = ready_loop.raft().id();
    if ready_loop.raft().leader_id() != Some(local_id) {
        *activation = None;
        return Ok(());
    }

    let term = ready_loop.raft().hard_state().current_term;
    if let Some(position) = activation
        .as_ref()
        .copied()
        .filter(|position| position.term == term)
    {
        if ready_loop.raft().read_index_activation_term() == Some(term) {
            return Ok(());
        }
        if ready_loop
            .applied_frontier()
            .is_some_and(|frontier| frontier.index >= position.index)
        {
            ready_loop
                .activate_read_index(term)
                .map_err(classify_ready_error)?;
        }
        return Ok(());
    }

    let fence_floor = match &identity.fence_floor {
        Some(source) => match source.poll(term) {
            Some(floor) => floor,
            None => return Ok(()),
        },
        None => Timestamp(0),
    };

    let _ = drain_ready(
        ready_loop,
        tablet,
        registry,
        database,
        transport,
        snapshot_endpoint,
        latest_snapshot,
        catalog_cache,
        snapshot_policy,
        identity,
        pending_read_states,
    )?;

    tablet.activate_read_fence(fence_floor);
    let request_id = internal_barrier_allocator
        .candidate(term, tablet, identity.target.raft_group_id)
        .map_err(|error| HostedGroupError::Group(error.to_string()))?;
    let envelope = TabletCommandEnvelope::new(
        request_id.clone(),
        identity.target.tablet_id,
        tablet.state_machine().epoch(),
        TabletCommand::Noop(NoopCommand),
    )
    .map_err(|error| HostedGroupError::Group(error.to_string()))?;
    let bytes = envelope
        .encode()
        .map_err(|error| HostedGroupError::Group(error.to_string()))?;
    let index = ready_loop
        .propose(bytes.clone(), bytes.len())
        .map_err(classify_ready_error)?;
    internal_barrier_allocator.record_admission(request_id.sequence);
    *activation = Some(ragnordb_multiraft::proposal::ProposalPosition { term, index });
    let _ = drain_ready(
        ready_loop,
        tablet,
        registry,
        database,
        transport,
        snapshot_endpoint,
        latest_snapshot,
        catalog_cache,
        snapshot_policy,
        identity,
        pending_read_states,
    )?;
    if ready_loop
        .applied_frontier()
        .is_some_and(|frontier| frontier.index >= index)
    {
        ready_loop
            .activate_read_index(term)
            .map_err(classify_ready_error)?;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub(super) fn drain_ready<W, LS, SS>(
    ready_loop: &mut RaftReadyLoop<W, LS, SS>,
    tablet: &mut TabletCommandApplier<impl MvccStorage>,
    registry: &mut ProposalRegistry<TabletCommandApplyOutcome, TabletCommandApplyError>,
    database: &SharedLocalDatabase,
    transport: &GroupRaftTransport,
    snapshot_endpoint: &GroupSnapshotEndpoint,
    latest_snapshot: &Option<TabletSnapshotImage>,
    catalog_cache: &dyn CatalogCacheWriter,
    snapshot_policy: &SnapshotPolicy,
    identity: &TabletRuntimeIdentity,
    pending_read_states: &mut Vec<ReadState>,
) -> std::result::Result<Option<SnapshotMetadata>, HostedGroupError>
where
    W: RaftWal,
    LS: LogStore<Vec<u8>>,
    SS: StableStore,
{
    let Some(ready) = ready_loop
        .persist_next_ready_replicating(&mut |message| {
            if let Err(source) = transport.try_send(message) {
                warn!(
                    group_id = transport.raft_group_id().0,
                    error = %source,
                    "Raft message could not be delivered; Raft will retry",
                );
            }
        })
        .map_err(classify_ready_error)?
    else {
        return Ok(None);
    };

    let classified_messages = classify_ready_messages(ready.messages);
    send_messages(
        transport,
        snapshot_endpoint,
        latest_snapshot,
        classified_messages.persistence_safe,
    );

    let mut frontier = None;
    let mut committed_outcomes = Vec::with_capacity(ready.committed_entries.len());
    for entry in &ready.committed_entries {
        frontier = Some(AppliedRaftFrontier::new(entry.index, entry.term));
        let EntryPayload::Normal(bytes) = &entry.payload else {
            tablet
                .state_machine_mut()
                .apply_frontier_only_at(entry.index, entry.term)
                .map_err(|error| HostedGroupError::Group(error.to_string()))?;
            continue;
        };
        let dispositions = tablet
            .apply_committed_entry(
                ragnordb_multiraft::proposal::ProposalPosition {
                    term: entry.term,
                    index: entry.index,
                },
                bytes,
            )
            .map_err(|error| HostedGroupError::Group(error.to_string()))?;
        snapshot_policy.note_applied(bytes.len());
        publish_committed_entry(
            bytes,
            dispositions.clone(),
            registry,
            database,
            catalog_cache,
            identity,
        )
        .map_err(HostedGroupError::Group)?;
        committed_outcomes.push(dispositions);
    }
    if let Some(frontier) = frontier {
        registry.advance_applied_frontier(frontier.index);
        ready_loop
            .advance_applied_frontier(frontier)
            .map_err(|error| HostedGroupError::Group(error.to_string()))?;
        tablet.release_memtable_admissions_through(frontier.index);
    }
    for outcomes in committed_outcomes {
        resolve_committed_entry_outcomes(
            outcomes,
            ready_loop.applied_frontier(),
            tablet.state_machine().recovery_frontier(),
            registry,
        )
        .map_err(HostedGroupError::Group)?;
    }
    // Read states are emitted only after the Ready's committed entries have
    // applied and the applied frontier has advanced. They authorize a read
    // only; they never mutate or advance that frontier themselves.
    pending_read_states.extend(ready.read_states);
    let snapshot_install = ready.snapshot_install.clone();
    send_messages(
        transport,
        snapshot_endpoint,
        latest_snapshot,
        classified_messages.apply_dependent,
    );
    Ok(snapshot_install)
}

pub(super) fn send_messages(
    transport: &GroupRaftTransport,
    snapshot_endpoint: &GroupSnapshotEndpoint,
    latest_snapshot: &Option<TabletSnapshotImage>,
    messages: Vec<Envelope<Vec<u8>, Vec<u8>>>,
) {
    for message in messages {
        let target_replica = ReplicaId::from_raft(message.to);
        let carries_snapshot = matches!(message.msg, Message::InstallSnapshot(_));
        let target_node = transport.target_node_for_replica(target_replica);

        if let Err(source) = transport.try_send_after_persistence(message) {
            warn!(
                node_id = transport.local_node_id().0,
                group_id = transport.raft_group_id().0,
                replica_id = target_replica.0,
                error = %source,
                "Raft message could not be delivered; Raft will retry",
            );

            continue;
        }

        if carries_snapshot && let Some(image) = latest_snapshot.clone() {
            match target_node {
                Ok(node_id) => {
                    if let Err(source) = snapshot_endpoint.send(node_id, target_replica, image) {
                        warn!(
                            group_id = transport.raft_group_id().0,
                            node_id = node_id.0,
                            replica_id = target_replica.0,
                            error = %source,
                            "tablet snapshot could not be scheduled for transfer",
                        );
                    }
                }

                Err(source) => {
                    warn!(
                        group_id = transport.raft_group_id().0,
                        replica_id = target_replica.0,
                        error = %source,
                        "snapshot peer node could not be resolved",
                    );
                }
            }
        }
    }
}
