use super::*;

#[allow(clippy::large_enum_variant)]
pub(super) enum PendingIncomingSnapshotInstall {
    Received {
        expected: SnapshotMetadata,
        received: ReceivedTabletSnapshot,
    },
    BoundaryPending {
        expected: SnapshotMetadata,
        prepared: PreparedIncomingTabletSnapshotInstall<MemtableMvcc>,
    },
    ReadyPending {
        expected: SnapshotMetadata,
        prepared: PreparedIncomingTabletSnapshotInstall<MemtableMvcc>,
        image: TabletSnapshotImage,
        raft_pointer: RaftSnapshotPointerRecord,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum IncomingSnapshotPhase {
    Received,
    BoundaryPending,
    ReadyPending,
}

impl PendingIncomingSnapshotInstall {
    pub(super) fn phase(&self) -> IncomingSnapshotPhase {
        match self {
            Self::Received { .. } => IncomingSnapshotPhase::Received,
            Self::BoundaryPending { .. } => IncomingSnapshotPhase::BoundaryPending,
            Self::ReadyPending { .. } => IncomingSnapshotPhase::ReadyPending,
        }
    }
}

pub(super) fn snapshot_phase_blocks_host_control(phase: Option<IncomingSnapshotPhase>) -> bool {
    phase == Some(IncomingSnapshotPhase::ReadyPending)
}

pub(super) fn snapshot_boundary_hard_state(
    mut current: HardState,
    frontier: AppliedTabletFrontier,
) -> HardState {
    current.commit = current.commit.max(frontier.index);
    current
}

pub(super) fn prepare_local_snapshot_once<T, E>(
    pending: &mut Option<T>,
    prepare: impl FnOnce() -> std::result::Result<T, E>,
) -> std::result::Result<(), E> {
    if pending.is_none() {
        *pending = Some(prepare()?);
    }

    Ok(())
}

/// Locally generated snapshot whose immutable file is already published but
/// whose Raft/A-WAL boundary has not yet been acknowledged.
///
/// Retryable WAL admission must reuse this exact image and pointer. Generating
/// another immutable snapshot for every NotStaged(false) result would turn
/// ordinary backpressure into unbounded snapshot-file growth.
pub(super) struct PendingLocalSnapshotPublication {
    pub(super) frontier: AppliedTabletFrontier,
    pub(super) image: TabletSnapshotImage,
    pub(super) pointer: TabletSnapshotPointer,
    pub(super) raft_pointer: RaftSnapshotPointerRecord,
}

#[derive(Clone)]
pub(super) struct SnapshotPolicy {
    pub(super) interval_entries: u64,
    pub(super) interval_bytes: u64,
    pub(super) min_elapsed: Duration,
    pub(super) applied_bytes: Arc<AtomicU64>,
    pub(super) configuration_seen: Arc<Mutex<(u64, u64)>>,
}

impl SnapshotPolicy {
    pub(super) fn note_applied(&self, bytes: usize) {
        self.applied_bytes
            .fetch_add(u64::try_from(bytes).unwrap_or(u64::MAX), Ordering::Relaxed);
    }

    fn is_due(&self, applied_index: u64, snapshot_index: u64, last_snapshot_at: Instant) -> bool {
        last_snapshot_at.elapsed() >= self.min_elapsed
            && (applied_index.saturating_sub(snapshot_index) >= self.interval_entries
                || self.applied_bytes.load(Ordering::Relaxed) >= self.interval_bytes)
    }

    fn configuration_since(&self, version: u64, applied_index: u64) -> u64 {
        let mut seen = self
            .configuration_seen
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if seen.0 != version {
            *seen = (version, applied_index);
        }
        seen.1
    }

    pub(super) fn reset(&self) {
        self.applied_bytes.store(0, Ordering::Relaxed);
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn maybe_publish_snapshot<W, LS, SS>(
    ready_loop: &mut RaftReadyLoop<W, LS, SS>,
    tablet: &mut TabletCommandApplier<impl MvccStorage>,
    registry: &mut ProposalRegistry<TabletCommandApplyOutcome, TabletCommandApplyError>,
    database: &SharedLocalDatabase,
    transport: &GroupRaftTransport,
    snapshot_endpoint: &GroupSnapshotEndpoint,
    store: &FileTabletSnapshotStore,
    work: &SnapshotWorkController,
    cluster_id: &str,
    latest_snapshot: &mut Option<TabletSnapshotImage>,
    pending_local_snapshot: &mut Option<PendingLocalSnapshotPublication>,
    last_snapshot_index: &mut u64,
    catalog_cache: &dyn CatalogCacheWriter,
    snapshot_policy: &SnapshotPolicy,
    last_snapshot_at: &mut Instant,
    identity: &TabletRuntimeIdentity,
    pending_read_states: &mut Vec<ReadState>,
) -> std::result::Result<(), HostedGroupError>
where
    W: RaftWal,
    LS: LogStore<Vec<u8>>,
    SS: StableStore,
{
    if pending_local_snapshot.is_none() {
        let Some(frontier) = ready_loop.applied_frontier() else {
            return Ok(());
        };

        let absorbed = tablet.state_machine().absorbed_index();
        if absorbed <= *last_snapshot_index
            && !snapshot_policy.is_due(frontier.index, *last_snapshot_index, *last_snapshot_at)
        {
            return Ok(());
        }
        if snapshot_endpoint.is_sending() {
            return Ok(());
        }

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

        // `drain_ready` may have advanced application state, so snapshot the
        // exact frontier observed after the drain rather than the pre-drain
        // candidate.
        let frontier = ready_loop.applied_frontier().ok_or_else(|| {
            HostedGroupError::Group(
                "applied frontier disappeared during snapshot generation".to_string(),
            )
        })?;
        let frontier = AppliedTabletFrontier::new(frontier.index, frontier.term);

        let local_replica_id = ReplicaId(ready_loop.raft().id().get());
        let conf_state = tablet_snapshot_conf_state(ready_loop.raft().conf_state())
            .map_err(|error| HostedGroupError::Group(error.to_string()))?;
        let snapshot_id = |index: u64| index << 16 | local_replica_id.0 & 0xffff;
        let group_error = |error: String| HostedGroupError::Group(error);
        let (image, frontier) = if tablet.state_machine().tablet().storage().table_bytes()
            > store.max_file_bytes().min(TABLE_SNAPSHOT_MIN_BYTES)
        {
            let raft = ready_loop.raft();
            let since = snapshot_policy
                .configuration_since(raft.conf_state().version, frontier.index)
                .max(*last_snapshot_index + 1)
                .max(absorbed);
            let staged = store.stage_tables();
            let Some(checkpoint) = tablet
                .state_machine_mut()
                .checkpoint_tables(staged.path(), since)
                .map_err(|error| group_error(error.to_string()))?
            else {
                return Ok(());
            };
            let removed = raft
                .last_removed_replica()
                .map(|(id, index, term, version)| (ReplicaId::from_raft(id), index, term, version));
            let image = generate_table_snapshot(
                tablet.state_machine(),
                cluster_id,
                local_replica_id,
                snapshot_id(checkpoint.applied_index),
                conf_state,
                &checkpoint,
                removed,
            )
            .map_err(|error| group_error(error.to_string()))?;
            store
                .publish_tables(staged, &image.metadata)
                .map_err(|error| group_error(error.to_string()))?;
            let frontier =
                AppliedTabletFrontier::new(checkpoint.applied_index, checkpoint.applied_term);
            (image, frontier)
        } else {
            let image = generate_tablet_snapshot_from_ready_loop(
                work,
                ready_loop,
                tablet.state_machine(),
                cluster_id,
                local_replica_id,
                snapshot_id(frontier.index),
                conf_state,
            )
            .map_err(classify_snapshot_integration_error)?;
            (image, frontier)
        };
        let pointer = match store.publish(&image) {
            Err(
                error @ ragnordb_tablet::snapshot::TabletSnapshotStoreError::SnapshotFileTooLarge {
                    ..
                },
            ) => {
                tracing::warn!(%error, "tablet snapshot skipped; its Raft log is not compacted");
                *last_snapshot_at = Instant::now();
                return Ok(());
            }
            published => published.map_err(|error| HostedGroupError::Group(error.to_string()))?,
        };
        let identity = ready_loop.persistence().log_view().identity();
        let raft_pointer = raft_pointer_for_tablet(identity, &pointer)
            .map_err(|error| HostedGroupError::Group(error.to_string()))?;

        prepare_local_snapshot_once(pending_local_snapshot, || {
            Ok::<_, HostedGroupError>(PendingLocalSnapshotPublication {
                frontier,
                image,
                pointer,
                raft_pointer,
            })
        })?;
    }

    {
        let pending = pending_local_snapshot
            .as_ref()
            .expect("local snapshot candidate was prepared above");

        // Like incoming snapshot retry, HardState must be sampled at each WAL
        // attempt because the group may have observed a later term since the
        // image was generated.
        let hard_state =
            snapshot_boundary_hard_state(ready_loop.raft().hard_state(), pending.frontier);

        persist_tablet_snapshot_boundary_via_ready_loop(
            ready_loop,
            &pending.pointer,
            pending.frontier,
            hard_state,
        )
        .map_err(classify_snapshot_integration_error)?;
    }

    let pending = pending_local_snapshot
        .take()
        .expect("persisted local snapshot candidate must exist");

    let core_snapshot = TabletSnapshotTransfer::from_image(pending.image.clone())
        .map_err(|error| HostedGroupError::Group(error.to_string()))?
        .into_core_snapshot();
    ready_loop
        .restore_persisted_snapshot(&pending.raft_pointer, core_snapshot)
        .map_err(classify_ready_error)?;

    *last_snapshot_index = pending.frontier.index;
    *last_snapshot_at = Instant::now();
    snapshot_policy.reset();
    *latest_snapshot = Some(pending.image);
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
    release_replica_retention(ready_loop)
        .map_err(|error| HostedGroupError::Group(error.to_string()))?;
    store
        .prune_older_snapshots(&pending.pointer)
        .map_err(|error| HostedGroupError::Group(error.to_string()))?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
#[allow(dead_code)]
fn install_received_snapshot<W, LS, SS>(
    received: ReceivedTabletSnapshot,
    ready_loop: &mut RaftReadyLoop<W, LS, SS>,
    tablet: &mut TabletCommandApplier,
    registry: &mut ProposalRegistry<TabletCommandApplyOutcome, TabletCommandApplyError>,
    database: &SharedLocalDatabase,
    transport: &GroupRaftTransport,
    snapshot_endpoint: &GroupSnapshotEndpoint,
    store: &FileTabletSnapshotStore,
    work: &SnapshotWorkController,
    cluster_id: &str,
    latest_snapshot: &mut Option<TabletSnapshotImage>,
    catalog_cache: &dyn CatalogCacheWriter,
    snapshot_policy: &SnapshotPolicy,
    identity: &TabletRuntimeIdentity,
) -> std::result::Result<(), String>
where
    W: RaftWal,
    LS: LogStore<Vec<u8>>,
    SS: StableStore,
{
    let local_replica_id = ReplicaId(ready_loop.raft().id().get());
    if received.metadata.cluster_id != cluster_id
        || received.metadata.replica_id != local_replica_id
    {
        return Err("received snapshot does not belong to this cluster replica".to_string());
    }
    let target = TabletSnapshotInstallTarget {
        cluster_id: cluster_id.to_string(),
        raft_group_id: identity.target.raft_group_id,
        replica_id: local_replica_id,
        tablet_id: identity.target.tablet_id,
        table_id: identity.target.table_id,
        tablet_epoch: identity.target.tablet_epoch,
    };
    let mut hard_state = ready_loop.raft().hard_state();
    hard_state.commit = hard_state.commit.max(received.metadata.last_included_index);
    let durable = install_incoming_tablet_snapshot(
        work,
        store,
        received.session,
        &target,
        ready_loop,
        hard_state,
    )
    .map_err(|error| error.to_string())?;
    let image = store
        .load_verified(&durable.installed.pointer)
        .map_err(|error| error.to_string())?;
    let core_snapshot = TabletSnapshotTransfer::from_image(image.clone())
        .map_err(|error| error.to_string())?
        .into_core_snapshot();
    ready_loop
        .complete_snapshot_install(core_snapshot)
        .map_err(|error| error.to_string())?;
    let raft_identity = ready_loop.persistence().log_view().identity();
    let raft_pointer = raft_pointer_for_tablet(raft_identity, &durable.installed.pointer)
        .map_err(|error| error.to_string())?;
    let ready = ready_loop
        .persist_ready_after_snapshot_boundary(&raft_pointer)
        .map_err(|error| error.to_string())?
        .ok_or_else(|| "completed snapshot install produced no Ready generation".to_string())?;
    let classified_messages = classify_ready_messages(ready.messages);
    send_messages(
        transport,
        snapshot_endpoint,
        latest_snapshot,
        classified_messages.persistence_safe,
    );

    let mut replacement = TabletCommandApplier::new(durable.installed.state_machine);
    replacement.inherit_memtable_admissions(tablet);
    *tablet = replacement;
    if identity.sql_mirror_enabled {
        database
            .blocking_lock()
            .install_replicated_storage(
                identity.target.table_id,
                tablet.state_machine().tablet().storage().clone(),
            )
            .map_err(|error| error.to_string())?;
    }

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
            .map_err(|error| error.to_string())?;
        snapshot_policy.note_applied(bytes.len());
        publish_committed_entry(
            bytes,
            dispositions.clone(),
            registry,
            database,
            catalog_cache,
            identity,
        )?;
        committed_outcomes.push(dispositions);
    }
    registry.advance_applied_frontier(frontier.index);
    ready_loop
        .advance_applied_frontier(frontier)
        .map_err(|error| error.to_string())?;
    for outcomes in committed_outcomes {
        resolve_committed_entry_outcomes(
            outcomes,
            ready_loop.applied_frontier(),
            tablet.state_machine().recovery_frontier(),
            registry,
        )?;
    }
    *latest_snapshot = Some(image);
    snapshot_policy.reset();
    send_messages(
        transport,
        snapshot_endpoint,
        latest_snapshot,
        classified_messages.apply_dependent,
    );
    release_replica_retention(ready_loop)?;
    store
        .prune_older_snapshots(&durable.installed.pointer)
        .map_err(|error| error.to_string())?;
    Ok(())
}

pub(super) fn release_replica_retention<W, LS, SS>(
    ready_loop: &mut RaftReadyLoop<W, LS, SS>,
) -> std::result::Result<(), String>
where
    W: RaftWal,
    LS: LogStore<Vec<u8>>,
    SS: StableStore,
{
    let floor = ready_loop
        .persistence()
        .minimum_recovery_lsn()
        .unwrap_or(Lsn::ZERO);
    ready_loop
        .release_retention(floor)
        .map(|_| ())
        .map_err(|error| error.to_string())
}

fn tablet_snapshot_conf_state(
    conf_state: &raft::types::ConfState,
) -> std::result::Result<TabletSnapshotConfState, String> {
    TabletSnapshotConfState::new(
        conf_state.version,
        conf_state
            .voters
            .iter()
            .map(|replica_id| ReplicaId(replica_id.get())),
        conf_state
            .learners
            .iter()
            .map(|replica_id| ReplicaId(replica_id.get())),
        conf_state
            .outgoing_voters
            .iter()
            .map(|replica_id| ReplicaId(replica_id.get())),
    )
    .map_err(|error| error.to_string())
}
