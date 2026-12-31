use super::*;

/// Wake source shared by the host's local request producers. The host thread
/// is bound after it starts; requests submitted before that point remain in
/// bounded channels and are drained during the first turn.
#[derive(Clone)]
pub(crate) struct HostWake {
    pub(super) thread: Arc<Mutex<Option<thread::Thread>>>,
}

impl HostWake {
    pub(crate) fn new() -> Self {
        Self {
            thread: Arc::new(Mutex::new(None)),
        }
    }

    pub(crate) fn bind_current_thread(&self) {
        *self
            .thread
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(thread::current());
    }

    pub(crate) fn wake(&self) {
        if let Some(thread) = self
            .thread
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .as_ref()
            .cloned()
        {
            thread.unpark();
        }
    }
}

/// Converts elapsed wall time into the logical ticks expected by Raft while
/// allowing the host thread to park until the next sparse deadline. The
/// logical clock advances only in whole intervals, so a delayed wakeup may
/// catch up several ticks but can never stretch a configured heartbeat or
/// election timeout.
pub(super) struct SparseTickClock {
    interval: Duration,
    last_boundary: Instant,
}

impl SparseTickClock {
    pub(super) fn new(interval: Duration) -> Self {
        Self {
            interval,
            last_boundary: Instant::now(),
        }
    }

    fn take_elapsed_ticks(&mut self, now: Instant) -> u64 {
        let interval_nanos = self.interval.as_nanos().max(1);
        let elapsed_nanos = now.saturating_duration_since(self.last_boundary).as_nanos();
        let ticks = elapsed_nanos / interval_nanos;
        let ticks = u64::try_from(ticks).unwrap_or(u64::MAX);

        if ticks == 0 {
            return 0;
        }

        if ticks <= u64::from(u32::MAX)
            && let Some(advance) = self.interval.checked_mul(ticks as u32)
        {
            self.last_boundary += advance;
        } else {
            // A process paused for more than u32::MAX intervals has already
            // exceeded every configured Raft safety window. Dropping the
            // unrepresentable remainder is preferable to overflowing the
            // duration arithmetic; the next loop still advances normally.
            self.last_boundary = now;
        }

        ticks
    }

    fn duration_until_ticks(&self, ticks: u64) -> Duration {
        let elapsed = self.last_boundary.elapsed();
        if ticks == 0 {
            return Duration::ZERO;
        }

        let target = if ticks <= u64::from(u32::MAX) {
            self.interval
                .checked_mul(ticks as u32)
                .unwrap_or(Duration::from_secs(1))
        } else {
            Duration::from_secs(1)
        };
        target.saturating_sub(elapsed)
    }
}

pub(super) struct PendingMetadataProposal {
    pub(super) request_id: RequestId,
    pub(super) reply: mpsc::Sender<Result<MetadataApplyOutcome>>,
    pub(super) deadline: Instant,
}

/// Compute the host parking interval without allowing a completed startup
/// retry deadline to keep an idle host in a zero-duration yield loop.
///
/// Runnable work always wins. During bootstrap, the retry deadline may wake
/// the host earlier than its next Raft timer; after bootstrap, the retry
/// deadline is intentionally ignored because it is no longer maintained.
pub(super) fn host_scheduler_wait(
    runnable: bool,
    timer_wait: Duration,
    startup_retry_wait: Option<Duration>,
) -> Duration {
    if runnable {
        return Duration::ZERO;
    }

    startup_retry_wait.map_or(timer_wait, |retry_wait| timer_wait.min(retry_wait))
}

const BOOKKEEPING_INTERVAL: Duration = Duration::from_millis(10);

#[allow(clippy::too_many_arguments)]
pub(super) fn run_host(
    mut host: MultiRaftHost<LocalWal>,
    transport: NodeRaftTransport,
    inbound: NodeRaftInbound,
    metadata_requests: mpsc::Receiver<MetadataHostRequest>,
    shutdown: Arc<AtomicBool>,
    metadata: MetadataRuntimeHandle,
    host_status: SharedMultiRaftHostStatus,
    cluster_id: String,
    metadata_nodes: Vec<NodeDescriptor>,
    metadata_replica_to_node: BTreeMap<ReplicaId, NodeId>,
    metadata_ready: mpsc::SyncSender<std::result::Result<(), String>>,
    mut tablet_lifecycle: TabletLifecycleManager,
    join_requests: mpsc::Receiver<ReplicaJoinAdmission>,
    replica_join_rpc: ReplicaJoinRpcClient,
    host_wake: HostWake,
) {
    host_wake.bind_current_thread();
    inbound.bind_current_thread();
    let mut timer_clock = SparseTickClock::new(TICK_INTERVAL);

    let mut pending_metadata = BTreeMap::<u64, PendingMetadataProposal>::new();
    let mut pending_metadata_by_request = HashMap::<RequestId, u64>::new();

    host.schedule_all_groups_after(1)
        .expect("active MultiRaft host must accept startup timer scheduling");
    publish_host_status(&host_status, &host, pending_metadata.len());

    let mut timestamps = TimestampAuthority::default();
    let mut next_metadata_attempt = Instant::now();

    let mut startup_sender = Some(metadata_ready);
    let mut next_bookkeeping = Instant::now();
    let mut reconciled_generation = None;

    while !shutdown.load(Ordering::Acquire) {
        if let Err(error) = reconcile_draining_leadership(
            &mut host,
            &transport,
            &metadata,
            &metadata_replica_to_node,
        ) {
            publish_host_status(&host_status, &host, pending_metadata.len());
            signal_metadata_failure(&mut startup_sender, error.to_string());
            fail_pending_metadata(
                &mut pending_metadata,
                &mut pending_metadata_by_request,
                error,
            );
            tracing::error!("draining-node leadership handoff failed");
            return;
        }

        let mut admitted_joins = 0;
        while admitted_joins < REPLICA_JOIN_REQUEST_CHANNEL_CAPACITY {
            let Ok(admission) = join_requests.try_recv() else {
                break;
            };
            admitted_joins += 1;
            let result = tablet_lifecycle.admit_replica_join(
                &mut host,
                &metadata,
                admission.source_node_id,
                &admission.request,
                true,
                false,
            );
            let response = match result {
                Ok(()) => ReplicaJoinAdmissionResult {
                    success: true,
                    error_message: String::new(),
                },
                Err(error) => ReplicaJoinAdmissionResult {
                    success: false,
                    error_message: error.to_string(),
                },
            };
            let _ = admission.reply.send(response);
        }

        if !service_metadata_requests(
            &mut host,
            &transport,
            &metadata_requests,
            &mut pending_metadata,
            &mut pending_metadata_by_request,
            &mut timestamps,
            METADATA_REQUEST_BUDGET,
        ) {
            publish_host_status(&host_status, &host, pending_metadata.len());
            fail_pending_metadata(
                &mut pending_metadata,
                &mut pending_metadata_by_request,
                Error::RecoveryRequired {
                    reason: "metadata host entered recovery-required state".to_string(),
                },
            );
            return;
        }

        let mut admitted_messages = 0;
        while admitted_messages < HOST_MESSAGE_BUDGET {
            let Ok(message) = inbound.try_recv() else {
                break;
            };

            match host.enqueue_message(message) {
                Ok(()) => admitted_messages += 1,

                Err(MultiRaftHostError::RecoveryRequired) => {
                    publish_host_status(&host_status, &host, pending_metadata.len());
                    signal_metadata_failure(
                        &mut startup_sender,
                        "shared Raft WAL requires node recovery".to_string(),
                    );

                    tracing::error!("shared Raft WAL requires node recovery");

                    fail_pending_metadata(
                        &mut pending_metadata,
                        &mut pending_metadata_by_request,
                        Error::RecoveryRequired {
                            reason: "shared Raft WAL requires node recovery".to_string(),
                        },
                    );

                    return;
                }

                Err(error) => {
                    tracing::warn!(
                        error = %error,
                        "Raft group message was rejected",
                    );
                }
            }
        }

        let mut confirmed_reads = Vec::new();
        let elapsed_ticks = timer_clock.take_elapsed_ticks(Instant::now());
        match host.run_turn(
            elapsed_ticks,
            MultiRaftTurnBudget {
                max_groups: HOST_GROUP_BUDGET,
                max_messages: HOST_MESSAGE_BUDGET,
                ..MultiRaftTurnBudget::default()
            },
        ) {
            Ok(turn) => {
                send_outbound(&transport, turn.outbound);
                confirmed_reads = turn.read_states;
            }

            Err(MultiRaftHostError::RecoveryRequired) => {
                publish_host_status(&host_status, &host, pending_metadata.len());
                signal_metadata_failure(
                    &mut startup_sender,
                    "shared Raft WAL requires node recovery".to_string(),
                );

                tracing::error!("shared Raft WAL requires node recovery");

                fail_pending_metadata(
                    &mut pending_metadata,
                    &mut pending_metadata_by_request,
                    Error::RecoveryRequired {
                        reason: "shared Raft WAL requires node recovery".to_string(),
                    },
                );

                return;
            }

            Err(error) => {
                tracing::warn!(
                    error = %error,
                    "bounded MultiRaft host turn failed",
                );
            }
        }

        let now = Instant::now();

        drain_metadata_results(
            &metadata,
            &mut pending_metadata,
            &mut pending_metadata_by_request,
            &mut timestamps,
        );
        timestamps.service(&mut host, &transport, &metadata, confirmed_reads);
        let generation = Some(metadata.state_snapshot_with_generation().0);
        let bookkeeping_due =
            now >= next_bookkeeping || admitted_joins > 0 || generation != reconciled_generation;
        if bookkeeping_due {
            next_bookkeeping = now + BOOKKEEPING_INTERVAL;
            reconciled_generation = generation;
            if let Err(error) = tablet_lifecycle.reconcile(&mut host, &metadata, true) {
                publish_host_status(&host_status, &host, pending_metadata.len());
                signal_metadata_failure(&mut startup_sender, error.to_string());
                fail_pending_metadata(
                    &mut pending_metadata,
                    &mut pending_metadata_by_request,
                    error,
                );
                tracing::error!("metadata tablet lifecycle reconciliation failed");
                return;
            }
            if let Err(error) = tablet_lifecycle.reconcile_membership(
                &mut host,
                &metadata,
                &replica_join_rpc,
                &metadata_replica_to_node,
            ) {
                tracing::warn!(error = %error, "membership reconciliation pass failed; retrying");
            }
            if let Err(error) = tablet_lifecycle.reconcile_retirement_records(&mut host, &metadata)
            {
                tracing::warn!(error = %error, "replica retirement publication pass failed; retrying");
            }
            if let Err(error) = tablet_lifecycle.reconcile_node_drain(
                &mut host,
                &metadata,
                &metadata_replica_to_node,
            ) {
                tracing::warn!(error = %error, "node-drain orchestration pass failed; retrying");
            }
        }
        expire_metadata_proposals(&mut pending_metadata, &mut pending_metadata_by_request, now);

        if startup_sender.is_some() && now >= next_metadata_attempt {
            match next_metadata_bootstrap_command(&metadata, &cluster_id, &metadata_nodes) {
                Ok(None) => {
                    if let Some(sender) = startup_sender.take() {
                        let _ = sender.send(Ok(()));
                    }
                }

                Ok(Some(command)) => {
                    match command.encode() {
                        Ok(encoded) => {
                            let encoded_len = encoded.len();

                            match host.propose(METADATA_RAFT_GROUP_ID, encoded, encoded_len) {
                                Ok(proposal) => {
                                    send_outbound(&transport, proposal.outbound);
                                }

                                // Followers reject proposals and a retryable
                                // persistence boundary may delay one attempt.
                                // Neither condition is startup corruption.
                                Err(MultiRaftHostError::GroupRejected {
                                    raft_group_id, ..
                                })
                                | Err(MultiRaftHostError::GroupRetryable {
                                    raft_group_id, ..
                                }) if raft_group_id == METADATA_RAFT_GROUP_ID => {}

                                Err(MultiRaftHostError::RecoveryRequired) => {
                                    signal_metadata_failure(
                                        &mut startup_sender,
                                        "shared Raft WAL requires recovery while initializing metadata"
                                            .to_string(),
                                    );

                                    return;
                                }

                                Err(error) => {
                                    signal_metadata_failure(
                                        &mut startup_sender,
                                        format!("metadata bootstrap proposal failed: {error}"),
                                    );

                                    return;
                                }
                            }
                        }

                        Err(error) => {
                            signal_metadata_failure(
                                &mut startup_sender,
                                format!("encode metadata bootstrap command: {error}"),
                            );

                            return;
                        }
                    }
                }

                Err(reason) => {
                    signal_metadata_failure(&mut startup_sender, reason);

                    return;
                }
            }

            next_metadata_attempt = now + METADATA_BOOTSTRAP_RETRY_INTERVAL;
        }

        if bookkeeping_due {
            publish_host_status(&host_status, &host, pending_metadata.len());
        }

        let startup_retry_wait = startup_sender
            .is_some()
            .then(|| next_metadata_attempt.saturating_duration_since(now));
        let timer_wait = host
            .next_timer_delay_ticks()
            .map(|ticks| timer_clock.duration_until_ticks(ticks.max(1)))
            .unwrap_or_else(|| Duration::from_secs(1));
        let mut wait =
            host_scheduler_wait(host.has_runnable_work(), timer_wait, startup_retry_wait);
        if !bookkeeping_due {
            wait = wait.min(next_bookkeeping.saturating_duration_since(Instant::now()));
        }

        if wait.is_zero() {
            thread::yield_now();
        } else {
            thread::park_timeout(wait);
        }
    }

    graceful_leadership_handoff(
        &mut host,
        &transport,
        &inbound,
        &metadata,
        &metadata_replica_to_node,
    );

    publish_host_status(&host_status, &host, pending_metadata.len());
}

/// Select the smallest eligible replica ID so transfer decisions are stable
/// across host turns. Eligibility is deliberately stricter than the Raft
/// core's final validation: the scheduler only asks a current, non-joint
/// voter on an Active physical node that already advertises the leader's
/// complete log frontier.
pub(super) struct TransferTargetState<'a> {
    pub(super) leader_replica_id: Option<ReplicaId>,
    pub(super) voters: &'a [ReplicaId],
    pub(super) learners: &'a [ReplicaId],
    pub(super) outgoing_voters: &'a [ReplicaId],
    pub(super) replica_match_indices: &'a [(ReplicaId, u64)],
    pub(super) last_log_index: u64,
}

pub(super) fn select_transfer_target(
    state: TransferTargetState<'_>,
    replica_to_node: &BTreeMap<ReplicaId, NodeId>,
    active_nodes: &BTreeSet<NodeId>,
) -> Option<ReplicaId> {
    state
        .voters
        .iter()
        .copied()
        .filter(|replica_id| Some(*replica_id) != state.leader_replica_id)
        .filter(|replica_id| !state.learners.contains(replica_id))
        .filter(|replica_id| !state.outgoing_voters.contains(replica_id))
        .filter(|replica_id| {
            state
                .replica_match_indices
                .iter()
                .any(|(candidate, match_index)| {
                    candidate == replica_id && *match_index >= state.last_log_index
                })
        })
        .filter(|replica_id| {
            replica_to_node
                .get(replica_id)
                .is_some_and(|node_id| active_nodes.contains(node_id))
        })
        .min()
}

pub(super) fn active_node_ids(state: &MetadataState) -> BTreeSet<NodeId> {
    state
        .nodes()
        .filter(|node| node.lifecycle == NodeLifecycle::Active)
        .map(|node| node.node_id)
        .collect()
}

/// Resolve the physical placement authority used to choose a transfer target.
/// Metadata-group membership comes from its durable bootstrap; tablet-group
/// membership comes from the committed desired placement. Neither mapping is
/// inferred from a NodeId because replica IDs are independently allocated.
pub(super) fn replica_routes_for_group(
    state: &MetadataState,
    raft_group_id: RaftGroupId,
    metadata_replica_to_node: &BTreeMap<ReplicaId, NodeId>,
) -> BTreeMap<ReplicaId, NodeId> {
    if [METADATA_RAFT_GROUP_ID, TABLET_RAFT_GROUP_ID].contains(&raft_group_id) {
        return metadata_replica_to_node.clone();
    }

    state
        .tablet_for_raft_group(raft_group_id)
        .and_then(|tablet| state.desired_placement(tablet.tablet_id))
        .map(|placement| {
            placement
                .replicas
                .iter()
                .map(|replica| (replica.replica_id, replica.node_id))
                .collect()
        })
        .unwrap_or_default()
}

/// Initiate one bounded transfer and release any targeted control message
/// through the normal physical-node transport. Retryable outcomes are
/// expected while a target is catching up or a previous transfer is active;
/// shared-WAL uncertainty remains fatal and is propagated to the host owner.
pub(super) fn request_leadership_transfer(
    host: &mut MultiRaftHost<LocalWal>,
    transport: &NodeRaftTransport,
    group_status: &MultiRaftGroupStatus,
    replica_to_node: &BTreeMap<ReplicaId, NodeId>,
    active_nodes: &BTreeSet<NodeId>,
    reason: &str,
) -> Result<()> {
    let Some(target) = select_transfer_target(
        TransferTargetState {
            leader_replica_id: group_status.leader_replica_id,
            voters: &group_status.voters,
            learners: &group_status.learners,
            outgoing_voters: &group_status.outgoing_voters,
            replica_match_indices: &group_status.replica_match_indices,
            last_log_index: group_status.last_log_index,
        },
        replica_to_node,
        active_nodes,
    ) else {
        tracing::debug!(
            raft_group_id = group_status.identity.raft_group_id.0,
            reason,
            "no eligible voter is ready for leadership transfer",
        );
        return Ok(());
    };

    match host.transfer_leadership(
        group_status.identity.raft_group_id,
        target,
        LEADERSHIP_TRANSFER_TIMEOUT_TICKS,
    ) {
        Ok(transfer) => {
            send_outbound(transport, transfer.outbound);
            tracing::info!(
                raft_group_id = group_status.identity.raft_group_id.0,
                target_replica_id = target.0,
                reason,
                "leadership transfer requested",
            );
        }

        Err(MultiRaftHostError::GroupRejected { .. })
        | Err(MultiRaftHostError::GroupRetryable { .. }) => {
            tracing::debug!(
                raft_group_id = group_status.identity.raft_group_id.0,
                target_replica_id = target.0,
                reason,
                "leadership transfer will be retried",
            );
        }

        Err(error) => return Err(host_error(error)),
    }

    Ok(())
}

/// Keep a node that metadata has moved beyond Active from retaining
/// leadership. The check runs before request admission so the transfer fence
/// is installed before another metadata or tablet proposal can be accepted by
/// the local host.
fn reconcile_draining_leadership(
    host: &mut MultiRaftHost<LocalWal>,
    transport: &NodeRaftTransport,
    metadata: &MetadataRuntimeHandle,
    metadata_replica_to_node: &BTreeMap<ReplicaId, NodeId>,
) -> Result<()> {
    let node_id = host.node_id();
    let Some(node) = metadata.node(node_id) else {
        return Ok(());
    };
    if node.lifecycle == NodeLifecycle::Active {
        return Ok(());
    }

    let state = metadata.state_snapshot();
    let active_nodes = active_node_ids(&state);
    for group_status in host.status().groups {
        if group_status.role != Some(ragnordb_multiraft::host::MultiRaftRole::Leader) {
            continue;
        }

        let routes = replica_routes_for_group(
            &state,
            group_status.identity.raft_group_id,
            metadata_replica_to_node,
        );
        request_leadership_transfer(
            host,
            transport,
            &group_status,
            &routes,
            &active_nodes,
            "node lifecycle is no longer Active",
        )?;
    }

    Ok(())
}

fn drain_shutdown_messages(
    host: &mut MultiRaftHost<LocalWal>,
    inbound: &NodeRaftInbound,
) -> Result<()> {
    let mut admitted_messages = 0;
    while admitted_messages < HOST_MESSAGE_BUDGET {
        match inbound.try_recv() {
            Ok(message) => match host.enqueue_message(message) {
                Ok(()) => admitted_messages += 1,
                Err(MultiRaftHostError::RecoveryRequired) => {
                    return Err(Error::RecoveryRequired {
                        reason:
                            "shared Raft WAL requires recovery during shutdown leadership handoff"
                                .to_string(),
                    });
                }
                Err(error) => tracing::debug!(
                    error = %error,
                    "Raft message was not admitted during shutdown handoff",
                ),
            },
            Err(mpsc::TryRecvError::Empty | mpsc::TryRecvError::Disconnected) => break,
        }
    }

    Ok(())
}

/// Give every local leader a bounded opportunity to hand off before the
/// worker exits. The host continues to process Raft messages and logical
/// ticks during this window, which lets the target receive the final frontier
/// and start an ordinary election if the targeted transfer times out.
fn graceful_leadership_handoff(
    host: &mut MultiRaftHost<LocalWal>,
    transport: &NodeRaftTransport,
    inbound: &NodeRaftInbound,
    metadata: &MetadataRuntimeHandle,
    metadata_replica_to_node: &BTreeMap<ReplicaId, NodeId>,
) {
    let deadline = Instant::now() + SHUTDOWN_LEADERSHIP_TRANSFER_DEADLINE;
    let mut timer_clock = SparseTickClock::new(TICK_INTERVAL);

    loop {
        if let Err(error) = drain_shutdown_messages(host, inbound) {
            tracing::error!(error = %error, "shutdown leadership handoff hit recovery-required state");
            break;
        }

        let state = metadata.state_snapshot();
        let active_nodes = active_node_ids(&state);
        let leaders = host
            .status()
            .groups
            .into_iter()
            .filter(|group_status| {
                group_status.role == Some(ragnordb_multiraft::host::MultiRaftRole::Leader)
            })
            .collect::<Vec<_>>();

        if leaders.is_empty() {
            tracing::info!("all local Raft leadership was handed off before shutdown");
            break;
        }

        for group_status in &leaders {
            let routes = replica_routes_for_group(
                &state,
                group_status.identity.raft_group_id,
                metadata_replica_to_node,
            );
            if let Err(error) = request_leadership_transfer(
                host,
                transport,
                group_status,
                &routes,
                &active_nodes,
                "graceful shutdown",
            ) {
                tracing::warn!(
                    error = %error,
                    raft_group_id = group_status.identity.raft_group_id.0,
                    "shutdown leadership transfer could not be started",
                );
            }
        }

        let elapsed_ticks = timer_clock.take_elapsed_ticks(Instant::now());
        match host.run_turn(
            elapsed_ticks,
            MultiRaftTurnBudget {
                max_groups: HOST_GROUP_BUDGET,
                max_messages: HOST_MESSAGE_BUDGET,
                ..MultiRaftTurnBudget::default()
            },
        ) {
            Ok(turn) => send_outbound(transport, turn.outbound),
            Err(error) => tracing::debug!(error = %error, "shutdown host turn failed"),
        }

        let now = Instant::now();
        if now >= deadline {
            break;
        }

        let wait = if host.has_runnable_work() {
            Duration::ZERO
        } else {
            let timer_wait = host
                .next_timer_delay_ticks()
                .map(|ticks| timer_clock.duration_until_ticks(ticks.max(1)))
                .unwrap_or_else(|| Duration::from_secs(1));
            timer_wait.min(deadline.saturating_duration_since(now))
        };
        if wait.is_zero() {
            thread::yield_now();
        } else {
            thread::park_timeout(wait);
        }
    }

    let remaining = host
        .status()
        .groups
        .into_iter()
        .filter(|group_status| {
            group_status.role == Some(ragnordb_multiraft::host::MultiRaftRole::Leader)
        })
        .map(|group_status| group_status.identity.raft_group_id.0)
        .collect::<Vec<_>>();
    if !remaining.is_empty() {
        tracing::warn!(
            raft_group_ids = ?remaining,
            "shutdown leadership handoff deadline elapsed; peers will use ordinary election",
        );
    }
}

fn publish_host_status(
    status: &SharedMultiRaftHostStatus,
    host: &MultiRaftHost<impl RaftWal + Send + 'static>,
    metadata_pending_proposals: usize,
) {
    let mut snapshot = host.status();
    if let Some(metadata_group) = snapshot
        .groups
        .iter_mut()
        .find(|group| group.identity.raft_group_id == METADATA_RAFT_GROUP_ID)
    {
        metadata_group.pending_proposals = metadata_pending_proposals;
    }
    // Publish one bounded node-wide load snapshot for Prometheus. These are
    // aggregate gauges: tablet and request identities stay out of metric keys.
    crate::metrics::gauge_set(
        "ragnordb_raft_pending_proposals",
        snapshot
            .groups
            .iter()
            .map(|group| group.pending_proposals)
            .sum::<usize>() as f64,
    );
    crate::metrics::gauge_set(
        "ragnordb_persistence_pending_groups",
        snapshot.pending_persistence_groups as f64,
    );
    crate::metrics::gauge_set(
        "ragnordb_persistence_pending_records",
        snapshot.pending_persistence_records as f64,
    );
    crate::metrics::gauge_set(
        "ragnordb_persistence_pending_bytes",
        snapshot.pending_persistence_bytes as f64,
    );
    crate::metrics::gauge_set(
        "ragnordb_raft_apply_backlog_entries",
        snapshot
            .groups
            .iter()
            .map(|group| group.apply_backlog_entries)
            .sum::<usize>() as f64,
    );
    crate::metrics::gauge_set(
        "ragnordb_raft_apply_backlog_bytes",
        snapshot
            .groups
            .iter()
            .map(|group| group.apply_backlog_bytes)
            .sum::<usize>() as f64,
    );
    crate::metrics::gauge_set(
        "ragnordb_raft_apply_backlog_oldest_age_seconds",
        snapshot
            .groups
            .iter()
            .map(|group| group.apply_backlog_age_ms)
            .max()
            .unwrap_or_default() as f64
            / 1_000.0,
    );
    *status
        .write()
        .unwrap_or_else(|poisoned| poisoned.into_inner()) = snapshot;
}

fn service_metadata_requests<W>(
    host: &mut MultiRaftHost<W>,
    transport: &NodeRaftTransport,
    requests: &mpsc::Receiver<MetadataHostRequest>,
    pending: &mut BTreeMap<u64, PendingMetadataProposal>,
    pending_by_request: &mut HashMap<RequestId, u64>,
    timestamps: &mut TimestampAuthority,
    max_requests: usize,
) -> bool
where
    W: RaftWal + Send + 'static,
{
    let mut serviced = 0;
    while serviced < max_requests {
        let Ok(request) = requests.try_recv() else {
            break;
        };
        serviced += 1;

        match request {
            MetadataHostRequest::AllocateTimestamps(waiter) => timestamps.waiting.push(waiter),
            MetadataHostRequest::Command {
                envelope,
                reply,
                deadline,
            } => {
                let request_id = envelope.request_id.clone();

                if pending_by_request.contains_key(&request_id) {
                    let _ = reply.send(Err(Error::ProposalUnavailable {
                        reason: "metadata request is already pending".to_string(),
                    }));
                    continue;
                }

                if deadline <= Instant::now() {
                    let _ = reply.send(Err(Error::ProposalUnavailable {
                        reason: "metadata proposal deadline elapsed before proposal".to_string(),
                    }));
                    continue;
                }

                let encoded = match envelope.encode() {
                    Ok(encoded) => encoded,
                    Err(error) => {
                        let _ = reply.send(Err(Error::InvalidArgument(error.to_string())));
                        continue;
                    }
                };
                let encoded_len = encoded.len();

                match host.propose(METADATA_RAFT_GROUP_ID, encoded, encoded_len) {
                    Ok(proposal) => {
                        let index = proposal.index;
                        pending.insert(
                            index,
                            PendingMetadataProposal {
                                request_id: request_id.clone(),
                                reply,
                                deadline,
                            },
                        );
                        pending_by_request.insert(request_id, index);
                        send_outbound(transport, proposal.outbound);
                    }

                    Err(MultiRaftHostError::GroupRejected { raft_group_id, .. })
                        if raft_group_id == METADATA_RAFT_GROUP_ID =>
                    {
                        let _ = reply.send(Err(Error::NotLeader { leader_id: None }));
                    }

                    Err(MultiRaftHostError::GroupRetryable { reason, .. }) => {
                        let _ = reply.send(Err(Error::ProposalUnavailable { reason }));
                    }

                    Err(MultiRaftHostError::RecoveryRequired) => {
                        let _ = reply.send(Err(Error::RecoveryRequired {
                            reason: "shared Raft WAL requires node recovery".to_string(),
                        }));
                        return false;
                    }

                    Err(error) => {
                        let _ = reply.send(Err(Error::ProposalUnavailable {
                            reason: error.to_string(),
                        }));
                    }
                }
            }
            MetadataHostRequest::ConfChange {
                expected_conf_state_version,
                replica_id,
                reply,
            } => {
                let raft_replica_id = match replica_id.to_raft() {
                    Ok(replica_id) => replica_id,
                    Err(reason) => {
                        let _ = reply.send(Err(Error::Configuration(format!(
                            "invalid metadata ConfChange replica identity: {reason}"
                        ))));
                        continue;
                    }
                };
                match host.propose_conf_change(
                    METADATA_RAFT_GROUP_ID,
                    raft::types::ConfChange {
                        expected_version: expected_conf_state_version,
                        kind: raft::types::ConfChangeKind::RemoveReplica(raft_replica_id),
                    },
                ) {
                    Ok(proposal) => {
                        send_outbound(transport, proposal.outbound);
                        let _ = reply.send(Ok(()));
                    }
                    Err(MultiRaftHostError::GroupRejected { raft_group_id, .. })
                        if raft_group_id == METADATA_RAFT_GROUP_ID =>
                    {
                        let _ = reply.send(Err(Error::NotLeader { leader_id: None }));
                    }
                    Err(MultiRaftHostError::GroupRetryable { reason, .. }) => {
                        let _ = reply.send(Err(Error::ProposalUnavailable { reason }));
                    }
                    Err(MultiRaftHostError::RecoveryRequired) => {
                        let _ = reply.send(Err(Error::RecoveryRequired {
                            reason: "shared Raft WAL requires node recovery".to_string(),
                        }));
                    }
                    Err(error) => {
                        let _ = reply.send(Err(Error::ProposalUnavailable {
                            reason: error.to_string(),
                        }));
                    }
                }
            }
        }
    }

    true
}

fn drain_metadata_results(
    metadata: &MetadataRuntimeHandle,
    pending: &mut BTreeMap<u64, PendingMetadataProposal>,
    pending_by_request: &mut HashMap<RequestId, u64>,
    timestamps: &mut TimestampAuthority,
) {
    for applied in metadata.take_applied_results() {
        if timestamps
            .reserving
            .as_ref()
            .is_some_and(|(index, _)| *index == applied.index)
        {
            timestamps.reserved = Some(applied.outcome);
            continue;
        }
        let Some(proposal) = pending.remove(&applied.index) else {
            // Startup entries, timed-out requests, and proposals admitted by a
            // prior process lifetime are intentionally not client responses.
            continue;
        };

        pending_by_request.remove(&proposal.request_id);

        let result = if applied.request_id.as_ref() != Some(&proposal.request_id) {
            Err(Error::ProposalUnavailable {
                reason: format!(
                    "metadata proposal at index {} was replaced after a leadership change",
                    applied.index,
                ),
            })
        } else {
            match applied.outcome {
                MetadataApplyOutcome::Rejected(
                    rejection
                    @ ragnordb_catalog::MetadataRejection::TimestampReservationRegressed {
                        ..
                    },
                ) => Ok(MetadataApplyOutcome::Rejected(rejection)),
                MetadataApplyOutcome::Rejected(rejection) => {
                    Err(Error::ConstraintViolation(rejection.to_string()))
                }
                outcome => Ok(outcome),
            }
        };

        let _ = proposal.reply.send(result);
    }
}

fn expire_metadata_proposals(
    pending: &mut BTreeMap<u64, PendingMetadataProposal>,
    pending_by_request: &mut HashMap<RequestId, u64>,
    now: Instant,
) {
    let expired = pending
        .iter()
        .filter_map(|(index, proposal)| (proposal.deadline <= now).then_some(*index))
        .collect::<Vec<_>>();

    for index in expired {
        let Some(proposal) = pending.remove(&index) else {
            continue;
        };

        pending_by_request.remove(&proposal.request_id);
        let _ = proposal.reply.send(Err(Error::ProposalUnavailable {
            reason: "metadata proposal deadline elapsed before apply".to_string(),
        }));
    }
}

fn fail_pending_metadata(
    pending: &mut BTreeMap<u64, PendingMetadataProposal>,
    pending_by_request: &mut HashMap<RequestId, u64>,
    error: Error,
) {
    let proposals = std::mem::take(pending);
    pending_by_request.clear();

    for proposal in proposals.into_values() {
        let _ = proposal.reply.send(Err(match &error {
            Error::RecoveryRequired { reason } => Error::RecoveryRequired {
                reason: reason.clone(),
            },
            _ => Error::ProposalUnavailable {
                reason: error.to_string(),
            },
        }));
    }
}

pub(super) fn next_metadata_bootstrap_command(
    metadata: &MetadataRuntimeHandle,
    cluster_id: &str,
    initial_nodes: &[NodeDescriptor],
) -> std::result::Result<Option<MetadataCommand>, String> {
    let state = metadata.state_snapshot();

    match state.cluster_id() {
        None => {
            return Ok(Some(MetadataCommand::ClusterInitialized {
                cluster_id: cluster_id.to_string(),
            }));
        }

        Some(existing) if existing == cluster_id => {}

        Some(existing) => {
            return Err(format!(
                "metadata state belongs to cluster {existing}, configured cluster is {cluster_id}",
            ));
        }
    }

    for expected in initial_nodes {
        match state.node(expected.node_id) {
            None => {
                return Ok(Some(MetadataCommand::RegisterNode(expected.clone())));
            }

            Some(existing) if same_metadata_node_directory(existing, expected) => {
                // Lifecycle is durable metadata state, not static bootstrap
                // identity. A restart of a draining or terminal node must
                // accept the persisted lifecycle while still rejecting any
                // endpoint or locality drift.
            }

            Some(existing) => {
                return Err(format!(
                    "durable metadata node {} conflicts with static bootstrap directory: existing={existing:?}, expected={expected:?}",
                    expected.node_id.0,
                ));
            }
        }
    }

    Ok(None)
}

pub(super) fn same_metadata_node_directory(left: &NodeDescriptor, right: &NodeDescriptor) -> bool {
    left.node_id == right.node_id
        && left.raft_addr == right.raft_addr
        && left.snapshot_addr == right.snapshot_addr
        && left.sql_addr == right.sql_addr
        && left.admin_addr == right.admin_addr
        && left.region == right.region
        && left.zone == right.zone
        && left.rack == right.rack
        && left.storage_class == right.storage_class
}

fn signal_metadata_failure(
    sender: &mut Option<mpsc::SyncSender<std::result::Result<(), String>>>,
    reason: String,
) {
    if let Some(sender) = sender.take() {
        let _ = sender.send(Err(reason));
    }
}

pub(super) fn send_outbound(transport: &NodeRaftTransport, messages: Vec<RoutedRaftMessage>) {
    if let Err(source) = transport.try_send_all(messages) {
        tracing::warn!(
            error = %source,
            "Raft message could not be delivered; Raft will retry",
        );
    }
}

pub(super) fn host_error(error: MultiRaftHostError) -> Error {
    match error {
        MultiRaftHostError::RecoveryRequired => Error::RecoveryFailed {
            reason: "shared Raft WAL requires recovery".to_string(),
        },

        other => Error::Configuration(other.to_string()),
    }
}
