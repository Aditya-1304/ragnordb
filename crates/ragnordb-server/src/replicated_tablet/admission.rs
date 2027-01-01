use super::*;

pub(super) enum ClientReply {
    Commit(mpsc::SyncSender<Result<DurableWalExtent>>),
    Catalog(mpsc::SyncSender<Result<CatalogLogExtent>>),
    Barrier(mpsc::SyncSender<Result<()>>, Option<ReadSpan>),
    Command(mpsc::SyncSender<Result<TabletCommandApplyOutcome>>),
    RpcCommand {
        token: u64,
        completion: Arc<dyn TabletRpcCompletionSink>,
        remote_commit: Option<SingleShardCommitCommand>,
    },
    RpcReadPoint {
        token: u64,
        completion: Arc<dyn TabletRpcCompletionSink>,
        request: TabletReadRequest,
        deadline: Instant,
    },
    RpcTransactionStatus {
        token: u64,
        completion: Arc<dyn TabletRpcCompletionSink>,
        request: TabletTransactionStatusRequest,
        deadline: Instant,
    },
    RpcPointInspection {
        token: u64,
        completion: Arc<dyn TabletRpcCompletionSink>,
        request: TabletPointInspectionRequest,
        deadline: Instant,
    },
    RpcScan {
        token: u64,
        completion: Arc<dyn TabletRpcCompletionSink>,
        request: TabletScanRequest,
        deadline: Instant,
    },
}

pub(super) struct PendingClient {
    pub(super) ticket: ProposalTicket<TabletCommandApplyOutcome, TabletCommandApplyError>,
    pub(super) logical_command_id: Option<ragnordb_common::ids::LogicalCommandId>,
    pub(super) reply: ClientReply,
    pub(super) followers: Vec<ClientReply>,
}

fn join_pending_request(
    clients: &mut [PendingClient],
    envelope: &TabletCommandEnvelope,
    reply: ClientReply,
) {
    match clients.iter_mut().find(|client| {
        client.ticket.request_id() == &envelope.request_id
            && envelope.logical_command_id.is_some()
            && client.logical_command_id == envelope.logical_command_id
    }) {
        Some(client) => client.followers.push(reply),
        None => send_client_error(
            reply,
            Error::ProposalUnavailable {
                reason: "a request with this ID is already awaiting tablet apply".to_string(),
            },
        ),
    }
}

/// One command prepared for admission but not yet assigned a Raft position.
/// The reply remains beside the envelope so a later batch can share a log
/// position without conflating per-request deadlines or RPC correlation.
pub(super) struct PreparedCommandRequest {
    pub(super) envelope: TabletCommandEnvelope,
    /// Conservative storage-generation bound checked before Raft admission.
    delta_upper_bound: usize,
    /// Resolution and catalog work may use the reserved committed-progress pool.
    memory_class: Option<ragnordb_storage::lsm::MemoryClass>,
    pub(super) deadline: Instant,
    pub(super) reply: ClientReply,
}

pub(super) enum PendingTabletRequest {
    Raw(Box<HostRequest>),
    Prepared(Box<PreparedCommandRequest>),
}

impl PreparedCommandRequest {
    pub(super) fn duplicates(&self, other: &Self) -> bool {
        self.envelope.request_id == other.envelope.request_id
            || (self.envelope.logical_command_id.is_some()
                && self.envelope.logical_command_id == other.envelope.logical_command_id)
    }

    pub(super) fn compatible_with(&self, first: &Self) -> bool {
        self.envelope.tablet_id == first.envelope.tablet_id
            && self.envelope.expected_epoch == first.envelope.expected_epoch
            && self.envelope.request_id.raft_group_id == first.envelope.request_id.raft_group_id
            && self.memory_class == first.memory_class
            && self.envelope.command.is_batchable()
    }
}

/// Convert only mutation requests into the prepared form used by the batch
/// collector. Ordering boundaries such as catalog updates, no-op barriers,
/// reads, and scans remain raw requests and therefore keep their existing
/// admission paths.
pub(super) fn prepare_pending_request(
    request: PendingTabletRequest,
    tablet: &TabletCommandApplier<impl MvccStorage>,
    serving_leader: bool,
    leader_id: Option<u64>,
    local_id: u64,
    identity: &TabletRuntimeIdentity,
) -> Option<PendingTabletRequest> {
    let PendingTabletRequest::Raw(request) = request else {
        return Some(request);
    };

    match *request {
        HostRequest::Commit {
            commit,
            reply,
            deadline,
        } => {
            let reply = ClientReply::Commit(reply);
            let envelope = envelope_from_commit_for_identity(
                local_id,
                commit,
                identity,
                tablet.state_machine().epoch(),
            );
            prepare_mutation_envelope(envelope, reply, deadline, tablet, serving_leader, leader_id)
                .map(|prepared| PendingTabletRequest::Prepared(Box::new(prepared)))
        }
        HostRequest::Command {
            request,
            reply,
            deadline,
        } => {
            if !request.command.is_batchable() {
                return Some(PendingTabletRequest::Raw(Box::new(HostRequest::Command {
                    request,
                    reply,
                    deadline,
                })));
            }
            let reply = ClientReply::Command(reply);
            prepare_mutation_request(request, reply, deadline, tablet, serving_leader, leader_id)
                .map(|prepared| PendingTabletRequest::Prepared(Box::new(prepared)))
        }
        HostRequest::RpcCommand {
            request,
            completion,
            token,
            deadline,
        } => {
            if !request.command.is_batchable() {
                return Some(PendingTabletRequest::Raw(Box::new(
                    HostRequest::RpcCommand {
                        request,
                        completion,
                        token,
                        deadline,
                    },
                )));
            }
            let remote_commit = match &request.command {
                TabletCommand::SingleShardCommit(command) => Some(command.clone()),
                _ => None,
            };
            let reply = ClientReply::RpcCommand {
                token,
                completion,
                remote_commit,
            };
            prepare_mutation_request(request, reply, deadline, tablet, serving_leader, leader_id)
                .map(|prepared| PendingTabletRequest::Prepared(Box::new(prepared)))
        }
        request => Some(PendingTabletRequest::Raw(Box::new(request))),
    }
}

fn prepare_mutation_request(
    request: TabletCommandRequest,
    reply: ClientReply,
    deadline: Instant,
    tablet: &TabletCommandApplier<impl MvccStorage>,
    serving_leader: bool,
    leader_id: Option<u64>,
) -> Option<PreparedCommandRequest> {
    let envelope = envelope_from_tablet_command_request(request)
        .map_err(|source| Error::InvalidArgument(source.to_string()));
    prepare_mutation_envelope(envelope, reply, deadline, tablet, serving_leader, leader_id)
}

fn prepare_mutation_envelope(
    envelope: Result<TabletCommandEnvelope>,
    reply: ClientReply,
    deadline: Instant,
    tablet: &TabletCommandApplier<impl MvccStorage>,
    serving_leader: bool,
    leader_id: Option<u64>,
) -> Option<PreparedCommandRequest> {
    if !serving_leader {
        send_client_error(reply, Error::NotLeader { leader_id });
        return None;
    }
    if deadline <= Instant::now() {
        send_client_error(
            reply,
            Error::ProposalUnavailable {
                reason: "tablet command deadline elapsed before admission".to_string(),
            },
        );
        return None;
    }

    let envelope = match envelope {
        Ok(envelope) => envelope,
        Err(source) => {
            send_client_error(reply, Error::InvalidArgument(source.to_string()));
            return None;
        }
    };
    if let Some(error) = drain_error(tablet, &envelope.command) {
        send_client_error(reply, error);
        return None;
    }
    if let Err(source) = tablet.state_machine().validate_proposal(&envelope) {
        send_client_error(reply, map_tablet_rejection(source));
        return None;
    }
    let delta_upper_bound = match tablet.state_machine().command_delta_upper_bound(&envelope) {
        Ok(size) => size,
        Err(source) => {
            send_client_error(reply, map_tablet_rejection(source));
            return None;
        }
    };

    Some(PreparedCommandRequest {
        memory_class: command_memory_class(&envelope.command),
        envelope,
        delta_upper_bound,
        deadline,
        reply,
    })
}

fn drain_error(
    tablet: &TabletCommandApplier<impl MvccStorage>,
    command: &TabletCommand,
) -> Option<Error> {
    let TabletCommand::Prewrite(prewrite) = command else {
        return None;
    };
    (tablet.draining()
        && tablet
            .state_machine()
            .transaction_status(prewrite.txn_id)
            .is_ok_and(|status| status.is_none()))
    .then(|| Error::StaleTabletEpoch {
        current_epoch: tablet.state_machine().epoch(),
        expected_epoch: tablet.state_machine().epoch(),
    })
}

const SPLIT_DRAIN: Duration = Duration::from_millis(100);

fn topology_envelope<W, LS, SS>(
    command: TabletCommand,
    tablet_epoch: u64,
    ready_loop: &RaftReadyLoop<W, LS, SS>,
    tablet: &TabletCommandApplier<impl MvccStorage>,
    internal_barrier_allocator: &mut InternalBarrierAllocator,
    identity: &TabletRuntimeIdentity,
) -> Result<Option<TabletCommandEnvelope>>
where
    W: RaftWal,
    LS: LogStore<Vec<u8>>,
    SS: StableStore,
{
    let unavailable = |reason: &str| Error::ProposalUnavailable {
        reason: reason.to_string(),
    };
    let epoch = tablet.state_machine().epoch();
    let unseals = matches!(
        &command,
        TabletCommand::Merge(ragnordb_common::command_codec::MergeTablet::Unseal { epoch: target }) if epoch < *target
    );
    if !unseals && epoch == tablet_epoch + 1 {
        return Ok(None);
    }
    if !unseals && epoch != tablet_epoch {
        return Err(Error::StaleTabletEpoch {
            current_epoch: epoch,
            expected_epoch: tablet_epoch,
        });
    }
    if let TabletCommand::Split(split) = &command {
        let conf_state = ready_loop.raft().conf_state();
        let voters = conf_state
            .voters
            .iter()
            .map(|voter| voter.get())
            .collect::<BTreeSet<_>>();
        if !conf_state.learners.is_empty()
            || !conf_state.outgoing_voters.is_empty()
            || voters != split.voters.iter().copied().collect()
        {
            return Err(unavailable("tablet membership has not settled"));
        }
    }
    let drains = matches!(
        &command,
        TabletCommand::Split(_)
            | TabletCommand::Merge(ragnordb_common::command_codec::MergeTablet::Seal { .. })
    );
    if drains
        && tablet
            .state_machine()
            .has_open_transactions()
            .map_err(map_tablet_rejection)?
    {
        tablet.drain_transactions(Instant::now() + SPLIT_DRAIN);
        return Err(unavailable("tablet has open transactions"));
    }
    let request_id = internal_barrier_allocator
        .candidate(
            ready_loop.raft().hard_state().current_term,
            tablet,
            identity.target.raft_group_id,
        )
        .map_err(map_tablet_rejection)?;
    TabletCommandEnvelope::new(request_id, identity.target.tablet_id, epoch, command)
        .map(Some)
        .map_err(|source| Error::InvalidArgument(source.to_string()))
}

/// Classify replicated command work before Raft admission. User mutations use
/// ordinary capacity; operations that release or maintain an existing
/// transaction use reserved progress capacity.
pub(super) fn command_memory_class(
    command: &TabletCommand,
) -> Option<ragnordb_storage::lsm::MemoryClass> {
    use ragnordb_storage::lsm::MemoryClass;

    match command {
        TabletCommand::Noop(_) => None,
        TabletCommand::Commit(_)
        | TabletCommand::Rollback(_)
        | TabletCommand::ResolveIntent(_)
        | TabletCommand::PublishAbortedTransactionStatus(_)
        | TabletCommand::HeartbeatTransactionStatus(_)
        | TabletCommand::ExpirePendingTransactionStatus(_)
        | TabletCommand::PruneTransactionStatuses(_)
        | TabletCommand::Split(_)
        | TabletCommand::Merge(_)
        | TabletCommand::Catalog(_) => Some(MemoryClass::Progress),
        TabletCommand::SingleShardCommit(_) | TabletCommand::Prewrite(_) => Some(MemoryClass::User),
    }
}

/// Validate opaque host proposals at the final tablet-specific admission
/// boundary so an alternate internal caller cannot bypass the delta cap.
pub(super) fn validate_raw_command_delta_admission(
    tablet: &TabletCommandApplier<impl MvccStorage>,
    bytes: &[u8],
) -> std::result::Result<Option<(ragnordb_storage::lsm::MemoryClass, usize)>, HostedGroupError> {
    let state_machine = tablet.state_machine();
    if let Ok(envelope) = TabletCommandEnvelope::decode(bytes) {
        if command_memory_class(&envelope.command) == Some(ragnordb_storage::lsm::MemoryClass::User)
            && let Some(error) = user_write_stall_error(tablet)
        {
            return Err(HostedGroupError::Retryable(error.to_string()));
        }
        state_machine
            .validate_proposal(&envelope)
            .map_err(|error| HostedGroupError::Rejected(error.to_string()))?;
        let delta_bound = state_machine
            .command_delta_upper_bound(&envelope)
            .map_err(|error| HostedGroupError::Rejected(error.to_string()))?;
        return Ok(command_memory_class(&envelope.command).map(|class| (class, delta_bound)));
    }

    let batch = TabletCommandBatchEnvelope::decode(bytes)
        .map_err(|error| HostedGroupError::Rejected(error.to_string()))?;
    let mut batch_class = None;
    for envelope in &batch.commands {
        if let Some(class) = command_memory_class(&envelope.command) {
            if batch_class.is_some_and(|existing| existing != class) {
                return Err(HostedGroupError::Rejected(
                    "tablet command batch mixes user and progress capacity classes".to_string(),
                ));
            }
            batch_class = Some(class);
        }
    }
    if batch.commands.iter().any(|envelope| {
        command_memory_class(&envelope.command) == Some(ragnordb_storage::lsm::MemoryClass::User)
    }) && let Some(error) = user_write_stall_error(tablet)
    {
        return Err(HostedGroupError::Retryable(error.to_string()));
    }
    for envelope in &batch.commands {
        state_machine
            .validate_proposal(envelope)
            .map_err(|error| HostedGroupError::Rejected(error.to_string()))?;
    }
    let delta_bound = state_machine
        .command_batch_delta_upper_bound(&batch.commands)
        .map_err(|error| HostedGroupError::Rejected(error.to_string()))?;
    Ok(batch_class.map(|class| (class, delta_bound)))
}

fn envelope_from_tablet_command_request(
    request: TabletCommandRequest,
) -> std::result::Result<
    TabletCommandEnvelope,
    ragnordb_common::command_codec::TabletCommandEnvelopeError,
> {
    let TabletCommandRequest {
        request_id,
        logical_command_id,
        acknowledged_through,
        tablet_id,
        tablet_epoch,
        command,
        deadline_remaining_ms: _,
    } = request;

    match logical_command_id {
        Some(logical_command_id) => TabletCommandEnvelope::new_with_logical_command_id_and_ack(
            request_id,
            logical_command_id,
            tablet_id,
            tablet_epoch,
            acknowledged_through,
            command,
        ),
        None => TabletCommandEnvelope::new(request_id, tablet_id, tablet_epoch, command),
    }
}

/// Publishes one semantic-batch sample using the exact bytes that are about to
/// enter Raft, avoiding any additional command serialization for diagnostics.
/// Sum per-command sparse-generation estimates without allowing arithmetic
/// wraparound to turn an oversized Raft batch into an admissible one.
pub(super) fn command_delta_batch_fits(bounds: impl IntoIterator<Item = usize>) -> bool {
    bounds
        .into_iter()
        .try_fold(0usize, |total, bound| total.checked_add(bound))
        .is_some_and(|total| total <= ragnordb_storage::lsm::MAX_COMMAND_DELTA_BYTES)
}

fn record_semantic_batch(command_count: usize, encoded_bytes: usize, started_at: Instant) {
    crate::metrics::counter_inc("ragnordb_semantic_batches_total");
    crate::metrics::counter_add(
        "ragnordb_semantic_batch_commands_total",
        command_count as u64,
    );
    crate::metrics::histogram_record("ragnordb_semantic_batch_commands", command_count as f64);
    crate::metrics::histogram_record("ragnordb_semantic_batch_bytes", encoded_bytes as f64);
    crate::metrics::histogram_record(
        "ragnordb_semantic_batch_wait_seconds",
        started_at.elapsed().as_secs_f64(),
    );
}

fn with_node_disk(
    tablet: &TabletCommandApplier<impl MvccStorage>,
    check: impl FnOnce(&NodeDisk) -> Result<()>,
) -> Result<()> {
    let budget = tablet
        .state_machine()
        .tablet()
        .storage()
        .node_memtable_budget();
    match budget.as_ref().and_then(|budget| budget.table_store()) {
        Some(store) => check(store.disk()),
        None => Ok(()),
    }
}

pub(super) fn user_write_stall_error(
    tablet: &TabletCommandApplier<impl MvccStorage>,
) -> Option<Error> {
    if let Err(error) = with_node_disk(tablet, NodeDisk::ensure_user_writes) {
        return Some(error);
    }
    let pressure = tablet
        .state_machine()
        .tablet()
        .storage()
        .memtable_pressure()?;
    pressure
        .user_admission_throttled()
        .then(|| Error::ProposalUnavailable {
            reason: format!(
                "tablet memtable debt is at its limit ({} immutable bytes across {} generations)",
                pressure.immutable_memtable_bytes, pressure.immutable_memtable_count
            ),
        })
}

/// Reserve proposal bytes and one potential immutable-generation slot before
/// Raft admission. The applier retains the lease until that position applies
/// or the applied frontier proves that the entry was superseded.
pub(super) fn reserve_memtable_admission(
    tablet: &TabletCommandApplier<impl MvccStorage>,
    bytes: usize,
    class: ragnordb_storage::lsm::MemoryClass,
) -> Result<Option<ragnordb_storage::lsm::MemoryReservation>> {
    if bytes == 0 {
        return Ok(None);
    }

    let pressure = tablet
        .state_machine()
        .tablet()
        .storage()
        .memtable_pressure();
    if let Some(pressure) = pressure {
        // Two consecutive generations always hold more than one active limit
        // together, which bounds how many freezes the admitted bytes can cause.
        let admitted = pressure
            .active_bytes
            .saturating_add(tablet.pending_memtable_admission_bytes())
            .saturating_add(bytes);
        let freezes = (admitted.saturating_sub(1) / pressure.active_limit_bytes)
            .saturating_mul(2)
            .min(tablet.pending_memtable_admission_count() + 1);
        let frozen_bytes = freezes
            .saturating_mul(pressure.active_limit_bytes)
            .min(admitted);
        let stalled = class == ragnordb_storage::lsm::MemoryClass::User
            && pressure.user_admission_throttled();
        if stalled
            || pressure.immutable_memtable_count.saturating_add(freezes)
                > pressure.immutable_memtable_hard_count_limit
            || pressure
                .immutable_memtable_bytes
                .saturating_add(frozen_bytes)
                > pressure.immutable_memtable_hard_limit_bytes
        {
            return Err(Error::ProposalUnavailable {
                reason: match class {
                    ragnordb_storage::lsm::MemoryClass::User => {
                        "tablet immutable memtable soft capacity is reserved for admitted proposals"
                    }
                    ragnordb_storage::lsm::MemoryClass::Progress => {
                        "tablet immutable memtable hard progress capacity is exhausted"
                    }
                }
                .to_string(),
            });
        }
    }

    if class == ragnordb_storage::lsm::MemoryClass::User {
        with_node_disk(tablet, |disk| {
            disk.admit_user((bytes as u64).saturating_mul(DISK_WRITES_PER_BYTE))
        })?;
    }

    tablet
        .state_machine()
        .tablet()
        .storage()
        .node_memtable_budget()
        .map(|budget| budget.reserve(class, bytes))
        .transpose()
        .map_err(|error| Error::ProposalUnavailable {
            reason: error.to_string(),
        })
}

fn commit_fence_error(
    tablet: &TabletCommandApplier<impl MvccStorage>,
    envelope: &TabletCommandEnvelope,
    reply: &ClientReply,
) -> Option<Error> {
    let TabletCommand::SingleShardCommit(command) = &envelope.command else {
        return None;
    };
    if matches!(reply, ClientReply::Commit(_)) {
        return None;
    }
    let floor = tablet.commit_floor(command.writes.iter().map(|write| write.key.as_slice()));
    (command.commit_timestamp <= floor
        && envelope
            .logical_command_id
            .as_ref()
            .is_none_or(|id| tablet.state_machine().logical_command_outcome(id).is_none()))
    .then_some(Error::CommitTimestampTooOld { floor })
}

fn record_commit_position(
    tablet: &TabletCommandApplier<impl MvccStorage>,
    envelope: &TabletCommandEnvelope,
    index: u64,
) {
    if let TabletCommand::SingleShardCommit(command) = &envelope.command {
        tablet.record_commit(
            command.writes.iter().map(|write| write.key.as_slice()),
            index,
        );
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn admit_prepared_command<W, LS, SS>(
    prepared: PreparedCommandRequest,
    tablet: &TabletCommandApplier<impl MvccStorage>,
    ready_loop: &mut RaftReadyLoop<W, LS, SS>,
    registry: &mut ProposalRegistry<TabletCommandApplyOutcome, TabletCommandApplyError>,
    clients: &mut Vec<PendingClient>,
    serving_leader: bool,
    batch_started_at: Instant,
) where
    W: RaftWal,
    LS: LogStore<Vec<u8>>,
    SS: StableStore,
{
    let PreparedCommandRequest {
        envelope,
        delta_upper_bound,
        memory_class,
        deadline,
        reply,
    } = prepared;
    let leader_id = ready_loop.raft().leader_id().map(|id| id.get());
    if !serving_leader || ready_loop.raft().leader_id() != Some(ready_loop.raft().id()) {
        send_client_error(reply, Error::NotLeader { leader_id });
        return;
    }
    if memory_class == Some(ragnordb_storage::lsm::MemoryClass::User)
        && let Some(error) = user_write_stall_error(tablet)
    {
        send_client_error(reply, error);
        return;
    }

    let request_id = envelope.request_id.clone();
    if registry.is_pending(&request_id) {
        join_pending_request(clients, &envelope, reply);
        return;
    }
    let bytes = match envelope.encode() {
        Ok(bytes) => bytes,
        Err(source) => {
            send_client_error(reply, Error::InvalidArgument(source.to_string()));
            return;
        }
    };
    if let Some(error) = commit_fence_error(tablet, &envelope, &reply) {
        send_client_error(reply, error);
        return;
    }
    record_semantic_batch(1, bytes.len(), batch_started_at);
    let admission = match reserve_memtable_admission(
        tablet,
        if memory_class.is_some() {
            delta_upper_bound
        } else {
            0
        },
        memory_class.unwrap_or(ragnordb_storage::lsm::MemoryClass::Progress),
    ) {
        Ok(admission) => admission,
        Err(error) => {
            send_client_error(reply, error);
            return;
        }
    };
    let index = match ready_loop.propose(bytes.clone(), bytes.len()) {
        Ok(index) => index,
        Err(source) => {
            send_client_error(
                reply,
                Error::ProposalUnavailable {
                    reason: source.to_string(),
                },
            );
            return;
        }
    };
    let position = ragnordb_multiraft::proposal::ProposalPosition {
        term: ready_loop.raft().hard_state().current_term,
        index,
    };
    tablet.retain_memtable_admission(position, admission);
    record_commit_position(tablet, &envelope, index);
    match registry.register(request_id, position, deadline) {
        Ok(ticket) => clients.push(PendingClient {
            ticket,
            logical_command_id: envelope.logical_command_id,
            reply,
            followers: Vec::new(),
        }),
        Err(source) => send_client_error(
            reply,
            Error::ProposalUnavailable {
                reason: source.to_string(),
            },
        ),
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn admit_prepared_batch<W, LS, SS>(
    prepared: Vec<PreparedCommandRequest>,
    tablet: &TabletCommandApplier<impl MvccStorage>,
    ready_loop: &mut RaftReadyLoop<W, LS, SS>,
    registry: &mut ProposalRegistry<TabletCommandApplyOutcome, TabletCommandApplyError>,
    clients: &mut Vec<PendingClient>,
    batch_started_at: Instant,
) where
    W: RaftWal,
    LS: LogStore<Vec<u8>>,
    SS: StableStore,
{
    let mut prepared = prepared
        .into_iter()
        .filter_map(|request| {
            if request.deadline <= Instant::now() {
                send_client_error(
                    request.reply,
                    Error::ProposalUnavailable {
                        reason: "tablet command deadline elapsed before admission".to_string(),
                    },
                );
                return None;
            }
            if registry.is_pending(&request.envelope.request_id) {
                join_pending_request(clients, &request.envelope, request.reply);
                None
            } else if let Some(error) =
                commit_fence_error(tablet, &request.envelope, &request.reply)
            {
                send_client_error(request.reply, error);
                None
            } else {
                Some(request)
            }
        })
        .collect::<Vec<_>>();

    if prepared.is_empty() {
        return;
    }
    if prepared[0].memory_class == Some(ragnordb_storage::lsm::MemoryClass::User)
        && user_write_stall_error(tablet).is_some()
    {
        for request in prepared {
            let error =
                user_write_stall_error(tablet).unwrap_or_else(|| Error::ProposalUnavailable {
                    reason: "tablet writes were stalled".to_string(),
                });
            send_client_error(request.reply, error);
        }
        return;
    }
    if prepared.len() == 1 {
        admit_prepared_command(
            prepared.pop().expect("single prepared request exists"),
            tablet,
            ready_loop,
            registry,
            clients,
            true,
            batch_started_at,
        );
        return;
    }

    if !command_delta_batch_fits(prepared.iter().map(|request| request.delta_upper_bound)) {
        for request in prepared {
            send_client_error(
                request.reply,
                Error::InvalidArgument(
                    "tablet command batch exceeds the bounded storage delta limit".to_string(),
                ),
            );
        }
        return;
    }

    let envelopes = prepared
        .iter()
        .map(|request| request.envelope.clone())
        .collect::<Vec<_>>();
    let batch = match TabletCommandBatchEnvelope::new(envelopes) {
        Ok(batch) => batch,
        Err(source) => {
            for request in prepared {
                send_client_error(request.reply, Error::InvalidArgument(source.to_string()));
            }
            return;
        }
    };
    let bytes = match batch.encode() {
        Ok(bytes) => bytes,
        Err(source) => {
            for request in prepared {
                send_client_error(request.reply, Error::InvalidArgument(source.to_string()));
            }
            return;
        }
    };
    if bytes.len() > MAX_TABLET_COMMAND_BATCH_BYTES {
        for request in prepared {
            send_client_error(
                request.reply,
                Error::InvalidArgument(
                    "tablet command batch exceeds the encoded byte limit".to_string(),
                ),
            );
        }
        return;
    }

    record_semantic_batch(prepared.len(), bytes.len(), batch_started_at);

    let batch_delta_upper_bound = prepared
        .iter()
        .map(|request| request.delta_upper_bound)
        .try_fold(0usize, usize::checked_add);
    let Some(batch_delta_upper_bound) = batch_delta_upper_bound else {
        for request in prepared {
            send_client_error(
                request.reply,
                Error::InvalidArgument(
                    "tablet command batch storage estimate overflowed".to_string(),
                ),
            );
        }
        return;
    };
    let memory_class = prepared[0].memory_class;
    let admission = match reserve_memtable_admission(
        tablet,
        if memory_class.is_some() {
            batch_delta_upper_bound
        } else {
            0
        },
        memory_class.unwrap_or(ragnordb_storage::lsm::MemoryClass::Progress),
    ) {
        Ok(admission) => admission,
        Err(error) => {
            let reason = error.to_string();
            for request in prepared {
                send_client_error(
                    request.reply,
                    Error::ProposalUnavailable {
                        reason: reason.clone(),
                    },
                );
            }
            return;
        }
    };

    let index = match ready_loop.propose(bytes.clone(), bytes.len()) {
        Ok(index) => index,
        Err(source) => {
            for request in prepared {
                send_client_error(
                    request.reply,
                    Error::ProposalUnavailable {
                        reason: source.to_string(),
                    },
                );
            }
            return;
        }
    };
    let position = ragnordb_multiraft::proposal::ProposalPosition {
        term: ready_loop.raft().hard_state().current_term,
        index,
    };
    tablet.retain_memtable_admission(position, admission);

    for request in prepared {
        record_commit_position(tablet, &request.envelope, index);
        let request_id = request.envelope.request_id.clone();
        match registry.register(request_id, position, request.deadline) {
            Ok(ticket) => clients.push(PendingClient {
                ticket,
                logical_command_id: request.envelope.logical_command_id,
                reply: request.reply,
                followers: Vec::new(),
            }),
            Err(source) => send_client_error(
                request.reply,
                Error::ProposalUnavailable {
                    reason: source.to_string(),
                },
            ),
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn admit_request<W, LS, SS>(
    request: HostRequest,
    ready_loop: &mut RaftReadyLoop<W, LS, SS>,
    tablet: &TabletCommandApplier<impl MvccStorage>,
    registry: &mut ProposalRegistry<TabletCommandApplyOutcome, TabletCommandApplyError>,
    clients: &mut Vec<PendingClient>,
    serving_leader: bool,
    internal_barrier_allocator: &mut InternalBarrierAllocator,
    identity: &TabletRuntimeIdentity,
) where
    W: RaftWal,
    LS: LogStore<Vec<u8>>,
    SS: StableStore,
{
    let local_id = ready_loop.raft().id();
    let leader_id = ready_loop.raft().leader_id();
    if leader_id != Some(local_id) || !serving_leader {
        reply_error(
            request,
            Error::NotLeader {
                leader_id: leader_id.map(|replica_id| replica_id.get()),
            },
        );
        return;
    }

    let (envelope, deadline, reply, internal_barrier_sequence) = match request {
        HostRequest::Commit {
            commit,
            reply,
            deadline,
        } => match envelope_from_commit_for_identity(
            local_id.get(),
            commit,
            identity,
            tablet.state_machine().epoch(),
        ) {
            Ok(envelope) => (envelope, deadline, ClientReply::Commit(reply), None),
            Err(error) => {
                let _ = reply.send(Err(error));
                return;
            }
        },
        HostRequest::Catalog {
            update,
            reply,
            deadline,
        } => match envelope_from_catalog_for_identity(
            local_id.get(),
            &update,
            identity,
            tablet.state_machine().epoch(),
        ) {
            Ok(envelope) => (envelope, deadline, ClientReply::Catalog(reply), None),
            Err(error) => {
                let _ = reply.send(Err(error));
                return;
            }
        },
        HostRequest::Barrier { reply, deadline } => {
            let request_id = match internal_barrier_allocator.candidate(
                ready_loop.raft().hard_state().current_term,
                tablet,
                identity.target.raft_group_id,
            ) {
                Ok(request_id) => request_id,
                Err(source) => {
                    send_client_error(
                        reply,
                        Error::RecoveryRequired {
                            reason: source.to_string(),
                        },
                    );
                    return;
                }
            };
            let envelope = TabletCommandEnvelope::new(
                request_id.clone(),
                identity.target.tablet_id,
                tablet.state_machine().epoch(),
                TabletCommand::Noop(NoopCommand),
            )
            .map_err(|source| Error::InvalidArgument(source.to_string()));
            match envelope {
                Ok(envelope) => (envelope, deadline, reply, Some(request_id.sequence)),
                Err(error) => {
                    send_client_error(reply, error);
                    return;
                }
            }
        }
        HostRequest::Campaign | HostRequest::Flush | HostRequest::TransferLeader { .. } => return,
        HostRequest::Topology {
            command,
            tablet_epoch,
            reply,
            deadline,
        } => match topology_envelope(
            command,
            tablet_epoch,
            ready_loop,
            tablet,
            internal_barrier_allocator,
            identity,
        ) {
            Ok(Some(envelope)) => {
                let sequence = envelope.request_id.sequence;
                (
                    envelope,
                    deadline,
                    ClientReply::Command(reply),
                    Some(sequence),
                )
            }
            Ok(None) => {
                let _ = reply.send(Ok(TabletCommandApplyOutcome {
                    result: ragnordb_tablet::command::TabletCommandApplyResult::Noop,
                    deduplicated: true,
                    read_floor: Timestamp(0),
                }));
                return;
            }
            Err(error) => {
                let _ = reply.send(Err(error));
                return;
            }
        },
        HostRequest::Command {
            request,
            reply,
            deadline,
        } => {
            let envelope = match request.logical_command_id {
                Some(logical_command_id) => {
                    TabletCommandEnvelope::new_with_logical_command_id_and_ack(
                        request.request_id,
                        logical_command_id,
                        request.tablet_id,
                        request.tablet_epoch,
                        request.acknowledged_through,
                        request.command,
                    )
                }
                None => TabletCommandEnvelope::new(
                    request.request_id,
                    request.tablet_id,
                    request.tablet_epoch,
                    request.command,
                ),
            };
            match envelope {
                Ok(envelope) => (envelope, deadline, ClientReply::Command(reply), None),
                Err(source) => {
                    let _ = reply.send(Err(Error::InvalidArgument(source.to_string())));
                    return;
                }
            }
        }
        HostRequest::RpcCommand {
            request,
            completion,
            token,
            deadline,
        } => {
            let remote_commit = match &request.command {
                TabletCommand::SingleShardCommit(command) => Some(command.clone()),
                _ => None,
            };
            let envelope = match request.logical_command_id {
                Some(logical_command_id) => {
                    TabletCommandEnvelope::new_with_logical_command_id_and_ack(
                        request.request_id,
                        logical_command_id,
                        request.tablet_id,
                        request.tablet_epoch,
                        request.acknowledged_through,
                        request.command,
                    )
                }
                None => TabletCommandEnvelope::new(
                    request.request_id,
                    request.tablet_id,
                    request.tablet_epoch,
                    request.command,
                ),
            };
            match envelope {
                Ok(envelope) => (
                    envelope,
                    deadline,
                    ClientReply::RpcCommand {
                        token,
                        completion,
                        remote_commit,
                    },
                    None,
                ),
                Err(source) => {
                    completion.publish(
                        token,
                        TabletRpcCompletion::Command(Err(Error::InvalidArgument(
                            source.to_string(),
                        ))),
                    );
                    return;
                }
            }
        }
        HostRequest::ReadPoint { reply, .. } => {
            let _ = reply.send(Err(Error::InvalidArgument(
                "tablet reads must use the read admission path".to_string(),
            )));
            return;
        }
        HostRequest::TransactionStatus { reply, .. } => {
            let _ = reply.send(Err(Error::InvalidArgument(
                "transaction status queries must use the read admission path".to_string(),
            )));
            return;
        }
        HostRequest::Scan { reply, .. } => {
            let _ = reply.send(Err(Error::InvalidArgument(
                "tablet scans must use the scan admission path".to_string(),
            )));
            return;
        }
        HostRequest::OutcomeQuery { reply, .. } => {
            let _ = reply.send(Err(Error::InvalidArgument(
                "tablet outcome queries must use the outcome admission path".to_string(),
            )));
            return;
        }
        HostRequest::RpcReadPoint { .. }
        | HostRequest::RpcTransactionStatus { .. }
        | HostRequest::RpcPointInspection { .. }
        | HostRequest::RpcScan { .. }
        | HostRequest::RpcOutcomeQuery { .. } => {
            unreachable!("RPC read requests use their dedicated admission paths")
        }
    };

    if internal_barrier_sequence.is_none()
        && command_memory_class(&envelope.command) == Some(ragnordb_storage::lsm::MemoryClass::User)
        && let Some(error) = user_write_stall_error(tablet)
    {
        send_client_error(reply, error);
        return;
    }

    if let Some(error) = drain_error(tablet, &envelope.command) {
        send_client_error(reply, error);
        return;
    }
    if let Err(source) = tablet.state_machine().validate_proposal(&envelope) {
        // Routing/generation failures are checked before proposal admission
        // and before deduplication. Preserve their typed meaning so a gateway
        // can refresh metadata instead of treating a stale route as malformed
        // SQL or replaying a mutation against the wrong tablet.
        send_client_error(reply, map_tablet_rejection(source));
        return;
    }
    let delta_upper_bound = match tablet.state_machine().command_delta_upper_bound(&envelope) {
        Ok(size) => size,
        Err(source) => {
            send_client_error(reply, map_tablet_rejection(source));
            return;
        }
    };
    let request_id = envelope.request_id.clone();
    if registry.is_pending(&request_id) {
        join_pending_request(clients, &envelope, reply);
        return;
    }
    let bytes = match envelope.encode() {
        Ok(bytes) => bytes,
        Err(source) => {
            send_client_error(reply, Error::InvalidArgument(source.to_string()));
            return;
        }
    };
    let memory_class = command_memory_class(&envelope.command);
    let admission = match reserve_memtable_admission(
        tablet,
        if memory_class.is_some() {
            delta_upper_bound
        } else {
            0
        },
        memory_class.unwrap_or(ragnordb_storage::lsm::MemoryClass::Progress),
    ) {
        Ok(admission) => admission,
        Err(error) => {
            send_client_error(reply, error);
            return;
        }
    };
    let index = match ready_loop.propose(bytes.clone(), bytes.len()) {
        Ok(index) => index,
        Err(source) => {
            send_client_error(
                reply,
                Error::ProposalUnavailable {
                    reason: source.to_string(),
                },
            );
            return;
        }
    };
    if let Some(sequence) = internal_barrier_sequence {
        internal_barrier_allocator.record_admission(sequence);
    }
    let position = ragnordb_multiraft::proposal::ProposalPosition {
        term: ready_loop.raft().hard_state().current_term,
        index,
    };
    tablet.retain_memtable_admission(position, admission);
    match registry.register(request_id, position, deadline) {
        Ok(ticket) => clients.push(PendingClient {
            ticket,
            logical_command_id: envelope.logical_command_id,
            reply,
            followers: Vec::new(),
        }),
        Err(source) => send_client_error(
            reply,
            Error::ProposalUnavailable {
                reason: source.to_string(),
            },
        ),
    }
}
