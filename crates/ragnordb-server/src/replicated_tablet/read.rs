use super::*;

#[derive(Clone)]
pub(crate) struct ReadSpan {
    pub(super) key: Option<Vec<u8>>,
    timestamp: Timestamp,
}

impl ReadSpan {
    pub(crate) fn point(
        row_key: &ragnordb_common::ids::RowKey,
        timestamp: Timestamp,
    ) -> Result<Self> {
        Ok(Self {
            key: Some(encode_row_key(row_key)?),
            timestamp,
        })
    }

    pub(crate) fn scan(request: &TabletScanRequest) -> Option<Self> {
        (!request.intent_only).then_some(Self {
            key: None,
            timestamp: request.read_timestamp,
        })
    }
}

pub(super) struct PendingReadBarrierWaiter {
    pub(super) reply: ClientReply,
    pub(super) deadline: Instant,
}

pub(super) struct PendingReadBarrier {
    pub(super) context: Vec<u8>,
    pub(super) term: u64,
    pub(super) required_index: u64,
    pub(super) fallback_at: Instant,
    pub(super) waiters: Vec<PendingReadBarrierWaiter>,
}

pub(super) fn admit_outcome_query(
    request: TabletOutcomeQueryRequest,
    tablet: &TabletCommandApplier<impl MvccStorage>,
    serving_leader: bool,
    leader_id: Option<u64>,
    reply: mpsc::SyncSender<Result<Option<CachedTabletCommandOutcome>>>,
    _deadline: Instant,
) {
    if !serving_leader {
        let _ = reply.send(Err(Error::NotLeader { leader_id }));
        return;
    }

    if request.tablet_id != tablet.state_machine().tablet().id()
        || request.tablet_epoch != tablet.state_machine().epoch()
    {
        let _ = reply.send(Err(Error::StaleTabletEpoch {
            current_epoch: tablet.state_machine().epoch(),
            expected_epoch: request.tablet_epoch,
        }));
        return;
    }

    let _ = reply.send(Ok(tablet
        .state_machine()
        .logical_command_outcome(&request.logical_command_id)
        .cloned()));
}

fn evaluate_rpc_outcome_query(
    request: TabletOutcomeQueryRequest,
    tablet: &TabletCommandApplier<impl MvccStorage>,
    serving_leader: bool,
    leader_id: Option<u64>,
    identity: &TabletRuntimeIdentity,
    deadline: Instant,
) -> Result<Option<CachedTabletCommandOutcome>> {
    if deadline <= Instant::now() {
        return Err(Error::ProposalUnavailable {
            reason: "tablet outcome query deadline elapsed before admission".to_string(),
        });
    }
    if !serving_leader {
        return Err(Error::NotLeader { leader_id });
    }
    if request.request_id.raft_group_id != identity.target.raft_group_id {
        return Err(Error::InvalidArgument(
            "tablet outcome query targets a different Raft group".to_string(),
        ));
    }
    if request.tablet_id != identity.target.tablet_id {
        return Err(Error::InvalidArgument(
            "tablet outcome query targets a different tablet".to_string(),
        ));
    }
    if request.tablet_epoch != tablet.state_machine().epoch() {
        return Err(Error::StaleTabletEpoch {
            current_epoch: tablet.state_machine().epoch(),
            expected_epoch: request.tablet_epoch,
        });
    }

    Ok(tablet
        .state_machine()
        .logical_command_outcome(&request.logical_command_id)
        .cloned())
}

#[allow(clippy::too_many_arguments)]
pub(super) fn admit_rpc_outcome_query(
    request: TabletOutcomeQueryRequest,
    tablet: &TabletCommandApplier<impl MvccStorage>,
    serving_leader: bool,
    leader_id: Option<u64>,
    identity: &TabletRuntimeIdentity,
    completion: Arc<dyn TabletRpcCompletionSink>,
    token: u64,
    deadline: Instant,
) {
    completion.publish(
        token,
        TabletRpcCompletion::Outcome(evaluate_rpc_outcome_query(
            request,
            tablet,
            serving_leader,
            leader_id,
            identity,
            deadline,
        )),
    );
}

fn read_index_context(group_id: RaftGroupId, term: u64, sequence: u64) -> Vec<u8> {
    let mut context = Vec::with_capacity(32);
    context.extend_from_slice(&READ_INDEX_CONTEXT_NAMESPACE.to_le_bytes());
    context.extend_from_slice(&group_id.0.to_le_bytes());
    context.extend_from_slice(&term.to_le_bytes());
    context.extend_from_slice(&sequence.to_le_bytes());
    context
}

#[allow(clippy::too_many_arguments)]
pub(super) fn admit_read_barrier<W, LS, SS>(
    reply: ClientReply,
    deadline: Instant,
    ready_loop: &mut RaftReadyLoop<W, LS, SS>,
    tablet: &TabletCommandApplier<impl MvccStorage>,
    registry: &mut ProposalRegistry<TabletCommandApplyOutcome, TabletCommandApplyError>,
    clients: &mut Vec<PendingClient>,
    serving_leader: bool,
    internal_barrier_allocator: &mut InternalBarrierAllocator,
    identity: &TabletRuntimeIdentity,
    pending_read_barriers: &mut Vec<PendingReadBarrier>,
    next_read_index_context: &mut u64,
) where
    W: RaftWal,
    LS: LogStore<Vec<u8>>,
    SS: StableStore,
{
    if deadline <= Instant::now() {
        send_client_error(
            reply,
            Error::ProposalUnavailable {
                reason: "read barrier deadline elapsed before admission".to_string(),
            },
        );
        return;
    }

    let leader_id = ready_loop.raft().leader_id().map(|id| id.get());
    if !serving_leader {
        send_client_error(reply, Error::NotLeader { leader_id });
        return;
    }

    let span = match &reply {
        ClientReply::Barrier(_, span) => Ok(span.clone()),
        ClientReply::RpcReadPoint { request, .. } => {
            ReadSpan::point(&request.row_key, request.read_timestamp).map(Some)
        }
        ClientReply::RpcPointInspection { request, .. } => {
            ReadSpan::point(&request.row_key, request.read_timestamp).map(Some)
        }
        ClientReply::RpcScan { request, .. } => Ok(ReadSpan::scan(request)),
        _ => Ok(None),
    };
    let required_index = match span {
        Ok(span) => span.map_or(0, |span| {
            tablet.fence_read(span.key.as_deref(), span.timestamp)
        }),
        Err(error) => {
            send_client_error(reply, error);
            return;
        }
    };

    let term = ready_loop.raft().hard_state().current_term;
    let fallback_at = deadline
        .checked_sub(READ_INDEX_FALLBACK_GRACE)
        .unwrap_or(deadline);

    if pending_read_barrier_waiter_count(pending_read_barriers) >= MAX_PENDING_READ_BARRIER_WAITERS
    {
        send_client_error(
            reply,
            Error::ProposalUnavailable {
                reason: "latest-read admission limit reached while awaiting quorum".to_string(),
            },
        );
        return;
    }

    if let Some(pending) = pending_read_barriers
        .iter_mut()
        .find(|pending| pending.term == term)
    {
        pending.fallback_at = pending.fallback_at.min(fallback_at);
        pending.required_index = pending.required_index.max(required_index);
        pending
            .waiters
            .push(PendingReadBarrierWaiter { reply, deadline });
        return;
    }

    let sequence = *next_read_index_context;
    *next_read_index_context = match sequence.checked_add(1) {
        Some(next) => next,
        None => {
            send_client_error(
                reply,
                Error::RecoveryRequired {
                    reason: "ReadIndex context sequence exhausted".to_string(),
                },
            );
            return;
        }
    };
    let context = read_index_context(identity.target.raft_group_id, term, sequence);

    match ready_loop.read_index(context.clone()) {
        Ok(()) => pending_read_barriers.push(PendingReadBarrier {
            context,
            term,
            required_index,
            fallback_at,
            waiters: vec![PendingReadBarrierWaiter { reply, deadline }],
        }),
        Err(ReadyLoopError::ReadIndex(ReadIndexError::NotLeader)) => {
            send_client_error(reply, Error::NotLeader { leader_id });
        }
        Err(ReadyLoopError::ReadIndex(ReadIndexError::RecoveryRequired)) => {
            send_client_error(
                reply,
                Error::RecoveryRequired {
                    reason: "Raft ReadIndex requires recovery".to_string(),
                },
            );
        }
        Err(ReadyLoopError::ReadIndex(
            ReadIndexError::NotActivated { .. }
            | ReadIndexError::CurrentTermNotCommitted { .. }
            | ReadIndexError::CurrentTermNotApplied { .. }
            | ReadIndexError::ActivationTermMismatch { .. },
        ))
        | Err(ReadyLoopError::ReadIndex(ReadIndexError::RequestIdExhausted))
        | Err(ReadyLoopError::ReadIndex(
            ReadIndexError::PendingReadIndexLimitReached { .. }
            | ReadIndexError::PendingReadIndexBytesLimitReached { .. },
        ))
        | Err(ReadyLoopError::PendingReady) => {
            // ReadIndex is an optimization. If its activation boundary is not
            // available, preserve the proven Milestone-4 log-barrier path.
            admit_request(
                HostRequest::Barrier { reply, deadline },
                ready_loop,
                tablet,
                registry,
                clients,
                serving_leader,
                internal_barrier_allocator,
                identity,
            );
        }
        Err(error) => {
            send_client_error(
                reply,
                Error::ProposalUnavailable {
                    reason: error.to_string(),
                },
            );
        }
    }
}

pub(super) fn pending_read_barrier_waiter_count(
    pending_read_barriers: &[PendingReadBarrier],
) -> usize {
    pending_read_barriers
        .iter()
        .map(|pending| pending.waiters.len())
        .fold(0, usize::saturating_add)
}

fn complete_read_barrier_reply(
    reply: ClientReply,
    barrier_result: Result<()>,
    tablet: &TabletCommandApplier<impl MvccStorage>,
    serving_leader: bool,
    leader_replica_id: Option<u64>,
    identity: &TabletRuntimeIdentity,
    deadline: Instant,
) {
    match reply {
        ClientReply::Barrier(sender, _) => {
            let _ = sender.send(barrier_result);
        }
        ClientReply::RpcReadPoint {
            token,
            completion,
            request,
            ..
        } => {
            let result = barrier_result.and_then(|()| {
                evaluate_point_read(
                    request,
                    tablet,
                    serving_leader,
                    leader_replica_id,
                    identity,
                    deadline,
                )
            });
            completion.publish(token, TabletRpcCompletion::Read(result));
        }
        ClientReply::RpcTransactionStatus {
            token,
            completion,
            request,
            ..
        } => {
            let result = barrier_result.and_then(|()| {
                evaluate_transaction_status_request(
                    request,
                    tablet,
                    serving_leader,
                    leader_replica_id,
                    identity,
                    deadline,
                )
            });
            completion.publish(token, TabletRpcCompletion::TransactionStatus(result));
        }
        ClientReply::RpcPointInspection {
            token,
            completion,
            request,
            ..
        } => {
            let result = barrier_result.and_then(|()| {
                evaluate_point_inspection_request(
                    request,
                    tablet,
                    serving_leader,
                    leader_replica_id,
                    identity,
                    deadline,
                )
            });
            completion.publish(token, TabletRpcCompletion::PointInspection(result));
        }
        ClientReply::RpcScan {
            token,
            completion,
            request,
            ..
        } => {
            let result = barrier_result.and_then(|()| {
                evaluate_scan_request(
                    request,
                    tablet,
                    serving_leader,
                    leader_replica_id,
                    identity,
                    deadline,
                )
            });
            completion.publish(token, TabletRpcCompletion::Scan(result));
        }
        other => {
            if let Err(error) = barrier_result {
                send_client_error(other, error);
            } else {
                unreachable!("only read replies may wait on a read barrier")
            }
        }
    }
}

pub(super) fn process_pending_read_states<W, LS, SS>(
    ready_loop: &RaftReadyLoop<W, LS, SS>,
    tablet: &TabletCommandApplier<impl MvccStorage>,
    serving_leader: bool,
    identity: &TabletRuntimeIdentity,
    read_states: &mut Vec<ReadState>,
    pending_read_barriers: &mut Vec<PendingReadBarrier>,
    now: Instant,
) where
    W: RaftWal,
    LS: LogStore<Vec<u8>>,
    SS: StableStore,
{
    let local_id = ready_loop.raft().id();
    let leader_id = ready_loop.raft().leader_id();
    let term = ready_loop.raft().hard_state().current_term;
    let applied_index = ready_loop
        .applied_frontier()
        .map(|frontier| frontier.index)
        .unwrap_or(0);
    let states = std::mem::take(read_states);

    for state in states {
        let Some(position) = pending_read_barriers
            .iter()
            .position(|pending| pending.term == state.term && pending.context == state.request_ctx)
        else {
            // A late or duplicate ReadState is harmless once its waiter has
            // been completed, timed out, or invalidated by a term change.
            continue;
        };

        if leader_id != Some(local_id) || state.term != term || state.index == 0 {
            let pending = pending_read_barriers.remove(position);
            for waiter in pending.waiters {
                let PendingReadBarrierWaiter { reply, deadline } = waiter;
                complete_read_barrier_reply(
                    reply,
                    Err(Error::NotLeader {
                        leader_id: leader_id.map(|id| id.get()),
                    }),
                    tablet,
                    serving_leader,
                    leader_id.map(|id| id.get()),
                    identity,
                    deadline,
                );
            }
            continue;
        }

        if applied_index
            < state
                .index
                .max(pending_read_barriers[position].required_index)
        {
            read_states.push(state);
            continue;
        }

        let pending = pending_read_barriers.remove(position);
        for waiter in pending.waiters {
            let PendingReadBarrierWaiter { reply, deadline } = waiter;
            let result = if deadline <= now {
                Err(Error::ProposalUnavailable {
                    reason: "read barrier deadline elapsed before ReadIndex confirmation"
                        .to_string(),
                })
            } else {
                Ok(())
            };
            complete_read_barrier_reply(
                reply,
                result,
                tablet,
                serving_leader,
                leader_id.map(|id| id.get()),
                identity,
                deadline,
            );
        }
    }
}

pub(super) fn reject_pending_read_barriers(
    pending_read_barriers: &mut Vec<PendingReadBarrier>,
    pending_read_states: &mut Vec<ReadState>,
    leader_id: Option<u64>,
) {
    pending_read_states.clear();
    for pending in pending_read_barriers.drain(..) {
        for waiter in pending.waiters {
            send_client_error(waiter.reply, Error::NotLeader { leader_id });
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn fallback_pending_read_barriers<W, LS, SS>(
    ready_loop: &mut RaftReadyLoop<W, LS, SS>,
    tablet: &TabletCommandApplier<impl MvccStorage>,
    registry: &mut ProposalRegistry<TabletCommandApplyOutcome, TabletCommandApplyError>,
    clients: &mut Vec<PendingClient>,
    serving_leader: bool,
    internal_barrier_allocator: &mut InternalBarrierAllocator,
    identity: &TabletRuntimeIdentity,
    pending_read_barriers: &mut Vec<PendingReadBarrier>,
    pending_read_states: &mut Vec<ReadState>,
) where
    W: RaftWal,
    LS: LogStore<Vec<u8>>,
    SS: StableStore,
{
    let local_id = ready_loop.raft().id();
    let leader_id = ready_loop.raft().leader_id();
    let term = ready_loop.raft().hard_state().current_term;
    if leader_id != Some(local_id)
        || pending_read_barriers
            .iter()
            .any(|pending| pending.term != term)
    {
        reject_pending_read_barriers(
            pending_read_barriers,
            pending_read_states,
            leader_id.map(|id| id.get()),
        );
        return;
    }

    let now = Instant::now();
    let mut position = 0;
    while position < pending_read_barriers.len() {
        let pending = &mut pending_read_barriers[position];
        let mut active_waiters = Vec::with_capacity(pending.waiters.len());
        for waiter in pending.waiters.drain(..) {
            if waiter.deadline <= now {
                send_client_error(
                    waiter.reply,
                    Error::ProposalUnavailable {
                        reason: "read barrier deadline elapsed before ReadIndex confirmation"
                            .to_string(),
                    },
                );
            } else {
                active_waiters.push(waiter);
            }
        }
        pending.waiters = active_waiters;

        if pending.waiters.is_empty() {
            pending_read_barriers.remove(position);
            continue;
        }
        if pending.fallback_at > now {
            position += 1;
            continue;
        }

        let pending = pending_read_barriers.remove(position);
        for waiter in pending.waiters {
            admit_request(
                HostRequest::Barrier {
                    reply: waiter.reply,
                    deadline: waiter.deadline,
                },
                ready_loop,
                tablet,
                registry,
                clients,
                serving_leader,
                internal_barrier_allocator,
                identity,
            );
        }
    }
}

pub(super) fn evaluate_point_read(
    request: TabletReadRequest,
    tablet: &TabletCommandApplier<impl MvccStorage>,
    serving_leader: bool,
    leader_replica_id: Option<u64>,
    identity: &TabletRuntimeIdentity,
    deadline: Instant,
) -> Result<Option<Vec<u8>>> {
    if deadline <= Instant::now() {
        return Err(Error::ProposalUnavailable {
            reason: "tablet read deadline elapsed before admission".to_string(),
        });
    }
    if !serving_leader {
        return Err(Error::NotLeader {
            leader_id: leader_replica_id,
        });
    }
    if request.request_id.raft_group_id != identity.target.raft_group_id {
        return Err(Error::InvalidArgument(
            "tablet read request targets a different Raft group".to_string(),
        ));
    }
    if request.tablet_id != identity.target.tablet_id {
        return Err(Error::InvalidArgument(
            "tablet read request targets a different tablet".to_string(),
        ));
    }
    if request.tablet_epoch != identity.target.tablet_epoch {
        return Err(Error::StaleTabletEpoch {
            current_epoch: identity.target.tablet_epoch,
            expected_epoch: request.tablet_epoch,
        });
    }
    if request.read_timestamp.0 == 0
        || request.request_id.client_id == 0
        || request.request_id.sequence == 0
    {
        return Err(Error::InvalidArgument(
            "tablet read request contains a reserved zero value".to_string(),
        ));
    }

    let row_key = request.row_key;
    let transaction_id = TxnId((request.request_id.client_id as u64).max(1));
    let transaction = ragnordb_txn::Transaction::new(transaction_id, request.read_timestamp)?;
    if row_key.table_id != identity.target.table_id {
        return Err(Error::InvalidArgument(
            "tablet read row key targets a different table".to_string(),
        ));
    }

    tablet
        .state_machine()
        .tablet()
        .get(&transaction, &row_key)
        .and_then(|row| row.map(|row| encode_row(&row)).transpose())
}

pub(super) fn evaluate_transaction_status_request<S: MvccStorage>(
    request: TabletTransactionStatusRequest,
    tablet: &TabletCommandApplier<S>,
    serving_leader: bool,
    leader_replica_id: Option<u64>,
    identity: &TabletRuntimeIdentity,
    deadline: Instant,
) -> Result<Option<TxnStatusRecord>> {
    if deadline <= Instant::now() {
        return Err(Error::ProposalUnavailable {
            reason: "transaction status deadline elapsed before admission".to_string(),
        });
    }
    if !serving_leader {
        return Err(Error::NotLeader {
            leader_id: leader_replica_id,
        });
    }
    if request.request_id.raft_group_id != identity.target.raft_group_id {
        return Err(Error::InvalidArgument(
            "transaction status request targets a different Raft group".to_string(),
        ));
    }
    if request.tablet_id != identity.target.tablet_id {
        return Err(Error::InvalidArgument(
            "transaction status request targets a different tablet".to_string(),
        ));
    }
    if request.tablet_epoch != identity.target.tablet_epoch {
        return Err(Error::StaleTabletEpoch {
            current_epoch: identity.target.tablet_epoch,
            expected_epoch: request.tablet_epoch,
        });
    }
    if request.request_id.client_id == 0
        || request.request_id.sequence == 0
        || request.txn_id.0 == 0
    {
        return Err(Error::InvalidArgument(
            "transaction status request contains a reserved zero value".to_string(),
        ));
    }

    tablet
        .state_machine()
        .transaction_status(request.txn_id)
        .map(|status| status.cloned())
        .map_err(|error| Error::CorruptData(error.to_string()))
}

pub(super) fn evaluate_point_inspection_request<S: MvccStorage>(
    request: TabletPointInspectionRequest,
    tablet: &TabletCommandApplier<S>,
    serving_leader: bool,
    leader_replica_id: Option<u64>,
    identity: &TabletRuntimeIdentity,
    deadline: Instant,
) -> Result<TabletPointReadInspection> {
    if deadline <= Instant::now() {
        return Err(Error::ProposalUnavailable {
            reason: "point inspection deadline elapsed before admission".to_string(),
        });
    }
    if !serving_leader {
        return Err(Error::NotLeader {
            leader_id: leader_replica_id,
        });
    }
    if request.request_id.raft_group_id != identity.target.raft_group_id {
        return Err(Error::InvalidArgument(
            "point inspection request targets a different Raft group".to_string(),
        ));
    }
    if request.tablet_id != identity.target.tablet_id {
        return Err(Error::InvalidArgument(
            "point inspection request targets a different tablet".to_string(),
        ));
    }
    if request.tablet_epoch != identity.target.tablet_epoch {
        return Err(Error::StaleTabletEpoch {
            current_epoch: identity.target.tablet_epoch,
            expected_epoch: request.tablet_epoch,
        });
    }
    if request.request_id.client_id == 0
        || request.request_id.sequence == 0
        || request.read_timestamp.0 == 0
    {
        return Err(Error::InvalidArgument(
            "point inspection request contains a reserved zero value".to_string(),
        ));
    }
    if request.row_key.table_id != identity.target.table_id {
        return Err(Error::InvalidArgument(
            "point inspection row key targets a different table".to_string(),
        ));
    }

    let transaction_id = TxnId((request.request_id.client_id as u64).max(1));
    let transaction = ragnordb_txn::Transaction::new(transaction_id, request.read_timestamp)?;
    let encoded_key = encode_row_key(&request.row_key)?;
    let intent = tablet
        .state_machine()
        .tablet()
        .storage()
        .intent_for_read(&encoded_key, request.read_timestamp)?;
    // A read-conflicting lock makes the key unavailable until status is
    // resolved. Return the intent without exposing any older version as a
    // successful read; the caller retries after the replicated resolution.
    let visible_row = if intent.is_some() {
        None
    } else {
        tablet
            .state_machine()
            .tablet()
            .get(&transaction, &request.row_key)?
            .map(|row| encode_row(&row))
            .transpose()?
    };

    Ok(TabletPointReadInspection {
        visible_row,
        intent,
    })
}

const MAX_TABLET_SCAN_INTENTS: usize = 64;

/// Enumerate every intent in a small, byte-bounded page. Unlike the
/// foreground conflict path this scans locks regardless of their snapshot
/// timestamp; only the status authority may authorize later resolution.
fn scan_intent_only_batch<S: MvccStorage>(
    storage: &S,
    request: &TabletScanRequest,
    table_id: TableId,
) -> Result<TabletScanBatch> {
    let encode_bound = |primary_key: &Option<Vec<u8>>| {
        primary_key
            .as_ref()
            .map(|primary_key_bytes| {
                encode_row_key(&ragnordb_common::ids::RowKey {
                    table_id,
                    primary_key_bytes: primary_key_bytes.clone(),
                })
            })
            .transpose()
    };
    let start = encode_bound(&request.start_key)?;
    let end = encode_bound(&request.end_key)?;
    let resume_after = encode_bound(&request.resume_after)?;
    let page_limit = (request.max_rows as usize).min(MAX_TABLET_SCAN_INTENTS);
    let page = storage.scan_intent_page(
        start.as_deref(),
        end.as_deref(),
        resume_after.as_deref(),
        page_limit,
    )?;

    let mut intents = Vec::with_capacity(page.locks.len());
    let mut used_bytes = 0_usize;
    let mut has_more = page.has_more;
    for (encoded_key, lock) in page.locks {
        let row_key = decode_row_key(&encoded_key)?;
        if row_key.table_id != table_id {
            return Err(Error::CorruptData(
                "intent scan returned a key for a different table".to_string(),
            ));
        }
        let intent = TabletScanIntent {
            key: row_key.primary_key_bytes,
            lock,
        };
        let item_bytes = intent.byte_len();
        if used_bytes.saturating_add(item_bytes) > request.max_bytes as usize {
            if intents.is_empty() {
                return Err(Error::InvalidArgument(
                    "tablet intent exceeds the requested scan byte budget".to_string(),
                ));
            }
            has_more = true;
            break;
        }
        used_bytes = used_bytes.saturating_add(item_bytes);
        intents.push(intent);
    }

    let next_resume_after = has_more
        .then(|| intents.last().map(|intent| intent.key.clone()))
        .flatten();
    let batch = TabletScanBatch {
        rows: Vec::new(),
        intents,
        next_resume_after,
        exhausted: !has_more,
    };
    batch
        .validate_for(request)
        .map_err(|error| Error::CorruptData(error.to_string()))?;
    Ok(batch)
}

/// Return a retry-same-cursor response when the requested range contains a
/// conflicting intent. This runs on the serialized tablet owner so lock
/// inspection and the later MVCC page read cannot cross an apply transition.
fn scan_conflicting_intent_batch<S: MvccStorage>(
    storage: &S,
    request: &TabletScanRequest,
    table_id: TableId,
    start: Option<&ragnordb_common::ids::RowKey>,
    end: Option<&ragnordb_common::ids::RowKey>,
    resume_after: Option<&ragnordb_common::ids::RowKey>,
) -> Result<Option<TabletScanBatch>> {
    let start = start.map(encode_row_key).transpose()?;
    let end = end.map(encode_row_key).transpose()?;
    let resume_after = resume_after.map(encode_row_key).transpose()?;
    let page = storage.scan_conflicting_intents(
        start.as_deref(),
        end.as_deref(),
        resume_after.as_deref(),
        request.read_timestamp,
        (request.max_rows as usize).min(MAX_TABLET_SCAN_INTENTS),
        request.max_bytes as usize,
    )?;
    if page.locks.is_empty() {
        if page.has_more {
            return Err(Error::CorruptData(
                "foreground intent scan made no progress while reporting more locks".to_string(),
            ));
        }
        return Ok(None);
    }

    let intents = page
        .locks
        .into_iter()
        .map(|(encoded_key, lock)| {
            let row_key = decode_row_key(&encoded_key)?;
            if row_key.table_id != table_id {
                return Err(Error::CorruptData(
                    "foreground intent scan returned a key for a different table".to_string(),
                ));
            }
            Ok(TabletScanIntent {
                key: row_key.primary_key_bytes,
                lock,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    let batch = TabletScanBatch {
        rows: Vec::new(),
        intents,
        next_resume_after: None,
        exhausted: false,
    };
    batch
        .validate_for(request)
        .map_err(|error| Error::CorruptData(error.to_string()))?;
    Ok(Some(batch))
}

pub(super) fn evaluate_scan_request(
    request: TabletScanRequest,
    tablet: &TabletCommandApplier<impl MvccStorage>,
    serving_leader: bool,
    leader_replica_id: Option<u64>,
    identity: &TabletRuntimeIdentity,
    deadline: Instant,
) -> Result<TabletScanBatch> {
    if deadline <= Instant::now() {
        return Err(Error::ProposalUnavailable {
            reason: "tablet scan deadline elapsed before admission".to_string(),
        });
    }
    if !serving_leader {
        return Err(Error::NotLeader {
            leader_id: leader_replica_id,
        });
    }
    request
        .validate()
        .map_err(|error| Error::InvalidArgument(error.to_string()))?;
    if request.request_id.raft_group_id != identity.target.raft_group_id {
        return Err(Error::InvalidArgument(
            "tablet scan request targets a different Raft group".to_string(),
        ));
    }
    if request.tablet_id != identity.target.tablet_id {
        return Err(Error::InvalidArgument(
            "tablet scan request targets a different tablet".to_string(),
        ));
    }
    if request.tablet_epoch != identity.target.tablet_epoch {
        return Err(Error::StaleTabletEpoch {
            current_epoch: identity.target.tablet_epoch,
            expected_epoch: request.tablet_epoch,
        });
    }

    if request.intent_only {
        return scan_intent_only_batch(
            tablet.state_machine().tablet().storage(),
            &request,
            identity.target.table_id,
        );
    }

    let transaction_id = TxnId((request.request_id.client_id as u64).max(1));
    let transaction = ragnordb_txn::Transaction::new(transaction_id, request.read_timestamp)?;
    let table_id = identity.target.table_id;
    let start = request
        .start_key
        .as_ref()
        .map(|primary_key_bytes| ragnordb_common::ids::RowKey {
            table_id,
            primary_key_bytes: primary_key_bytes.clone(),
        });
    let end = request
        .end_key
        .as_ref()
        .map(|primary_key_bytes| ragnordb_common::ids::RowKey {
            table_id,
            primary_key_bytes: primary_key_bytes.clone(),
        });
    let resume_after =
        request
            .resume_after
            .as_ref()
            .map(|primary_key_bytes| ragnordb_common::ids::RowKey {
                table_id,
                primary_key_bytes: primary_key_bytes.clone(),
            });

    if let Some(batch) = scan_conflicting_intent_batch(
        tablet.state_machine().tablet().storage(),
        &request,
        table_id,
        start.as_ref(),
        end.as_ref(),
        resume_after.as_ref(),
    )? {
        return Ok(batch);
    }

    tablet
        .state_machine()
        .tablet()
        .scan_page(
            &transaction,
            start.as_ref(),
            end.as_ref(),
            resume_after.as_ref(),
            request.max_rows as usize,
            request.max_bytes as usize,
        )
        .and_then(|page| {
            let rows = page
                .rows
                .into_iter()
                .map(|(key, row)| {
                    Ok(TabletScanRow {
                        key: key.primary_key_bytes,
                        row: encode_row(&row)?,
                    })
                })
                .collect::<Result<Vec<_>>>()?;
            let next_resume_after = page
                .has_more
                .then(|| rows.last().map(|row| row.key.clone()))
                .flatten();
            let batch = TabletScanBatch {
                rows,
                intents: Vec::new(),
                next_resume_after,
                exhausted: !page.has_more,
            };
            batch
                .validate_for(&request)
                .map_err(|error| Error::CorruptData(error.to_string()))?;
            Ok(batch)
        })
}

/// Execute a point read after the Ready owner has drained all committed work
/// that was already pending at the start of the host turn.
pub(super) fn admit_read_request(
    request: TabletReadRequest,
    tablet: &TabletCommandApplier<impl MvccStorage>,
    serving_leader: bool,
    leader_replica_id: Option<u64>,
    identity: &TabletRuntimeIdentity,
    reply: mpsc::SyncSender<Result<Option<Vec<u8>>>>,
    deadline: Instant,
) {
    if deadline <= Instant::now() {
        let _ = reply.send(Err(Error::ProposalUnavailable {
            reason: "tablet read deadline elapsed before admission".to_string(),
        }));
        return;
    }
    if !serving_leader {
        let _ = reply.send(Err(Error::NotLeader {
            leader_id: leader_replica_id,
        }));
        return;
    }
    if request.request_id.raft_group_id != identity.target.raft_group_id {
        let _ = reply.send(Err(Error::InvalidArgument(
            "tablet read request targets a different Raft group".to_string(),
        )));
        return;
    }
    if request.tablet_id != identity.target.tablet_id {
        let _ = reply.send(Err(Error::InvalidArgument(
            "tablet read request targets a different tablet".to_string(),
        )));
        return;
    }
    if request.tablet_epoch != identity.target.tablet_epoch {
        let _ = reply.send(Err(Error::StaleTabletEpoch {
            current_epoch: identity.target.tablet_epoch,
            expected_epoch: request.tablet_epoch,
        }));
        return;
    }
    if request.read_timestamp.0 == 0
        || request.request_id.client_id == 0
        || request.request_id.sequence == 0
    {
        let _ = reply.send(Err(Error::InvalidArgument(
            "tablet read request contains a reserved zero value".to_string(),
        )));
        return;
    }

    let row_key = request.row_key;
    let transaction_id = TxnId((request.request_id.client_id as u64).max(1));
    let transaction = match ragnordb_txn::Transaction::new(transaction_id, request.read_timestamp) {
        Ok(transaction) => transaction,
        Err(error) => {
            let _ = reply.send(Err(error));
            return;
        }
    };
    if row_key.table_id != identity.target.table_id {
        let _ = reply.send(Err(Error::InvalidArgument(
            "tablet read row key targets a different table".to_string(),
        )));
        return;
    }

    let result = tablet
        .state_machine()
        .tablet()
        .get(&transaction, &row_key)
        .and_then(|row| row.map(|row| encode_row(&row)).transpose());
    let _ = reply.send(result);
}

pub(super) fn admit_transaction_status_request<S: MvccStorage>(
    request: TabletTransactionStatusRequest,
    tablet: &TabletCommandApplier<S>,
    serving_leader: bool,
    leader_replica_id: Option<u64>,
    identity: &TabletRuntimeIdentity,
    reply: mpsc::SyncSender<Result<Option<TxnStatusRecord>>>,
    deadline: Instant,
) {
    let result = evaluate_transaction_status_request(
        request,
        tablet,
        serving_leader,
        leader_replica_id,
        identity,
        deadline,
    );
    let _ = reply.send(result);
}

pub(super) fn admit_point_inspection_request<S: MvccStorage>(
    request: TabletPointInspectionRequest,
    tablet: &TabletCommandApplier<S>,
    serving_leader: bool,
    leader_replica_id: Option<u64>,
    identity: &TabletRuntimeIdentity,
    reply: mpsc::SyncSender<Result<TabletPointReadInspection>>,
    deadline: Instant,
) {
    let result = evaluate_point_inspection_request(
        request,
        tablet,
        serving_leader,
        leader_replica_id,
        identity,
        deadline,
    );
    let _ = reply.send(result);
}

/// Execute a bounded range page after the same Ready-owner admission checks
/// used by point reads. No scan request can bypass leader activation, target
/// identity, tablet epoch, or the caller's fixed MVCC timestamp.
pub(super) fn admit_scan_request(
    request: TabletScanRequest,
    tablet: &TabletCommandApplier<impl MvccStorage>,
    serving_leader: bool,
    leader_replica_id: Option<u64>,
    identity: &TabletRuntimeIdentity,
    reply: mpsc::SyncSender<Result<TabletScanBatch>>,
    deadline: Instant,
) {
    if deadline <= Instant::now() {
        let _ = reply.send(Err(Error::ProposalUnavailable {
            reason: "tablet scan deadline elapsed before admission".to_string(),
        }));
        return;
    }
    if !serving_leader {
        let _ = reply.send(Err(Error::NotLeader {
            leader_id: leader_replica_id,
        }));
        return;
    }
    if let Err(error) = request.validate() {
        let _ = reply.send(Err(Error::InvalidArgument(error.to_string())));
        return;
    }
    if request.request_id.raft_group_id != identity.target.raft_group_id {
        let _ = reply.send(Err(Error::InvalidArgument(
            "tablet scan request targets a different Raft group".to_string(),
        )));
        return;
    }
    if request.tablet_id != identity.target.tablet_id {
        let _ = reply.send(Err(Error::InvalidArgument(
            "tablet scan request targets a different tablet".to_string(),
        )));
        return;
    }
    if request.tablet_epoch != identity.target.tablet_epoch {
        let _ = reply.send(Err(Error::StaleTabletEpoch {
            current_epoch: identity.target.tablet_epoch,
            expected_epoch: request.tablet_epoch,
        }));
        return;
    }

    let transaction_id = TxnId((request.request_id.client_id as u64).max(1));
    let transaction = match ragnordb_txn::Transaction::new(transaction_id, request.read_timestamp) {
        Ok(transaction) => transaction,
        Err(error) => {
            let _ = reply.send(Err(error));
            return;
        }
    };
    let table_id = identity.target.table_id;
    let start = request
        .start_key
        .as_ref()
        .map(|primary_key_bytes| ragnordb_common::ids::RowKey {
            table_id,
            primary_key_bytes: primary_key_bytes.clone(),
        });
    let end = request
        .end_key
        .as_ref()
        .map(|primary_key_bytes| ragnordb_common::ids::RowKey {
            table_id,
            primary_key_bytes: primary_key_bytes.clone(),
        });
    let resume_after =
        request
            .resume_after
            .as_ref()
            .map(|primary_key_bytes| ragnordb_common::ids::RowKey {
                table_id,
                primary_key_bytes: primary_key_bytes.clone(),
            });

    let intent_batch = scan_conflicting_intent_batch(
        tablet.state_machine().tablet().storage(),
        &request,
        table_id,
        start.as_ref(),
        end.as_ref(),
        resume_after.as_ref(),
    );
    let result = match intent_batch {
        Ok(Some(batch)) => Ok(batch),
        Err(error) => Err(error),
        Ok(None) => tablet
            .state_machine()
            .tablet()
            .scan_page(
                &transaction,
                start.as_ref(),
                end.as_ref(),
                resume_after.as_ref(),
                request.max_rows as usize,
                request.max_bytes as usize,
            )
            .and_then(|page| {
                let rows = page
                    .rows
                    .into_iter()
                    .map(|(key, row)| {
                        Ok(TabletScanRow {
                            key: key.primary_key_bytes,
                            row: encode_row(&row)?,
                        })
                    })
                    .collect::<Result<Vec<_>>>()?;
                let next_resume_after = page
                    .has_more
                    .then(|| rows.last().map(|row| row.key.clone()))
                    .flatten();
                let batch = TabletScanBatch {
                    rows,
                    intents: Vec::new(),
                    next_resume_after,
                    exhausted: !page.has_more,
                };
                batch
                    .validate_for(&request)
                    .map_err(|error| Error::CorruptData(error.to_string()))?;
                Ok(batch)
            }),
    };
    let _ = reply.send(result);
}
