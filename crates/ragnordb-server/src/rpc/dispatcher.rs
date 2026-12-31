use super::*;

pub(super) const MAX_PENDING_CONTROL_RPCS: usize = 512;

const CONTROL_RPC_DRAIN_BUDGET: usize = 256;

const CONTROL_RPC_DEFAULT_TIMEOUT: Duration = Duration::from_secs(30);

/// Spawn the node-level dispatcher that services tablet request/response
/// frames. It is intentionally independent from the MultiRaft host loop: a
/// slow SQL request cannot consume the host's Raft turn budget, while the
/// bounded transport queue still provides admission backpressure.
#[allow(clippy::too_many_arguments)]
pub(crate) fn spawn_dispatcher(
    inbound: NodeRpcInbound,
    transport: NodeRaftTransport,
    rpc_state: RpcState,
    handles: SharedTabletHandleRegistry,
    metadata: MetadataRuntimeHandle,
    metadata_requests: mpsc::SyncSender<MetadataHostRequest>,
    join_requests: mpsc::SyncSender<ReplicaJoinAdmission>,
    host_wake: HostWake,
    shutdown: Arc<AtomicBool>,
) -> (TabletRpcClient, thread::JoinHandle<()>) {
    let dispatch_metadata = metadata.clone();
    let client = TabletRpcClient::new(
        transport.clone(),
        handles.clone(),
        rpc_state.clone(),
        metadata,
    );
    let worker = thread::Builder::new()
        .name("ragnordb-tablet-rpc".to_string())
        .spawn(move || {
            inbound.bind_current_thread();
            rpc_state.bind_dispatcher();
            while !shutdown.load(Ordering::Acquire) {
                let mut made_progress = false;
                drain_control_rpc_completions(&transport, &rpc_state);
                drain_tablet_rpc_completions(&transport, &rpc_state);

                for _ in 0..RPC_DISPATCH_MESSAGE_BUDGET {
                    let Ok(message) = inbound.try_recv() else {
                        break;
                    };
                    made_progress = true;
                    dispatch_message(
                        &transport,
                        &handles,
                        &rpc_state,
                        &metadata_requests,
                        &join_requests,
                        &host_wake,
                        &dispatch_metadata,
                        message.source_node_id,
                        message.frame,
                    );
                    drain_control_rpc_completions(&transport, &rpc_state);
                    drain_tablet_rpc_completions(&transport, &rpc_state);
                }

                if !made_progress {
                    // Both the physical RPC queue and the reactor completion
                    // registry are event sources. The transport queue has no
                    // shared select primitive, so the dispatcher parks for a
                    // short bounded interval; reactor completion publication
                    // unparks it immediately and avoids response HOL waiting.
                    thread::park_timeout(INBOUND_TABLET_RPC_POLL_INTERVAL);
                }
            }
            drain_control_rpc_completions(&transport, &rpc_state);
            drain_tablet_rpc_completions(&transport, &rpc_state);
        })
        .expect("tablet RPC dispatcher thread creation must succeed");
    (client, worker)
}

fn drain_control_rpc_completions(transport: &NodeRaftTransport, rpc_state: &RpcState) {
    let now = Instant::now();
    let mut pending = {
        let mut requests = rpc_state
            .pending_control
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        std::mem::take(&mut *requests)
    };
    let mut retained = Vec::with_capacity(pending.len());
    let mut drained = 0;

    for request in pending.drain(..) {
        if drained >= CONTROL_RPC_DRAIN_BUDGET {
            retained.push(request);
            continue;
        }

        match request {
            PendingControlRpc::ReplicaJoin {
                source,
                group_id,
                attempt_id,
                deadline,
                response,
            } => match response.try_recv() {
                Ok(result) => {
                    send_replica_join_response(
                        transport,
                        source,
                        group_id,
                        attempt_id,
                        result.success,
                        result.error_message,
                    );
                    drained += 1;
                }
                Err(mpsc::TryRecvError::Empty) if deadline > now => {
                    retained.push(PendingControlRpc::ReplicaJoin {
                        source,
                        group_id,
                        attempt_id,
                        deadline,
                        response,
                    });
                }
                Err(mpsc::TryRecvError::Empty) => {
                    send_replica_join_response(
                        transport,
                        source,
                        group_id,
                        attempt_id,
                        false,
                        "replica join admission deadline elapsed".to_string(),
                    );
                    drained += 1;
                }
                Err(mpsc::TryRecvError::Disconnected) => {
                    send_replica_join_response(
                        transport,
                        source,
                        group_id,
                        attempt_id,
                        false,
                        "replica join admission owner disconnected".to_string(),
                    );
                    drained += 1;
                }
            },
            PendingControlRpc::MetadataCommand {
                source,
                group_id,
                attempt_id,
                request_id,
                deadline,
                response,
            } => match response.try_recv() {
                Ok(result) => {
                    send_metadata_response(
                        transport, source, group_id, attempt_id, request_id, result,
                    );
                    drained += 1;
                }
                Err(mpsc::TryRecvError::Empty) if deadline > now => {
                    retained.push(PendingControlRpc::MetadataCommand {
                        source,
                        group_id,
                        attempt_id,
                        request_id,
                        deadline,
                        response,
                    });
                }
                Err(mpsc::TryRecvError::Empty) => {
                    send_metadata_response(
                        transport,
                        source,
                        group_id,
                        attempt_id,
                        request_id,
                        Err(Error::ProposalUnavailable {
                            reason: "metadata proposal forwarding deadline elapsed".to_string(),
                        }),
                    );
                    drained += 1;
                }
                Err(mpsc::TryRecvError::Disconnected) => {
                    send_metadata_response(
                        transport,
                        source,
                        group_id,
                        attempt_id,
                        request_id,
                        Err(Error::ProposalUnavailable {
                            reason: "metadata proposal owner disconnected".to_string(),
                        }),
                    );
                    drained += 1;
                }
            },
            PendingControlRpc::MetadataConfChange {
                source,
                group_id,
                attempt_id,
                deadline,
                response,
            } => match response.try_recv() {
                Ok(result) => {
                    send_metadata_conf_change_response(
                        transport, source, group_id, attempt_id, result,
                    );
                    drained += 1;
                }
                Err(mpsc::TryRecvError::Empty) if deadline > now => {
                    retained.push(PendingControlRpc::MetadataConfChange {
                        source,
                        group_id,
                        attempt_id,
                        deadline,
                        response,
                    });
                }
                Err(mpsc::TryRecvError::Empty) => {
                    send_metadata_conf_change_response(
                        transport,
                        source,
                        group_id,
                        attempt_id,
                        Err(Error::ProposalUnavailable {
                            reason: "metadata ConfChange forwarding deadline elapsed".to_string(),
                        }),
                    );
                    drained += 1;
                }
                Err(mpsc::TryRecvError::Disconnected) => {
                    send_metadata_conf_change_response(
                        transport,
                        source,
                        group_id,
                        attempt_id,
                        Err(Error::ProposalUnavailable {
                            reason: "metadata ConfChange owner disconnected".to_string(),
                        }),
                    );
                    drained += 1;
                }
            },
        }
    }

    let mut requests = rpc_state
        .pending_control
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    requests.extend(retained);
}

fn drain_tablet_rpc_completions(transport: &NodeRaftTransport, rpc_state: &RpcState) {
    let now = Instant::now();
    for mut pending in rpc_state.take_ready_tablet_rpcs(now) {
        if pending.deadline <= now {
            let error = tablet_rpc_deadline_error(&pending);
            send_response(
                transport,
                pending.source,
                pending.group_id,
                pending.attempt_id,
                error_response(pending.request_id, error),
            );
            continue;
        }

        let Some(completion) = pending.completion.take() else {
            continue;
        };
        let response = tablet_rpc_response(&pending, completion);
        send_response(
            transport,
            pending.source,
            pending.group_id,
            pending.attempt_id,
            response,
        );
    }
}

pub(super) fn tablet_rpc_deadline_error(pending: &PendingTabletRpc) -> Error {
    match pending.kind {
        PendingTabletRpcKind::Mutation => Error::RequestOutcomeUnknown {
            identity: format!(
                "client={:#034x}/group={}/sequence={}",
                pending.request_id.client_id,
                pending.request_id.raft_group_id.0,
                pending.request_id.sequence,
            ),
        },
        PendingTabletRpcKind::ReadOnly => Error::ProposalUnavailable {
            reason: "tablet RPC deadline elapsed before completion".to_string(),
        },
    }
}

fn tablet_rpc_response(
    pending: &PendingTabletRpc,
    completion: TabletRpcCompletion,
) -> TabletCommandResponse {
    let leader_replica_id = pending
        .status
        .read()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .leader_replica_id
        .map(ReplicaId);
    match completion {
        TabletRpcCompletion::Command(result) => match result {
            Ok(outcome) => TabletCommandResponse {
                request_id: pending.request_id.clone(),
                success: true,
                error_message: String::new(),
                error_code: String::new(),
                retryable: false,
                result_data: encode_command_outcome(outcome),
                found: false,
                leader_replica_id,
                current_tablet_epoch: None,
                expected_tablet_epoch: None,
            },
            Err(error) => error_response(pending.request_id.clone(), error),
        },
        TabletRpcCompletion::Read(result) => match result {
            Ok(row) => TabletCommandResponse {
                request_id: pending.request_id.clone(),
                success: true,
                error_message: String::new(),
                error_code: String::new(),
                retryable: false,
                found: row.is_some(),
                result_data: row.unwrap_or_default(),
                leader_replica_id,
                current_tablet_epoch: None,
                expected_tablet_epoch: None,
            },
            Err(error) => error_response(pending.request_id.clone(), error),
        },
        TabletRpcCompletion::TransactionStatus(result) => match result {
            Ok(Some(status)) => match status.to_proto() {
                Ok(proto) => TabletCommandResponse {
                    request_id: pending.request_id.clone(),
                    success: true,
                    error_message: String::new(),
                    error_code: String::new(),
                    retryable: false,
                    result_data: proto.encode_to_vec(),
                    found: true,
                    leader_replica_id,
                    current_tablet_epoch: None,
                    expected_tablet_epoch: None,
                },
                Err(error) => error_response(
                    pending.request_id.clone(),
                    Error::CorruptData(error.to_string()),
                ),
            },
            Ok(None) => TabletCommandResponse {
                request_id: pending.request_id.clone(),
                success: true,
                error_message: String::new(),
                error_code: String::new(),
                retryable: false,
                result_data: Vec::new(),
                found: false,
                leader_replica_id,
                current_tablet_epoch: None,
                expected_tablet_epoch: None,
            },
            Err(error) => error_response(pending.request_id.clone(), error),
        },
        TabletRpcCompletion::PointInspection(result) => match result {
            Ok(inspection) => match inspection.to_proto() {
                Ok(proto) => TabletCommandResponse {
                    request_id: pending.request_id.clone(),
                    success: true,
                    error_message: String::new(),
                    error_code: String::new(),
                    retryable: false,
                    result_data: proto.encode_to_vec(),
                    found: true,
                    leader_replica_id,
                    current_tablet_epoch: None,
                    expected_tablet_epoch: None,
                },
                Err(error) => error_response(
                    pending.request_id.clone(),
                    Error::CorruptData(error.to_string()),
                ),
            },
            Err(error) => error_response(pending.request_id.clone(), error),
        },
        TabletRpcCompletion::Scan(result) => match result {
            Ok(batch) => match batch.to_proto() {
                Ok(batch) => TabletCommandResponse {
                    request_id: pending.request_id.clone(),
                    success: true,
                    error_message: String::new(),
                    error_code: String::new(),
                    retryable: false,
                    found: !batch.rows.is_empty() || !batch.intents.is_empty(),
                    result_data: batch.encode_to_vec(),
                    leader_replica_id,
                    current_tablet_epoch: None,
                    expected_tablet_epoch: None,
                },
                Err(error) => error_response(
                    pending.request_id.clone(),
                    Error::CorruptData(format!("tablet scan response cannot be encoded: {error}")),
                ),
            },
            Err(error) => error_response(pending.request_id.clone(), error),
        },
        TabletRpcCompletion::Outcome(result) => match result {
            Ok(Some(outcome)) => match outcome.encode_for_outcome_query() {
                Ok(result_data) => TabletCommandResponse {
                    request_id: pending.request_id.clone(),
                    success: true,
                    error_message: String::new(),
                    error_code: String::new(),
                    retryable: false,
                    result_data,
                    found: true,
                    leader_replica_id,
                    current_tablet_epoch: None,
                    expected_tablet_epoch: None,
                },
                Err(error) => error_response(
                    pending.request_id.clone(),
                    Error::CorruptData(error.to_string()),
                ),
            },
            Ok(None) => TabletCommandResponse {
                request_id: pending.request_id.clone(),
                success: true,
                error_message: String::new(),
                error_code: String::new(),
                retryable: false,
                result_data: Vec::new(),
                found: false,
                leader_replica_id,
                current_tablet_epoch: None,
                expected_tablet_epoch: None,
            },
            Err(error) => error_response(pending.request_id.clone(), error),
        },
    }
}

#[allow(clippy::too_many_arguments)]
fn dispatch_message(
    transport: &NodeRaftTransport,
    handles: &SharedTabletHandleRegistry,
    rpc_state: &RpcState,
    metadata_requests: &mpsc::SyncSender<MetadataHostRequest>,
    join_requests: &mpsc::SyncSender<ReplicaJoinAdmission>,
    host_wake: &HostWake,
    metadata: &MetadataRuntimeHandle,
    source: NodeId,
    frame: RpcFrame,
) {
    match frame.msg_type {
        MessageType::ReplicaJoinRequest => {
            let Ok(request) = rpc::ReplicaJoinRequest::decode(frame.payload.as_slice()) else {
                return;
            };
            let Some(attempt_id) = request.rpc_attempt_id else {
                return;
            };
            let (reply, response) = mpsc::channel();
            let group_id = frame.raft_group_id;
            if let Err(error) = rpc_state.reserve_control_rpc(PendingControlRpc::ReplicaJoin {
                source,
                group_id,
                attempt_id,
                deadline: Instant::now() + CONTROL_RPC_DEFAULT_TIMEOUT,
                response,
            }) {
                send_replica_join_response(
                    transport,
                    source,
                    group_id,
                    attempt_id,
                    false,
                    error.to_string(),
                );
                return;
            }

            // The lifecycle owner may wait on WAL/database ownership and must
            // not block this dispatcher: doing so would let one slow join
            // starve unrelated tablet and metadata RPCs. The admission queue
            // is bounded; a full queue is rejected synchronously above.
            if join_requests
                .try_send(ReplicaJoinAdmission {
                    source_node_id: source,
                    request,
                    reply,
                })
                .is_err()
            {
                rpc_state.cancel_control_rpc(attempt_id);
                send_replica_join_response(
                    transport,
                    source,
                    group_id,
                    attempt_id,
                    false,
                    "replica join lifecycle owner is unavailable".to_string(),
                );
                return;
            }
            host_wake.wake();
        }
        MessageType::TabletCommandRequest => {
            let Ok(proto) = rpc::TabletCommandRequest::decode(frame.payload.as_slice()) else {
                return;
            };
            let attempt_id = proto.rpc_attempt_id;
            let Ok(request) = TabletCommandRequest::from_proto(proto) else {
                return;
            };
            let request_id = request.request_id.clone();
            if request_id.raft_group_id != frame.raft_group_id {
                send_response(
                    transport,
                    source,
                    frame.raft_group_id,
                    attempt_id,
                    error_response(
                        request_id,
                        Error::InvalidArgument(
                            "tablet command request group does not match its frame".to_string(),
                        ),
                    ),
                );
                return;
            }
            let deadline = match remote_foreground_deadline(request.deadline_remaining_ms) {
                Ok(deadline) => deadline,
                Err(error) => {
                    send_response(
                        transport,
                        source,
                        frame.raft_group_id,
                        attempt_id,
                        error_response(request_id, error),
                    );
                    return;
                }
            };
            let Some(handle) = handles
                .read()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .get(&frame.raft_group_id)
                .cloned()
            else {
                send_response(
                    transport,
                    source,
                    frame.raft_group_id,
                    attempt_id,
                    error_response(
                        request_id,
                        Error::ProposalUnavailable {
                            reason: "tablet Raft group is not hosted on this node".to_string(),
                        },
                    ),
                );
                return;
            };
            let token = match rpc_state.reserve_tablet_rpc(PendingTabletRpc {
                source,
                group_id: frame.raft_group_id,
                attempt_id,
                request_id: request_id.clone(),
                status: handle.status_shared(),
                deadline,
                completion: None,
                kind: PendingTabletRpcKind::Mutation,
            }) {
                Ok(token) => token,
                Err(error) => {
                    send_response(
                        transport,
                        source,
                        frame.raft_group_id,
                        attempt_id,
                        error_response(request_id, error),
                    );
                    return;
                }
            };
            let completion: Arc<dyn TabletRpcCompletionSink> = Arc::new(rpc_state.clone());
            if let Err(error) = handle.enqueue_rpc_command(request, deadline, token, completion) {
                rpc_state.cancel_tablet_rpc(token);
                send_response(
                    transport,
                    source,
                    frame.raft_group_id,
                    attempt_id,
                    error_response(request_id, error),
                );
            }
        }
        MessageType::TabletReadRequest => {
            let Ok(proto) = rpc::TabletReadRequest::decode(frame.payload.as_slice()) else {
                return;
            };
            let attempt_id = proto.rpc_attempt_id;
            let Ok(request) = TabletReadRequest::from_proto(proto) else {
                return;
            };
            let request_id = request.request_id.clone();
            if request_id.raft_group_id != frame.raft_group_id {
                send_response(
                    transport,
                    source,
                    frame.raft_group_id,
                    attempt_id,
                    error_response(
                        request_id,
                        Error::InvalidArgument(
                            "tablet read request group does not match its frame".to_string(),
                        ),
                    ),
                );
                return;
            }
            if let Err(error) = ensure_snapshot_not_collected(metadata, request.read_timestamp) {
                send_response(
                    transport,
                    source,
                    frame.raft_group_id,
                    attempt_id,
                    error_response(request_id, error),
                );
                return;
            }
            let deadline = match remote_foreground_deadline(request.deadline_remaining_ms) {
                Ok(deadline) => deadline,
                Err(error) => {
                    send_response(
                        transport,
                        source,
                        frame.raft_group_id,
                        attempt_id,
                        error_response(request_id, error),
                    );
                    return;
                }
            };
            let Some(handle) = handles
                .read()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .get(&frame.raft_group_id)
                .cloned()
            else {
                send_response(
                    transport,
                    source,
                    frame.raft_group_id,
                    attempt_id,
                    error_response(
                        request_id,
                        Error::ProposalUnavailable {
                            reason: "tablet Raft group is not hosted on this node".to_string(),
                        },
                    ),
                );
                return;
            };
            let token = match rpc_state.reserve_tablet_rpc(PendingTabletRpc {
                source,
                group_id: frame.raft_group_id,
                attempt_id,
                request_id: request_id.clone(),
                status: handle.status_shared(),
                deadline,
                completion: None,
                kind: PendingTabletRpcKind::ReadOnly,
            }) {
                Ok(token) => token,
                Err(error) => {
                    send_response(
                        transport,
                        source,
                        frame.raft_group_id,
                        attempt_id,
                        error_response(request_id, error),
                    );
                    return;
                }
            };
            let completion: Arc<dyn TabletRpcCompletionSink> = Arc::new(rpc_state.clone());
            if let Err(error) = handle.enqueue_rpc_read_point(request, deadline, token, completion)
            {
                rpc_state.cancel_tablet_rpc(token);
                send_response(
                    transport,
                    source,
                    frame.raft_group_id,
                    attempt_id,
                    error_response(request_id, error),
                );
            }
        }
        MessageType::TabletTransactionStatusRequest => {
            let Ok(proto) = rpc::TabletTransactionStatusRequest::decode(frame.payload.as_slice())
            else {
                return;
            };
            let attempt_id = proto.rpc_attempt_id;
            let Ok(request) = TabletTransactionStatusRequest::from_proto(proto) else {
                return;
            };
            let request_id = request.request_id.clone();
            if request_id.raft_group_id != frame.raft_group_id {
                send_response(
                    transport,
                    source,
                    frame.raft_group_id,
                    attempt_id,
                    error_response(
                        request_id,
                        Error::InvalidArgument(
                            "transaction status request group does not match its frame".to_string(),
                        ),
                    ),
                );
                return;
            }
            let deadline = match remote_foreground_deadline(request.deadline_remaining_ms) {
                Ok(deadline) => deadline,
                Err(error) => {
                    send_response(
                        transport,
                        source,
                        frame.raft_group_id,
                        attempt_id,
                        error_response(request_id, error),
                    );
                    return;
                }
            };
            let Some(handle) = handles
                .read()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .get(&frame.raft_group_id)
                .cloned()
            else {
                send_response(
                    transport,
                    source,
                    frame.raft_group_id,
                    attempt_id,
                    error_response(
                        request_id,
                        Error::ProposalUnavailable {
                            reason: "tablet Raft group is not hosted on this node".to_string(),
                        },
                    ),
                );
                return;
            };
            let token = match rpc_state.reserve_tablet_rpc(PendingTabletRpc {
                source,
                group_id: frame.raft_group_id,
                attempt_id,
                request_id: request_id.clone(),
                status: handle.status_shared(),
                deadline,
                completion: None,
                kind: PendingTabletRpcKind::ReadOnly,
            }) {
                Ok(token) => token,
                Err(error) => {
                    send_response(
                        transport,
                        source,
                        frame.raft_group_id,
                        attempt_id,
                        error_response(request_id, error),
                    );
                    return;
                }
            };
            let completion: Arc<dyn TabletRpcCompletionSink> = Arc::new(rpc_state.clone());
            if let Err(error) =
                handle.enqueue_rpc_transaction_status(request, deadline, token, completion)
            {
                rpc_state.cancel_tablet_rpc(token);
                send_response(
                    transport,
                    source,
                    frame.raft_group_id,
                    attempt_id,
                    error_response(request_id, error),
                );
            }
        }
        MessageType::TabletPointInspectionRequest => {
            let Ok(proto) = rpc::TabletPointInspectionRequest::decode(frame.payload.as_slice())
            else {
                return;
            };
            let attempt_id = proto.rpc_attempt_id;
            let Ok(request) = TabletPointInspectionRequest::from_proto(proto) else {
                return;
            };
            let request_id = request.request_id.clone();
            if request_id.raft_group_id != frame.raft_group_id {
                send_response(
                    transport,
                    source,
                    frame.raft_group_id,
                    attempt_id,
                    error_response(
                        request_id,
                        Error::InvalidArgument(
                            "point inspection request group does not match its frame".to_string(),
                        ),
                    ),
                );
                return;
            }
            if let Err(error) = ensure_snapshot_not_collected(metadata, request.read_timestamp) {
                send_response(
                    transport,
                    source,
                    frame.raft_group_id,
                    attempt_id,
                    error_response(request_id, error),
                );
                return;
            }
            let deadline = match remote_foreground_deadline(request.deadline_remaining_ms) {
                Ok(deadline) => deadline,
                Err(error) => {
                    send_response(
                        transport,
                        source,
                        frame.raft_group_id,
                        attempt_id,
                        error_response(request_id, error),
                    );
                    return;
                }
            };
            let Some(handle) = handles
                .read()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .get(&frame.raft_group_id)
                .cloned()
            else {
                send_response(
                    transport,
                    source,
                    frame.raft_group_id,
                    attempt_id,
                    error_response(
                        request_id,
                        Error::ProposalUnavailable {
                            reason: "tablet Raft group is not hosted on this node".to_string(),
                        },
                    ),
                );
                return;
            };
            let token = match rpc_state.reserve_tablet_rpc(PendingTabletRpc {
                source,
                group_id: frame.raft_group_id,
                attempt_id,
                request_id: request_id.clone(),
                status: handle.status_shared(),
                deadline,
                completion: None,
                kind: PendingTabletRpcKind::ReadOnly,
            }) {
                Ok(token) => token,
                Err(error) => {
                    send_response(
                        transport,
                        source,
                        frame.raft_group_id,
                        attempt_id,
                        error_response(request_id, error),
                    );
                    return;
                }
            };
            let completion: Arc<dyn TabletRpcCompletionSink> = Arc::new(rpc_state.clone());
            if let Err(error) =
                handle.enqueue_rpc_point_inspection(request, deadline, token, completion)
            {
                rpc_state.cancel_tablet_rpc(token);
                send_response(
                    transport,
                    source,
                    frame.raft_group_id,
                    attempt_id,
                    error_response(request_id, error),
                );
            }
        }
        MessageType::TabletScanRequest => {
            let Ok(proto) = rpc::TabletScanRequest::decode(frame.payload.as_slice()) else {
                return;
            };
            let attempt_id = proto.rpc_attempt_id;
            let Ok(request) = TabletScanRequest::from_proto(proto) else {
                return;
            };
            let request_id = request.request_id.clone();
            if request_id.raft_group_id != frame.raft_group_id {
                send_response(
                    transport,
                    source,
                    frame.raft_group_id,
                    attempt_id,
                    error_response(
                        request_id,
                        Error::InvalidArgument(
                            "tablet scan request group does not match its frame".to_string(),
                        ),
                    ),
                );
                return;
            }
            if !request.intent_only
                && let Err(error) = ensure_snapshot_not_collected(metadata, request.read_timestamp)
            {
                send_response(
                    transport,
                    source,
                    frame.raft_group_id,
                    attempt_id,
                    error_response(request_id, error),
                );
                return;
            }
            let deadline = match remote_foreground_deadline(request.deadline_remaining_ms) {
                Ok(deadline) => deadline,
                Err(error) => {
                    send_response(
                        transport,
                        source,
                        frame.raft_group_id,
                        attempt_id,
                        error_response(request_id, error),
                    );
                    return;
                }
            };
            let Some(handle) = handles
                .read()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .get(&frame.raft_group_id)
                .cloned()
            else {
                send_response(
                    transport,
                    source,
                    frame.raft_group_id,
                    attempt_id,
                    error_response(
                        request_id,
                        Error::ProposalUnavailable {
                            reason: "tablet Raft group is not hosted on this node".to_string(),
                        },
                    ),
                );
                return;
            };
            let token = match rpc_state.reserve_tablet_rpc(PendingTabletRpc {
                source,
                group_id: frame.raft_group_id,
                attempt_id,
                request_id: request_id.clone(),
                status: handle.status_shared(),
                deadline,
                completion: None,
                kind: PendingTabletRpcKind::ReadOnly,
            }) {
                Ok(token) => token,
                Err(error) => {
                    send_response(
                        transport,
                        source,
                        frame.raft_group_id,
                        attempt_id,
                        error_response(request_id, error),
                    );
                    return;
                }
            };
            let completion: Arc<dyn TabletRpcCompletionSink> = Arc::new(rpc_state.clone());
            if let Err(error) = handle.enqueue_rpc_scan(request, deadline, token, completion) {
                rpc_state.cancel_tablet_rpc(token);
                send_response(
                    transport,
                    source,
                    frame.raft_group_id,
                    attempt_id,
                    error_response(request_id, error),
                );
            }
        }
        MessageType::TabletOutcomeQueryRequest => {
            let Ok(proto) = rpc::TabletOutcomeQueryRequest::decode(frame.payload.as_slice()) else {
                return;
            };
            let attempt_id = proto.rpc_attempt_id;
            let Ok(request) = TabletOutcomeQueryRequest::from_proto(proto) else {
                return;
            };
            let request_id = request.request_id.clone();
            if request_id.raft_group_id != frame.raft_group_id {
                send_response(
                    transport,
                    source,
                    frame.raft_group_id,
                    attempt_id,
                    error_response(
                        request_id,
                        Error::InvalidArgument(
                            "tablet outcome query group does not match its frame".to_string(),
                        ),
                    ),
                );
                return;
            }
            let deadline = match remote_foreground_deadline(request.deadline_remaining_ms) {
                Ok(deadline) => deadline,
                Err(error) => {
                    send_response(
                        transport,
                        source,
                        frame.raft_group_id,
                        attempt_id,
                        error_response(request_id, error),
                    );
                    return;
                }
            };
            let Some(handle) = handles
                .read()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .get(&frame.raft_group_id)
                .cloned()
            else {
                send_response(
                    transport,
                    source,
                    frame.raft_group_id,
                    attempt_id,
                    error_response(
                        request_id,
                        Error::ProposalUnavailable {
                            reason: "tablet Raft group is not hosted on this node".to_string(),
                        },
                    ),
                );
                return;
            };
            let token = match rpc_state.reserve_tablet_rpc(PendingTabletRpc {
                source,
                group_id: frame.raft_group_id,
                attempt_id,
                request_id: request_id.clone(),
                status: handle.status_shared(),
                deadline,
                completion: None,
                kind: PendingTabletRpcKind::ReadOnly,
            }) {
                Ok(token) => token,
                Err(error) => {
                    send_response(
                        transport,
                        source,
                        frame.raft_group_id,
                        attempt_id,
                        error_response(request_id, error),
                    );
                    return;
                }
            };
            let completion: Arc<dyn TabletRpcCompletionSink> = Arc::new(rpc_state.clone());
            if let Err(error) =
                handle.enqueue_rpc_outcome_query(request, deadline, token, completion)
            {
                rpc_state.cancel_tablet_rpc(token);
                send_response(
                    transport,
                    source,
                    frame.raft_group_id,
                    attempt_id,
                    error_response(request_id, error),
                );
            }
        }
        MessageType::TabletCommandResponse => {
            let Ok(proto) = rpc::TabletCommandResponse::decode(frame.payload.as_slice()) else {
                return;
            };
            let Some(attempt_id) = proto.rpc_attempt_id else {
                return;
            };
            let Ok(response) = TabletCommandResponse::from_proto(proto) else {
                return;
            };
            let mut pending_guard = rpc_state
                .pending
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let pending_response = pending_guard
                .get(&attempt_id)
                .is_some_and(|pending| pending.target == source)
                .then(|| pending_guard.remove(&attempt_id))
                .flatten();
            if let Some(pending_response) = pending_response {
                pending_response
                    .sender
                    .send(PendingResponseMessage::Tablet(response));
            }
        }
        MessageType::MetadataRequest => {
            let Ok(proto) = rpc::MetadataRequest::decode(frame.payload.as_slice()) else {
                return;
            };
            if let Some(rpc::metadata_request::Request::ProposeConfChange(request)) =
                proto.request.as_ref()
            {
                let Some(attempt_id) = request.rpc_attempt_id else {
                    return;
                };
                let Some(replica_id) = request.replica_id.as_ref() else {
                    send_metadata_conf_change_response(
                        transport,
                        source,
                        frame.raft_group_id,
                        attempt_id,
                        Err(Error::InvalidArgument(
                            "metadata ConfChange request omitted replica_id".to_string(),
                        )),
                    );
                    return;
                };
                let replica_id = ReplicaId::from_proto(*replica_id);
                if !request.remove_replica
                    || request.expected_conf_state_version == 0
                    || replica_id.0 == 0
                {
                    send_metadata_conf_change_response(
                        transport,
                        source,
                        frame.raft_group_id,
                        attempt_id,
                        Err(Error::InvalidArgument(
                            "metadata ConfChange request is invalid".to_string(),
                        )),
                    );
                    return;
                }
                let group_id = frame.raft_group_id;
                let (reply, response) = mpsc::channel();
                if let Err(error) =
                    rpc_state.reserve_control_rpc(PendingControlRpc::MetadataConfChange {
                        source,
                        group_id,
                        attempt_id,
                        deadline: Instant::now() + CONTROL_RPC_DEFAULT_TIMEOUT,
                        response,
                    })
                {
                    send_metadata_conf_change_response(
                        transport,
                        source,
                        group_id,
                        attempt_id,
                        Err(error),
                    );
                    return;
                }
                if metadata_requests
                    .try_send(MetadataHostRequest::ConfChange {
                        expected_conf_state_version: request.expected_conf_state_version,
                        replica_id,
                        reply,
                    })
                    .is_err()
                {
                    rpc_state.cancel_control_rpc(attempt_id);
                    send_metadata_conf_change_response(
                        transport,
                        source,
                        group_id,
                        attempt_id,
                        Err(Error::ProposalUnavailable {
                            reason: "metadata ConfChange queue is full".to_string(),
                        }),
                    );
                    return;
                }
                host_wake.wake();
                return;
            }
            if let Some(rpc::metadata_request::Request::AllocateTimestamp(request)) = &proto.request
            {
                let Some(attempt_id) = request.rpc_attempt_id else {
                    return;
                };
                let transport = transport.clone();
                let group_id = frame.raft_group_id;
                let _ = metadata_requests.try_send(MetadataHostRequest::AllocateTimestamps(
                    TimestampWaiter {
                        after: Timestamp(request.after),
                        count: request.count,
                        deadline: Instant::now() + TIMESTAMP_ATTEMPT_TIMEOUT,
                        reply: Box::new(move |result| {
                            let (timestamp, schema_generation) = result
                                .map_or((None, 0), |(first, generation)| {
                                    (Some(first.to_proto()), generation)
                                });
                            let payload = rpc::MetadataResponse {
                                response: Some(
                                    rpc::metadata_response::Response::AllocateTimestamp(
                                        rpc::AllocateTimestampResponse {
                                            timestamp,
                                            schema_generation,
                                            rpc_attempt_id: Some(attempt_id),
                                        },
                                    ),
                                ),
                            }
                            .encode_to_vec();
                            let _ = transport.try_send_rpc(
                                source,
                                RpcFrame {
                                    msg_type: MessageType::MetadataResponse,
                                    raft_group_id: group_id,
                                    payload,
                                },
                            );
                        }),
                    },
                ));
                host_wake.wake();
                return;
            }
            let Some(rpc::metadata_request::Request::ProposeCommand(request)) = proto.request
            else {
                return;
            };
            let Some(attempt_id) = request.rpc_attempt_id else {
                return;
            };
            let Some(request_id) = request.request_id else {
                return;
            };
            let Ok(request_id) = RequestId::from_proto(request_id) else {
                return;
            };
            let Ok(envelope) = ragnordb_common::metadata_codec::MetadataCommandEnvelope::decode(
                request.command_envelope.as_slice(),
            ) else {
                send_metadata_response(
                    transport,
                    source,
                    frame.raft_group_id,
                    attempt_id,
                    request_id,
                    Err(Error::InvalidArgument(
                        "metadata proposal envelope could not be decoded".to_string(),
                    )),
                );
                return;
            };
            let group_id = frame.raft_group_id;
            let (reply, response) = mpsc::channel();
            if let Err(error) = rpc_state.reserve_control_rpc(PendingControlRpc::MetadataCommand {
                source,
                group_id,
                attempt_id,
                request_id: request_id.clone(),
                deadline: Instant::now() + CONTROL_RPC_DEFAULT_TIMEOUT,
                response,
            }) {
                send_metadata_response(
                    transport,
                    source,
                    group_id,
                    attempt_id,
                    request_id,
                    Err(error),
                );
                return;
            }

            if metadata_requests
                .try_send(MetadataHostRequest::Command {
                    envelope: Box::new(envelope),
                    reply,
                    deadline: std::time::Instant::now() + Duration::from_secs(30),
                })
                .is_err()
            {
                rpc_state.cancel_control_rpc(attempt_id);
                send_metadata_response(
                    transport,
                    source,
                    frame.raft_group_id,
                    attempt_id,
                    request_id,
                    Err(Error::ProposalUnavailable {
                        reason: "metadata proposal queue is full".to_string(),
                    }),
                );
                return;
            }
            host_wake.wake();
        }
        MessageType::MetadataResponse => {
            let Ok(proto) = rpc::MetadataResponse::decode(frame.payload.as_slice()) else {
                return;
            };
            let attempt_id = match proto.response.as_ref() {
                Some(rpc::metadata_response::Response::AllocateTimestamp(response)) => {
                    response.rpc_attempt_id
                }
                Some(rpc::metadata_response::Response::ProposeCommand(response)) => {
                    response.rpc_attempt_id
                }
                Some(rpc::metadata_response::Response::ProposeConfChange(response)) => {
                    response.rpc_attempt_id
                }
                _ => None,
            };
            let Some(attempt_id) = attempt_id else {
                return;
            };
            let Ok(response) = MetadataResponse::from_proto(proto) else {
                return;
            };
            let mut pending_guard = rpc_state
                .pending
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let pending_response = pending_guard
                .get(&attempt_id)
                .is_some_and(|pending| pending.target == source)
                .then(|| pending_guard.remove(&attempt_id))
                .flatten();
            if let Some(pending_response) = pending_response {
                pending_response
                    .sender
                    .send(PendingResponseMessage::Metadata(response));
            }
        }
        MessageType::ReplicaJoinResponse => {
            let Ok(response) = rpc::ReplicaJoinResponse::decode(frame.payload.as_slice()) else {
                return;
            };
            let Some(attempt_id) = response.rpc_attempt_id else {
                return;
            };
            let mut pending_guard = rpc_state
                .pending
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let pending_response = pending_guard
                .get(&attempt_id)
                .is_some_and(|pending| pending.target == source)
                .then(|| pending_guard.remove(&attempt_id))
                .flatten();
            if let Some(pending_response) = pending_response {
                pending_response
                    .sender
                    .send(PendingResponseMessage::ReplicaJoin(response));
            }
        }
        MessageType::RaftConsensus => {}
    }
}

fn send_replica_join_response(
    transport: &NodeRaftTransport,
    target: NodeId,
    group_id: RaftGroupId,
    attempt_id: u64,
    success: bool,
    error_message: String,
) {
    let response = rpc::ReplicaJoinResponse {
        rpc_attempt_id: Some(attempt_id),
        success,
        error_message,
    };
    let _ = transport.try_send_rpc(
        target,
        RpcFrame {
            msg_type: MessageType::ReplicaJoinResponse,
            raft_group_id: group_id,
            payload: response.encode_to_vec(),
        },
    );
}

fn send_response(
    transport: &NodeRaftTransport,
    target: NodeId,
    group_id: RaftGroupId,
    attempt_id: Option<u64>,
    response: TabletCommandResponse,
) {
    let mut proto = response.to_proto();
    proto.rpc_attempt_id = attempt_id;
    let frame = RpcFrame {
        msg_type: MessageType::TabletCommandResponse,
        raft_group_id: group_id,
        payload: proto.encode_to_vec(),
    };
    let _ = transport.try_send_rpc(target, frame);
}

/// Reconstruct a receiver-local monotonic deadline from a conservative
/// duration supplied by the forwarding node.
///
/// Missing budgets fail closed. An upgraded receiver must never replace a
/// missing statement budget with an unrelated fixed timeout.
pub(super) fn remote_foreground_deadline(deadline_remaining_ms: Option<u64>) -> Result<Instant> {
    let deadline_remaining_ms = deadline_remaining_ms.ok_or_else(|| {
        Error::InvalidArgument(
            "forwarded foreground RPC is missing its deadline budget".to_string(),
        )
    })?;

    if deadline_remaining_ms == 0 {
        return Err(Error::InvalidArgument(
            "forwarded foreground RPC deadline budget must be non-zero".to_string(),
        ));
    }

    Instant::now()
        .checked_add(Duration::from_millis(deadline_remaining_ms))
        .ok_or_else(|| {
            Error::InvalidArgument("forwarded foreground RPC deadline overflowed".to_string())
        })
}

pub(super) fn ensure_snapshot_not_collected(
    metadata: &MetadataRuntimeHandle,
    read_timestamp: Timestamp,
) -> Result<()> {
    ensure_read_timestamp_not_collected(read_timestamp, metadata.state_snapshot().gc_safe_point())
}

pub(super) fn ensure_read_timestamp_not_collected(
    read_timestamp: Timestamp,
    gc_safe_point: Timestamp,
) -> Result<()> {
    if read_timestamp < gc_safe_point {
        return Err(Error::SnapshotTooOld {
            reason: format!(
                "requested timestamp {} is below GC safe point {}",
                read_timestamp.0, gc_safe_point.0
            ),
        });
    }
    Ok(())
}
