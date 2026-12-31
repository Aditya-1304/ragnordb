use super::*;

impl TabletRpcClient {
    pub(super) fn submit_command_to(
        &self,
        target: NodeId,
        group_id: RaftGroupId,
        mut request: TabletCommandRequest,
        timeout: Duration,
        deadline: Instant,
    ) -> Result<TabletCommandApplyOutcome> {
        if target == self.transport.local_node_id() {
            let handle = self.local_handle(group_id)?;
            let logical_command_id = request.logical_command_id;
            return match handle.submit_command(request, timeout) {
                Err(Error::ProposalUnavailable { reason }) if logical_command_id.is_some() => {
                    Err(Error::RequestOutcomeUnknown {
                        identity: format!("local tablet proposal outcome unknown: {reason}"),
                    })
                }
                result => result,
            };
        }

        request.deadline_remaining_ms =
            Some(forwarded_foreground_budget_millis(deadline, timeout)?);

        let request_id = request.request_id.clone();
        let response = self.send_remote(
            target,
            RpcFrame {
                msg_type: MessageType::TabletCommandRequest,
                raft_group_id: group_id,
                payload: request
                    .to_proto()
                    .map_err(|error| Error::InvalidArgument(error.to_string()))?
                    .encode_to_vec(),
            },
            request_id,
            timeout,
            true,
        )?;
        if !response.success {
            return Err(response_error(response));
        }
        decode_command_outcome(&response.result_data)
    }

    pub(super) fn read_point_to(
        &self,
        target: NodeId,
        group_id: RaftGroupId,
        mut request: TabletReadRequest,
        timeout: Duration,
        deadline: Instant,
    ) -> Result<Option<Vec<u8>>> {
        if target == self.transport.local_node_id() {
            let handle = self.local_handle(group_id)?;
            handle.read_barrier_until(
                deadline,
                Some(ReadSpan::point(&request.row_key, request.read_timestamp)?),
            )?;
            return handle.read_point_until(request, deadline);
        }

        request.deadline_remaining_ms =
            Some(forwarded_foreground_budget_millis(deadline, timeout)?);
        let request_id = request.request_id.clone();
        let response = self.send_remote(
            target,
            RpcFrame {
                msg_type: MessageType::TabletReadRequest,
                raft_group_id: group_id,
                payload: request.to_proto().encode_to_vec(),
            },
            request_id,
            timeout,
            false,
        )?;
        if !response.success {
            return Err(response_error(response));
        }
        Ok(response.found.then_some(response.result_data))
    }

    pub(super) fn transaction_status_to(
        &self,
        target: NodeId,
        group_id: RaftGroupId,
        mut request: TabletTransactionStatusRequest,
        timeout: Duration,
        deadline: Instant,
    ) -> Result<Option<TxnStatusRecord>> {
        if target == self.transport.local_node_id() {
            let handle = self.local_handle(group_id)?;
            handle.read_barrier_until(deadline, None)?;
            return handle.transaction_status_until(request, deadline);
        }

        request.deadline_remaining_ms =
            Some(forwarded_foreground_budget_millis(deadline, timeout)?);
        let request_id = request.request_id.clone();
        let response = self.send_remote(
            target,
            RpcFrame {
                msg_type: MessageType::TabletTransactionStatusRequest,
                raft_group_id: group_id,
                payload: request.to_proto().encode_to_vec(),
            },
            request_id,
            timeout,
            false,
        )?;
        if !response.success {
            return Err(response_error(response));
        }
        if !response.found {
            if !response.result_data.is_empty() {
                return Err(Error::CorruptData(
                    "absent transaction status response contains a record".to_string(),
                ));
            }
            return Ok(None);
        }
        let status = mvcc::TxnStatusRecord::decode(response.result_data.as_slice())
            .map_err(|error| {
                Error::CorruptData(format!("invalid transaction status response: {error}"))
            })
            .and_then(|proto| {
                TxnStatusRecord::from_proto(proto)
                    .map_err(|error| Error::CorruptData(error.to_string()))
            })?;
        if status.txn_id != request.txn_id {
            return Err(Error::CorruptData(
                "transaction status response identifies a different transaction".to_string(),
            ));
        }
        Ok(Some(status))
    }

    pub(super) fn point_inspection_to(
        &self,
        target: NodeId,
        group_id: RaftGroupId,
        mut request: TabletPointInspectionRequest,
        timeout: Duration,
        deadline: Instant,
    ) -> Result<TabletPointReadInspection> {
        if target == self.transport.local_node_id() {
            let (reply, response) = mpsc::sync_channel(1);
            self.local_handle(group_id)?.enqueue_rpc_point_inspection(
                request,
                deadline,
                0,
                Arc::new(PointReadSink::new(Box::new(move |result| {
                    let _ = reply.send(result);
                }))),
            )?;
            return response
                .recv_timeout(deadline.saturating_duration_since(Instant::now()))
                .map_err(|_| Error::ProposalUnavailable {
                    reason: "point inspection deadline elapsed before evaluation".to_string(),
                })?;
        }

        request.deadline_remaining_ms =
            Some(forwarded_foreground_budget_millis(deadline, timeout)?);
        let request_id = request.request_id.clone();
        let response = self.send_remote(
            target,
            RpcFrame {
                msg_type: MessageType::TabletPointInspectionRequest,
                raft_group_id: group_id,
                payload: request.to_proto().encode_to_vec(),
            },
            request_id,
            timeout,
            false,
        )?;
        point_inspection_response(response)
    }

    pub(super) fn start_point_read(
        &self,
        row_key: RowKey,
        client_id: u128,
        read_timestamp: Timestamp,
        timeout: Duration,
        done: PointReadCallback,
    ) -> Result<PointReadTicket> {
        ensure_snapshot_not_collected(&self.metadata, read_timestamp)?;
        let route = self.lookup_tablet_route(row_key.table_id, &row_key.primary_key_bytes)?;
        let target = route
            .replicas
            .iter()
            .find(|replica| replica.replica_id == route.leader_replica_id)
            .ok_or(Error::LeaderUnknown)?
            .node_id;
        let deadline = Instant::now() + timeout;
        let mut request = TabletPointInspectionRequest {
            request_id: RequestId {
                client_id: client_id.max(1),
                sequence: 1,
                raft_group_id: route.raft_group_id,
            },
            tablet_id: route.tablet_id,
            tablet_epoch: route.tablet_epoch,
            row_key,
            read_timestamp,
            deadline_remaining_ms: None,
        };
        if target == self.transport.local_node_id() {
            self.local_handle(route.raft_group_id)?
                .enqueue_rpc_point_inspection(
                    request,
                    deadline,
                    0,
                    Arc::new(PointReadSink::new(done)),
                )?;
            return Ok(Box::new(()));
        }

        request.deadline_remaining_ms =
            Some(forwarded_foreground_budget_millis(deadline, timeout)?);
        let attempt_id = self.rpc_state.next_attempt_id()?;
        let msg_type = MessageType::TabletPointInspectionRequest;
        let payload =
            attach_rpc_attempt_id(msg_type, &request.to_proto().encode_to_vec(), attempt_id)?;
        self.rpc_state
            .pending
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(
                attempt_id,
                PendingResponse {
                    target,
                    sender: PendingResponseSender::Callback(Box::new(move |message| {
                        if let PendingResponseMessage::Tablet(response) = message {
                            done(point_inspection_response(response));
                        }
                    })),
                },
            );
        let ticket = PendingResponseTicket {
            state: self.rpc_state.clone(),
            attempt_id,
        };
        self.transport
            .try_send_rpc(
                target,
                RpcFrame {
                    msg_type,
                    raft_group_id: route.raft_group_id,
                    payload,
                },
            )
            .map_err(|error| Error::ProposalUnavailable {
                reason: format!("tablet RPC could not be queued: {error}"),
            })?;
        Ok(Box::new(ticket))
    }

    pub(super) fn scan_page_to(
        &self,
        target: NodeId,
        group_id: RaftGroupId,
        mut request: TabletScanRequest,
        timeout: Duration,
        deadline: Instant,
    ) -> Result<TabletScanBatch> {
        if target == self.transport.local_node_id() {
            let handle = self.local_handle(group_id)?;
            handle.read_barrier_until(deadline, ReadSpan::scan(&request))?;
            return handle.scan_page_until(request, deadline);
        }

        request.deadline_remaining_ms =
            Some(forwarded_foreground_budget_millis(deadline, timeout)?);
        let request_id = request.request_id.clone();
        let response = self.send_remote(
            target,
            RpcFrame {
                msg_type: MessageType::TabletScanRequest,
                raft_group_id: group_id,
                payload: request.to_proto().encode_to_vec(),
            },
            request_id,
            timeout,
            false,
        )?;
        if !response.success {
            return Err(response_error(response));
        }
        TabletScanBatch::from_proto(
            rpc::TabletScanBatch::decode(response.result_data.as_slice()).map_err(|error| {
                Error::CorruptData(format!("invalid tablet scan batch: {error}"))
            })?,
        )
        .map_err(|error| Error::CorruptData(error.to_string()))
    }

    pub(super) fn local_handle(
        &self,
        group_id: RaftGroupId,
    ) -> Result<Arc<ReplicatedTabletHandle>> {
        self.handles
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(&group_id)
            .cloned()
            .ok_or_else(|| Error::ProposalUnavailable {
                reason: format!("tablet Raft group {} is not hosted locally", group_id.0),
            })
    }

    pub(super) fn send_remote(
        &self,
        target: NodeId,
        mut frame: RpcFrame,
        request_id: RequestId,
        timeout: Duration,
        outcome_uncertain_on_timeout: bool,
    ) -> Result<TabletCommandResponse> {
        let attempt_id = self.rpc_state.next_attempt_id()?;
        frame.payload = attach_rpc_attempt_id(frame.msg_type, &frame.payload, attempt_id)?;
        let (sender, receiver) = mpsc::channel();
        {
            let mut pending =
                self.rpc_state
                    .pending
                    .lock()
                    .map_err(|_| Error::ProposalUnavailable {
                        reason: "tablet RPC pending-response lock is poisoned".to_string(),
                    })?;
            if pending
                .insert(
                    attempt_id,
                    PendingResponse {
                        target,
                        sender: sender.into(),
                    },
                )
                .is_some()
            {
                return Err(Error::ProposalUnavailable {
                    reason: "RPC attempt identity is already pending".to_string(),
                });
            }
        }

        let delivery = match self.transport.try_send_rpc(target, frame) {
            Ok(delivery) => delivery,
            Err(error) => {
                self.rpc_state
                    .pending
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .remove(&attempt_id);
                return Err(Error::ProposalUnavailable {
                    reason: format!("tablet RPC could not be queued: {error}"),
                });
            }
        };

        match await_response(&receiver, &delivery, timeout) {
            Ok(PendingResponseMessage::Tablet(response)) => Ok(response),
            Ok(PendingResponseMessage::Metadata(_)) => Err(Error::CorruptData(
                "tablet RPC waiter received a metadata response".to_string(),
            )),
            Ok(PendingResponseMessage::ReplicaJoin(_)) => Err(Error::CorruptData(
                "tablet RPC waiter received a replica-join response".to_string(),
            )),
            Err(status) => {
                self.rpc_state
                    .pending
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .remove(&attempt_id);
                if outcome_uncertain_on_timeout && status != RpcDeliveryStatus::Undelivered {
                    Err(Error::RequestOutcomeUnknown {
                        identity: format!(
                            "client={:#034x}/group={}/sequence={}",
                            request_id.client_id, request_id.raft_group_id.0, request_id.sequence
                        ),
                    })
                } else {
                    Err(Error::ProposalUnavailable {
                        reason: "tablet RPC response deadline elapsed".to_string(),
                    })
                }
            }
        }
    }
}

fn point_inspection_response(response: TabletCommandResponse) -> Result<TabletPointReadInspection> {
    if !response.success {
        return Err(response_error(response));
    }
    if !response.found {
        return Err(Error::CorruptData(
            "point inspection response omitted its typed result".to_string(),
        ));
    }
    let proto =
        rpc::TabletPointInspection::decode(response.result_data.as_slice()).map_err(|error| {
            Error::CorruptData(format!("invalid point inspection response: {error}"))
        })?;
    TabletPointReadInspection::from_proto(proto)
        .map_err(|error| Error::CorruptData(error.to_string()))
}

pub(super) struct PointReadSink(Mutex<Option<PointReadCallback>>);

impl PointReadSink {
    pub(super) fn new(done: PointReadCallback) -> Self {
        Self(Mutex::new(Some(done)))
    }
}

impl TabletRpcCompletionSink for PointReadSink {
    fn publish(&self, _token: u64, completion: TabletRpcCompletion) {
        let done = self
            .0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take();
        if let (Some(done), TabletRpcCompletion::PointInspection(result)) = (done, completion) {
            done(result);
        }
    }
}
