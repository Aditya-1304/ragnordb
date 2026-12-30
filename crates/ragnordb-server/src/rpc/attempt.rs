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
            let handle = self.local_handle(group_id)?;
            handle.read_barrier_until(
                deadline,
                Some(ReadSpan::point(&request.row_key, request.read_timestamp)?),
            )?;
            return handle.point_inspection_until(request, deadline);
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
        if !response.success {
            return Err(response_error(response));
        }
        if !response.found {
            return Err(Error::CorruptData(
                "point inspection response omitted its typed result".to_string(),
            ));
        }
        let proto = rpc::TabletPointInspection::decode(response.result_data.as_slice()).map_err(
            |error| Error::CorruptData(format!("invalid point inspection response: {error}")),
        )?;
        TabletPointReadInspection::from_proto(proto)
            .map_err(|error| Error::CorruptData(error.to_string()))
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
                .insert(attempt_id, PendingResponse { target, sender })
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
