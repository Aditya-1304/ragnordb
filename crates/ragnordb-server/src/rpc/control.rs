use super::*;

pub(super) enum PendingControlRpc {
    ReplicaJoin {
        source: NodeId,
        group_id: RaftGroupId,
        attempt_id: u64,
        deadline: Instant,
        response: mpsc::Receiver<ReplicaJoinAdmissionResult>,
    },
    MetadataCommand {
        source: NodeId,
        group_id: RaftGroupId,
        attempt_id: u64,
        request_id: RequestId,
        deadline: Instant,
        response: mpsc::Receiver<Result<MetadataApplyOutcome>>,
    },
    MetadataConfChange {
        source: NodeId,
        group_id: RaftGroupId,
        attempt_id: u64,
        deadline: Instant,
        response: mpsc::Receiver<Result<()>>,
    },
}

impl PendingControlRpc {
    pub(super) fn attempt_id(&self) -> u64 {
        match self {
            Self::ReplicaJoin { attempt_id, .. }
            | Self::MetadataCommand { attempt_id, .. }
            | Self::MetadataConfChange { attempt_id, .. } => *attempt_id,
        }
    }
}

#[derive(Clone)]
pub(crate) struct MetadataRpcClient {
    pub(super) transport: NodeRaftTransport,
    pub(super) rpc_state: RpcState,
}

#[derive(Clone)]
pub(crate) struct ReplicaJoinRpcClient {
    pub(super) transport: NodeRaftTransport,
    pub(super) rpc_state: RpcState,
}

pub(crate) struct ReplicaJoinAdmission {
    pub source_node_id: NodeId,
    pub request: rpc::ReplicaJoinRequest,
    pub reply: mpsc::Sender<ReplicaJoinAdmissionResult>,
}

#[derive(Debug)]
pub(crate) struct ReplicaJoinAdmissionResult {
    pub success: bool,
    pub error_message: String,
}

impl ReplicaJoinRpcClient {
    pub(crate) fn new(transport: NodeRaftTransport, rpc_state: RpcState) -> Self {
        Self {
            transport,
            rpc_state,
        }
    }

    pub(crate) fn announce(
        &self,
        target: NodeId,
        mut request: rpc::ReplicaJoinRequest,
    ) -> Result<()> {
        request.rpc_attempt_id = Some(self.rpc_state.next_attempt_id()?);
        let group = request
            .raft_group_id
            .ok_or_else(|| Error::Configuration("join request has no group".into()))?;
        self.transport
            .try_send_rpc(
                target,
                RpcFrame {
                    msg_type: MessageType::ReplicaJoinRequest,
                    raft_group_id: RaftGroupId::from_proto(group),
                    payload: request.encode_to_vec(),
                },
            )
            .map(|_| ())
            .map_err(|error| Error::ProposalUnavailable {
                reason: format!("replica announcement could not be queued: {error}"),
            })
    }

    /// Ask the target node to durably prepare a joining lifetime. The leader
    /// must receive a successful response before it can propose AddLearner;
    /// otherwise Raft may emit replication traffic to an unmaterialized route.
    pub(crate) fn prepare(
        &self,
        target: NodeId,
        mut request: rpc::ReplicaJoinRequest,
        timeout: Duration,
    ) -> Result<()> {
        let attempt_id = self.rpc_state.next_attempt_id()?;
        request.rpc_attempt_id = Some(attempt_id);
        let frame = RpcFrame {
            msg_type: MessageType::ReplicaJoinRequest,
            raft_group_id: ragnordb_common::ids::RaftGroupId::from_proto(
                request
                    .raft_group_id
                    .ok_or_else(|| Error::Configuration("join request has no group".into()))?,
            ),
            payload: request.encode_to_vec(),
        };
        let (sender, receiver) = mpsc::channel();
        self.rpc_state
            .pending
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(
                attempt_id,
                PendingResponse {
                    target,
                    sender: sender.into(),
                },
            );
        let delivery = match self.transport.try_send_rpc(target, frame) {
            Ok(delivery) => delivery,
            Err(error) => {
                self.rpc_state
                    .pending
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .remove(&attempt_id);
                return Err(Error::ProposalUnavailable {
                    reason: format!("replica join request could not be queued: {error}"),
                });
            }
        };
        match await_response(&receiver, &delivery, timeout) {
            Ok(PendingResponseMessage::ReplicaJoin(response)) if response.success => Ok(()),
            Ok(PendingResponseMessage::ReplicaJoin(response)) => Err(Error::ProposalUnavailable {
                reason: response.error_message,
            }),
            Ok(_) => Err(Error::CorruptData(
                "replica join waiter received an unrelated response".to_string(),
            )),
            Err(_) => {
                self.rpc_state
                    .pending
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .remove(&attempt_id);
                Err(Error::ProposalUnavailable {
                    reason: "replica join preparation deadline elapsed".to_string(),
                })
            }
        }
    }
}

impl MetadataRpcClient {
    pub(crate) fn new(transport: NodeRaftTransport, rpc_state: RpcState) -> Self {
        Self {
            transport,
            rpc_state,
        }
    }

    pub(crate) fn propose(
        &self,
        target: NodeId,
        raft_group_id: RaftGroupId,
        request: MetadataProposalRequest,
        timeout: Duration,
    ) -> Result<MetadataResponse> {
        self.send(
            target,
            raft_group_id,
            MetadataRequest::ProposeCommand(request),
            timeout,
        )
    }

    pub(crate) fn allocate_timestamps(
        &self,
        target: NodeId,
        after: Timestamp,
        count: u64,
        timeout: Duration,
    ) -> Result<(Timestamp, u64)> {
        match self.send(
            target,
            METADATA_RAFT_GROUP_ID,
            MetadataRequest::AllocateTimestamp { after, count },
            timeout,
        )? {
            MetadataResponse::AllocateTimestamp {
                timestamp: Some(first),
                schema_generation,
            } => Ok((first, schema_generation)),
            _ => Err(Error::ProposalUnavailable {
                reason: "node cannot allocate cluster timestamps".to_string(),
            }),
        }
    }

    pub(super) fn send(
        &self,
        target: NodeId,
        raft_group_id: RaftGroupId,
        request: MetadataRequest,
        timeout: Duration,
    ) -> Result<MetadataResponse> {
        let frame = RpcFrame {
            msg_type: MessageType::MetadataRequest,
            raft_group_id,
            payload: request.to_proto().encode_to_vec(),
        };
        let attempt_id = self.rpc_state.next_attempt_id()?;
        let payload = attach_rpc_attempt_id(frame.msg_type, &frame.payload, attempt_id)?;
        let (sender, receiver) = mpsc::channel();
        {
            let mut pending =
                self.rpc_state
                    .pending
                    .lock()
                    .map_err(|_| Error::ProposalUnavailable {
                        reason: "metadata RPC pending-response lock is poisoned".to_string(),
                    })?;
            pending.insert(
                attempt_id,
                PendingResponse {
                    target,
                    sender: sender.into(),
                },
            );
        }
        let delivery = match self.transport.try_send_rpc(
            target,
            RpcFrame {
                msg_type: frame.msg_type,
                raft_group_id: frame.raft_group_id,
                payload,
            },
        ) {
            Ok(delivery) => delivery,
            Err(error) => {
                self.rpc_state
                    .pending
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .remove(&attempt_id);
                return Err(Error::ProposalUnavailable {
                    reason: format!("metadata RPC could not be queued: {error}"),
                });
            }
        };

        match await_response(&receiver, &delivery, timeout) {
            Ok(PendingResponseMessage::Metadata(response)) => Ok(response),
            Ok(PendingResponseMessage::Tablet(_)) => Err(Error::CorruptData(
                "metadata RPC waiter received a tablet response".to_string(),
            )),
            Ok(PendingResponseMessage::ReplicaJoin(_)) => Err(Error::CorruptData(
                "metadata RPC waiter received a replica-join response".to_string(),
            )),
            Err(_) => {
                self.rpc_state
                    .pending
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .remove(&attempt_id);
                Err(Error::ProposalUnavailable {
                    reason: "metadata RPC response deadline elapsed".to_string(),
                })
            }
        }
    }

    pub(crate) fn propose_conf_change(
        &self,
        target: NodeId,
        expected_conf_state_version: u64,
        replica_id: ReplicaId,
        timeout: Duration,
    ) -> Result<MetadataResponse> {
        let attempt_id = self.rpc_state.next_attempt_id()?;
        let request = rpc::MetadataConfChangeRequest {
            rpc_attempt_id: Some(attempt_id),
            expected_conf_state_version,
            replica_id: Some(replica_id.to_proto()),
            remove_replica: true,
        };
        let frame = RpcFrame {
            msg_type: MessageType::MetadataRequest,
            raft_group_id: METADATA_RAFT_GROUP_ID,
            payload: rpc::MetadataRequest {
                request: Some(rpc::metadata_request::Request::ProposeConfChange(request)),
            }
            .encode_to_vec(),
        };
        let (sender, receiver) = mpsc::channel();
        self.rpc_state
            .pending
            .lock()
            .map_err(|_| Error::ProposalUnavailable {
                reason: "metadata ConfChange pending-response lock is poisoned".to_string(),
            })?
            .insert(
                attempt_id,
                PendingResponse {
                    target,
                    sender: sender.into(),
                },
            );
        let delivery = match self.transport.try_send_rpc(
            target,
            RpcFrame {
                msg_type: frame.msg_type,
                raft_group_id: frame.raft_group_id,
                payload: frame.payload,
            },
        ) {
            Ok(delivery) => delivery,
            Err(error) => {
                self.rpc_state
                    .pending
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .remove(&attempt_id);
                return Err(Error::ProposalUnavailable {
                    reason: format!("metadata ConfChange RPC could not be queued: {error}"),
                });
            }
        };

        match await_response(&receiver, &delivery, timeout) {
            Ok(PendingResponseMessage::Metadata(response)) => Ok(response),
            Ok(PendingResponseMessage::Tablet(_)) | Ok(PendingResponseMessage::ReplicaJoin(_)) => {
                Err(Error::CorruptData(
                    "metadata ConfChange waiter received an unrelated response".to_string(),
                ))
            }
            Err(_) => {
                self.rpc_state
                    .pending
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .remove(&attempt_id);
                Err(Error::ProposalUnavailable {
                    reason: "metadata ConfChange response deadline elapsed".to_string(),
                })
            }
        }
    }
}
