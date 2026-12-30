use super::*;

pub(super) fn send_metadata_response(
    transport: &NodeRaftTransport,
    target: NodeId,
    group_id: RaftGroupId,
    attempt_id: u64,
    request_id: RequestId,
    result: Result<MetadataApplyOutcome>,
) {
    let (success, error_code, error_message, outcome, leader_replica_id) = match result {
        Ok(outcome) => (
            true,
            String::new(),
            String::new(),
            Some(metadata_outcome_to_wire(outcome)),
            None,
        ),
        Err(error) => (
            false,
            metadata_error_code(&error).to_string(),
            error.to_string(),
            None,
            match error {
                Error::NotLeader { leader_id } => leader_id,
                _ => None,
            },
        ),
    };
    let mut proto = MetadataResponse::ProposeCommand {
        request_id,
        success,
        error_code,
        error_message,
        outcome,
        leader_replica_id: leader_replica_id.map(ReplicaId),
    }
    .to_proto();
    if let Some(rpc::metadata_response::Response::ProposeCommand(response)) =
        proto.response.as_mut()
    {
        response.rpc_attempt_id = Some(attempt_id);
    }
    let _ = transport.try_send_rpc(
        target,
        RpcFrame {
            msg_type: MessageType::MetadataResponse,
            raft_group_id: group_id,
            payload: proto.encode_to_vec(),
        },
    );
}

pub(super) fn send_metadata_conf_change_response(
    transport: &NodeRaftTransport,
    target: NodeId,
    group_id: RaftGroupId,
    attempt_id: u64,
    result: Result<()>,
) {
    let (success, error_code, error_message, leader_replica_id) = match result {
        Ok(()) => (true, String::new(), String::new(), None),
        Err(error) => (
            false,
            metadata_error_code(&error).to_string(),
            error.to_string(),
            match error {
                Error::NotLeader { leader_id } => leader_id.map(ReplicaId),
                _ => None,
            },
        ),
    };
    let mut proto = MetadataResponse::ProposeConfChange {
        success,
        error_code,
        error_message,
        leader_replica_id,
    }
    .to_proto();
    if let Some(rpc::metadata_response::Response::ProposeConfChange(response)) =
        proto.response.as_mut()
    {
        response.rpc_attempt_id = Some(attempt_id);
    }
    let _ = transport.try_send_rpc(
        target,
        RpcFrame {
            msg_type: MessageType::MetadataResponse,
            raft_group_id: group_id,
            payload: proto.encode_to_vec(),
        },
    );
}

fn metadata_outcome_to_wire(
    outcome: MetadataApplyOutcome,
) -> ragnordb_common::rpc_codec::MetadataProposalOutcome {
    match outcome {
        MetadataApplyOutcome::Applied => {
            ragnordb_common::rpc_codec::MetadataProposalOutcome::Applied
        }
        MetadataApplyOutcome::AlreadyApplied => {
            ragnordb_common::rpc_codec::MetadataProposalOutcome::AlreadyApplied
        }
        MetadataApplyOutcome::ClientRegistered { session_epoch, .. } => {
            ragnordb_common::rpc_codec::MetadataProposalOutcome::ClientRegistered { session_epoch }
        }
        MetadataApplyOutcome::ClientRenewed => {
            ragnordb_common::rpc_codec::MetadataProposalOutcome::ClientRenewed
        }
        MetadataApplyOutcome::TimestampsReserved {
            reserved_from,
            reserved_until,
        } => ragnordb_common::rpc_codec::MetadataProposalOutcome::TimestampsReserved {
            reserved_from,
            reserved_until,
        },
        MetadataApplyOutcome::TableCreated(created) => {
            ragnordb_common::rpc_codec::MetadataProposalOutcome::TableCreated {
                table_id: created.table_id,
                tablet_id: created.tablet_id,
                raft_group_id: created.raft_group_id,
            }
        }
        MetadataApplyOutcome::Rejected(rejection) => match rejection {
            MetadataRejection::TimestampReservationRegressed { current, received } => {
                ragnordb_common::rpc_codec::MetadataProposalOutcome::TimestampReservationRegressed {
                    current,
                    received,
                }
            }
            rejection => ragnordb_common::rpc_codec::MetadataProposalOutcome::Rejected {
                reason: rejection.to_string(),
            },
        },
    }
}

fn metadata_error_code(error: &Error) -> &'static str {
    match error {
        Error::NotLeader { .. } | Error::LeaderUnknown => "NOT_LEADER",
        Error::RecoveryRequired { .. } => "RECOVERY_REQUIRED",
        Error::ConstraintViolation(_) => "METADATA_REJECTED",
        Error::ProposalUnavailable { .. } => "METADATA_UNAVAILABLE",
        _ => "METADATA_ERROR",
    }
}

pub(super) fn attach_rpc_attempt_id(
    msg_type: MessageType,
    payload: &[u8],
    attempt_id: u64,
) -> Result<Vec<u8>> {
    if attempt_id == 0 {
        return Err(Error::InvalidArgument(
            "RPC attempt identity must be non-zero".to_string(),
        ));
    }
    match msg_type {
        MessageType::TabletCommandRequest => {
            let mut proto = rpc::TabletCommandRequest::decode(payload).map_err(|error| {
                Error::InvalidArgument(format!("invalid tablet command: {error}"))
            })?;
            proto.rpc_attempt_id = Some(attempt_id);
            Ok(proto.encode_to_vec())
        }
        MessageType::TabletReadRequest => {
            let mut proto = rpc::TabletReadRequest::decode(payload)
                .map_err(|error| Error::InvalidArgument(format!("invalid tablet read: {error}")))?;
            proto.rpc_attempt_id = Some(attempt_id);
            Ok(proto.encode_to_vec())
        }
        MessageType::TabletTransactionStatusRequest => {
            let mut proto =
                rpc::TabletTransactionStatusRequest::decode(payload).map_err(|error| {
                    Error::InvalidArgument(format!("invalid transaction status request: {error}"))
                })?;
            proto.rpc_attempt_id = Some(attempt_id);
            Ok(proto.encode_to_vec())
        }
        MessageType::TabletPointInspectionRequest => {
            let mut proto =
                rpc::TabletPointInspectionRequest::decode(payload).map_err(|error| {
                    Error::InvalidArgument(format!("invalid point inspection request: {error}"))
                })?;
            proto.rpc_attempt_id = Some(attempt_id);
            Ok(proto.encode_to_vec())
        }
        MessageType::TabletScanRequest => {
            let mut proto = rpc::TabletScanRequest::decode(payload)
                .map_err(|error| Error::InvalidArgument(format!("invalid tablet scan: {error}")))?;
            proto.rpc_attempt_id = Some(attempt_id);
            Ok(proto.encode_to_vec())
        }
        MessageType::TabletOutcomeQueryRequest => {
            let mut proto = rpc::TabletOutcomeQueryRequest::decode(payload).map_err(|error| {
                Error::InvalidArgument(format!("invalid outcome query: {error}"))
            })?;
            proto.rpc_attempt_id = Some(attempt_id);
            Ok(proto.encode_to_vec())
        }
        MessageType::MetadataRequest => {
            let mut proto = rpc::MetadataRequest::decode(payload).map_err(|error| {
                Error::InvalidArgument(format!("invalid metadata request: {error}"))
            })?;
            match proto.request.as_mut() {
                Some(rpc::metadata_request::Request::AllocateTimestamp(request)) => {
                    request.rpc_attempt_id = Some(attempt_id);
                }
                Some(rpc::metadata_request::Request::ProposeCommand(request)) => {
                    request.rpc_attempt_id = Some(attempt_id);
                }
                Some(rpc::metadata_request::Request::ProposeConfChange(request)) => {
                    request.rpc_attempt_id = Some(attempt_id);
                }
                _ => {}
            }
            Ok(proto.encode_to_vec())
        }
        MessageType::ReplicaJoinRequest => {
            let mut proto = rpc::ReplicaJoinRequest::decode(payload).map_err(|error| {
                Error::InvalidArgument(format!("invalid replica join request: {error}"))
            })?;
            proto.rpc_attempt_id = Some(attempt_id);
            Ok(proto.encode_to_vec())
        }
        _ => Err(Error::InvalidArgument(
            "RPC attempts are only valid for request messages".to_string(),
        )),
    }
}

pub(super) fn error_response(request_id: RequestId, error: Error) -> TabletCommandResponse {
    let (error_code, retryable, leader_replica_id) = match &error {
        Error::NotLeader {
            leader_id: Some(leader_id),
        } => ("NOT_LEADER", true, Some(ReplicaId(*leader_id))),
        Error::NotLeader { leader_id: None } | Error::LeaderUnknown => {
            ("LEADER_UNKNOWN", true, None)
        }
        Error::ProposalUnavailable { .. } | Error::TabletUnavailable { .. } => {
            ("TABLET_UNAVAILABLE", true, None)
        }
        Error::ResourceExhausted { .. } => ("RESOURCE_EXHAUSTED", true, None),
        Error::StaleTabletEpoch { .. } => ("STALE_TABLET_EPOCH", true, None),
        // An indeterminate result is not a permission to replay the mutation.
        // The caller must query the original logical command outcome first.
        Error::RequestOutcomeUnknown { .. } => ("REQUEST_OUTCOME_UNKNOWN", false, None),
        Error::RequestIdExpired { .. } => ("REQUEST_ID_EXPIRED", false, None),
        Error::ClientSessionExpired { .. } => ("CLIENT_SESSION_EXPIRED", false, None),
        Error::WriteConflict(_) => ("WRITE_CONFLICT", false, None),
        Error::CommitTimestampTooOld { .. } => ("COMMIT_TIMESTAMP_TOO_OLD", false, None),
        Error::SnapshotTooOld { .. } => ("SNAPSHOT_TOO_OLD", false, None),
        Error::RecoveryRequired { .. } => ("RECOVERY_REQUIRED", false, None),
        Error::InvalidArgument(_) => ("INVALID_ARGUMENT", false, None),
        _ => ("TABLET_ERROR", false, None),
    };
    TabletCommandResponse {
        request_id,
        success: false,
        error_message: error.to_string(),
        error_code: error_code.to_string(),
        retryable,
        result_data: match &error {
            Error::CommitTimestampTooOld { floor } => floor.0.to_le_bytes().to_vec(),
            _ => Vec::new(),
        },
        found: false,
        leader_replica_id,
        current_tablet_epoch: match &error {
            Error::StaleTabletEpoch { current_epoch, .. } => Some(*current_epoch),
            _ => None,
        },
        expected_tablet_epoch: match &error {
            Error::StaleTabletEpoch { expected_epoch, .. } => Some(*expected_epoch),
            _ => None,
        },
    }
}

pub(super) fn response_error(response: TabletCommandResponse) -> Error {
    if response.error_code == "NOT_LEADER" {
        return Error::NotLeader {
            leader_id: response.leader_replica_id.map(|id| id.0),
        };
    }
    if response.error_code == "LEADER_UNKNOWN" {
        return Error::LeaderUnknown;
    }
    if response.error_code == "STALE_TABLET_EPOCH" {
        return Error::StaleTabletEpoch {
            current_epoch: response.current_tablet_epoch.unwrap_or_default(),
            expected_epoch: response.expected_tablet_epoch.unwrap_or_default(),
        };
    }
    if response.error_code == "REQUEST_OUTCOME_UNKNOWN" {
        return Error::RequestOutcomeUnknown {
            identity: response.error_message,
        };
    }
    if response.error_code == "REQUEST_ID_EXPIRED" {
        return Error::RequestIdExpired {
            identity: response.error_message,
        };
    }
    if response.error_code == "CLIENT_SESSION_EXPIRED" {
        return Error::ClientSessionExpired { session_epoch: 0 };
    }
    if response.error_code == "TABLET_UNAVAILABLE" {
        return Error::TabletUnavailable {
            reason: response.error_message,
        };
    }
    if response.error_code == "RESOURCE_EXHAUSTED" {
        let message = response.error_message;
        let reason = message.strip_prefix("resource exhausted: ");
        return Error::ResourceExhausted {
            reason: reason.unwrap_or(&message).to_string(),
        };
    }
    if response.retryable {
        return Error::ProposalUnavailable {
            reason: response.error_message,
        };
    }
    if response.error_code == "RECOVERY_REQUIRED" {
        return Error::RecoveryRequired {
            reason: response.error_message,
        };
    }
    if response.error_code == "WRITE_CONFLICT" {
        return Error::WriteConflict(response.error_message);
    }
    if response.error_code == "COMMIT_TIMESTAMP_TOO_OLD"
        && let Ok(floor) = response.result_data.as_slice().try_into()
    {
        return Error::CommitTimestampTooOld {
            floor: Timestamp(u64::from_le_bytes(floor)),
        };
    }
    if response.error_code == "SNAPSHOT_TOO_OLD" {
        return Error::SnapshotTooOld {
            reason: response.error_message,
        };
    }
    Error::InvalidArgument(response.error_message)
}

pub(super) fn error_leader(error: &Error) -> Option<ReplicaId> {
    match error {
        Error::NotLeader {
            leader_id: Some(leader_id),
        } => Some(ReplicaId(*leader_id)),
        _ => None,
    }
}

pub(super) fn encode_command_outcome(outcome: TabletCommandApplyOutcome) -> Vec<u8> {
    let mut bytes = vec![
        command_result_code(outcome.result),
        u8::from(outcome.deduplicated),
    ];
    bytes.extend_from_slice(&outcome.read_floor.0.to_le_bytes());
    bytes
}

pub(super) fn decode_command_outcome(bytes: &[u8]) -> Result<TabletCommandApplyOutcome> {
    let Some((bytes, read_floor)) = bytes
        .split_at_checked(2)
        .and_then(|(bytes, floor)| Some((bytes, u64::from_le_bytes(floor.try_into().ok()?))))
    else {
        return Err(Error::CorruptData(
            "tablet command response has an invalid result payload".to_string(),
        ));
    };
    let result = match bytes[0] {
        0 => TabletCommandApplyResult::Noop,
        1 => TabletCommandApplyResult::SingleShardCommit,
        2 => TabletCommandApplyResult::Prewrite,
        3 => TabletCommandApplyResult::Commit,
        4 => TabletCommandApplyResult::Rollback,
        5 => TabletCommandApplyResult::ResolveIntent,
        6 => TabletCommandApplyResult::PublishAbortedTransactionStatus,
        7 => TabletCommandApplyResult::HeartbeatTransactionStatus,
        8 => TabletCommandApplyResult::PruneTransactionStatuses,
        _ => {
            return Err(Error::CorruptData(
                "tablet command response contains an unknown result".to_string(),
            ));
        }
    };
    Ok(TabletCommandApplyOutcome {
        result,
        deduplicated: bytes[1] != 0,
        read_floor: Timestamp(read_floor),
    })
}

const fn command_result_code(result: TabletCommandApplyResult) -> u8 {
    match result {
        TabletCommandApplyResult::Noop => 0,
        TabletCommandApplyResult::SingleShardCommit => 1,
        TabletCommandApplyResult::Prewrite => 2,
        TabletCommandApplyResult::Commit => 3,
        TabletCommandApplyResult::Rollback => 4,
        TabletCommandApplyResult::ResolveIntent => 5,
        TabletCommandApplyResult::PublishAbortedTransactionStatus => 6,
        TabletCommandApplyResult::HeartbeatTransactionStatus => 7,
        TabletCommandApplyResult::PruneTransactionStatuses => 8,
    }
}
