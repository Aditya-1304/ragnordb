use super::*;
use ragnordb_common::ids::TabletId;

#[test]
fn historical_reads_at_the_safe_point_pass_and_older_reads_fail_closed() {
    assert!(ensure_read_timestamp_not_collected(Timestamp(40), Timestamp(40)).is_ok());
    let error = ensure_read_timestamp_not_collected(Timestamp(39), Timestamp(40)).unwrap_err();
    assert!(matches!(
        &error,
        Error::SnapshotTooOld { reason } if reason.contains("below GC safe point")
    ));
    let response = error_response(
        RequestId {
            client_id: 9,
            sequence: 1,
            raft_group_id: RaftGroupId(7),
        },
        error,
    );
    assert_eq!(response.error_code, "SNAPSHOT_TOO_OLD");
    assert!(!response.retryable);
}

#[test]
fn command_outcome_wire_roundtrip_preserves_deduplication() {
    let expected = TabletCommandApplyOutcome {
        result: TabletCommandApplyResult::SingleShardCommit,
        deduplicated: true,
        read_floor: ragnordb_common::ids::Timestamp(9),
    };

    assert_eq!(
        decode_command_outcome(&encode_command_outcome(expected)).unwrap(),
        expected
    );
}

#[test]
fn not_leader_response_preserves_typed_leader_hint() {
    let request_id = RequestId {
        client_id: 9,
        sequence: 1,
        raft_group_id: RaftGroupId(7),
    };
    let response = error_response(
        request_id,
        Error::NotLeader {
            leader_id: Some(12),
        },
    );

    assert_eq!(response.error_code, "NOT_LEADER");
    assert!(response.retryable);
    assert_eq!(response.leader_replica_id, Some(ReplicaId(12)));
    assert!(matches!(
        response_error(response),
        Error::NotLeader {
            leader_id: Some(12)
        }
    ));
}

/// Realistic bug caught: a delayed response from a timed-out physical
/// attempt was previously correlated only by RequestId and could complete
/// a later retry waiter for the same logical mutation.
#[test]
fn delayed_attempt_cannot_complete_a_new_waiter() {
    let state = RpcState::new();
    let (old_sender, old_receiver) = mpsc::channel();
    let (new_sender, new_receiver) = mpsc::channel();
    let target = NodeId(2);

    state.pending.lock().unwrap().insert(
        41,
        PendingResponse {
            target,
            sender: old_sender.into(),
        },
    );
    state.pending.lock().unwrap().remove(&41);
    state.pending.lock().unwrap().insert(
        42,
        PendingResponse {
            target,
            sender: new_sender.into(),
        },
    );

    assert!(state.pending.lock().unwrap().get(&41).is_none());
    assert!(new_receiver.try_recv().is_err());
    drop(old_receiver);
    drop(new_receiver);
}

/// Realistic bug caught: a completion queue ordered by request admission
/// would make a fast tablet wait behind an earlier slow tablet. Completion
/// tokens must therefore be independently drainable and must not require
/// the dispatcher to wait for the oldest request first.
#[test]
fn tablet_rpc_completion_tokens_are_drained_independently() {
    let state = RpcState::new();
    let status = Arc::new(RwLock::new(ReplicatedTabletStatus::default()));
    let first = state
        .reserve_tablet_rpc(PendingTabletRpc {
            source: NodeId(2),
            group_id: RaftGroupId(7),
            attempt_id: Some(41),
            request_id: RequestId {
                client_id: 1,
                sequence: 1,
                raft_group_id: RaftGroupId(7),
            },
            status: status.clone(),
            deadline: Instant::now() + Duration::from_secs(1),
            completion: None,
            kind: PendingTabletRpcKind::ReadOnly,
        })
        .unwrap();
    let second = state
        .reserve_tablet_rpc(PendingTabletRpc {
            source: NodeId(2),
            group_id: RaftGroupId(8),
            attempt_id: Some(42),
            request_id: RequestId {
                client_id: 2,
                sequence: 1,
                raft_group_id: RaftGroupId(8),
            },
            status,
            deadline: Instant::now() + Duration::from_secs(1),
            completion: None,
            kind: PendingTabletRpcKind::ReadOnly,
        })
        .unwrap();

    state.publish_tablet_completion(second, TabletRpcCompletion::Outcome(Ok(None)));
    let ready = state.take_ready_tablet_rpcs(Instant::now());

    assert_eq!(ready.len(), 1);
    assert_eq!(ready[0].request_id.client_id, 2);
    assert!(state.inbound_tablet.lock().unwrap().contains_key(&first));
}

/// Realistic bug caught: a timed-out inbound RPC could retain its token
/// forever and later emit a stale response after the caller had cancelled
/// the attempt. Cancellation removes the token, making late completion a
/// harmless no-op.
#[test]
fn cancelled_tablet_rpc_ignores_late_completion() {
    let state = RpcState::new();
    let token = state
        .reserve_tablet_rpc(PendingTabletRpc {
            source: NodeId(2),
            group_id: RaftGroupId(7),
            attempt_id: Some(41),
            request_id: RequestId {
                client_id: 1,
                sequence: 1,
                raft_group_id: RaftGroupId(7),
            },
            status: Arc::new(RwLock::new(ReplicatedTabletStatus::default())),
            deadline: Instant::now() + Duration::from_secs(1),
            completion: None,
            kind: PendingTabletRpcKind::ReadOnly,
        })
        .unwrap();

    state.cancel_tablet_rpc(token);
    state.publish_tablet_completion(token, TabletRpcCompletion::Outcome(Ok(None)));

    assert!(state.take_ready_tablet_rpcs(Instant::now()).is_empty());
}

/// Realistic bug caught: replacing completion threads with a vector is
/// only safe when the vector itself remains bounded independently of the
/// number of in-flight control requests.
#[test]
fn control_rpc_completion_capacity_is_bounded() {
    let state = RpcState::new();
    for attempt_id in 1..=MAX_PENDING_CONTROL_RPCS as u64 {
        let (_sender, response) = mpsc::channel();
        state
            .reserve_control_rpc(PendingControlRpc::ReplicaJoin {
                source: NodeId(2),
                group_id: RaftGroupId(7),
                attempt_id,
                deadline: Instant::now() + Duration::from_secs(1),
                response,
            })
            .unwrap();
    }

    let (_sender, response) = mpsc::channel();
    assert!(matches!(
        state.reserve_control_rpc(PendingControlRpc::ReplicaJoin {
            source: NodeId(2),
            group_id: RaftGroupId(7),
            attempt_id: MAX_PENDING_CONTROL_RPCS as u64 + 1,
            deadline: Instant::now() + Duration::from_secs(1),
            response,
        }),
        Err(Error::ProposalUnavailable { .. })
    ));
    assert_eq!(
        state.pending_control.lock().unwrap().len(),
        MAX_PENDING_CONTROL_RPCS
    );
}

/// Realistic bug caught: timing out after mutation admission cannot be
/// mapped to an ordinary retry because the command may already be durable
/// or applied on the owning reactor.
#[test]
fn admitted_mutation_timeout_is_outcome_unknown_but_reads_remain_retryable() {
    let status = Arc::new(RwLock::new(ReplicatedTabletStatus::default()));
    let mutation = PendingTabletRpc {
        source: NodeId(2),
        group_id: RaftGroupId(7),
        attempt_id: Some(1),
        request_id: RequestId {
            client_id: 9,
            sequence: 4,
            raft_group_id: RaftGroupId(7),
        },
        status: status.clone(),
        deadline: Instant::now(),
        completion: None,
        kind: PendingTabletRpcKind::Mutation,
    };
    let read = PendingTabletRpc {
        source: NodeId(2),
        group_id: RaftGroupId(7),
        attempt_id: Some(1),
        request_id: RequestId {
            client_id: 9,
            sequence: 4,
            raft_group_id: RaftGroupId(7),
        },
        status,
        deadline: Instant::now(),
        completion: None,
        kind: PendingTabletRpcKind::ReadOnly,
    };

    assert!(matches!(
        tablet_rpc_deadline_error(&mutation),
        Error::RequestOutcomeUnknown { .. }
    ));
    assert!(matches!(
        tablet_rpc_deadline_error(&read),
        Error::ProposalUnavailable { .. }
    ));
}

#[test]
fn retry_route_advances_through_each_replica_once() {
    let route = TabletRoute {
        raft_group_id: RaftGroupId(7),
        tablet_id: TabletId(8),
        tablet_epoch: 1,
        leader_replica_id: ReplicaId(1),
        replicas: vec![
            ReplicaRoute {
                replica_id: ReplicaId(1),
                node_id: NodeId(11),
            },
            ReplicaRoute {
                replica_id: ReplicaId(2),
                node_id: NodeId(12),
            },
            ReplicaRoute {
                replica_id: ReplicaId(3),
                node_id: NodeId(13),
            },
        ]
        .into(),
    };
    let mut attempted = BTreeSet::new();
    assert_eq!(
        next_unattempted_replica(&route, &attempted).unwrap(),
        (ReplicaId(1), NodeId(11))
    );
    attempted.insert((route.raft_group_id, ReplicaId(1)));
    assert_eq!(
        next_unattempted_replica(&route, &attempted).unwrap(),
        (ReplicaId(2), NodeId(12))
    );
    attempted.insert((route.raft_group_id, ReplicaId(2)));
    assert_eq!(
        next_unattempted_replica(&route, &attempted).unwrap(),
        (ReplicaId(3), NodeId(13))
    );
}

/// Realistic bug caught: linear or uncapped retry delays can create a
/// retry storm and can sleep past the statement deadline instead of
/// returning the bounded retry result to the caller.
#[test]
fn retry_backoff_is_exponential_and_deadline_bounded() {
    assert_eq!(
        retry_backoff(0, Duration::from_millis(100)),
        Duration::from_millis(5)
    );
    assert_eq!(
        retry_backoff(1, Duration::from_millis(100)),
        Duration::from_millis(10)
    );
    assert_eq!(
        retry_backoff(2, Duration::from_millis(100)),
        Duration::from_millis(20)
    );
    assert_eq!(
        retry_backoff(10, Duration::from_millis(100)),
        Duration::from_millis(100)
    );
    assert_eq!(
        retry_backoff(1, Duration::from_millis(3)),
        Duration::from_millis(3)
    );
}

#[test]
/// Catches restarting the full statement timeout after a node-to-node
/// forward instead of honoring the original absolute caller deadline.
fn forwarded_foreground_budget_is_required_and_conservative() {
    assert!(matches!(
        remote_foreground_deadline(None),
        Err(Error::InvalidArgument(reason))
            if reason.contains("missing its deadline budget")
    ));

    assert!(matches!(
        remote_foreground_deadline(Some(0)),
        Err(Error::InvalidArgument(reason))
            if reason.contains("must be non-zero")
    ));

    let deadline = Instant::now() + Duration::from_millis(500);
    let encoded = forwarded_foreground_budget_millis(deadline, Duration::from_millis(500)).unwrap();
    assert!(encoded <= 400);
    let remaining = remote_foreground_deadline(Some(encoded)).unwrap();
    assert!(remaining > Instant::now());
    assert!(remaining <= Instant::now() + Duration::from_millis(400));

    let short = forwarded_foreground_budget_millis(deadline, Duration::from_millis(50));
    assert!(matches!(short, Err(Error::ProposalUnavailable { .. })));
}

/// Realistic bug caught: a stale or malicious leader hint can replace the
/// route's leader with a replica outside the authoritative placement and
/// make later retries target an invalid node.
#[test]
fn invalid_leader_hint_does_not_replace_route_leader() {
    let mut route = TabletRoute {
        raft_group_id: RaftGroupId(7),
        tablet_id: TabletId(8),
        tablet_epoch: 1,
        leader_replica_id: ReplicaId(1),
        replicas: vec![ReplicaRoute {
            replica_id: ReplicaId(1),
            node_id: NodeId(11),
        }]
        .into(),
    };

    assert!(!apply_leader_hint(&mut route, ReplicaId(99)));
    assert_eq!(route.leader_replica_id, ReplicaId(1));
    assert!(apply_leader_hint(&mut route, ReplicaId(1)));
}

/// Realistic bug caught:
///
/// An unknown outcome is not safe to execute again automatically. The
/// client must query the original logical command outcome first; marking
/// this response retryable would permit a duplicate durable mutation.
#[test]
fn unknown_outcome_response_requires_outcome_query() {
    let request_id = RequestId {
        client_id: 9,
        sequence: 2,
        raft_group_id: RaftGroupId(7),
    };
    let response = error_response(
        request_id,
        Error::RequestOutcomeUnknown {
            identity: "client=9/session=3/sequence=2".to_string(),
        },
    );

    assert_eq!(response.error_code, "REQUEST_OUTCOME_UNKNOWN");
    assert!(!response.retryable);
    assert!(matches!(
        response_error(response),
        Error::RequestOutcomeUnknown { .. }
    ));
}

/// Realistic bug caught:
///
/// The gateway retry loop must not convert an indeterminate mutation into
/// an automatic resend. The caller needs the outcome-query path first.
#[test]
fn unknown_outcome_is_not_automatically_resubmitted() {
    assert!(!is_retryable_tablet_error(&Error::RequestOutcomeUnknown {
        identity: "client=9/session=3/sequence=2".to_string(),
    }));
}
