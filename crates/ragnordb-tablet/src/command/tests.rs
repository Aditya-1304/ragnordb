use ragnordb_common::{
    Error,
    codec::{Row, TxnStatus, TxnStatusRecord, Value, WriteKind, WriteRecord},
    command_codec::{
        CachedTabletCommandOutcome, CachedTabletCommandRejection, CachedTabletCommandRejectionKind,
        CachedTabletCommandResult, CommitCommand, ExpirePendingTransactionStatus,
        HeartbeatTransactionStatus, NoopCommand, PrewriteCommand, PruneTransactionStatuses,
        PublishAbortedTransactionStatus, ResolveIntentCommand, RollbackCommand,
        SingleShardCommitCommand, TabletCommand, TabletCommandEnvelope, WriteEntry,
    },
    ids::{
        ClientRequestId, CommandKind, LogicalCommandId, RaftGroupId, ReplicaId, RequestId, TableId,
        TabletId, Timestamp, TxnId,
    },
};
use ragnordb_storage::mvcc::{MvccReadGeneration, MvccRecordEdit, MvccStorage};
use ragnordb_storage::{
    key::{encode_row_key, make_row_key},
    lsm::{NodeMemtableBudget, RecoveryFrontier, RetryFloorEdit},
};
use ragnordb_txn::Transaction;

use super::{
    CommandDelta, LegacyOutcomeEdit, LogicalOutcomeEdit, MvccDelta, TabletCommandApplyError,
    TabletCommandApplyOutcome, TabletCommandApplyResult, TabletReadGeneration, TabletStateBackend,
    TabletStateMachine, TabletStateMachineRestoreError, TxnStatusEdit,
};
use crate::Tablet;
use ragnordb_storage::lsm::MAX_COMMAND_DELTA_BYTES;

const LOCAL_TABLET_ID: TabletId = TabletId(41);
const LOCAL_TABLET_EPOCH: u64 = 7;
const LOCAL_RAFT_GROUP_ID: RaftGroupId = RaftGroupId(91);

fn state_machine() -> TabletStateMachine {
    state_machine_for(LOCAL_TABLET_ID)
}

fn state_machine_for(tablet_id: TabletId) -> TabletStateMachine {
    state_machine_for_group(tablet_id, LOCAL_RAFT_GROUP_ID)
}

fn state_machine_for_group(tablet_id: TabletId, raft_group_id: RaftGroupId) -> TabletStateMachine {
    let tablet = Tablet::new(tablet_id, TableId(9)).unwrap();
    TabletStateMachine::new_local_reference(tablet, LOCAL_TABLET_EPOCH, raft_group_id).unwrap()
}

fn noop_envelope(tablet_id: TabletId, expected_epoch: u64) -> TabletCommandEnvelope {
    noop_envelope_for_sequence(tablet_id, expected_epoch, 1)
}

fn noop_envelope_for_sequence(
    tablet_id: TabletId,
    expected_epoch: u64,
    sequence: u64,
) -> TabletCommandEnvelope {
    command_envelope_for(
        tablet_id,
        expected_epoch,
        sequence,
        TabletCommand::Noop(NoopCommand),
    )
}

fn command_envelope(sequence: u64, command: TabletCommand) -> TabletCommandEnvelope {
    command_envelope_for(LOCAL_TABLET_ID, LOCAL_TABLET_EPOCH, sequence, command)
}

fn command_envelope_for(
    tablet_id: TabletId,
    expected_epoch: u64,
    sequence: u64,
    command: TabletCommand,
) -> TabletCommandEnvelope {
    command_envelope_for_group(
        tablet_id,
        expected_epoch,
        LOCAL_RAFT_GROUP_ID,
        sequence,
        command,
    )
}

fn command_envelope_for_group(
    tablet_id: TabletId,
    expected_epoch: u64,
    raft_group_id: RaftGroupId,
    sequence: u64,
    command: TabletCommand,
) -> TabletCommandEnvelope {
    TabletCommandEnvelope::new(
        RequestId {
            client_id: 0xf5b4_81ab_9b67_4418_ba82_b49c_e371_007d,
            sequence,
            raft_group_id,
        },
        tablet_id,
        expected_epoch,
        command,
    )
    .unwrap()
}

fn test_row(id: i64, name: &str) -> Row {
    Row {
        values: vec![Value::Int(id), Value::Text(name.to_string())],
    }
}

/// Realistic bug caught: an individually valid large mutation must be
/// rejected before Raft admission if its complete atomic generation cannot
/// fit within the bounded publication budget.
#[test]
fn oversized_single_command_delta_is_rejected_by_admission_estimator() {
    let state_machine = state_machine();
    let key = encode_row_key(&make_row_key(TableId(9), &[Value::Int(77)]).unwrap()).unwrap();
    let row = Row {
        values: vec![Value::Text("x".repeat(MAX_COMMAND_DELTA_BYTES / 2))],
    };
    let envelope = command_envelope(
        1,
        TabletCommand::SingleShardCommit(SingleShardCommitCommand {
            txn_id: TxnId(77),
            start_timestamp: Timestamp(10),
            commit_timestamp: Timestamp(11),
            writes: vec![WriteEntry {
                key,
                row: Some(row),
                op: WriteKind::Put,
            }],
        }),
    );

    let error = state_machine
        .command_delta_upper_bound(&envelope)
        .unwrap_err();

    assert!(matches!(
        error,
        TabletCommandApplyError::InvalidCommand { .. }
    ));
}

/// Realistic bug caught: a committed configuration entry between two
/// commands must not leave storage recovery one Raft position behind.
#[test]
fn frontier_only_raft_entry_keeps_storage_prefix_contiguous() {
    let mut state_machine = state_machine();
    state_machine
        .apply_committed_at(noop_envelope(LOCAL_TABLET_ID, LOCAL_TABLET_EPOCH), 1, 1)
        .unwrap();

    state_machine.apply_frontier_only_at(2, 1).unwrap();
    assert_eq!(
        state_machine.recovery_frontier(),
        Some(RecoveryFrontier::ReplicatedTablet {
            raft_group_id: LOCAL_RAFT_GROUP_ID,
            replica_id: ReplicaId(1),
            applied_index: 2,
            applied_term: 1,
        })
    );

    state_machine
        .apply_committed_at(
            noop_envelope_for_sequence(LOCAL_TABLET_ID, LOCAL_TABLET_EPOCH, 2),
            3,
            1,
        )
        .unwrap();
    assert_eq!(
        state_machine.recovery_frontier(),
        Some(RecoveryFrontier::ReplicatedTablet {
            raft_group_id: LOCAL_RAFT_GROUP_ID,
            replica_id: ReplicaId(1),
            applied_index: 3,
            applied_term: 1,
        })
    );
}

/// Realistic bug caught: replica-local snapshots and recovery frontiers
/// must distinguish otherwise identical tablet state on replicas 1, 2, and 3.
#[test]
fn replica_frontiers_are_bound_to_each_replica_lifetime() {
    for replica_id in 1..=3 {
        let tablet = Tablet::new(LOCAL_TABLET_ID, TableId(9)).unwrap();
        let mut state_machine = TabletStateMachine::new_with_replica(
            tablet,
            LOCAL_TABLET_EPOCH,
            LOCAL_RAFT_GROUP_ID,
            ReplicaId(replica_id),
        )
        .unwrap();
        state_machine
            .apply_committed_at(noop_envelope(LOCAL_TABLET_ID, LOCAL_TABLET_EPOCH), 1, 1)
            .unwrap();

        assert_eq!(
            state_machine.recovery_frontier(),
            Some(RecoveryFrontier::ReplicatedTablet {
                raft_group_id: LOCAL_RAFT_GROUP_ID,
                replica_id: ReplicaId(replica_id),
                applied_index: 1,
                applied_term: 1,
            })
        );
    }
}

/// Realistic bug caught: each successful or rejected command in a mixed
/// MVCC history must publish its retry result and exact frontier with the
/// row, intent, and rollback-witness edits from that same command.
#[test]
fn committed_delta_history_keeps_mvcc_and_retry_families_coherent() {
    let mut complete_delta = state_machine();
    let key = |id| encode_row_key(&make_row_key(TableId(9), &[Value::Int(id)]).unwrap()).unwrap();
    let first_key = key(1);
    let second_key = key(2);
    let third_key = key(3);
    let commands = vec![
        TabletCommand::SingleShardCommit(SingleShardCommitCommand {
            txn_id: TxnId(1),
            start_timestamp: Timestamp(10),
            commit_timestamp: Timestamp(11),
            writes: vec![WriteEntry {
                key: first_key.clone(),
                row: Some(test_row(1, "committed")),
                op: WriteKind::Put,
            }],
        }),
        TabletCommand::Prewrite(PrewriteCommand {
            txn_id: TxnId(2),
            start_timestamp: Timestamp(20),
            writes: vec![WriteEntry {
                key: second_key.clone(),
                row: Some(test_row(2, "prepared")),
                op: WriteKind::Put,
            }],
            primary_key: second_key.clone(),
            ttl_ms: 30_000,
            pending_status: None,
        }),
        TabletCommand::Commit(CommitCommand {
            txn_id: TxnId(2),
            start_timestamp: Timestamp(20),
            commit_timestamp: Timestamp(21),
            keys: vec![second_key.clone()],
            committed_status: None,
        }),
        TabletCommand::Prewrite(PrewriteCommand {
            txn_id: TxnId(3),
            start_timestamp: Timestamp(30),
            writes: vec![WriteEntry {
                key: third_key.clone(),
                row: Some(test_row(3, "rolled back")),
                op: WriteKind::Put,
            }],
            primary_key: third_key.clone(),
            ttl_ms: 30_000,
            pending_status: None,
        }),
        TabletCommand::Rollback(RollbackCommand {
            txn_id: TxnId(3),
            start_timestamp: Timestamp(30),
            keys: vec![third_key],
        }),
        TabletCommand::Prewrite(PrewriteCommand {
            txn_id: TxnId(4),
            start_timestamp: Timestamp(40),
            writes: vec![WriteEntry {
                key: first_key.clone(),
                row: Some(test_row(1, "new intent")),
                op: WriteKind::Put,
            }],
            primary_key: first_key.clone(),
            ttl_ms: 30_000,
            pending_status: None,
        }),
        TabletCommand::Prewrite(PrewriteCommand {
            txn_id: TxnId(5),
            start_timestamp: Timestamp(41),
            writes: vec![WriteEntry {
                key: first_key.clone(),
                row: Some(test_row(1, "conflicting intent")),
                op: WriteKind::Put,
            }],
            primary_key: first_key.clone(),
            ttl_ms: 30_000,
            pending_status: None,
        }),
        TabletCommand::Rollback(RollbackCommand {
            txn_id: TxnId(4),
            start_timestamp: Timestamp(40),
            keys: vec![first_key],
        }),
    ];

    let expected_results = [
        Some(TabletCommandApplyResult::SingleShardCommit),
        Some(TabletCommandApplyResult::Prewrite),
        Some(TabletCommandApplyResult::Commit),
        Some(TabletCommandApplyResult::Prewrite),
        Some(TabletCommandApplyResult::Rollback),
        Some(TabletCommandApplyResult::Prewrite),
        None,
        Some(TabletCommandApplyResult::Rollback),
    ];
    for (offset, (command, expected_result)) in
        commands.into_iter().zip(expected_results).enumerate()
    {
        let sequence = offset as u64 + 1;
        let result =
            complete_delta.apply_committed_at(command_envelope(sequence, command), sequence, 1);
        if let Some(expected_result) = expected_result {
            assert_eq!(
                result.unwrap().result,
                expected_result,
                "command {sequence}"
            );
        } else {
            assert!(matches!(
                result,
                Err(TabletCommandApplyError::WriteConflict { .. })
            ));
        }
        assert_eq!(
            complete_delta.recovery_frontier(),
            Some(RecoveryFrontier::ReplicatedTablet {
                raft_group_id: LOCAL_RAFT_GROUP_ID,
                replica_id: ReplicaId(1),
                applied_index: sequence,
                applied_term: 1,
            })
        );
    }

    assert_eq!(complete_delta.tablet().stats().default_versions, 2);
    assert_eq!(complete_delta.tablet().stats().write_records, 4);
    assert_eq!(complete_delta.tablet().stats().locks, 0);
    assert_eq!(complete_delta.transaction_statuses.len(), 0);
    assert_eq!(complete_delta.logical_client_retry_horizons.len(), 0);
    assert_eq!(complete_delta.logical_command_deduplication.len(), 0);
    assert_eq!(complete_delta.client_deduplication.len(), 1);
    assert_eq!(
        complete_delta
            .client_deduplication
            .values()
            .next()
            .unwrap()
            .last_sequence_applied,
        8
    );
}

/// Realistic bug caught: a reader that retains generation N must not see
/// row or retry metadata published in generation N+1, even when the next
/// command updates the same tablet owner.
#[test]
fn pinned_tablet_generation_keeps_mvcc_retry_state_and_frontier_coherent() {
    let mut state_machine = state_machine();
    let first_key = encode_row_key(&make_row_key(TableId(9), &[Value::Int(1)]).unwrap()).unwrap();
    let second_key = encode_row_key(&make_row_key(TableId(9), &[Value::Int(2)]).unwrap()).unwrap();
    let make_commit = |id, key| {
        TabletCommand::SingleShardCommit(SingleShardCommitCommand {
            txn_id: TxnId(id as u64),
            start_timestamp: Timestamp(id as u64),
            commit_timestamp: Timestamp(id as u64 + 10),
            writes: vec![WriteEntry {
                key,
                row: Some(test_row(id, "pinned")),
                op: WriteKind::Put,
            }],
        })
    };

    state_machine
        .apply_committed_at(command_envelope(1, make_commit(1, first_key.clone())), 1, 1)
        .unwrap();
    let old_generation = state_machine.pin_generation().unwrap();
    state_machine
        .apply_committed_at(
            command_envelope(2, make_commit(2, second_key.clone())),
            2,
            1,
        )
        .unwrap();

    assert!(
        old_generation
            .read(&first_key, Timestamp(20))
            .unwrap()
            .is_some()
    );
    assert!(
        old_generation
            .read(&second_key, Timestamp(20))
            .unwrap()
            .is_none()
    );
    assert_eq!(
        old_generation.processed_frontier(),
        Some(RecoveryFrontier::ReplicatedTablet {
            raft_group_id: LOCAL_RAFT_GROUP_ID,
            replica_id: ReplicaId(1),
            applied_index: 1,
            applied_term: 1,
        })
    );
    assert_eq!(
        old_generation
            .legacy_outcome(0xf5b4_81ab_9b67_4418_ba82_b49c_e371_007d)
            .unwrap()
            .0,
        1
    );
    assert_eq!(
        state_machine.recovery_frontier(),
        Some(RecoveryFrontier::ReplicatedTablet {
            raft_group_id: LOCAL_RAFT_GROUP_ID,
            replica_id: ReplicaId(1),
            applied_index: 2,
            applied_term: 1,
        })
    );
    assert!(
        state_machine
            .tablet()
            .storage()
            .read(&second_key, Timestamp(20))
            .unwrap()
            .is_some()
    );
}

/// A published prewrite must expose its row intent, primary status,
/// logical retry outcome, retry floor, and exact Raft position in one
/// pinned generation.
#[test]
fn successful_delta_pins_data_status_retry_and_frontier_together() {
    let mut state_machine = state_machine();
    let key = encode_row_key(&make_row_key(TableId(9), &[Value::Int(80)]).unwrap()).unwrap();
    let txn_id = TxnId(80);
    let status = TxnStatusRecord {
        txn_id,
        start_timestamp: Timestamp(40),
        commit_timestamp: None,
        status: TxnStatus::Pending,
        primary_key: key.clone(),
        participant_tablet_ids: vec![LOCAL_TABLET_ID.0],
        last_heartbeat_timestamp: None,
        lease_deadline_ms: None,
    };
    let logical_id = LogicalCommandId {
        client_request_id: ClientRequestId {
            client_id: 0x80,
            session_epoch: 4,
            request_sequence: 2,
        },
        command_ordinal: 1,
        kind: CommandKind::Prewrite,
    };
    let mut envelope = TabletCommandEnvelope::new_with_logical_command_id(
        RequestId {
            client_id: 0x80,
            sequence: 1,
            raft_group_id: LOCAL_RAFT_GROUP_ID,
        },
        logical_id,
        LOCAL_TABLET_ID,
        LOCAL_TABLET_EPOCH,
        TabletCommand::Prewrite(PrewriteCommand {
            txn_id,
            start_timestamp: Timestamp(40),
            writes: vec![WriteEntry {
                key: key.clone(),
                row: Some(test_row(80, "atomic generation")),
                op: WriteKind::Put,
            }],
            primary_key: key.clone(),
            ttl_ms: 30_000,
            pending_status: Some(status.clone()),
        }),
    )
    .unwrap();
    envelope.acknowledged_through = Some(1);

    state_machine.apply_committed_at(envelope, 1, 2).unwrap();
    let generation = state_machine.pin_generation().unwrap();

    assert!(
        generation
            .get_default(&key, Timestamp(40))
            .unwrap()
            .is_some()
    );
    assert_eq!(generation.get_lock(&key).unwrap().unwrap().txn_id, txn_id);
    assert_eq!(generation.transaction_status(txn_id), Some(&status));
    assert!(matches!(
        generation.logical_outcome(&logical_id),
        Some(CachedTabletCommandOutcome::Applied(
            CachedTabletCommandResult::Prewrite
        ))
    ));
    assert_eq!(generation.retry_floor(0x80, 4), Some(1));
    assert_eq!(
        generation.processed_frontier(),
        Some(RecoveryFrontier::ReplicatedTablet {
            raft_group_id: LOCAL_RAFT_GROUP_ID,
            replica_id: ReplicaId(1),
            applied_index: 1,
            applied_term: 2,
        })
    );
}

/// Realistic bug caught: a committed Put record must never publish if its
/// referenced Default payload is absent from both the current generation
/// and the same command delta.
#[test]
fn backend_rejects_dangling_write_before_publishing_any_family() {
    let mut state_machine = state_machine();
    let key = encode_row_key(&make_row_key(TableId(9), &[Value::Int(3)]).unwrap()).unwrap();
    let status = TxnStatusRecord {
        txn_id: TxnId(77),
        start_timestamp: Timestamp(20),
        commit_timestamp: None,
        status: TxnStatus::Pending,
        primary_key: key.clone(),
        participant_tablet_ids: vec![LOCAL_TABLET_ID.0],
        last_heartbeat_timestamp: None,
        lease_deadline_ms: None,
    };
    let logical_id = LogicalCommandId {
        client_request_id: ClientRequestId {
            client_id: 0xabc,
            session_epoch: 2,
            request_sequence: 3,
        },
        command_ordinal: 1,
        kind: CommandKind::Prewrite,
    };
    let rejection = CachedTabletCommandOutcome::Rejected(CachedTabletCommandRejection {
        kind: CachedTabletCommandRejectionKind::WriteConflict,
        reason: "prepared rejection must remain private".to_string(),
    });
    let delta = CommandDelta {
        mvcc: MvccDelta {
            edits: vec![MvccRecordEdit::PutWrite {
                key: key.clone(),
                write_ts: Timestamp(20),
                write: WriteRecord {
                    start_timestamp: Timestamp(10),
                    commit_timestamp: Timestamp(20),
                    op: WriteKind::Put,
                },
            }],
        },
        frontier: Some(RecoveryFrontier::ReplicatedTablet {
            raft_group_id: LOCAL_RAFT_GROUP_ID,
            replica_id: ReplicaId(1),
            applied_index: 1,
            applied_term: 1,
        }),
        transaction_status_edits: vec![TxnStatusEdit::Put {
            txn_id: status.txn_id,
            status,
        }],
        logical_outcome_edits: vec![LogicalOutcomeEdit::Put {
            id: logical_id,
            outcome: rejection.clone(),
        }],
        legacy_outcome_edits: vec![LegacyOutcomeEdit::Put {
            client_id: 0xdef,
            last_sequence_applied: 1,
            outcome: rejection,
        }],
        retry_floor_edits: vec![RetryFloorEdit::Advance {
            client_id: 0xabc,
            session_epoch: 2,
            acknowledged_through: 3,
        }],
    };

    assert!(
        state_machine
            .backend
            .publish_command_delta(delta, None)
            .is_err()
    );
    assert!(
        state_machine
            .tablet()
            .storage()
            .read(&key, Timestamp(20))
            .unwrap()
            .is_none()
    );
    assert_eq!(state_machine.recovery_frontier(), None);
    assert_eq!(state_machine.transaction_statuses.len(), 0);
    assert_eq!(state_machine.logical_command_deduplication.len(), 0);
    assert_eq!(state_machine.client_deduplication.len(), 0);
    assert_eq!(state_machine.logical_client_retry_horizons.len(), 0);
}

/// A command that fails during its first preparation step must not publish
/// row edits, cached results, retry state, or the committed frontier.
#[test]
fn early_prepare_failure_leaves_all_replicated_state_unpublished() {
    let mut state_machine = state_machine();
    let key = encode_row_key(&make_row_key(TableId(9), &[Value::Int(31)]).unwrap()).unwrap();
    let status = TxnStatusRecord {
        txn_id: TxnId(31),
        start_timestamp: Timestamp(40),
        commit_timestamp: None,
        status: TxnStatus::Pending,
        primary_key: key.clone(),
        participant_tablet_ids: vec![LOCAL_TABLET_ID.0],
        last_heartbeat_timestamp: None,
        lease_deadline_ms: None,
    };
    state_machine
        .apply_committed_at(
            command_envelope(
                1,
                TabletCommand::Prewrite(PrewriteCommand {
                    txn_id: status.txn_id,
                    start_timestamp: status.start_timestamp,
                    writes: vec![WriteEntry {
                        key: key.clone(),
                        row: Some(test_row(31, "pending")),
                        op: WriteKind::Put,
                    }],
                    primary_key: key.clone(),
                    ttl_ms: 30_000,
                    pending_status: Some(status.clone()),
                }),
            ),
            1,
            1,
        )
        .unwrap();
    let changed_status = TxnStatusRecord {
        participant_tablet_ids: vec![LOCAL_TABLET_ID.0, 42],
        ..status.clone()
    };
    let error = state_machine
        .apply_committed_at(
            command_envelope(
                2,
                TabletCommand::Prewrite(PrewriteCommand {
                    txn_id: status.txn_id,
                    start_timestamp: status.start_timestamp,
                    writes: vec![WriteEntry {
                        key: key.clone(),
                        row: Some(test_row(31, "must not replace")),
                        op: WriteKind::Put,
                    }],
                    primary_key: key.clone(),
                    ttl_ms: 30_000,
                    pending_status: Some(changed_status),
                }),
            ),
            2,
            1,
        )
        .unwrap_err();

    assert!(matches!(
        error,
        TabletCommandApplyError::CorruptState { .. }
    ));
    assert_eq!(
        state_machine.recovery_frontier(),
        Some(RecoveryFrontier::ReplicatedTablet {
            raft_group_id: LOCAL_RAFT_GROUP_ID,
            replica_id: ReplicaId(1),
            applied_index: 1,
            applied_term: 1,
        })
    );
    assert_eq!(state_machine.tablet().stats().locks, 1);
    assert_eq!(state_machine.tablet().stats().default_versions, 1);
    assert_eq!(state_machine.tablet().stats().write_records, 0);
    assert_eq!(
        state_machine.transaction_statuses.get(&status.txn_id),
        Some(&status)
    );
    assert_eq!(state_machine.logical_command_deduplication.len(), 0);
    assert_eq!(state_machine.client_deduplication.len(), 1);
    assert_eq!(state_machine.logical_client_retry_horizons.len(), 0);
}

/// A backend caller must not remove a pending intent with a write from a
/// different transaction, or publish that write while leaving the intent
/// live. Both shapes would make the lock and Write family describe
/// different transaction histories.
#[test]
fn backend_rejects_lock_transition_without_matching_start_timestamp_or_removal() {
    let mut state_machine = state_machine();
    let key = encode_row_key(&make_row_key(TableId(9), &[Value::Int(33)]).unwrap()).unwrap();
    let prewrite = PrewriteCommand {
        txn_id: TxnId(33),
        start_timestamp: Timestamp(40),
        writes: vec![WriteEntry {
            key: key.clone(),
            row: Some(test_row(33, "locked")),
            op: WriteKind::Put,
        }],
        primary_key: key.clone(),
        ttl_ms: 30_000,
        pending_status: None,
    };
    state_machine
        .apply_committed_at(command_envelope(1, TabletCommand::Prewrite(prewrite)), 1, 1)
        .unwrap();
    let original_lock = state_machine
        .tablet()
        .storage()
        .get_lock_record(&key)
        .unwrap()
        .unwrap();

    let delta_for = |edits| CommandDelta {
        mvcc: MvccDelta { edits },
        frontier: Some(RecoveryFrontier::ReplicatedTablet {
            raft_group_id: LOCAL_RAFT_GROUP_ID,
            replica_id: ReplicaId(1),
            applied_index: 2,
            applied_term: 1,
        }),
        ..CommandDelta::default()
    };

    let mismatched_removal = delta_for(vec![
        MvccRecordEdit::DeleteLock { key: key.clone() },
        MvccRecordEdit::PutWrite {
            key: key.clone(),
            write_ts: Timestamp(51),
            write: WriteRecord {
                start_timestamp: Timestamp(49),
                commit_timestamp: Timestamp(51),
                op: WriteKind::Delete,
            },
        },
    ]);
    assert!(
        state_machine
            .backend
            .publish_command_delta(mismatched_removal, None)
            .is_err()
    );

    let write_without_removal = delta_for(vec![MvccRecordEdit::PutWrite {
        key: key.clone(),
        write_ts: Timestamp(52),
        write: WriteRecord {
            start_timestamp: Timestamp(40),
            commit_timestamp: Timestamp(52),
            op: WriteKind::Put,
        },
    }]);
    assert!(
        state_machine
            .backend
            .publish_command_delta(write_without_removal, None)
            .is_err()
    );

    assert_eq!(
        state_machine
            .tablet()
            .storage()
            .get_lock_record(&key)
            .unwrap(),
        Some(original_lock)
    );
    assert!(
        state_machine
            .tablet()
            .storage()
            .get_write_record(&key, Timestamp(51))
            .unwrap()
            .is_none()
    );
    assert!(
        state_machine
            .tablet()
            .storage()
            .get_write_record(&key, Timestamp(52))
            .unwrap()
            .is_none()
    );
    assert_eq!(
        state_machine.recovery_frontier(),
        Some(RecoveryFrontier::ReplicatedTablet {
            raft_group_id: LOCAL_RAFT_GROUP_ID,
            replica_id: ReplicaId(1),
            applied_index: 1,
            applied_term: 1,
        })
    );
}

/// Realistic bug caught: applying a committed command after its active
/// memtable reservation fails must not publish row state or its Raft
/// frontier as separate steps.
#[test]
fn memtable_reservation_failure_keeps_command_delta_and_frontier_unpublished() {
    let budget = NodeMemtableBudget::new(1024).unwrap();
    let tablet =
        Tablet::new_with_memtable_budget(LOCAL_TABLET_ID, TableId(9), budget.clone(), 1).unwrap();
    let mut state_machine =
        TabletStateMachine::new_local_reference(tablet, LOCAL_TABLET_EPOCH, LOCAL_RAFT_GROUP_ID)
            .unwrap();
    let key = encode_row_key(&make_row_key(TableId(9), &[Value::Int(71)]).unwrap()).unwrap();
    let command = TabletCommand::SingleShardCommit(SingleShardCommitCommand {
        txn_id: TxnId(71),
        start_timestamp: Timestamp(71),
        commit_timestamp: Timestamp(72),
        writes: vec![WriteEntry {
            key: key.clone(),
            row: Some(test_row(71, "bounded")),
            op: WriteKind::Put,
        }],
    });

    assert!(
        state_machine
            .apply_committed_at(command_envelope(1, command), 1, 1)
            .is_err()
    );

    assert_eq!(state_machine.tablet().stats().default_versions, 0);
    assert_eq!(
        state_machine
            .tablet()
            .storage()
            .get_default_record(&key, Timestamp(71))
            .unwrap(),
        None
    );
    assert_eq!(state_machine.recovery_frontier(), None);
    assert_eq!(budget.used_bytes(), 0);
}

#[test]
fn memtable_deterministic_rejection_charges_outcome_and_advances_frontier_only() {
    let budget = NodeMemtableBudget::new(2 * 1024 * 1024).unwrap();
    let tablet =
        Tablet::new_with_memtable_budget(LOCAL_TABLET_ID, TableId(9), budget.clone(), 64 * 1024)
            .unwrap();
    let mut state_machine =
        TabletStateMachine::new_local_reference(tablet, LOCAL_TABLET_EPOCH, LOCAL_RAFT_GROUP_ID)
            .unwrap();
    let key = encode_row_key(&make_row_key(TableId(9), &[Value::Int(72)]).unwrap()).unwrap();
    let first = PrewriteCommand {
        txn_id: TxnId(121),
        start_timestamp: Timestamp(420),
        writes: vec![WriteEntry {
            key: key.clone(),
            row: Some(test_row(72, "owner")),
            op: WriteKind::Put,
        }],
        primary_key: key.clone(),
        ttl_ms: 30_000,
        pending_status: None,
    };
    state_machine
        .apply_committed_at(command_envelope(1, TabletCommand::Prewrite(first)), 1, 1)
        .unwrap();

    let before_default = state_machine
        .tablet()
        .storage()
        .get_default_record(&key, Timestamp(420))
        .unwrap();
    let before_lock = state_machine
        .tablet()
        .storage()
        .get_lock_record(&key)
        .unwrap();
    let before_bytes = state_machine.tablet().storage().active_memtable_bytes();
    let rejection = PrewriteCommand {
        txn_id: TxnId(122),
        start_timestamp: Timestamp(430),
        writes: vec![WriteEntry {
            key: key.clone(),
            row: Some(test_row(72, "contender")),
            op: WriteKind::Put,
        }],
        primary_key: key.clone(),
        ttl_ms: 30_000,
        pending_status: None,
    };

    assert!(matches!(
        state_machine.apply_committed_at(
            command_envelope(2, TabletCommand::Prewrite(rejection)),
            2,
            1,
        ),
        Err(TabletCommandApplyError::WriteConflict { .. })
    ));
    assert_eq!(
        state_machine
            .tablet()
            .storage()
            .get_default_record(&key, Timestamp(420))
            .unwrap(),
        before_default
    );
    assert_eq!(
        state_machine
            .tablet()
            .storage()
            .get_lock_record(&key)
            .unwrap(),
        before_lock
    );
    assert!(state_machine.tablet().storage().active_memtable_bytes() > before_bytes);
    assert_eq!(
        state_machine.recovery_frontier(),
        Some(RecoveryFrontier::ReplicatedTablet {
            raft_group_id: LOCAL_RAFT_GROUP_ID,
            replica_id: ReplicaId(1),
            applied_index: 2,
            applied_term: 1,
        })
    );
    let generation = state_machine.pin_generation().unwrap();
    assert!(matches!(
        generation.legacy_outcome(0xf5b4_81ab_9b67_4418_ba82_b49c_e371_007d),
        Some((2, CachedTabletCommandOutcome::Rejected(_)))
    ));
    assert!(budget.used_bytes() >= before_bytes);
}

#[test]
fn apply_rejects_stale_tablet_epoch_before_payload_dispatch() {
    let mut state_machine = state_machine();

    let error = state_machine
        .apply(noop_envelope(LOCAL_TABLET_ID, LOCAL_TABLET_EPOCH - 1))
        .unwrap_err();

    assert_eq!(
        error,
        TabletCommandApplyError::TabletEpochMismatch {
            current_epoch: LOCAL_TABLET_EPOCH,
            expected_epoch: LOCAL_TABLET_EPOCH - 1,
        }
    );

    // Rejection must not consume the request sequence. The same request is
    // still fresh when routed using the current tablet epoch.
    let result = state_machine
        .apply(noop_envelope(LOCAL_TABLET_ID, LOCAL_TABLET_EPOCH))
        .unwrap();

    assert_eq!(
        result,
        TabletCommandApplyOutcome {
            result: TabletCommandApplyResult::Noop,
            deduplicated: false,
            read_floor: ragnordb_common::ids::Timestamp(0),
        }
    );
}

#[test]
fn apply_rejects_command_for_another_tablet() {
    let mut state_machine = state_machine();
    let requested_tablet_id = TabletId(LOCAL_TABLET_ID.0 + 1);

    let error = state_machine
        .apply(noop_envelope(requested_tablet_id, LOCAL_TABLET_EPOCH))
        .unwrap_err();

    assert_eq!(
        error,
        TabletCommandApplyError::TabletIdMismatch {
            local_tablet_id: LOCAL_TABLET_ID,
            requested_tablet_id,
        }
    );
}

#[test]
fn exact_request_retry_returns_cached_result_without_reapplying() {
    let mut state_machine = state_machine();

    let first = state_machine
        .apply(noop_envelope_for_sequence(
            LOCAL_TABLET_ID,
            LOCAL_TABLET_EPOCH,
            1,
        ))
        .unwrap();

    let retry = state_machine
        .apply(noop_envelope_for_sequence(
            LOCAL_TABLET_ID,
            LOCAL_TABLET_EPOCH,
            1,
        ))
        .unwrap();

    assert_eq!(
        first,
        TabletCommandApplyOutcome {
            result: TabletCommandApplyResult::Noop,
            deduplicated: false,
            read_floor: ragnordb_common::ids::Timestamp(0),
        }
    );

    assert_eq!(
        retry,
        TabletCommandApplyOutcome {
            result: TabletCommandApplyResult::Noop,
            deduplicated: true,
            read_floor: ragnordb_common::ids::Timestamp(0),
        }
    );
}

#[test]
fn logical_command_retry_deduplicates_even_when_transport_sequence_changes() {
    let mut state_machine = state_machine();
    let logical_command_id = LogicalCommandId {
        client_request_id: ClientRequestId {
            client_id: 0x55,
            session_epoch: 3,
            request_sequence: 1,
        },
        command_ordinal: 1,
        kind: CommandKind::Noop,
    };

    let first = TabletCommandEnvelope::new_with_logical_command_id(
        RequestId {
            client_id: 0x55,
            sequence: 1,
            raft_group_id: LOCAL_RAFT_GROUP_ID,
        },
        logical_command_id,
        LOCAL_TABLET_ID,
        LOCAL_TABLET_EPOCH,
        TabletCommand::Noop(NoopCommand),
    )
    .unwrap();
    let retry = TabletCommandEnvelope::new_with_logical_command_id(
        RequestId {
            client_id: 0x55,
            sequence: 9,
            raft_group_id: LOCAL_RAFT_GROUP_ID,
        },
        logical_command_id,
        LOCAL_TABLET_ID,
        LOCAL_TABLET_EPOCH,
        TabletCommand::Noop(NoopCommand),
    )
    .unwrap();

    assert!(!state_machine.apply(first).unwrap().deduplicated);
    assert!(state_machine.apply(retry).unwrap().deduplicated);
}

#[test]
fn acknowledged_logical_command_is_expired_after_durable_watermark() {
    let mut state_machine = state_machine();
    let logical_command_id = LogicalCommandId {
        client_request_id: ClientRequestId {
            client_id: 0x56,
            session_epoch: 3,
            request_sequence: 1,
        },
        command_ordinal: 1,
        kind: CommandKind::Noop,
    };
    let first = TabletCommandEnvelope::new_with_logical_command_id(
        RequestId {
            client_id: 0x56,
            sequence: 1,
            raft_group_id: LOCAL_RAFT_GROUP_ID,
        },
        logical_command_id,
        LOCAL_TABLET_ID,
        LOCAL_TABLET_EPOCH,
        TabletCommand::Noop(NoopCommand),
    )
    .unwrap();
    state_machine.apply(first).unwrap();

    let mut acknowledged_retry = TabletCommandEnvelope::new_with_logical_command_id(
        RequestId {
            client_id: 0x56,
            sequence: 1,
            raft_group_id: LOCAL_RAFT_GROUP_ID,
        },
        logical_command_id,
        LOCAL_TABLET_ID,
        LOCAL_TABLET_EPOCH,
        TabletCommand::Noop(NoopCommand),
    )
    .unwrap();
    acknowledged_retry.acknowledged_through = Some(1);

    assert_eq!(
        state_machine.apply(acknowledged_retry).unwrap_err(),
        TabletCommandApplyError::RequestIdExpired {
            client_id: 0x56,
            session_epoch: 3,
            sequence: 1,
            acknowledged_through: 1,
        }
    );

    let snapshot = state_machine.encode_snapshot_state().unwrap();
    let mut restored = TabletStateMachine::restore_from_snapshot_for_local_reference(
        Tablet::new(LOCAL_TABLET_ID, TableId(1)).unwrap(),
        &snapshot,
    )
    .unwrap();
    let retry_after_restart = TabletCommandEnvelope::new_with_logical_command_id(
        RequestId {
            client_id: 0x56,
            sequence: 1,
            raft_group_id: LOCAL_RAFT_GROUP_ID,
        },
        logical_command_id,
        LOCAL_TABLET_ID,
        LOCAL_TABLET_EPOCH,
        TabletCommand::Noop(NoopCommand),
    )
    .unwrap();
    assert!(matches!(
        restored.apply(retry_after_restart),
        Err(TabletCommandApplyError::RequestIdExpired { .. })
    ));
}

#[test]
fn request_sequence_gap_is_rejected_without_consuming_missing_sequence() {
    let mut state_machine = state_machine();

    state_machine
        .apply(noop_envelope_for_sequence(
            LOCAL_TABLET_ID,
            LOCAL_TABLET_EPOCH,
            1,
        ))
        .unwrap();

    let error = state_machine
        .apply(noop_envelope_for_sequence(
            LOCAL_TABLET_ID,
            LOCAL_TABLET_EPOCH,
            3,
        ))
        .unwrap_err();

    assert_eq!(
        error,
        TabletCommandApplyError::RequestSequenceGap {
            last_sequence_applied: 1,
            expected_sequence: 2,
            received_sequence: 3,
        }
    );

    let missing = state_machine
        .apply(noop_envelope_for_sequence(
            LOCAL_TABLET_ID,
            LOCAL_TABLET_EPOCH,
            2,
        ))
        .unwrap();

    assert_eq!(
        missing,
        TabletCommandApplyOutcome {
            result: TabletCommandApplyResult::Noop,
            deduplicated: false,
            read_floor: ragnordb_common::ids::Timestamp(0),
        }
    );
}

#[test]
fn client_request_sequences_are_scoped_to_each_raft_group() {
    let second_tablet_id = TabletId(LOCAL_TABLET_ID.0 + 1);
    let second_group_id = RaftGroupId(LOCAL_RAFT_GROUP_ID.0 + 1);
    let mut first_group = state_machine_for(LOCAL_TABLET_ID);
    let mut second_group = state_machine_for_group(second_tablet_id, second_group_id);

    let first_result = first_group
        .apply(noop_envelope_for_sequence(
            LOCAL_TABLET_ID,
            LOCAL_TABLET_EPOCH,
            1,
        ))
        .unwrap();

    let second_result = second_group
        .apply(command_envelope_for_group(
            second_tablet_id,
            LOCAL_TABLET_EPOCH,
            second_group_id,
            1,
            TabletCommand::Noop(NoopCommand),
        ))
        .unwrap();

    assert!(!first_result.deduplicated);
    assert!(!second_result.deduplicated);

    let wrong_group = command_envelope_for_group(
        LOCAL_TABLET_ID,
        LOCAL_TABLET_EPOCH,
        second_group_id,
        2,
        TabletCommand::Noop(NoopCommand),
    );
    assert!(matches!(
        first_group.apply(wrong_group),
        Err(TabletCommandApplyError::RaftGroupMismatch { .. })
    ));

    // Routing rejection does not consume sequence two in the local group.
    first_group
        .apply(noop_envelope_for_sequence(
            LOCAL_TABLET_ID,
            LOCAL_TABLET_EPOCH,
            2,
        ))
        .unwrap();
}

/// Realistic bug caught: malformed storage-key bytes pass protobuf checks,
/// enter the Raft log, and are later mistaken for group-fatal corruption
/// during committed apply.
#[test]
fn proposal_validation_rejects_malformed_storage_key_without_consuming_sequence() {
    let mut state_machine = state_machine();
    let malformed = vec![0xff];
    let invalid = command_envelope(
        1,
        TabletCommand::Prewrite(PrewriteCommand {
            txn_id: TxnId(88),
            start_timestamp: Timestamp(500),
            writes: vec![WriteEntry {
                key: malformed.clone(),
                row: Some(test_row(88, "invalid")),
                op: WriteKind::Put,
            }],
            primary_key: malformed,
            ttl_ms: 30_000,
            pending_status: None,
        }),
    );

    assert!(matches!(
        state_machine.validate_proposal(&invalid),
        Err(TabletCommandApplyError::InvalidCommand { .. })
    ));
    assert!(matches!(
        state_machine.apply(invalid),
        Err(TabletCommandApplyError::InvalidCommand { .. })
    ));

    state_machine
        .apply(noop_envelope_for_sequence(
            LOCAL_TABLET_ID,
            LOCAL_TABLET_EPOCH,
            1,
        ))
        .unwrap();
}

#[test]
fn snapshot_restore_preserves_cached_request_result() {
    let mut original = state_machine();

    original
        .apply(noop_envelope_for_sequence(
            LOCAL_TABLET_ID,
            LOCAL_TABLET_EPOCH,
            1,
        ))
        .unwrap();

    let snapshot = original.encode_snapshot_state().unwrap();

    let tablet = Tablet::new(LOCAL_TABLET_ID, TableId(9)).unwrap();
    let mut restored =
        TabletStateMachine::restore_from_snapshot_for_local_reference(tablet, &snapshot).unwrap();

    // The last acknowledged request must be served from restored deduplication
    // state instead of being dispatched as a fresh state transition.
    let retry = restored
        .apply(noop_envelope_for_sequence(
            LOCAL_TABLET_ID,
            LOCAL_TABLET_EPOCH,
            1,
        ))
        .unwrap();

    assert_eq!(
        retry,
        TabletCommandApplyOutcome {
            result: TabletCommandApplyResult::Noop,
            deduplicated: true,
            read_floor: ragnordb_common::ids::Timestamp(0),
        }
    );

    // Restoration must also preserve the next expected sequence.
    let next = restored
        .apply(noop_envelope_for_sequence(
            LOCAL_TABLET_ID,
            LOCAL_TABLET_EPOCH,
            2,
        ))
        .unwrap();

    assert!(!next.deduplicated);
}

#[test]
fn snapshot_restore_rejects_state_for_another_tablet() {
    let original = state_machine();
    let snapshot = original.encode_snapshot_state().unwrap();

    let other_tablet_id = TabletId(LOCAL_TABLET_ID.0 + 1);
    let other_tablet = Tablet::new(other_tablet_id, TableId(9)).unwrap();

    let error =
        TabletStateMachine::restore_from_snapshot_for_local_reference(other_tablet, &snapshot)
            .unwrap_err();

    assert_eq!(
        error,
        TabletStateMachineRestoreError::TabletIdMismatch {
            local_tablet_id: other_tablet_id,
            snapshot_tablet_id: LOCAL_TABLET_ID,
        }
    );
}

#[test]
fn single_shard_commit_applies_complete_row_batch() {
    let mut state_machine = state_machine();
    let first_key = make_row_key(TableId(9), &[Value::Int(1)]).unwrap();
    let second_key = make_row_key(TableId(9), &[Value::Int(2)]).unwrap();
    let first_row = test_row(1, "Ada");
    let second_row = test_row(2, "Grace");

    let command = SingleShardCommitCommand {
        txn_id: TxnId(11),
        start_timestamp: Timestamp(20),
        commit_timestamp: Timestamp(30),
        writes: vec![
            WriteEntry {
                key: encode_row_key(&first_key).unwrap(),
                row: Some(first_row.clone()),
                op: WriteKind::Put,
            },
            WriteEntry {
                key: encode_row_key(&second_key).unwrap(),
                row: Some(second_row.clone()),
                op: WriteKind::Put,
            },
        ],
    };

    let outcome = state_machine
        .apply(command_envelope(
            1,
            TabletCommand::SingleShardCommit(command),
        ))
        .unwrap();

    assert_eq!(outcome.result, TabletCommandApplyResult::SingleShardCommit);
    assert!(!outcome.deduplicated);

    let reader = Transaction::new(TxnId(99), Timestamp(31)).unwrap();

    assert_eq!(
        state_machine.tablet().get(&reader, &first_key).unwrap(),
        Some(first_row)
    );
    assert_eq!(
        state_machine.tablet().get(&reader, &second_key).unwrap(),
        Some(second_row)
    );
}

#[test]
fn prewrite_atomically_installs_default_value_and_lock() {
    let mut state_machine = state_machine();
    let key = make_row_key(TableId(9), &[Value::Int(7)]).unwrap();
    let encoded_key = encode_row_key(&key).unwrap();

    let command = PrewriteCommand {
        txn_id: TxnId(12),
        start_timestamp: Timestamp(40),
        writes: vec![WriteEntry {
            key: encoded_key.clone(),
            row: Some(test_row(7, "Lin")),
            op: WriteKind::Put,
        }],
        primary_key: encoded_key,
        ttl_ms: 30_000,
        pending_status: None,
    };

    let outcome = state_machine
        .apply(command_envelope(1, TabletCommand::Prewrite(command)))
        .unwrap();

    assert_eq!(outcome.result, TabletCommandApplyResult::Prewrite);
    assert_eq!(state_machine.tablet().stats().default_versions, 1);
    assert_eq!(state_machine.tablet().stats().locks, 1);

    let reader = Transaction::new(TxnId(100), Timestamp(50)).unwrap();

    assert!(matches!(
        state_machine.tablet().get(&reader, &key),
        Err(Error::WriteConflict(_))
    ));
}

/// Realistic bug caught: when Raft compacts the entries that published a
/// primary decision, restoring only request deduplication loses the status
/// readers need to resolve the surviving MVCC intent safely.
#[test]
fn primary_transaction_status_survives_snapshot_restore_and_terminal_apply() {
    let mut state_machine = state_machine();
    let key = make_row_key(TableId(9), &[Value::Int(74)]).unwrap();
    let encoded_key = encode_row_key(&key).unwrap();
    let pending_status = TxnStatusRecord {
        txn_id: TxnId(123),
        start_timestamp: Timestamp(440),
        commit_timestamp: None,
        status: TxnStatus::Pending,
        primary_key: encoded_key.clone(),
        participant_tablet_ids: vec![LOCAL_TABLET_ID.0, 42],
        last_heartbeat_timestamp: None,
        lease_deadline_ms: None,
    };

    state_machine
        .apply(command_envelope(
            1,
            TabletCommand::Prewrite(PrewriteCommand {
                txn_id: pending_status.txn_id,
                start_timestamp: pending_status.start_timestamp,
                writes: vec![WriteEntry {
                    key: encoded_key.clone(),
                    row: Some(test_row(74, "pending")),
                    op: WriteKind::Put,
                }],
                primary_key: encoded_key.clone(),
                ttl_ms: 30_000,
                pending_status: Some(pending_status.clone()),
            }),
        ))
        .unwrap();

    let pending_snapshot = state_machine.encode_snapshot_state().unwrap();
    let restored_pending = TabletStateMachine::restore_from_snapshot_for_local_reference(
        Tablet::new(LOCAL_TABLET_ID, TableId(9)).unwrap(),
        &pending_snapshot,
    )
    .unwrap();
    assert_eq!(
        restored_pending
            .transaction_status(pending_status.txn_id)
            .unwrap(),
        Some(&pending_status)
    );

    let mismatched_commit_status = TxnStatusRecord {
        commit_timestamp: Some(Timestamp(450)),
        status: TxnStatus::Committed,
        participant_tablet_ids: vec![LOCAL_TABLET_ID.0, 43],
        ..pending_status.clone()
    };
    assert!(matches!(
        state_machine.apply(command_envelope(
            2,
            TabletCommand::Commit(CommitCommand {
                txn_id: mismatched_commit_status.txn_id,
                start_timestamp: mismatched_commit_status.start_timestamp,
                commit_timestamp: Timestamp(450),
                keys: vec![encoded_key.clone()],
                committed_status: Some(mismatched_commit_status),
            }),
        )),
        Err(TabletCommandApplyError::CorruptState { .. })
    ));
    assert_eq!(state_machine.tablet().stats().locks, 1);
    assert_eq!(state_machine.tablet().stats().write_records, 0);

    let committed_status = TxnStatusRecord {
        commit_timestamp: Some(Timestamp(450)),
        status: TxnStatus::Committed,
        ..pending_status.clone()
    };
    state_machine
        .apply(command_envelope(
            2,
            TabletCommand::Commit(CommitCommand {
                txn_id: committed_status.txn_id,
                start_timestamp: committed_status.start_timestamp,
                commit_timestamp: Timestamp(450),
                keys: vec![encoded_key],
                committed_status: Some(committed_status.clone()),
            }),
        ))
        .unwrap();

    let committed_snapshot = state_machine.encode_snapshot_state().unwrap();
    let restored_committed = TabletStateMachine::restore_from_snapshot_for_local_reference(
        Tablet::new(LOCAL_TABLET_ID, TableId(9)).unwrap(),
        &committed_snapshot,
    )
    .unwrap();
    assert_eq!(
        restored_committed
            .transaction_status(committed_status.txn_id)
            .unwrap(),
        Some(&committed_status)
    );
    assert_eq!(state_machine.tablet().stats().locks, 0);
    assert_eq!(state_machine.tablet().stats().write_records, 1);
}

#[test]
fn abort_status_requires_pending_identity_and_is_terminal() {
    let mut state_machine = state_machine();
    let key = make_row_key(TableId(9), &[Value::Int(75)]).unwrap();
    let encoded_key = encode_row_key(&key).unwrap();
    let pending = TxnStatusRecord {
        txn_id: TxnId(124),
        start_timestamp: Timestamp(460),
        commit_timestamp: None,
        status: TxnStatus::Pending,
        primary_key: encoded_key.clone(),
        participant_tablet_ids: vec![LOCAL_TABLET_ID.0, 42],
        last_heartbeat_timestamp: None,
        lease_deadline_ms: None,
    };
    state_machine
        .apply(command_envelope(
            1,
            TabletCommand::Prewrite(PrewriteCommand {
                txn_id: pending.txn_id,
                start_timestamp: pending.start_timestamp,
                writes: vec![WriteEntry {
                    key: encoded_key.clone(),
                    row: Some(test_row(75, "aborted")),
                    op: WriteKind::Put,
                }],
                primary_key: encoded_key.clone(),
                ttl_ms: 30_000,
                pending_status: Some(pending.clone()),
            }),
        ))
        .unwrap();

    // This primary participant has durably applied its rollback before the
    // separate command publishes the terminal status decision.
    state_machine
        .apply(command_envelope(
            2,
            TabletCommand::Rollback(RollbackCommand {
                txn_id: pending.txn_id,
                start_timestamp: pending.start_timestamp,
                keys: vec![encoded_key.clone()],
            }),
        ))
        .unwrap();
    let aborted = TxnStatusRecord {
        status: TxnStatus::Aborted,
        ..pending.clone()
    };
    let abort_command =
        TabletCommand::PublishAbortedTransactionStatus(PublishAbortedTransactionStatus {
            status_record: aborted.clone(),
        });
    state_machine
        .apply(command_envelope(3, abort_command.clone()))
        .unwrap();
    assert_eq!(
        state_machine.transaction_status(aborted.txn_id).unwrap(),
        Some(&aborted)
    );

    // A new request carrying the same terminal decision is idempotent,
    // while a later committed decision cannot replace it.
    state_machine
        .apply(command_envelope(4, abort_command))
        .unwrap();
    let conflicting_commit = TxnStatusRecord {
        commit_timestamp: Some(Timestamp(470)),
        status: TxnStatus::Committed,
        ..pending
    };
    assert!(matches!(
        state_machine.apply(command_envelope(
            5,
            TabletCommand::Commit(CommitCommand {
                txn_id: conflicting_commit.txn_id,
                start_timestamp: conflicting_commit.start_timestamp,
                commit_timestamp: Timestamp(470),
                keys: vec![encoded_key],
                committed_status: Some(conflicting_commit),
            }),
        )),
        Err(TabletCommandApplyError::InvalidCommand { .. })
    ));
    assert_eq!(state_machine.tablet().stats().locks, 0);
    assert_eq!(
        state_machine.transaction_status(aborted.txn_id).unwrap(),
        Some(&aborted)
    );
}

/// Realistic bug caught: a cleaner that reads an expired record must not
/// abort after a concurrent heartbeat has extended the same transaction.
#[test]
fn heartbeat_and_expiry_commands_serialize_on_the_exact_pending_status() {
    let mut state_machine = state_machine();
    let key = make_row_key(TableId(9), &[Value::Int(76)]).unwrap();
    let encoded_key = encode_row_key(&key).unwrap();
    let pending = TxnStatusRecord {
        txn_id: TxnId(125),
        start_timestamp: Timestamp(480),
        commit_timestamp: None,
        status: TxnStatus::Pending,
        primary_key: encoded_key.clone(),
        participant_tablet_ids: vec![LOCAL_TABLET_ID.0, 42],
        last_heartbeat_timestamp: Some(Timestamp(480)),
        lease_deadline_ms: Some(100),
    };
    state_machine
        .apply(command_envelope(
            1,
            TabletCommand::Prewrite(PrewriteCommand {
                txn_id: pending.txn_id,
                start_timestamp: pending.start_timestamp,
                writes: vec![WriteEntry {
                    key: encoded_key.clone(),
                    row: Some(test_row(76, "leased")),
                    op: WriteKind::Put,
                }],
                primary_key: encoded_key,
                ttl_ms: 30_000,
                pending_status: Some(pending.clone()),
            }),
        ))
        .unwrap();

    let renewed = TxnStatusRecord {
        last_heartbeat_timestamp: Some(Timestamp(481)),
        lease_deadline_ms: Some(200),
        ..pending.clone()
    };
    state_machine
        .apply(command_envelope(
            2,
            TabletCommand::HeartbeatTransactionStatus(HeartbeatTransactionStatus {
                expected_status: pending.clone(),
                next_status: renewed.clone(),
                now_ms: 99,
            }),
        ))
        .unwrap();
    assert_eq!(
        state_machine.transaction_status(pending.txn_id).unwrap(),
        Some(&renewed)
    );

    assert!(matches!(
        state_machine.apply(command_envelope(
            3,
            TabletCommand::ExpirePendingTransactionStatus(ExpirePendingTransactionStatus {
                expected_status: pending,
                now_ms: 100,
            },),
        )),
        Err(TabletCommandApplyError::WriteConflict { .. })
    ));
    assert_eq!(
        state_machine.transaction_status(renewed.txn_id).unwrap(),
        Some(&renewed)
    );

    state_machine
        .apply(command_envelope(
            4,
            TabletCommand::ExpirePendingTransactionStatus(ExpirePendingTransactionStatus {
                expected_status: renewed.clone(),
                now_ms: 200,
            }),
        ))
        .unwrap();
    let aborted = TxnStatusRecord {
        status: TxnStatus::Aborted,
        ..renewed.clone()
    };
    assert_eq!(
        state_machine.transaction_status(renewed.txn_id).unwrap(),
        Some(&aborted)
    );
    assert!(matches!(
        state_machine.apply(command_envelope(
            5,
            TabletCommand::HeartbeatTransactionStatus(HeartbeatTransactionStatus {
                expected_status: renewed.clone(),
                next_status: TxnStatusRecord {
                    last_heartbeat_timestamp: Some(Timestamp(482)),
                    lease_deadline_ms: Some(300),
                    ..renewed.clone()
                },
                now_ms: 150,
            }),
        )),
        Err(TabletCommandApplyError::WriteConflict { .. })
    ));
}

/// Realistic bug caught: a coordinator sends one phase request for two
/// keys on the same participant tablet, and deduplication must not discard
/// the second key as an apparent retry of the first.
#[test]
fn participant_phase_batches_all_keys_under_one_request_id() {
    let mut state_machine = state_machine();
    let first_key = make_row_key(TableId(9), &[Value::Int(70)]).unwrap();
    let second_key = make_row_key(TableId(9), &[Value::Int(71)]).unwrap();
    let first_encoded = encode_row_key(&first_key).unwrap();
    let second_encoded = encode_row_key(&second_key).unwrap();

    state_machine
        .apply(command_envelope(
            1,
            TabletCommand::Prewrite(PrewriteCommand {
                txn_id: TxnId(120),
                start_timestamp: Timestamp(400),
                writes: vec![
                    WriteEntry {
                        key: first_encoded.clone(),
                        row: Some(test_row(70, "first")),
                        op: WriteKind::Put,
                    },
                    WriteEntry {
                        key: second_encoded.clone(),
                        row: Some(test_row(71, "second")),
                        op: WriteKind::Put,
                    },
                ],
                primary_key: first_encoded.clone(),
                ttl_ms: 30_000,
                pending_status: None,
            }),
        ))
        .unwrap();

    assert_eq!(state_machine.tablet().stats().locks, 2);
    state_machine
        .apply(command_envelope(
            2,
            TabletCommand::Commit(CommitCommand {
                txn_id: TxnId(120),
                start_timestamp: Timestamp(400),
                commit_timestamp: Timestamp(410),
                keys: vec![first_encoded, second_encoded],
                committed_status: None,
            }),
        ))
        .unwrap();
    assert_eq!(state_machine.tablet().stats().locks, 0);
    assert_eq!(state_machine.tablet().stats().write_records, 2);
}

/// Realistic bug caught: a batch installs the first intent before a later
/// key reports a conflict, leaving a partially executed participant phase
/// that an exact request retry cannot safely interpret.
#[test]
fn participant_prewrite_conflict_is_atomic_and_cached_for_the_whole_batch() {
    let mut state_machine = state_machine();
    let first_key = make_row_key(TableId(9), &[Value::Int(72)]).unwrap();
    let second_key = make_row_key(TableId(9), &[Value::Int(73)]).unwrap();
    let first_encoded = encode_row_key(&first_key).unwrap();
    let second_encoded = encode_row_key(&second_key).unwrap();

    // A different transaction owns the second key before the participant
    // batch arrives.
    state_machine
        .apply(command_envelope(
            1,
            TabletCommand::Prewrite(PrewriteCommand {
                txn_id: TxnId(121),
                start_timestamp: Timestamp(420),
                writes: vec![WriteEntry {
                    key: second_encoded.clone(),
                    row: Some(test_row(73, "owner")),
                    op: WriteKind::Put,
                }],
                primary_key: second_encoded.clone(),
                ttl_ms: 30_000,
                pending_status: None,
            }),
        ))
        .unwrap();

    let participant = command_envelope(
        2,
        TabletCommand::Prewrite(PrewriteCommand {
            txn_id: TxnId(122),
            start_timestamp: Timestamp(430),
            writes: vec![
                WriteEntry {
                    key: first_encoded,
                    row: Some(test_row(72, "must-not-leak")),
                    op: WriteKind::Put,
                },
                WriteEntry {
                    key: second_encoded,
                    row: Some(test_row(73, "contender")),
                    op: WriteKind::Put,
                },
            ],
            primary_key: encode_row_key(&first_key).unwrap(),
            ttl_ms: 30_000,
            pending_status: None,
        }),
    );

    let first_error = state_machine.apply(participant.clone()).unwrap_err();
    assert!(matches!(
        first_error,
        TabletCommandApplyError::WriteConflict { .. }
    ));
    assert_eq!(state_machine.tablet().stats().locks, 1);
    assert_eq!(state_machine.tablet().stats().default_versions, 1);

    let reader = Transaction::new(TxnId(999), Timestamp(440)).unwrap();
    assert_eq!(
        state_machine.tablet().get(&reader, &first_key).unwrap(),
        None
    );

    assert_eq!(state_machine.apply(participant).unwrap_err(), first_error);
    assert_eq!(state_machine.tablet().stats().locks, 1);
    assert_eq!(state_machine.tablet().stats().default_versions, 1);
}

/// A semantically identical prewrite with a fresh request sequence must succeed
/// without adding another intent or changing the participant's MVCC state.
#[test]
fn successful_prewrite_replay_with_fresh_request_sequence_is_idempotent() {
    let mut state_machine = state_machine();
    let key = make_row_key(TableId(9), &[Value::Int(77)]).unwrap();
    let encoded_key = encode_row_key(&key).unwrap();

    let prewrite = PrewriteCommand {
        txn_id: TxnId(126),
        start_timestamp: Timestamp(480),
        writes: vec![WriteEntry {
            key: encoded_key.clone(),
            row: Some(test_row(77, "fresh replay")),
            op: WriteKind::Put,
        }],
        primary_key: encoded_key,
        ttl_ms: 30_000,
        pending_status: None,
    };

    let first = state_machine
        .apply(command_envelope(
            1,
            TabletCommand::Prewrite(prewrite.clone()),
        ))
        .unwrap();

    assert_eq!(first.result, TabletCommandApplyResult::Prewrite);
    let state_after_first = state_machine.tablet().stats();

    // Sequence two is a new command request, so this exercises the storage
    // layer's semantic retry handling rather than request-ID result caching.
    let replay = state_machine
        .apply(command_envelope(2, TabletCommand::Prewrite(prewrite)))
        .unwrap();

    assert_eq!(replay.result, TabletCommandApplyResult::Prewrite);
    let state_after_replay = state_machine.tablet().stats();

    assert_eq!(
        state_after_replay.default_versions,
        state_after_first.default_versions
    );
    assert_eq!(state_after_replay.locks, state_after_first.locks);
    assert_eq!(
        state_after_replay.write_records,
        state_after_first.write_records
    );
    assert_eq!(state_after_replay.default_versions, 1);
    assert_eq!(state_after_replay.locks, 1);
    assert_eq!(state_after_replay.write_records, 0);
}

#[test]
fn commit_resolves_prewrite_and_is_safe_to_replay() {
    let mut state_machine = state_machine();
    let key = make_row_key(TableId(9), &[Value::Int(8)]).unwrap();
    let encoded_key = encode_row_key(&key).unwrap();
    let row = test_row(8, "Edsger");

    state_machine
        .apply(command_envelope(
            1,
            TabletCommand::Prewrite(PrewriteCommand {
                txn_id: TxnId(13),
                start_timestamp: Timestamp(60),
                writes: vec![WriteEntry {
                    key: encoded_key.clone(),
                    row: Some(row.clone()),
                    op: WriteKind::Put,
                }],
                primary_key: encoded_key.clone(),
                ttl_ms: 30_000,
                pending_status: None,
            }),
        ))
        .unwrap();

    let commit = CommitCommand {
        txn_id: TxnId(13),
        start_timestamp: Timestamp(60),
        commit_timestamp: Timestamp(70),
        keys: vec![encoded_key],
        committed_status: None,
    };

    let outcome = state_machine
        .apply(command_envelope(2, TabletCommand::Commit(commit.clone())))
        .unwrap();

    assert_eq!(outcome.result, TabletCommandApplyResult::Commit);
    assert_eq!(state_machine.tablet().stats().locks, 0);
    assert_eq!(state_machine.tablet().stats().write_records, 1);

    // A semantically identical command with a different request sequence
    // still must not create a duplicate physical MVCC version.
    let replay = state_machine
        .apply(command_envelope(3, TabletCommand::Commit(commit)))
        .unwrap();

    assert_eq!(replay.result, TabletCommandApplyResult::Commit);
    assert_eq!(state_machine.tablet().stats().write_records, 1);

    let reader = Transaction::new(TxnId(101), Timestamp(71)).unwrap();

    assert_eq!(
        state_machine.tablet().get(&reader, &key).unwrap(),
        Some(row)
    );
}

#[test]
fn rollback_removes_intent_and_blocks_a_delayed_prewrite() {
    let mut state_machine = state_machine();
    let key = make_row_key(TableId(9), &[Value::Int(9)]).unwrap();
    let encoded_key = encode_row_key(&key).unwrap();

    let prewrite = PrewriteCommand {
        txn_id: TxnId(14),
        start_timestamp: Timestamp(80),
        writes: vec![WriteEntry {
            key: encoded_key.clone(),
            row: Some(test_row(9, "Barbara")),
            op: WriteKind::Put,
        }],
        primary_key: encoded_key.clone(),
        ttl_ms: 30_000,
        pending_status: None,
    };

    state_machine
        .apply(command_envelope(
            1,
            TabletCommand::Prewrite(prewrite.clone()),
        ))
        .unwrap();

    let outcome = state_machine
        .apply(command_envelope(
            2,
            TabletCommand::Rollback(RollbackCommand {
                txn_id: TxnId(14),
                start_timestamp: Timestamp(80),
                keys: vec![encoded_key],
            }),
        ))
        .unwrap();

    assert_eq!(outcome.result, TabletCommandApplyResult::Rollback);
    assert_eq!(state_machine.tablet().stats().default_versions, 0);
    assert_eq!(state_machine.tablet().stats().locks, 0);
    assert_eq!(state_machine.tablet().stats().write_records, 1);

    let delayed = command_envelope(3, TabletCommand::Prewrite(prewrite));
    let error = state_machine.apply(delayed.clone()).unwrap_err();

    assert!(matches!(
        error,
        TabletCommandApplyError::WriteConflict { .. }
    ));

    // The deterministic rejection consumes sequence three and survives in
    // the replicated snapshot, so an exact retry cannot execute again.
    assert_eq!(state_machine.apply(delayed.clone()).unwrap_err(), error);
    let snapshot = state_machine.encode_snapshot_state().unwrap();
    let tablet = Tablet::new(LOCAL_TABLET_ID, TableId(9)).unwrap();
    let mut restored =
        TabletStateMachine::restore_from_snapshot_for_local_reference(tablet, &snapshot).unwrap();
    assert_eq!(restored.apply(delayed).unwrap_err(), error);

    assert_eq!(
        state_machine
            .apply(noop_envelope_for_sequence(
                LOCAL_TABLET_ID,
                LOCAL_TABLET_EPOCH,
                4,
            ))
            .unwrap()
            .result,
        TabletCommandApplyResult::Noop
    );
}

#[test]
fn resolve_intent_applies_the_recorded_abort_outcome() {
    let mut state_machine = state_machine();
    let key = make_row_key(TableId(9), &[Value::Int(10)]).unwrap();
    let encoded_key = encode_row_key(&key).unwrap();

    state_machine
        .apply(command_envelope(
            1,
            TabletCommand::Prewrite(PrewriteCommand {
                txn_id: TxnId(15),
                start_timestamp: Timestamp(90),
                writes: vec![WriteEntry {
                    key: encoded_key.clone(),
                    row: Some(test_row(10, "Margaret")),
                    op: WriteKind::Put,
                }],
                primary_key: encoded_key.clone(),
                ttl_ms: 30_000,
                pending_status: None,
            }),
        ))
        .unwrap();

    let outcome = state_machine
        .apply(command_envelope(
            2,
            TabletCommand::ResolveIntent(ResolveIntentCommand {
                txn_id: TxnId(15),
                start_timestamp: Timestamp(90),
                keys: vec![encoded_key],
                resolved_status: TxnStatus::Aborted,
                commit_timestamp: None,
            }),
        ))
        .unwrap();

    assert_eq!(outcome.result, TabletCommandApplyResult::ResolveIntent);
    assert_eq!(state_machine.tablet().stats().default_versions, 0);
    assert_eq!(state_machine.tablet().stats().locks, 0);
    assert_eq!(state_machine.tablet().stats().write_records, 1);

    let reader = Transaction::new(TxnId(102), Timestamp(100)).unwrap();
    assert_eq!(state_machine.tablet().get(&reader, &key).unwrap(), None);
}

#[test]
fn pruned_status_stays_gone_and_its_late_prewrite_is_rejected() {
    fn prewrite(id: i64, participants: Vec<u64>) -> (PrewriteCommand, TxnStatusRecord) {
        let key = encode_row_key(&make_row_key(TableId(9), &[Value::Int(id)]).unwrap()).unwrap();
        let status = TxnStatusRecord {
            txn_id: TxnId(id as u64),
            start_timestamp: Timestamp(id as u64),
            commit_timestamp: None,
            status: TxnStatus::Pending,
            primary_key: key.clone(),
            participant_tablet_ids: participants,
            last_heartbeat_timestamp: None,
            lease_deadline_ms: None,
        };
        let command = PrewriteCommand {
            txn_id: status.txn_id,
            start_timestamp: status.start_timestamp,
            writes: vec![WriteEntry {
                key: key.clone(),
                row: Some(test_row(id, "v")),
                op: WriteKind::Put,
            }],
            primary_key: key,
            ttl_ms: 30_000,
            pending_status: Some(status.clone()),
        };
        (command, status)
    }
    let prune = |floor, prune_below| {
        TabletCommand::PruneTransactionStatuses(PruneTransactionStatuses {
            floor: Timestamp(floor),
            prune_below: Timestamp(prune_below),
            resolved_tablet_ids: vec![LOCAL_TABLET_ID.0, 42],
        })
    };

    let local = LOCAL_TABLET_ID.0;
    let mut state_machine = state_machine();
    let mut sequence = 0;
    let mut apply = |state_machine: &mut TabletStateMachine, command| {
        sequence += 1;
        state_machine.apply(command_envelope(sequence, command))
    };
    let transactions = [
        (10, vec![local, 42], true),
        (11, vec![local, 43], true),
        (12, vec![local, 42], false),
        (20, vec![local, 42], true),
    ];
    for (id, participants, committed) in transactions {
        let (command, status) = prewrite(id, participants);
        let keys = vec![command.primary_key.clone()];
        apply(&mut state_machine, TabletCommand::Prewrite(command)).unwrap();
        if committed {
            let commit_timestamp = Timestamp(id as u64 + 100);
            let commit = CommitCommand {
                txn_id: status.txn_id,
                start_timestamp: status.start_timestamp,
                commit_timestamp,
                keys,
                committed_status: Some(TxnStatusRecord {
                    commit_timestamp: Some(commit_timestamp),
                    status: TxnStatus::Committed,
                    ..status
                }),
            };
            apply(&mut state_machine, TabletCommand::Commit(commit)).unwrap();
        }
    }

    let remaining = |state_machine: &TabletStateMachine| {
        [10, 11, 12, 20].map(|id| {
            state_machine
                .transaction_status(TxnId(id))
                .unwrap()
                .is_some()
        })
    };
    let outcome = apply(&mut state_machine, prune(20, 0)).unwrap();
    assert_eq!(outcome.result, TabletCommandApplyResult::Noop);
    assert_eq!(remaining(&state_machine), [true; 4]);
    let outcome = apply(&mut state_machine, prune(20, 20)).unwrap();
    assert_eq!(
        outcome.result,
        TabletCommandApplyResult::PruneTransactionStatuses
    );
    assert_eq!(remaining(&state_machine), [false, true, true, true]);
    let outcome = apply(&mut state_machine, prune(15, 15)).unwrap();
    assert_eq!(outcome.result, TabletCommandApplyResult::Noop);

    let snapshot = state_machine.encode_snapshot_state().unwrap();
    let mut restored = TabletStateMachine::restore_from_snapshot_for_local_reference(
        Tablet::new(LOCAL_TABLET_ID, TableId(9)).unwrap(),
        &snapshot,
    )
    .unwrap();
    assert_eq!(remaining(&restored), [false, true, true, true]);
    let late = prewrite(19, vec![local, 42]).0;
    assert!(matches!(
        apply(&mut restored, TabletCommand::Prewrite(late)),
        Err(TabletCommandApplyError::WriteConflict { .. })
    ));
    let current = prewrite(21, vec![local, 42]).0;
    apply(&mut restored, TabletCommand::Prewrite(current)).unwrap();
}

#[test]
fn transaction_outcomes_are_pruned_and_late_commit_retries_expire() {
    let mut state_machine = state_machine();
    let mut index = 0;
    let mut apply = |state_machine: &mut TabletStateMachine, id: LogicalCommandId, command| {
        index += 1;
        let request_id =
            ragnordb_common::ids::request_id_for_logical_command(id, LOCAL_RAFT_GROUP_ID).unwrap();
        let envelope = TabletCommandEnvelope::new_with_logical_command_id_and_ack(
            request_id,
            id,
            LOCAL_TABLET_ID,
            LOCAL_TABLET_EPOCH,
            None,
            command,
        )
        .unwrap();
        state_machine.apply_committed_at(envelope, index, 1)
    };
    let commit = |id: i64| {
        let key = encode_row_key(&make_row_key(TableId(9), &[Value::Int(id)]).unwrap()).unwrap();
        (
            LogicalCommandId::for_transaction(
                TxnId(id as u64),
                7,
                8,
                CommandKind::SingleShardCommit,
            ),
            TabletCommand::SingleShardCommit(SingleShardCommitCommand {
                txn_id: TxnId(id as u64),
                start_timestamp: Timestamp(id as u64),
                commit_timestamp: Timestamp(id as u64 + 1),
                writes: vec![WriteEntry {
                    key,
                    row: Some(test_row(id, "v")),
                    op: WriteKind::Put,
                }],
            }),
        )
    };
    for id in [10, 20] {
        let (id, command) = commit(id);
        apply(&mut state_machine, id, command).unwrap();
    }
    let (old, command) = commit(10);
    let retry = apply(&mut state_machine, old, command.clone()).unwrap();
    assert!(retry.deduplicated);
    let prune = TabletCommand::PruneTransactionStatuses(PruneTransactionStatuses {
        floor: Timestamp(20),
        prune_below: Timestamp(20),
        resolved_tablet_ids: vec![],
    });
    let prune_id = LogicalCommandId {
        client_request_id: ClientRequestId {
            client_id: u128::MAX,
            session_epoch: 2,
            request_sequence: 1,
        },
        command_ordinal: 1,
        kind: CommandKind::Catalog,
    };
    apply(&mut state_machine, prune_id, prune).unwrap();
    assert!(state_machine.logical_command_outcome(&old).is_none());
    assert!(matches!(
        apply(&mut state_machine, old, command),
        Err(TabletCommandApplyError::RequestIdExpired { .. })
    ));
    let (recent, command) = commit(20);
    assert!(
        apply(&mut state_machine, recent, command)
            .unwrap()
            .deduplicated
    );
    assert_eq!(state_machine.tablet().stats().write_records, 2);
}
