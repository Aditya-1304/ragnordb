use super::*;
use crate::lsm::{
    CommandGenerationMetadata, LegacyOutcomeEdit, LogicalOutcomeEdit, RetryFloorEdit,
    TabletStorageIdentity, TxnStatusEdit,
};
use ragnordb_common::{
    codec::{Row, TxnStatus, TxnStatusRecord, Value},
    command_codec::{
        CachedTabletCommandOutcome, CachedTabletCommandRejection, CachedTabletCommandRejectionKind,
        CachedTabletCommandResult,
    },
    encoding::encode_row,
    ids::{
        ClientRequestId, CommandKind, LogicalCommandId, RaftGroupId, ReplicaId, TableId, TabletId,
        TxnId,
    },
};

use crate::key::{encode_row_key, make_row_key};

fn encoded_key(id: i64) -> Vec<u8> {
    encode_row_key(&make_row_key(TableId(1), &[Value::Int(id)]).unwrap()).unwrap()
}

fn encoded_row(id: i64, name: &str) -> Vec<u8> {
    encode_row(&Row {
        values: vec![Value::Int(id), Value::Text(name.to_string())],
    })
    .unwrap()
}

fn put_batch(key: Vec<u8>, row: Vec<u8>) -> BTreeMap<Vec<u8>, Mutation> {
    BTreeMap::from([(key, Mutation::Put(row))])
}

fn delete_batch(key: Vec<u8>) -> BTreeMap<Vec<u8>, Mutation> {
    BTreeMap::from([(key, Mutation::Delete)])
}

#[test]
fn active_memtable_reserves_shared_bytes_before_publication_and_releases_on_drop() {
    let node_budget = crate::lsm::NodeMemtableBudget::new(300).unwrap();
    let mut first = MemtableMvcc::with_memtable_budget(node_budget.clone(), 300).unwrap();
    let mut second = MemtableMvcc::with_memtable_budget(node_budget.clone(), 300).unwrap();

    assert_eq!(first.active_memtable_bytes(), 0);
    assert_eq!(second.active_memtable_bytes(), 0);
    assert_eq!(node_budget.used_bytes(), 0);

    let key = encoded_key(1);
    let row = encoded_row(1, "budgeted");
    let delta = MvccDelta {
        edits: vec![MvccRecordEdit::PutDefault {
            key: key.clone(),
            start_ts: Timestamp(1),
            row,
        }],
    };

    first.publish_mvcc_delta(delta.clone()).unwrap();
    let first_charge = first.active_memtable_bytes();
    assert!(first_charge > 0);
    assert_eq!(node_budget.used_bytes(), first_charge);

    let old_generation = second.pin_read_generation().unwrap();
    assert!(second.publish_mvcc_delta(delta.clone()).is_err());
    assert_eq!(second.active_memtable_bytes(), 0);
    assert_eq!(node_budget.used_bytes(), first_charge);
    assert_eq!(second.get_default_record(&key, Timestamp(1)).unwrap(), None);
    assert_eq!(
        old_generation.get_default(&key, Timestamp(1)).unwrap(),
        None
    );

    drop(first);
    assert_eq!(node_budget.used_bytes(), 0);

    second.publish_mvcc_delta(delta).unwrap();
    assert_eq!(node_budget.used_bytes(), second.active_memtable_bytes());
    assert!(
        second
            .get_default_record(&key, Timestamp(1))
            .unwrap()
            .is_some()
    );
}

#[test]
fn many_cold_tablets_have_no_active_memtable_charge() {
    let budget = crate::lsm::NodeMemtableBudget::new(1024 * 1024).unwrap();
    let tablets = (0..128)
        .map(|_| MemtableMvcc::with_memtable_budget(budget.clone(), 1024).unwrap())
        .collect::<Vec<_>>();

    assert!(
        tablets
            .iter()
            .all(|tablet| tablet.active_memtable_bytes() == 0)
    );
    assert_eq!(budget.used_bytes(), 0);
}

#[test]
fn node_budget_failure_precedes_first_record_allocation() {
    let budget = crate::lsm::NodeMemtableBudget::new_with_progress_reserve(300, 100).unwrap();
    let occupied = budget.reserve(MemoryClass::User, 200).unwrap();
    let mut storage = MemtableMvcc::with_memtable_budget(budget.clone(), 300).unwrap();
    let key = encoded_key(13);
    let result = storage.publish_mvcc_delta(MvccDelta {
        edits: vec![MvccRecordEdit::PutDefault {
            key: key.clone(),
            start_ts: Timestamp(13),
            row: encoded_row(13, &"x".repeat(64)),
        }],
    });

    assert!(result.is_err());
    assert_eq!(storage.active_memtable_bytes(), 0);
    assert_eq!(budget.used_bytes(), 200);
    assert_eq!(
        storage.get_default_record(&key, Timestamp(13)).unwrap(),
        None
    );
    drop(occupied);
}

#[test]
fn active_and_immutable_limit_overflow_fails_closed() {
    let budget = crate::lsm::NodeMemtableBudget::new(usize::MAX).unwrap();
    assert!(MemtableMvcc::with_memtable_budget(budget, usize::MAX).is_err());
}

#[test]
fn concurrent_tablets_cannot_overdraw_the_shared_memtable_budget() {
    let node_budget = crate::lsm::NodeMemtableBudget::new(300).unwrap();
    let barrier = std::sync::Arc::new(std::sync::Barrier::new(2));

    let ((first_ok, first), (second_ok, second)) = std::thread::scope(|scope| {
        let first_budget = node_budget.clone();
        let first_barrier = std::sync::Arc::clone(&barrier);
        let first_thread = scope.spawn(move || {
            let mut storage = MemtableMvcc::with_memtable_budget(first_budget, 300).unwrap();
            first_barrier.wait();
            let result = storage.publish_mvcc_delta(MvccDelta {
                edits: vec![MvccRecordEdit::PutDefault {
                    key: encoded_key(11),
                    start_ts: Timestamp(11),
                    row: encoded_row(11, "concurrent"),
                }],
            });
            (result.is_ok(), storage)
        });

        let second_budget = node_budget.clone();
        let second_barrier = std::sync::Arc::clone(&barrier);
        let second_thread = scope.spawn(move || {
            let mut storage = MemtableMvcc::with_memtable_budget(second_budget, 300).unwrap();
            second_barrier.wait();
            let result = storage.publish_mvcc_delta(MvccDelta {
                edits: vec![MvccRecordEdit::PutDefault {
                    key: encoded_key(12),
                    start_ts: Timestamp(12),
                    row: encoded_row(12, "concurrent"),
                }],
            });
            (result.is_ok(), storage)
        });

        let first = first_thread.join().unwrap();
        let second = second_thread.join().unwrap();
        (first, second)
    });

    assert_ne!(first_ok, second_ok, "only one active generation fits");
    assert!(node_budget.used_bytes() <= node_budget.limit_bytes());
    assert!(node_budget.used_bytes() > 0);
    assert_eq!(
        node_budget.used_bytes(),
        if first_ok {
            first.active_memtable_bytes()
        } else {
            second.active_memtable_bytes()
        }
    );

    drop(first);
    drop(second);
    assert_eq!(node_budget.used_bytes(), 0);
}

#[test]
fn foreign_admission_reservation_fails_before_memtable_publication() {
    let first_budget = crate::lsm::NodeMemtableBudget::new(1024).unwrap();
    let second_budget = crate::lsm::NodeMemtableBudget::new(1024).unwrap();
    let mut storage = MemtableMvcc::with_memtable_budget(first_budget.clone(), 1024).unwrap();
    let reservation = second_budget.reserve(MemoryClass::User, 512).unwrap();
    let key = encoded_key(14);
    let result = storage.publish_mvcc_delta_with_reservation(
        MvccDelta {
            edits: vec![MvccRecordEdit::PutDefault {
                key: key.clone(),
                start_ts: Timestamp(14),
                row: encoded_row(14, "foreign budget"),
            }],
        },
        Some(reservation),
    );

    assert!(result.is_err());
    assert_eq!(first_budget.used_bytes(), 0);
    assert_eq!(second_budget.used_bytes(), 0);
    assert_eq!(storage.active_memtable_bytes(), 0);
    assert_eq!(
        storage.get_default_record(&key, Timestamp(14)).unwrap(),
        None
    );
}

#[test]
fn active_memtable_capacity_rejection_leaves_records_and_charge_unchanged() {
    let node_budget = crate::lsm::NodeMemtableBudget::new(1024).unwrap();
    let mut storage = MemtableMvcc::with_memtable_budget(node_budget.clone(), 1).unwrap();
    let key = encoded_key(2);
    let row = encoded_row(2, "too large for this active memtable");

    let result = storage.publish_mvcc_delta(MvccDelta {
        edits: vec![MvccRecordEdit::PutDefault {
            key: key.clone(),
            start_ts: Timestamp(2),
            row,
        }],
    });

    assert!(result.is_err());
    assert_eq!(storage.active_memtable_bytes(), 0);
    assert_eq!(node_budget.used_bytes(), 0);
    assert_eq!(
        storage.get_default_record(&key, Timestamp(2)).unwrap(),
        None
    );
}

#[test]
fn active_memtable_charge_tracks_replacement_and_delete_edits() {
    let node_budget = crate::lsm::NodeMemtableBudget::new(1024).unwrap();
    let mut storage = MemtableMvcc::with_memtable_budget(node_budget.clone(), 1024).unwrap();
    let key = encoded_key(3);

    storage
        .publish_mvcc_delta(MvccDelta {
            edits: vec![MvccRecordEdit::PutDefault {
                key: key.clone(),
                start_ts: Timestamp(3),
                row: encoded_row(3, "a longer row value"),
            }],
        })
        .unwrap();
    let original_charge = storage.active_memtable_bytes();
    assert_eq!(node_budget.used_bytes(), original_charge);

    storage
        .publish_mvcc_delta(MvccDelta {
            edits: vec![MvccRecordEdit::PutDefault {
                key: key.clone(),
                start_ts: Timestamp(3),
                row: encoded_row(3, "x"),
            }],
        })
        .unwrap();
    let replacement_charge = storage.active_memtable_bytes();
    assert!(replacement_charge < original_charge);
    assert_eq!(node_budget.used_bytes(), replacement_charge);

    storage
        .publish_mvcc_delta(MvccDelta {
            edits: vec![MvccRecordEdit::DeleteDefault {
                key: key.clone(),
                start_ts: Timestamp(3),
            }],
        })
        .unwrap();
    assert_eq!(storage.active_memtable_bytes(), 0);
    assert_eq!(node_budget.used_bytes(), 0);
    assert_eq!(
        storage.get_default_record(&key, Timestamp(3)).unwrap(),
        None
    );
}

/// Regression: a freeze triggered by a later row edit must retain the
/// earlier status, retry, identity, and frontier transitions for the same
/// serving generation instead of freezing MVCC records alone.
#[test]
fn rollover_keeps_command_metadata_with_its_mvcc_generation() {
    let node_budget = crate::lsm::NodeMemtableBudget::new(4096).unwrap();
    let mut storage = MemtableMvcc::with_memtable_budget(node_budget, 2000).unwrap();
    let identity = TabletStorageIdentity {
        tablet_id: TabletId(1),
        table_id: TableId(1),
        raft_group_id: RaftGroupId(1),
        replica_id: ReplicaId(1),
    };
    let key = encoded_key(31);
    let status = TxnStatusRecord {
        txn_id: TxnId(31),
        start_timestamp: Timestamp(31),
        commit_timestamp: None,
        status: TxnStatus::Pending,
        primary_key: key.clone(),
        participant_tablet_ids: vec![TabletId(1).0],
        last_heartbeat_timestamp: None,
        lease_deadline_ms: None,
    };
    let logical_id = LogicalCommandId {
        client_request_id: ClientRequestId {
            client_id: 31,
            session_epoch: 1,
            request_sequence: 1,
        },
        command_ordinal: 1,
        kind: CommandKind::Prewrite,
    };
    let metadata = CommandGenerationMetadata {
        storage_identity: identity,
        transaction_status_edits: vec![TxnStatusEdit::Put {
            txn_id: status.txn_id,
            status,
        }],
        logical_outcome_edits: vec![LogicalOutcomeEdit::Put {
            id: logical_id,
            outcome: CachedTabletCommandOutcome::Rejected(CachedTabletCommandRejection {
                kind: CachedTabletCommandRejectionKind::WriteConflict,
                reason: "cached conflict".to_string(),
            }),
        }],
        legacy_outcome_edits: vec![LegacyOutcomeEdit::Put {
            client_id: 31,
            last_sequence_applied: 1,
            outcome: CachedTabletCommandOutcome::Applied(CachedTabletCommandResult::Noop),
        }],
        retry_floor_edits: vec![RetryFloorEdit::Advance {
            client_id: 31,
            session_epoch: 1,
            acknowledged_through: 1,
        }],
        frontier: RecoveryFrontier::ReplicatedTablet {
            raft_group_id: RaftGroupId(1),
            replica_id: ReplicaId(1),
            applied_index: 1,
            applied_term: 3,
        },
    };
    let first = MvccDelta::default();
    assert!(
        !storage
            .command_generation_requires_freeze(&first, &metadata)
            .unwrap()
    );
    storage
        .publish_command_generation_with_reservation(first, metadata.clone(), None)
        .unwrap();
    assert!(storage.active_memtable_bytes() > 0);
    assert_eq!(storage.stats().default_versions, 0);
    assert_eq!(
        storage
            .backend
            .active_command_metadata
            .as_ref()
            .unwrap()
            .metadata()
            .frontier,
        RecoveryFrontier::ReplicatedTablet {
            raft_group_id: RaftGroupId(1),
            replica_id: ReplicaId(1),
            applied_index: 1,
            applied_term: 3,
        }
    );
    assert!(storage.publish_mvcc_delta(MvccDelta::default()).is_err());

    let second = MvccDelta {
        edits: vec![MvccRecordEdit::PutDefault {
            key: key.clone(),
            start_ts: Timestamp(31),
            row: encoded_row(31, &"a".repeat(512)),
        }],
    };
    let second_metadata = CommandGenerationMetadata {
        storage_identity: identity,
        transaction_status_edits: Vec::new(),
        logical_outcome_edits: Vec::new(),
        legacy_outcome_edits: Vec::new(),
        retry_floor_edits: Vec::new(),
        frontier: RecoveryFrontier::ReplicatedTablet {
            raft_group_id: RaftGroupId(1),
            replica_id: ReplicaId(1),
            applied_index: 2,
            applied_term: 3,
        },
    };
    let freeze_active = storage
        .command_generation_requires_freeze(&second, &second_metadata)
        .unwrap();
    assert!(!freeze_active);
    storage
        .publish_command_generation_with_reservation(second, second_metadata.clone(), None)
        .unwrap();

    let third = MvccDelta {
        edits: vec![MvccRecordEdit::PutDefault {
            key: encoded_key(32),
            start_ts: Timestamp(32),
            row: encoded_row(32, &"b".repeat(512)),
        }],
    };
    let third_metadata = CommandGenerationMetadata {
        storage_identity: identity,
        transaction_status_edits: Vec::new(),
        logical_outcome_edits: Vec::new(),
        legacy_outcome_edits: Vec::new(),
        retry_floor_edits: Vec::new(),
        frontier: RecoveryFrontier::ReplicatedTablet {
            raft_group_id: RaftGroupId(1),
            replica_id: ReplicaId(1),
            applied_index: 3,
            applied_term: 3,
        },
    };
    let freeze_active = storage
        .command_generation_requires_freeze(&third, &third_metadata)
        .unwrap();
    assert!(freeze_active);
    storage
        .publish_command_generation_with_reservation(third, third_metadata.clone(), None)
        .unwrap();

    let frozen = storage.backend.immutable_memtables.front().unwrap();
    let mut expected_frozen_metadata = metadata.clone();
    expected_frozen_metadata.frontier = second_metadata.frontier;
    assert_eq!(frozen.command_metadata, Some(expected_frozen_metadata));
    assert!(frozen.default.contains_key(&key));
    let frozen_metadata = frozen.command_metadata.as_ref().unwrap();
    assert_eq!(frozen_metadata.storage_identity, identity);
    assert_eq!(
        frozen_metadata.frontier,
        RecoveryFrontier::ReplicatedTablet {
            raft_group_id: RaftGroupId(1),
            replica_id: ReplicaId(1),
            applied_index: 2,
            applied_term: 3,
        }
    );
    assert_eq!(
        storage
            .backend
            .active_command_metadata
            .map(ActiveCommandMetadata::into_metadata),
        Some(third_metadata)
    );
}

#[test]
fn committed_apply_uses_hard_immutable_capacity_after_user_soft_limit() {
    let node_budget = crate::lsm::NodeMemtableBudget::new(4096).unwrap();
    let mut storage = MemtableMvcc::with_memtable_budget(node_budget.clone(), 300).unwrap();
    let value = "v".repeat(64);

    for id in 1..=5 {
        storage
            .publish_mvcc_delta(MvccDelta {
                edits: vec![MvccRecordEdit::PutDefault {
                    key: encoded_key(id),
                    start_ts: Timestamp(id as u64),
                    row: encoded_row(id, &value),
                }],
            })
            .unwrap();
    }

    let pressure = storage.memtable_pressure().unwrap();
    assert_eq!(pressure.immutable_memtable_count, 4);
    assert!(pressure.user_writes_stalled());
    for id in 1..=5 {
        assert!(
            storage
                .get_default_record(&encoded_key(id), Timestamp(id as u64))
                .unwrap()
                .is_some()
        );
    }

    let rejected_key = encoded_key(6);
    let rejected = storage.publish_mvcc_delta(MvccDelta {
        edits: vec![MvccRecordEdit::PutDefault {
            key: rejected_key.clone(),
            start_ts: Timestamp(6),
            row: encoded_row(6, &value),
        }],
    });

    assert!(rejected.is_err());
    assert_eq!(node_budget.used_bytes(), pressure.node_used_bytes);
    assert_eq!(
        storage
            .get_default_record(&rejected_key, Timestamp(6))
            .unwrap(),
        None
    );
}

#[test]
fn retained_proposal_and_progress_capacity_allow_committed_rollover() {
    let node_budget =
        crate::lsm::NodeMemtableBudget::new_with_progress_reserve(4096, 1024).unwrap();
    let mut storage = MemtableMvcc::with_memtable_budget(node_budget.clone(), 300).unwrap();
    let value = "v".repeat(64);
    let first = MvccDelta {
        edits: vec![MvccRecordEdit::PutDefault {
            key: encoded_key(21),
            start_ts: Timestamp(21),
            row: encoded_row(21, &value),
        }],
    };
    let second = MvccDelta {
        edits: vec![MvccRecordEdit::PutDefault {
            key: encoded_key(22),
            start_ts: Timestamp(22),
            row: encoded_row(22, &value),
        }],
    };
    let third = MvccDelta {
        edits: vec![MvccRecordEdit::PutDefault {
            key: encoded_key(23),
            start_ts: Timestamp(23),
            row: encoded_row(23, &value),
        }],
    };
    let fourth = MvccDelta {
        edits: vec![MvccRecordEdit::PutDefault {
            key: encoded_key(24),
            start_ts: Timestamp(24),
            row: encoded_row(24, &value),
        }],
    };

    storage.publish_mvcc_delta(first).unwrap();
    let first_proposal_lease = node_budget
        .reserve(MemoryClass::User, 512)
        .expect("leader admission reserves bytes before proposal");
    let second_proposal_lease = node_budget
        .reserve(MemoryClass::User, 512)
        .expect("the second proposal retains its own capacity before Raft");
    let fill_user_capacity = node_budget
        .reserve(
            MemoryClass::User,
            node_budget.user_limit_bytes() - node_budget.user_used_bytes(),
        )
        .unwrap();

    storage
        .publish_mvcc_delta_with_reservation(second, Some(first_proposal_lease))
        .expect("the first committed entry consumes its retained lease");
    assert_eq!(
        storage
            .memtable_pressure()
            .unwrap()
            .immutable_memtable_count,
        1
    );

    storage
        .publish_mvcc_delta_with_reservation(third, Some(second_proposal_lease))
        .expect("the second already-admitted entry can use hard queue headroom");
    assert_eq!(
        storage
            .memtable_pressure()
            .unwrap()
            .immutable_memtable_count,
        2
    );

    drop(fill_user_capacity);
    let fill_user_capacity = node_budget
        .reserve(
            MemoryClass::User,
            node_budget.user_limit_bytes() - node_budget.user_used_bytes(),
        )
        .unwrap();
    storage
        .publish_mvcc_delta(fourth)
        .expect("follower apply continues through the progress reserve");
    assert_eq!(
        storage
            .memtable_pressure()
            .unwrap()
            .immutable_memtable_count,
        3
    );
    assert!(node_budget.used_bytes() <= node_budget.limit_bytes());
    drop(fill_user_capacity);
}

#[derive(Debug)]
struct FakeImmutableSink {
    failure: std::sync::Mutex<Option<FlushHandoffError>>,
    accepted: std::sync::Mutex<Vec<Arc<ImmutableMemtableGeneration>>>,
}

impl ImmutableMemtableSink for FakeImmutableSink {
    fn try_submit(
        &self,
        generation: Arc<ImmutableMemtableGeneration>,
    ) -> std::result::Result<(), FlushHandoffError> {
        if let Some(error) = self
            .failure
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
        {
            return Err(error);
        }
        self.accepted
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(generation);
        Ok(())
    }
}

#[test]
fn immutable_handoff_does_not_authorize_production_retirement() {
    let budget = crate::lsm::NodeMemtableBudget::new_with_progress_reserve(4096, 1024).unwrap();
    let mut storage = MemtableMvcc::with_memtable_budget(budget.clone(), 300).unwrap();
    let sink = Arc::new(FakeImmutableSink {
        failure: std::sync::Mutex::new(Some(FlushHandoffError::Full)),
        accepted: std::sync::Mutex::new(Vec::new()),
    });
    storage.set_immutable_memtable_sink(sink.clone());
    let value = "v".repeat(64);

    for id in 41..=43 {
        storage
            .publish_mvcc_delta(MvccDelta {
                edits: vec![MvccRecordEdit::PutDefault {
                    key: encoded_key(id),
                    start_ts: Timestamp(id as u64),
                    row: encoded_row(id, &value),
                }],
            })
            .unwrap();
    }

    let pressure = storage.memtable_pressure().unwrap();
    assert_eq!(pressure.immutable_memtable_count, 2);
    assert!(pressure.user_admission_throttled());
    assert!(storage.try_handoff_pending_immutables().is_err());
    let held_bytes = budget.used_bytes();
    let immutable = storage.immutable_memtable_generations();
    assert_eq!(immutable.len(), 2);
    let retired_id = immutable[1].id();
    let retired_bytes = immutable[1].charged_bytes();
    assert!(
        storage
            .retire_immutable_generation_for_test(retired_id)
            .is_err()
    );
    assert_eq!(budget.used_bytes(), held_bytes);
    assert_eq!(
        storage
            .memtable_pressure()
            .unwrap()
            .immutable_memtable_count,
        2
    );

    *sink
        .failure
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
    assert_eq!(storage.try_handoff_pending_immutables().unwrap(), 2);
    assert_eq!(budget.used_bytes(), held_bytes);
    assert_eq!(
        storage
            .memtable_pressure()
            .unwrap()
            .immutable_memtable_count,
        2
    );
    assert_eq!(sink.accepted.lock().unwrap().len(), 2);
    for id in 41..=43 {
        assert!(
            storage
                .get_default_record(&encoded_key(id), Timestamp(id as u64))
                .unwrap()
                .is_some()
        );
    }

    // Queue acceptance leaves the generation readable and charged. The
    // test-only hook exercises retirement mechanics without claiming that
    // this fake handoff is durable.
    for id in 41..=43 {
        assert!(
            storage
                .get_default_record(&encoded_key(id), Timestamp(id as u64))
                .unwrap()
                .is_some()
        );
    }
    assert_eq!(budget.used_bytes(), held_bytes);
    storage
        .retire_immutable_generation_for_test(retired_id)
        .unwrap();
    assert_eq!(budget.used_bytes(), held_bytes - retired_bytes);
    assert_eq!(
        storage
            .memtable_pressure()
            .unwrap()
            .immutable_memtable_count,
        1
    );
    assert!(
        !storage
            .memtable_pressure()
            .unwrap()
            .user_admission_throttled()
    );
    let after_retirement = budget.used_bytes();
    assert!(
        storage
            .retire_immutable_generation_for_test(retired_id)
            .is_err()
    );
    assert_eq!(budget.used_bytes(), after_retirement);
    assert_eq!(
        storage
            .memtable_pressure()
            .unwrap()
            .immutable_memtable_count,
        1
    );
    storage
        .retire_immutable_generation_for_test(immutable[0].id())
        .unwrap();
    assert_eq!(
        storage
            .memtable_pressure()
            .unwrap()
            .immutable_memtable_count,
        0
    );
}

#[test]
fn automatic_freeze_retains_permanent_handoff_failure_for_diagnostics() {
    let budget = crate::lsm::NodeMemtableBudget::new_with_progress_reserve(4096, 1024).unwrap();
    let mut storage = MemtableMvcc::with_memtable_budget(budget, 300).unwrap();
    let sink = Arc::new(FakeImmutableSink {
        failure: std::sync::Mutex::new(Some(FlushHandoffError::Rejected(
            "flush worker rejected generation".to_string(),
        ))),
        accepted: std::sync::Mutex::new(Vec::new()),
    });
    storage.set_immutable_memtable_sink(sink.clone());
    let value = "v".repeat(64);

    for id in 51..=53 {
        storage
            .publish_mvcc_delta(MvccDelta {
                edits: vec![MvccRecordEdit::PutDefault {
                    key: encoded_key(id),
                    start_ts: Timestamp(id as u64),
                    row: encoded_row(id, &value),
                }],
            })
            .expect("asynchronous handoff failure must not reject a valid publication");
    }

    assert_eq!(
        storage.last_flush_handoff_error(),
        Some(FlushHandoffError::Rejected(
            "flush worker rejected generation".to_string()
        ))
    );
    assert!(
        storage
            .get_default_record(&encoded_key(53), Timestamp(53))
            .unwrap()
            .is_some()
    );

    *sink
        .failure
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
    assert_eq!(storage.try_handoff_pending_immutables().unwrap(), 2);
    assert_eq!(storage.last_flush_handoff_error(), None);
}

#[test]
fn deleting_a_frozen_record_does_not_resurface_from_immutable_queue() {
    let node_budget = crate::lsm::NodeMemtableBudget::new(1024).unwrap();
    let mut storage = MemtableMvcc::with_memtable_budget(node_budget, 300).unwrap();
    let value = "v".repeat(64);
    let first_key = encoded_key(11);

    for id in 11..=12 {
        storage
            .publish_mvcc_delta(MvccDelta {
                edits: vec![MvccRecordEdit::PutDefault {
                    key: encoded_key(id),
                    start_ts: Timestamp(id as u64),
                    row: encoded_row(id, &value),
                }],
            })
            .unwrap();
    }

    storage
        .publish_mvcc_delta(MvccDelta {
            edits: vec![MvccRecordEdit::DeleteDefault {
                key: first_key.clone(),
                start_ts: Timestamp(11),
            }],
        })
        .unwrap();

    assert_eq!(
        storage
            .get_default_record(&first_key, Timestamp(11))
            .unwrap(),
        None
    );
    assert!(
        storage
            .memtable_pressure()
            .unwrap()
            .immutable_memtable_count
            >= 1
    );
}

#[test]
fn restored_snapshot_larger_than_active_limit_uses_a_read_only_base() {
    let mut restored = InMemoryMvcc::new();
    for id in 4..7 {
        restored
            .publish_mvcc_delta(MvccDelta {
                edits: vec![MvccRecordEdit::PutDefault {
                    key: encoded_key(id),
                    start_ts: Timestamp(id as u64),
                    row: encoded_row(id, "restored snapshot row"),
                }],
            })
            .unwrap();
    }

    let budget = crate::lsm::NodeMemtableBudget::new(1024).unwrap();
    let mut restored = MemtableMvcc::from_restored(restored, budget.clone(), 200).unwrap();
    let base_bytes = restored.restored_base_bytes();
    assert!(base_bytes > 200);
    assert_eq!(restored.active_memtable_bytes(), 0);
    assert_eq!(budget.used_bytes(), base_bytes);
    for id in 4..7 {
        assert!(
            restored
                .get_default_record(&encoded_key(id), Timestamp(id as u64))
                .unwrap()
                .is_some()
        );
    }

    restored
        .publish_mvcc_delta(MvccDelta {
            edits: vec![MvccRecordEdit::PutDefault {
                key: encoded_key(8),
                start_ts: Timestamp(8),
                row: encoded_row(8, "new active row"),
            }],
        })
        .unwrap();
    assert!(restored.active_memtable_bytes() > 0);
    assert_eq!(
        budget.used_bytes(),
        base_bytes + restored.active_memtable_bytes()
    );
}

#[test]
fn backend_atomic_publish_rejects_invalid_late_edit_without_partial_publication() {
    let first_key = encoded_key(1);
    let second_key = encoded_key(2);

    let mut backend = MemtableMvccBackend::default();

    let delta = MvccDelta {
        edits: vec![
            MvccRecordEdit::PutDefault {
                key: first_key.clone(),
                start_ts: Timestamp(1),
                row: encoded_row(1, "valid"),
            },
            MvccRecordEdit::PutDefault {
                key: second_key,
                start_ts: Timestamp(2),
                row: vec![0xff],
            },
        ],
    };

    let error = backend.publish_atomic(delta).unwrap_err();

    assert!(matches!(error, Error::InvalidArgument(_)));
    assert!(backend.default.is_empty());
    assert!(backend.locks.is_empty());
    assert!(backend.writes.is_empty());
}

#[test]
fn backend_atomic_publish_rejects_duplicate_record_edits_without_mutation() {
    let key = encoded_key(1);

    let mut backend = MemtableMvccBackend::default();

    let delta = MvccDelta {
        edits: vec![
            MvccRecordEdit::PutDefault {
                key: key.clone(),
                start_ts: Timestamp(1),
                row: encoded_row(1, "first"),
            },
            MvccRecordEdit::PutDefault {
                key,
                start_ts: Timestamp(1),
                row: encoded_row(1, "second"),
            },
        ],
    };

    let error = backend.publish_atomic(delta).unwrap_err();

    assert!(matches!(error, Error::InvalidArgument(_)));
    assert!(backend.default.is_empty());
}

#[test]
fn write_cursor_resume_preserves_inclusive_range_edges() {
    let key = encoded_key(1);
    let mut backend = MemtableMvccBackend::default();
    backend.writes.insert(
        key.clone(),
        BTreeMap::from([
            (
                Timestamp(7),
                WriteRecord {
                    start_timestamp: Timestamp(5),
                    commit_timestamp: Timestamp(7),
                    op: WriteKind::Delete,
                },
            ),
            (
                Timestamp(9),
                WriteRecord {
                    start_timestamp: Timestamp(8),
                    commit_timestamp: Timestamp(9),
                    op: WriteKind::Delete,
                },
            ),
        ]),
    );

    let forward = backend
        .write_page(
            &key,
            Included(Timestamp(7)),
            Unbounded,
            Some(Timestamp(6)),
            MvccCursorDirection::Forward,
            1,
        )
        .unwrap();
    assert_eq!(forward.writes[0].0, Timestamp(7));

    let reverse = backend
        .write_page(
            &key,
            Unbounded,
            Included(Timestamp(7)),
            Some(Timestamp(7)),
            MvccCursorDirection::Reverse,
            1,
        )
        .unwrap();
    assert!(reverse.writes.is_empty());
}

/// This catches an in-flight tablet read that silently switches from its
#[test]
fn historical_reads_and_snapshot_pins_span_active_and_multiple_immutables() {
    let budget = crate::lsm::NodeMemtableBudget::new(4096).unwrap();
    let mut storage = MemtableMvcc::with_memtable_budget(budget, 500).unwrap();
    let key = encoded_key(71);
    let rows = [
        encoded_row(71, "history-one"),
        encoded_row(71, "history-two"),
        encoded_row(71, "history-three"),
    ];
    let starts = [Timestamp(1), Timestamp(11), Timestamp(21)];
    let commits = [Timestamp(10), Timestamp(20), Timestamp(30)];
    let first = MvccDelta {
        edits: vec![
            MvccRecordEdit::PutDefault {
                key: key.clone(),
                start_ts: starts[0],
                row: rows[0].clone(),
            },
            MvccRecordEdit::PutWrite {
                key: key.clone(),
                write_ts: commits[0],
                write: WriteRecord {
                    start_timestamp: starts[0],
                    commit_timestamp: commits[0],
                    op: WriteKind::Put,
                },
            },
        ],
    };
    storage.publish_mvcc_delta(first).unwrap();
    let pinned = storage.pin_read_view().unwrap();

    for version in 1..3 {
        storage
            .publish_mvcc_delta(MvccDelta {
                edits: vec![
                    MvccRecordEdit::PutDefault {
                        key: key.clone(),
                        start_ts: starts[version],
                        row: rows[version].clone(),
                    },
                    MvccRecordEdit::PutWrite {
                        key: key.clone(),
                        write_ts: commits[version],
                        write: WriteRecord {
                            start_timestamp: starts[version],
                            commit_timestamp: commits[version],
                            op: WriteKind::Put,
                        },
                    },
                ],
            })
            .unwrap();
    }

    assert_eq!(
        storage
            .memtable_pressure()
            .unwrap()
            .immutable_memtable_count,
        2
    );
    assert_eq!(
        pinned.read(&key, Timestamp(15)).unwrap(),
        Some(rows[0].clone())
    );
    assert_eq!(
        storage.read(&key, Timestamp(15)).unwrap(),
        Some(rows[0].clone())
    );
    assert_eq!(
        storage.read(&key, Timestamp(25)).unwrap(),
        Some(rows[1].clone())
    );
    assert_eq!(
        storage.read(&key, Timestamp(35)).unwrap(),
        Some(rows[2].clone())
    );

    let (pinned_defaults, _, pinned_writes) = pinned
        .capture_snapshot_state()
        .unwrap()
        .into_snapshot_entries();
    assert_eq!(pinned_defaults.len(), 1);
    assert_eq!(pinned_writes.len(), 1);
    assert_eq!(pinned_defaults[0].row, rows[0]);
}

#[test]
fn locks_in_older_immutables_remain_visible_to_intent_reads() {
    let budget = crate::lsm::NodeMemtableBudget::new(2048).unwrap();
    let mut storage = MemtableMvcc::with_memtable_budget(budget, 300).unwrap();
    let key = encoded_key(72);
    let lock = LockRecord {
        txn_id: TxnId(72),
        primary_key: key.clone(),
        start_timestamp: Timestamp(72),
        ttl_ms: 3_000,
        op: WriteKind::Put,
    };
    storage
        .publish_mvcc_delta(MvccDelta {
            edits: vec![MvccRecordEdit::PutLock {
                key: key.clone(),
                lock: lock.clone(),
            }],
        })
        .unwrap();
    storage
        .publish_mvcc_delta(MvccDelta {
            edits: vec![MvccRecordEdit::PutDefault {
                key: encoded_key(73),
                start_ts: Timestamp(73),
                row: encoded_row(73, &"x".repeat(64)),
            }],
        })
        .unwrap();

    assert_eq!(
        storage
            .memtable_pressure()
            .unwrap()
            .immutable_memtable_count,
        1
    );
    assert_eq!(storage.get_lock_record(&key).unwrap(), Some(lock.clone()));
    assert_eq!(
        storage.intent_for_read(&key, Timestamp(80)).unwrap(),
        Some(lock)
    );
    assert_eq!(
        storage
            .scan_intent_page(None, None, None, 16)
            .unwrap()
            .locks
            .len(),
        1
    );
}

/// pinned storage generation to records published after the read began.
#[test]
fn pinned_read_view_keeps_its_generation_after_live_commit() {
    let key = encoded_key(1);
    let before = encoded_row(1, "before");
    let after = encoded_row(1, "after");
    let mut engine = InMemoryMvcc::new();

    engine
        .commit_batch(
            TxnId(1),
            Timestamp(1),
            Timestamp(2),
            &put_batch(key.clone(), before.clone()),
        )
        .unwrap();
    let pinned = engine.pin_read_view().unwrap();

    engine
        .commit_batch(
            TxnId(2),
            Timestamp(3),
            Timestamp(4),
            &put_batch(key.clone(), after.clone()),
        )
        .unwrap();

    assert_eq!(pinned.read(&key, Timestamp(5)).unwrap(), Some(before));
    assert_eq!(engine.read(&key, Timestamp(5)).unwrap(), Some(after));
}

/// Install a valid single-key Put intent for batch atomicity tests.
fn install_test_put_intent(
    engine: &mut InMemoryMvcc,
    txn_id: TxnId,
    start_ts: Timestamp,
    key: &[u8],
    row_id: i64,
) {
    engine
        .prewrite(
            txn_id,
            start_ts,
            key,
            &Mutation::Put(encoded_row(row_id, "intent")),
            key,
            30_000,
        )
        .unwrap();
}

#[test]
fn snapshot_reads_select_latest_visible_version() {
    let key = encoded_key(1);
    let first = encoded_row(1, "first");
    let second = encoded_row(1, "second");
    let mut engine = InMemoryMvcc::new();

    engine
        .commit_batch(
            TxnId(1),
            Timestamp(1),
            Timestamp(2),
            &put_batch(key.clone(), first.clone()),
        )
        .unwrap();

    engine
        .commit_batch(
            TxnId(2),
            Timestamp(3),
            Timestamp(4),
            &put_batch(key.clone(), second.clone()),
        )
        .unwrap();

    assert_eq!(engine.read(&key, Timestamp(1)).unwrap(), None);
    assert_eq!(
        engine.read(&key, Timestamp(2)).unwrap(),
        Some(first.clone())
    );
    assert_eq!(engine.read(&key, Timestamp(3)).unwrap(), Some(first));
    assert_eq!(engine.read(&key, Timestamp(4)).unwrap(), Some(second));
}

#[test]
fn delete_tombstone_hides_only_newer_snapshots() {
    let key = encoded_key(1);
    let row = encoded_row(1, "visible");
    let mut engine = InMemoryMvcc::new();

    engine
        .commit_batch(
            TxnId(1),
            Timestamp(1),
            Timestamp(2),
            &put_batch(key.clone(), row.clone()),
        )
        .unwrap();

    engine
        .commit_batch(
            TxnId(2),
            Timestamp(3),
            Timestamp(4),
            &delete_batch(key.clone()),
        )
        .unwrap();

    assert_eq!(engine.read(&key, Timestamp(3)).unwrap(), Some(row));
    assert_eq!(engine.read(&key, Timestamp(4)).unwrap(), None);
}

#[test]
fn rollback_is_stored_at_start_timestamp_and_skipped_by_reads() {
    let key = encoded_key(1);
    let original = encoded_row(1, "original");
    let delayed = encoded_row(1, "delayed");
    let mut engine = InMemoryMvcc::new();

    engine
        .commit_batch(
            TxnId(1),
            Timestamp(1),
            Timestamp(2),
            &put_batch(key.clone(), original.clone()),
        )
        .unwrap();

    engine
        .backend
        .writes
        .entry(key.clone())
        .or_default()
        .insert(
            Timestamp(3),
            WriteRecord {
                start_timestamp: Timestamp(3),
                commit_timestamp: Timestamp(3),
                op: WriteKind::Rollback,
            },
        );

    assert_eq!(engine.read(&key, Timestamp(3)).unwrap(), Some(original));

    let error = engine
        .commit_batch(
            TxnId(2),
            Timestamp(3),
            Timestamp(5),
            &put_batch(key, delayed),
        )
        .unwrap_err();

    assert!(matches!(error, Error::WriteConflict(_)));
}

/// Protects snapshot boundary semantics while newer rollback records are
/// present in the same key's retained history.
///
/// Realistic bug caught: treating a write committed exactly at the
/// transaction start timestamp as newer, or treating an unrelated rollback
/// marker above that timestamp as a committed write, would reject a valid
/// transaction after the history lookup was narrowed.
#[test]
fn write_history_preflight_preserves_snapshot_boundary_and_ignores_newer_rollbacks() {
    let key = encoded_key(1);
    let mut engine = InMemoryMvcc::new();

    engine
        .commit_batch(
            TxnId(1),
            Timestamp(1),
            Timestamp(2),
            &put_batch(key.clone(), encoded_row(1, "older")),
        )
        .unwrap();
    engine
        .commit_batch(
            TxnId(2),
            Timestamp(6),
            Timestamp(8),
            &put_batch(key.clone(), encoded_row(1, "at-boundary")),
        )
        .unwrap();
    engine
        .backend
        .writes
        .entry(key.clone())
        .or_default()
        .insert(
            Timestamp(9),
            WriteRecord {
                start_timestamp: Timestamp(9),
                commit_timestamp: Timestamp(9),
                op: WriteKind::Rollback,
            },
        );

    engine
        .validate_commit_batch(
            TxnId(3),
            Timestamp(8),
            &put_batch(key, encoded_row(1, "valid-at-boundary")),
        )
        .unwrap();
}

/// Exact intent retries must preserve one lock/default value, and replaying
/// its committed outcome must not create another write record.
///
/// Realistic bug caught: a lookup optimization that loses the transaction's
/// original rollback or commit witness could reject a safe retry or apply
/// the same logical intent twice.
#[test]
fn exact_prewrite_and_intent_commit_replays_are_idempotent() {
    let key = encoded_key(1);
    let row = encoded_row(1, "intent");
    let mutation = Mutation::Put(row.clone());
    let mut engine = InMemoryMvcc::new();

    engine
        .prewrite(TxnId(44), Timestamp(100), &key, &mutation, &key, 3_000)
        .unwrap();
    let prewritten_stats = engine.stats();

    engine
        .prewrite(TxnId(44), Timestamp(100), &key, &mutation, &key, 3_000)
        .unwrap();
    assert_eq!(engine.stats(), prewritten_stats);

    engine
        .commit_intent(TxnId(44), Timestamp(100), Timestamp(110), &key)
        .unwrap();
    engine
        .commit_intent(TxnId(44), Timestamp(100), Timestamp(110), &key)
        .unwrap();

    assert_eq!(engine.read(&key, Timestamp(110)).unwrap(), Some(row));
    assert_eq!(engine.stats().write_records, 1);
    assert_eq!(engine.stats().locks, 0);
}

/// Snapshot recovery must validate every persisted write record before the
/// restored maps become available to normal transaction validation.
///
/// Realistic bug caught: skipping old history in the hot conflict path must
/// not allow malformed write metadata to enter state through a snapshot.
#[test]
fn snapshot_restore_rejects_invalid_write_timestamp_metadata() {
    let key = encoded_key(1);
    let invalid_record = WriteRecord {
        start_timestamp: Timestamp(1),
        commit_timestamp: Timestamp(4),
        op: WriteKind::Put,
    };

    let error = InMemoryMvcc::restore_from_snapshot_entries(
        TableId(1),
        Vec::new(),
        Vec::new(),
        vec![snapshot_proto::WriteEntry {
            key,
            write_timestamp: Some(Timestamp(5).to_proto()),
            record: Some(invalid_record.to_proto().unwrap()),
        }],
    )
    .unwrap_err();

    assert!(matches!(error, Error::CorruptData(_)));
}

#[test]
fn malformed_rollback_timestamp_is_corruption() {
    let key = encoded_key(1);
    let mut engine = InMemoryMvcc::new();

    engine
        .backend
        .writes
        .entry(key.clone())
        .or_default()
        .insert(
            Timestamp(4),
            WriteRecord {
                start_timestamp: Timestamp(3),
                commit_timestamp: Timestamp(4),
                op: WriteKind::Rollback,
            },
        );

    let error = engine.read(&key, Timestamp(4)).unwrap_err();

    assert!(matches!(error, Error::CorruptData(_)));
}

#[test]
fn write_conflict_rejects_entire_batch() {
    let first_key = encoded_key(1);
    let second_key = encoded_key(2);
    let winner = encoded_row(2, "winner");
    let mut engine = InMemoryMvcc::new();

    engine
        .commit_batch(
            TxnId(2),
            Timestamp(4),
            Timestamp(5),
            &put_batch(second_key.clone(), winner.clone()),
        )
        .unwrap();

    let losing_batch = BTreeMap::from([
        (first_key.clone(), Mutation::Put(encoded_row(1, "loser"))),
        (second_key.clone(), Mutation::Put(encoded_row(2, "loser"))),
    ]);

    let error = engine
        .commit_batch(TxnId(1), Timestamp(3), Timestamp(6), &losing_batch)
        .unwrap_err();

    assert!(matches!(error, Error::WriteConflict(_)));
    assert_eq!(engine.read(&first_key, Timestamp(6)).unwrap(), None);
    assert_eq!(
        engine.read(&second_key, Timestamp(6)).unwrap(),
        Some(winner)
    );
}

#[test]
fn visible_lock_causes_retryable_conflict() {
    let key = encoded_key(1);
    let mut engine = InMemoryMvcc::new();

    engine.backend.locks.insert(
        key.clone(),
        LockRecord {
            txn_id: TxnId(9),
            primary_key: key.clone(),
            start_timestamp: Timestamp(5),
            ttl_ms: 3_000,
            op: WriteKind::Put,
        },
    );

    assert_eq!(engine.read(&key, Timestamp(4)).unwrap(), None);

    let error = engine.read(&key, Timestamp(5)).unwrap_err();
    assert!(matches!(error, Error::WriteConflict(_)));
}

#[test]
fn same_transaction_lock_is_removed_after_commit() {
    let key = encoded_key(1);
    let row = encoded_row(1, "value");
    let mut engine = InMemoryMvcc::new();

    engine.backend.locks.insert(
        key.clone(),
        LockRecord {
            txn_id: TxnId(1),
            primary_key: key.clone(),
            start_timestamp: Timestamp(1),
            ttl_ms: 3_000,
            op: WriteKind::Put,
        },
    );

    engine
        .commit_batch(
            TxnId(1),
            Timestamp(1),
            Timestamp(2),
            &put_batch(key.clone(), row.clone()),
        )
        .unwrap();

    assert_eq!(engine.stats().locks, 0);
    assert_eq!(engine.read(&key, Timestamp(2)).unwrap(), Some(row));
}

#[test]
fn scan_is_ordered_and_includes_lock_only_candidates() {
    let first_key = encoded_key(1);
    let second_key = encoded_key(2);
    let third_key = encoded_key(3);
    let first_row = encoded_row(1, "first");
    let third_row = encoded_row(3, "third");
    let mut engine = InMemoryMvcc::new();

    let committed = BTreeMap::from([
        (third_key.clone(), Mutation::Put(third_row.clone())),
        (first_key.clone(), Mutation::Put(first_row.clone())),
    ]);

    engine
        .commit_batch(TxnId(1), Timestamp(1), Timestamp(2), &committed)
        .unwrap();

    assert_eq!(
        engine.scan(None, None, Timestamp(2)).unwrap(),
        vec![
            (first_key.clone(), first_row),
            (third_key.clone(), third_row),
        ]
    );

    engine.backend.locks.insert(
        second_key.clone(),
        LockRecord {
            txn_id: TxnId(2),
            primary_key: second_key,
            start_timestamp: Timestamp(3),
            ttl_ms: 3_000,
            op: WriteKind::Put,
        },
    );

    let error = engine.scan(None, None, Timestamp(3)).unwrap_err();

    assert!(matches!(error, Error::WriteConflict(_)));
}

#[test]
fn scan_respects_half_open_bounds() {
    let first_key = encoded_key(1);
    let second_key = encoded_key(2);
    let third_key = encoded_key(3);
    let mut engine = InMemoryMvcc::new();

    let mutations = BTreeMap::from([
        (first_key, Mutation::Put(encoded_row(1, "first"))),
        (second_key.clone(), Mutation::Put(encoded_row(2, "second"))),
        (third_key.clone(), Mutation::Put(encoded_row(3, "third"))),
    ]);

    engine
        .commit_batch(TxnId(1), Timestamp(1), Timestamp(2), &mutations)
        .unwrap();

    let rows = engine
        .scan(Some(&second_key), Some(&third_key), Timestamp(2))
        .unwrap();

    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, second_key);
}

#[test]
fn scan_rejects_invalid_order() {
    let first_key = encoded_key(1);
    let second_key = encoded_key(2);
    let engine = InMemoryMvcc::new();

    let error = engine
        .scan(Some(&second_key), Some(&first_key), Timestamp(1))
        .unwrap_err();

    assert!(matches!(error, Error::InvalidArgument(_)));

    let error = engine
        .scan(Some(&first_key), Some(&first_key), Timestamp(1))
        .unwrap_err();

    assert!(matches!(error, Error::InvalidArgument(_)));
}

#[test]
fn scan_page_is_ordered_bounded_and_resume_after_is_exclusive() {
    // Regression: page implementations that materialize or resume from an
    // inclusive key duplicate the boundary row and can exceed the caller's
    // row or encoded-byte budget.
    let keys = [
        encoded_key(1),
        encoded_key(2),
        encoded_key(3),
        encoded_key(4),
    ];
    let rows = [
        encoded_row(1, "a"),
        encoded_row(2, "bb"),
        encoded_row(3, "ccc"),
        encoded_row(4, "dddd"),
    ];
    let mutations = keys
        .iter()
        .cloned()
        .zip(rows.iter().cloned())
        .map(|(key, row)| (key, Mutation::Put(row)))
        .collect::<BTreeMap<_, _>>();
    let mut engine = InMemoryMvcc::new();
    engine
        .commit_batch(TxnId(1), Timestamp(1), Timestamp(2), &mutations)
        .unwrap();

    let first = engine
        .scan_page(None, None, None, Timestamp(2), 2, usize::MAX)
        .unwrap();
    assert_eq!(
        first.rows.iter().map(|(key, _)| key).collect::<Vec<_>>(),
        vec![&keys[0], &keys[1]]
    );
    assert!(first.resume_after.is_some());

    let second = engine
        .scan_page(
            None,
            None,
            Some(&first.rows.last().unwrap().0),
            Timestamp(2),
            2,
            usize::MAX,
        )
        .unwrap();
    assert_eq!(
        second.rows.iter().map(|(key, _)| key).collect::<Vec<_>>(),
        vec![&keys[2], &keys[3]]
    );
    assert!(second.resume_after.is_none());

    let byte_budget = keys[0].len() + rows[0].len();
    let byte_page = engine
        .scan_page(None, None, None, Timestamp(2), 10, byte_budget)
        .unwrap();
    assert_eq!(byte_page.rows.len(), 1);
    assert_eq!(
        byte_page.rows[0].0.len() + byte_page.rows[0].1.len(),
        byte_budget
    );
    assert!(byte_page.resume_after.is_some());
}

#[test]
fn scan_does_not_skip_write_keys_when_lock_cursor_runs_ahead() {
    let mut engine = InMemoryMvcc::new();

    let mutations = (1_i64..=200)
        .map(|id| (encoded_key(id), Mutation::Put(encoded_row(id, "committed"))))
        .collect::<BTreeMap<_, _>>();

    engine
        .commit_batch(TxnId(1), Timestamp(1), Timestamp(2), &mutations)
        .unwrap();

    // Keep this future lock beyond the first bounded write-key page. It
    // must remain invisible to this read timestamp without moving the
    // independent write-family cursor past committed rows.
    let future_lock_key = encoded_key(10_000);
    engine.backend.locks.insert(
        future_lock_key.clone(),
        LockRecord {
            txn_id: TxnId(999),
            primary_key: future_lock_key,
            start_timestamp: Timestamp(100),
            ttl_ms: 30_000,
            op: WriteKind::Put,
        },
    );

    let rows = engine.scan(None, None, Timestamp(2)).unwrap();

    assert_eq!(rows.len(), 200);
    assert_eq!(rows.first().unwrap().0, encoded_key(1));
    assert_eq!(rows.last().unwrap().0, encoded_key(200));
}

#[test]
fn foreground_intent_scan_finds_lock_only_keys_and_filters_future_locks() {
    // A visible-row scan omits a newly inserted key until its transaction
    // commits. Foreground range reads need this bounded lock view to avoid
    // returning a silently incomplete result.
    let keys = [encoded_key(1), encoded_key(2), encoded_key(3)];
    let mut engine = InMemoryMvcc::new();
    for (index, (key, start_timestamp)) in keys.iter().zip([3, 4, 9]).enumerate() {
        engine.backend.locks.insert(
            key.clone(),
            LockRecord {
                txn_id: TxnId(index as u64 + 1),
                primary_key: key.clone(),
                start_timestamp: Timestamp(start_timestamp),
                ttl_ms: 1_000,
                op: WriteKind::Put,
            },
        );
    }

    let first = engine
        .scan_conflicting_intents(None, None, None, Timestamp(5), 1, usize::MAX)
        .unwrap();
    assert_eq!(
        first.locks,
        vec![(keys[0].clone(), engine.backend.locks[&keys[0]].clone())]
    );
    assert!(first.has_more);

    let second = engine
        .scan_conflicting_intents(None, None, Some(&keys[0]), Timestamp(5), 1, usize::MAX)
        .unwrap();
    assert_eq!(
        second.locks,
        vec![(keys[1].clone(), engine.backend.locks[&keys[1]].clone())]
    );
    assert!(!second.has_more);

    let error = engine
        .scan_conflicting_intents(None, None, None, Timestamp(5), 1, 1)
        .unwrap_err();
    assert!(matches!(error, Error::InvalidArgument(_)));
}

#[test]
fn malformed_mutation_key_is_rejected() {
    let mut engine = InMemoryMvcc::new();
    let mutations = BTreeMap::from([(vec![0xff], Mutation::Put(encoded_row(1, "value")))]);

    let error = engine
        .commit_batch(TxnId(1), Timestamp(1), Timestamp(2), &mutations)
        .unwrap_err();

    assert!(matches!(error, Error::InvalidArgument(_)));
    assert_eq!(engine.stats(), MvccStats::default());
}

#[test]
fn malformed_put_row_is_rejected() {
    let mut engine = InMemoryMvcc::new();
    let mutations = BTreeMap::from([(encoded_key(1), Mutation::Put(vec![0xff]))]);

    let error = engine
        .commit_batch(TxnId(1), Timestamp(1), Timestamp(2), &mutations)
        .unwrap_err();

    assert!(matches!(error, Error::InvalidArgument(_)));
    assert_eq!(engine.stats(), MvccStats::default());
}

#[test]
fn exact_multi_key_replay_is_idempotent() {
    let first_key = encoded_key(1);
    let second_key = encoded_key(2);
    let mutations = BTreeMap::from([
        (first_key, Mutation::Put(encoded_row(1, "first"))),
        (second_key, Mutation::Put(encoded_row(2, "second"))),
    ]);
    let mut engine = InMemoryMvcc::new();

    assert_eq!(
        engine
            .commit_batch(TxnId(1), Timestamp(1), Timestamp(2), &mutations,)
            .unwrap(),
        2
    );

    assert_eq!(
        engine
            .commit_batch(TxnId(1), Timestamp(1), Timestamp(2), &mutations,)
            .unwrap(),
        2
    );

    assert_eq!(engine.stats().default_versions, 2);
    assert_eq!(engine.stats().write_records, 2);
}

#[test]
fn partial_replay_is_reported_as_corruption() {
    let first_key = encoded_key(1);
    let second_key = encoded_key(2);
    let mutations = BTreeMap::from([
        (first_key, Mutation::Put(encoded_row(1, "first"))),
        (second_key.clone(), Mutation::Put(encoded_row(2, "second"))),
    ]);
    let mut engine = InMemoryMvcc::new();

    engine
        .commit_batch(TxnId(1), Timestamp(1), Timestamp(2), &mutations)
        .unwrap();

    engine
        .backend
        .writes
        .get_mut(&second_key)
        .unwrap()
        .remove(&Timestamp(2));

    let error = engine
        .commit_batch(TxnId(1), Timestamp(1), Timestamp(2), &mutations)
        .unwrap_err();

    assert!(matches!(error, Error::CorruptData(_)));
}

#[test]
fn missing_default_value_is_corruption() {
    let key = encoded_key(1);
    let mut engine = InMemoryMvcc::new();

    engine
        .backend
        .writes
        .entry(key.clone())
        .or_default()
        .insert(
            Timestamp(2),
            WriteRecord {
                start_timestamp: Timestamp(1),
                commit_timestamp: Timestamp(2),
                op: WriteKind::Put,
            },
        );

    let error = engine.read(&key, Timestamp(2)).unwrap_err();

    assert!(matches!(error, Error::CorruptData(_)));
}

#[test]
fn commit_requires_monotonic_nonzero_metadata() {
    let batch = put_batch(encoded_key(1), encoded_row(1, "value"));
    let mut engine = InMemoryMvcc::new();

    assert!(matches!(
        engine
            .commit_batch(TxnId(0), Timestamp(1), Timestamp(2), &batch,)
            .unwrap_err(),
        Error::InvalidArgument(_)
    ));

    assert!(matches!(
        engine
            .commit_batch(TxnId(1), Timestamp(2), Timestamp(2), &batch,)
            .unwrap_err(),
        Error::InvalidArgument(_)
    ));
}

/// Ensures an unresolved lock owned by another transaction is discovered
/// during the mutation-free commit preflight.
///
/// Realistic bug caught:
///
/// Deferring lock validation until MVCC application could leave a durable WAL
/// record for a transaction that must lose to an existing lock owner.
#[test]
fn preflight_rejects_conflicting_lock_without_mutating_state() {
    let key = encoded_key(1);
    let row = encoded_row(1, "pending");
    let mut engine = InMemoryMvcc::new();

    engine.backend.locks.insert(
        key.clone(),
        LockRecord {
            txn_id: TxnId(9),
            primary_key: key.clone(),
            start_timestamp: Timestamp(1),
            ttl_ms: 3_000,
            op: WriteKind::Put,
        },
    );

    let mutations = put_batch(key, row);
    let stats_before = engine.stats();

    let error = engine
        .validate_commit_batch(TxnId(1), Timestamp(1), &mutations)
        .unwrap_err();

    assert!(matches!(error, Error::WriteConflict(_)));
    assert_eq!(engine.stats(), stats_before);
}

/// Ensures a durable rollback marker prevents the corresponding transaction
/// from being accepted during commit preflight.
///
/// Realistic bug caught:
///
/// A delayed commit request could otherwise be appended after recovery had
/// already established that the transaction was rolled back.
#[test]
fn preflight_rejects_transaction_with_rollback_record() {
    let key = encoded_key(1);
    let mut engine = InMemoryMvcc::new();

    engine
        .backend
        .writes
        .entry(key.clone())
        .or_default()
        .insert(
            Timestamp(1),
            WriteRecord {
                start_timestamp: Timestamp(1),
                commit_timestamp: Timestamp(1),
                op: WriteKind::Rollback,
            },
        );

    let mutations = put_batch(key, encoded_row(1, "delayed"));
    let stats_before = engine.stats();

    let error = engine
        .validate_commit_batch(TxnId(1), Timestamp(1), &mutations)
        .unwrap_err();

    assert!(matches!(error, Error::WriteConflict(_)));
    assert_eq!(engine.stats(), stats_before);
}

/// Realistic bug caught: an exact commit replay sees its requested write
/// record and returns success without noticing another durable outcome for
/// the same transaction start timestamp.
#[test]
fn commit_replay_rejects_multiple_durable_outcomes_for_start_timestamp() {
    let key = encoded_key(1);
    let row = encoded_row(1, "committed");
    let mut engine = InMemoryMvcc::new();
    engine
        .prewrite(
            TxnId(44),
            Timestamp(100),
            &key,
            &Mutation::Put(row),
            &key,
            3_000,
        )
        .unwrap();
    engine
        .commit_intent(TxnId(44), Timestamp(100), Timestamp(110), &key)
        .unwrap();

    engine
        .backend
        .writes
        .entry(key.clone())
        .or_default()
        .insert(
            Timestamp(100),
            WriteRecord {
                start_timestamp: Timestamp(100),
                commit_timestamp: Timestamp(100),
                op: WriteKind::Rollback,
            },
        );

    let error = engine
        .commit_intent(TxnId(44), Timestamp(100), Timestamp(110), &key)
        .unwrap_err();
    assert!(matches!(error, Error::CorruptData(_)));
}

#[test]
fn prewrite_batch_leaves_earlier_key_untouched_when_last_key_conflicts() {
    let first_key = encoded_key(1);
    let second_key = encoded_key(2);
    assert!(first_key.as_slice() < second_key.as_slice());

    let mut engine = InMemoryMvcc::new();

    // A separate transaction owns the later key in the ordered batch.
    install_test_put_intent(&mut engine, TxnId(2), Timestamp(20), &second_key, 2);
    let before = engine.stats();

    let mutations = BTreeMap::from([
        (
            first_key.clone(),
            Mutation::Put(encoded_row(1, "must not be installed")),
        ),
        (
            second_key.clone(),
            Mutation::Put(encoded_row(2, "conflicting mutation")),
        ),
    ]);

    let error = engine
        .prewrite_batch(TxnId(1), Timestamp(10), &mutations, &first_key, 30_000)
        .unwrap_err();

    assert!(matches!(error, Error::WriteConflict(_)));
    assert_eq!(engine.stats().default_versions, before.default_versions);
    assert_eq!(engine.stats().locks, before.locks);
    assert_eq!(engine.stats().write_records, before.write_records);
    assert!(!engine.backend.default.contains_key(&first_key));
    assert!(!engine.backend.locks.contains_key(&first_key));
    assert_eq!(
        engine.backend.locks.get(&second_key).unwrap().txn_id,
        TxnId(2)
    );
}

#[test]
fn prewrite_preparation_does_not_publish_before_the_command_boundary() {
    let key = encoded_key(91);
    let mutations = put_batch(key.clone(), encoded_row(91, "prepared"));
    let mut engine = InMemoryMvcc::new();

    let delta = engine
        .prepare_prewrite_batch(TxnId(7), Timestamp(11), &mutations, &key, 30_000)
        .unwrap();

    assert!(!engine.backend.default.contains_key(&key));
    assert!(!engine.backend.locks.contains_key(&key));

    engine.publish_mvcc_delta(delta).unwrap();

    assert!(engine.backend.default.contains_key(&key));
    assert_eq!(engine.backend.locks.get(&key).unwrap().txn_id, TxnId(7));
}

#[test]
fn rollback_preparation_keeps_intent_and_witness_unmodified_until_publish() {
    let key = encoded_key(92);
    let mut engine = InMemoryMvcc::new();
    let mutations = put_batch(key.clone(), encoded_row(92, "rollback"));
    let prewrite = engine
        .prepare_prewrite_batch(TxnId(8), Timestamp(12), &mutations, &key, 30_000)
        .unwrap();
    engine.publish_mvcc_delta(prewrite).unwrap();
    let keys = BTreeSet::from([key.clone()]);

    let rollback = engine
        .prepare_rollback_intents_batch(TxnId(8), Timestamp(12), &keys)
        .unwrap();

    assert!(engine.backend.default.contains_key(&key));
    assert!(engine.backend.locks.contains_key(&key));
    assert!(
        engine
            .backend
            .get_write(&key, Timestamp(12))
            .unwrap()
            .is_none()
    );

    engine.publish_mvcc_delta(rollback).unwrap();

    assert!(!engine.backend.default.contains_key(&key));
    assert!(!engine.backend.locks.contains_key(&key));
    assert_eq!(
        engine
            .backend
            .get_write(&key, Timestamp(12))
            .unwrap()
            .unwrap()
            .op,
        WriteKind::Rollback
    );
}

#[test]
fn commit_intents_batch_leaves_earlier_intent_untouched_when_last_key_conflicts() {
    let first_key = encoded_key(1);
    let second_key = encoded_key(2);
    assert!(first_key.as_slice() < second_key.as_slice());

    let mut engine = InMemoryMvcc::new();
    install_test_put_intent(&mut engine, TxnId(1), Timestamp(10), &first_key, 1);
    install_test_put_intent(&mut engine, TxnId(2), Timestamp(20), &second_key, 2);
    let keys = BTreeSet::from([first_key.clone(), second_key.clone()]);

    let error = engine
        .commit_intents_batch(TxnId(1), Timestamp(10), Timestamp(30), &keys)
        .unwrap_err();

    assert!(matches!(error, Error::WriteConflict(_)));
    assert_eq!(engine.stats().default_versions, 2);
    assert_eq!(engine.stats().locks, 2);
    assert_eq!(engine.stats().write_records, 0);
    assert_eq!(
        engine.backend.locks.get(&first_key).unwrap().txn_id,
        TxnId(1)
    );
    assert_eq!(
        engine.backend.locks.get(&second_key).unwrap().txn_id,
        TxnId(2)
    );
}

#[test]
fn rollback_intents_batch_preserves_another_transactions_lock() {
    let first_key = encoded_key(1);
    let second_key = encoded_key(2);
    assert!(first_key.as_slice() < second_key.as_slice());

    let mut engine = InMemoryMvcc::new();
    install_test_put_intent(&mut engine, TxnId(1), Timestamp(10), &first_key, 1);
    install_test_put_intent(&mut engine, TxnId(2), Timestamp(20), &second_key, 2);
    let keys = BTreeSet::from([first_key.clone(), second_key.clone()]);

    engine
        .rollback_intents_batch(TxnId(1), Timestamp(10), &keys)
        .unwrap();

    assert_eq!(engine.stats().default_versions, 1);
    assert_eq!(engine.stats().locks, 1);
    assert_eq!(engine.stats().write_records, 2);
    assert!(!engine.backend.locks.contains_key(&first_key));
    assert_eq!(
        engine.backend.locks.get(&second_key).unwrap().txn_id,
        TxnId(2)
    );
}
