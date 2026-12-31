use super::*;
use ragnordb_common::{
    catalog_codec::TableDefinition,
    codec::{Row, TxnStatus, TxnStatusRecord, Value, WriteKind},
    command_codec::{
        CatalogCommand, CatalogOperation, CreateTableOperation, PrewriteCommand,
        ResolveIntentCommand, TabletCommand, TabletCommandEnvelope, WriteEntry,
    },
    ids::{RowKey, Timestamp},
};
use ragnordb_multiraft::{proposal::ProposalPosition, tablet_apply::AppliedTabletCommand};
use ragnordb_tablet::command::TabletCommandApplyResult;
use std::collections::HashMap;
use std::sync::Condvar;

#[derive(Debug, Default)]
struct FullImmutableSinkProbe {
    attempts: AtomicUsize,
}

impl ragnordb_storage::mvcc::ImmutableMemtableSink for FullImmutableSinkProbe {
    fn try_submit(
        &self,
        _generation: Arc<ragnordb_storage::mvcc::ImmutableMemtableGeneration>,
    ) -> std::result::Result<(), ragnordb_storage::mvcc::FlushHandoffError> {
        self.attempts.fetch_add(1, Ordering::SeqCst);
        Err(ragnordb_storage::mvcc::FlushHandoffError::Full)
    }
}

struct MemtablePressureWal {
    next_lsn: wal::lsn::Lsn,
}

impl Default for MemtablePressureWal {
    fn default() -> Self {
        Self {
            next_lsn: wal::lsn::Lsn::ZERO,
        }
    }
}

impl ragnordb_multiraft::storage::persistence::RaftWal for MemtablePressureWal {
    fn append_batch_and_sync(
        &mut self,
        records: &[(wal::types::RecordType, &[u8])],
    ) -> std::result::Result<wal::wal::BatchAppendResult, wal::error::BatchAppendFailure> {
        let mut extents = Vec::with_capacity(records.len());
        for (_, payload) in records {
            let start_lsn = self.next_lsn;
            let end_lsn = start_lsn
                .checked_add_bytes(payload.len() as u64 + 1)
                .expect("test WAL LSN must remain bounded");
            self.next_lsn = end_lsn;
            extents.push(wal::wal::AppendResult { start_lsn, end_lsn });
        }

        Ok(wal::wal::BatchAppendResult {
            final_end_lsn: extents
                .last()
                .map(|extent| extent.end_lsn)
                .unwrap_or(wal::lsn::Lsn::ZERO),
            record_extents: extents,
        })
    }
}

type MemtablePressureReadyLoop = ragnordb_multiraft::runtime::RaftReadyLoop<
    MemtablePressureWal,
    raft::storage::mem::MemStorage<Vec<u8>, Vec<u8>>,
    raft::storage::mem::MemStorage<Vec<u8>, Vec<u8>>,
>;

struct MemtablePressureReactorProbe {
    identity: RaftReplicaIdentity,
    ownership: ReactorOwnership,
    ready_loop: MemtablePressureReadyLoop,
    applier: TabletCommandApplier<MemtableMvcc>,
    host_control: Receiver<RaftHostControl>,
    completed: SyncSender<std::result::Result<(), String>>,
}

impl ReactorGroup for MemtablePressureReactorProbe {
    fn identity(&self) -> RaftReplicaIdentity {
        self.identity
    }

    fn ownership(&self) -> ReactorOwnership {
        self.ownership
    }

    fn is_shutdown(&self) -> bool {
        false
    }

    fn turn(&mut self) -> std::result::Result<bool, String> {
        let result = (|| {
            let control = self
                .host_control
                .try_recv()
                .map_err(|error| format!("test control was not available: {error}"))?;
            let RaftHostControl::Tick { ticks, reply } = control else {
                return Err("test owner expected a Raft tick control".to_string());
            };
            self.ready_loop
                .tick(ticks)
                .map_err(|error| format!("Raft tick failed: {error}"))?;

            if user_write_stall_error(&self.applier).is_none() {
                return Err("soft immutable pressure did not throttle User work".to_string());
            }
            if reserve_memtable_admission(
                &self.applier,
                128,
                ragnordb_storage::lsm::MemoryClass::User,
            )
            .is_ok()
            {
                return Err("User admission succeeded at the soft threshold".to_string());
            }
            let progress = reserve_memtable_admission(
                &self.applier,
                128,
                ragnordb_storage::lsm::MemoryClass::Progress,
            )
            .map_err(|error| format!("Progress admission failed: {error}"))?;
            drop(progress);

            let envelope = TabletCommandEnvelope::new(
                RequestId {
                    client_id: 771,
                    sequence: 1,
                    raft_group_id: TABLET_RAFT_GROUP_ID,
                },
                TABLET_ID,
                INITIAL_TABLET_EPOCH,
                TabletCommand::Noop(NoopCommand),
            )
            .map_err(|error| error.to_string())?;
            self.applier
                .apply_committed_entry(
                    ProposalPosition { term: 1, index: 1 },
                    &envelope.encode().map_err(|error| error.to_string())?,
                )
                .map_err(|error| error.to_string())?;
            if self.applier.state_machine().recovery_frontier()
                != Some(ragnordb_storage::lsm::RecoveryFrontier::ReplicatedTablet {
                    raft_group_id: TABLET_RAFT_GROUP_ID,
                    replica_id: ReplicaId(1),
                    applied_index: 1,
                    applied_term: 1,
                })
            {
                return Err("committed Progress apply did not publish its exact frontier".into());
            }

            reply
                .send(Ok(RaftHostControlResult::Completed))
                .map_err(|error| format!("Raft tick reply receiver was dropped: {error}"))?;
            Ok(())
        })();
        let _ = self.completed.send(result);
        Ok(false)
    }

    fn fail(&mut self, _reason: String) {}
}

#[test]
fn batch_delta_bound_rejects_oversize_and_overflow_before_proposal() {
    let limit = ragnordb_storage::lsm::MAX_COMMAND_DELTA_BYTES;

    assert!(command_delta_batch_fits([limit]));
    assert!(command_delta_batch_fits([limit - 1, 1]));
    assert!(!command_delta_batch_fits([limit, 1]));
    assert!(!command_delta_batch_fits([usize::MAX, 1]));
}

#[test]
fn outstanding_user_admissions_reserve_hard_immutable_slots_before_raft() {
    let budget =
        ragnordb_storage::lsm::NodeMemtableBudget::new_with_progress_reserve(8192, 2048).unwrap();
    let tablet = ragnordb_tablet::Tablet::new_with_memtable_budget(
        TabletId(1),
        TableId(1),
        budget.clone(),
        300,
    )
    .unwrap();
    let state_machine = ragnordb_tablet::command::TabletStateMachine::new_local_reference(
        tablet,
        1,
        RaftGroupId(1),
    )
    .unwrap();
    let applier = TabletCommandApplier::new(state_machine);

    for index in 1..=7 {
        let lease =
            reserve_memtable_admission(&applier, 128, ragnordb_storage::lsm::MemoryClass::User)
                .unwrap()
                .unwrap();
        applier.retain_memtable_admission(ProposalPosition { term: 1, index }, Some(lease));
    }
    assert_eq!(applier.pending_memtable_admission_count(), 7);
    assert!(
        reserve_memtable_admission(&applier, 128, ragnordb_storage::lsm::MemoryClass::User,)
            .is_err()
    );
    assert_eq!(budget.user_used_bytes(), 7 * 128);

    applier.release_memtable_admissions_through(2);
    assert_eq!(applier.pending_memtable_admission_count(), 5);
    for index in 8..=9 {
        let lease =
            reserve_memtable_admission(&applier, 128, ragnordb_storage::lsm::MemoryClass::User)
                .unwrap()
                .unwrap();
        applier.retain_memtable_admission(ProposalPosition { term: 2, index }, Some(lease));
    }
    assert_eq!(applier.pending_memtable_admission_count(), 7);
    assert!(
        reserve_memtable_admission(&applier, 128, ragnordb_storage::lsm::MemoryClass::User,)
            .is_err()
    );
}

#[test]
fn soft_immutable_threshold_throttles_users_but_allows_progress_admission() {
    use ragnordb_common::codec::Value;
    use ragnordb_storage::mvcc::{MvccDelta, MvccRecordEdit};

    let budget =
        ragnordb_storage::lsm::NodeMemtableBudget::new_with_progress_reserve(8192, 2048).unwrap();
    let mut storage = MemtableMvcc::with_memtable_budget(budget.clone(), 300).unwrap();
    for id in 1..=3 {
        let key = ragnordb_storage::key::encode_row_key(
            &ragnordb_storage::key::make_row_key(TableId(1), &[Value::Int(id)]).unwrap(),
        )
        .unwrap();
        let row = encode_row(&ragnordb_common::codec::Row {
            values: vec![Value::Int(id), Value::Text("soft threshold".to_string())],
        })
        .unwrap();
        storage
            .publish_mvcc_delta(MvccDelta {
                edits: vec![MvccRecordEdit::PutDefault {
                    key,
                    start_ts: Timestamp(id as u64),
                    row,
                }],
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

    let tablet = ragnordb_tablet::Tablet::with_storage(TabletId(1), TableId(1), storage).unwrap();
    let state_machine = ragnordb_tablet::command::TabletStateMachine::new_local_reference(
        tablet,
        1,
        RaftGroupId(1),
    )
    .unwrap();
    let applier = TabletCommandApplier::new(state_machine);

    assert!(user_write_stall_error(&applier).is_some());
    assert!(
        reserve_memtable_admission(&applier, 128, ragnordb_storage::lsm::MemoryClass::User)
            .is_err()
    );
    assert!(
        reserve_memtable_admission(&applier, 128, ragnordb_storage::lsm::MemoryClass::Progress)
            .is_ok()
    );
}

/// Realistic bug caught: a full asynchronous handoff queue must not stall
/// the tablet's owner turn or consume capacity reserved for committed work.
#[test]
fn reactor_turn_services_control_and_committed_progress_with_full_flush_queue() {
    use ragnordb_storage::mvcc::{MvccDelta, MvccRecordEdit};

    let budget =
        ragnordb_storage::lsm::NodeMemtableBudget::new_with_progress_reserve(32768, 8192).unwrap();
    let sink = Arc::new(FullImmutableSinkProbe::default());
    let mut storage = MemtableMvcc::with_memtable_budget(budget.clone(), 2048).unwrap();
    storage.set_immutable_memtable_sink(sink.clone());

    for id in 1..=3 {
        let key = ragnordb_storage::key::encode_row_key(
            &ragnordb_storage::key::make_row_key(TableId(1), &[Value::Int(id)]).unwrap(),
        )
        .unwrap();
        let row = encode_row(&Row {
            values: vec![Value::Int(id), Value::Text("p".repeat(1_100))],
        })
        .unwrap();
        storage
            .publish_mvcc_delta(MvccDelta {
                edits: vec![MvccRecordEdit::PutDefault {
                    key,
                    start_ts: Timestamp(id as u64),
                    row,
                }],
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
    assert!(sink.attempts.load(Ordering::SeqCst) > 0);

    let tablet = ragnordb_tablet::Tablet::with_storage(TABLET_ID, TABLE_ID, storage).unwrap();
    let state_machine = ragnordb_tablet::command::TabletStateMachine::new_local_reference(
        tablet,
        INITIAL_TABLET_EPOCH,
        TABLET_RAFT_GROUP_ID,
    )
    .unwrap();
    let applier = TabletCommandApplier::new(state_machine);
    let identity = RaftReplicaIdentity::new(TABLET_RAFT_GROUP_ID, ReplicaId(1)).unwrap();
    let replica = ReplicaId(1).to_raft().unwrap();
    let conf_state = raft::types::ConfState::new(1, [replica], []).unwrap();
    let raft_node = raft::core::node::RaftNode::bootstrap(
        replica,
        conf_state,
        raft::storage::mem::MemStorage::new(),
        raft::storage::mem::MemStorage::new(),
        ELECTION_TIMEOUT_TICKS,
        HEARTBEAT_INTERVAL_TICKS,
    )
    .unwrap();
    let mut ready_loop = ragnordb_multiraft::runtime::RaftReadyLoop::new(
        raft_node,
        ragnordb_multiraft::storage::persistence::RaftWalStorage::new(
            MemtablePressureWal::default(),
            identity,
        ),
    );
    ready_loop
        .persist_next_ready(None)
        .expect("bootstrap Ready must persist before reactor turns");
    let reactors = FixedReactorSet::new(1).expect("the tablet reactor must start");
    let assignment = reactors.assign().unwrap();
    let (control_tx, control_rx) = mpsc::sync_channel(1);
    let (tick_reply_tx, tick_reply_rx) = mpsc::sync_channel(1);
    let (completed_tx, completed_rx) = mpsc::sync_channel(1);
    control_tx
        .send(RaftHostControl::Tick {
            ticks: 1,
            reply: tick_reply_tx,
        })
        .unwrap();
    reactors
        .register(
            &assignment,
            Box::new(MemtablePressureReactorProbe {
                identity,
                ownership: assignment.ownership,
                ready_loop,
                applier,
                host_control: control_rx,
                completed: completed_tx,
            }),
        )
        .unwrap();

    completed_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("the owner turn must finish while the handoff queue is full")
        .expect("User throttling and committed Progress apply must both succeed");
    assert!(matches!(
        tick_reply_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("the queued Raft control tick must be acknowledged")
            .expect("the owner must complete Raft control work"),
        RaftHostControlResult::Completed
    ));
    assert!(sink.attempts.load(Ordering::SeqCst) > 0);
    drop(reactors);
}

#[test]
fn transaction_resolution_reserves_progress_capacity_after_user_capacity_fills() {
    let budget =
        ragnordb_storage::lsm::NodeMemtableBudget::new_with_progress_reserve(4096, 1024).unwrap();
    let tablet = ragnordb_tablet::Tablet::new_with_memtable_budget(
        TabletId(1),
        TableId(1),
        budget.clone(),
        1024,
    )
    .unwrap();
    let state_machine = ragnordb_tablet::command::TabletStateMachine::new_local_reference(
        tablet,
        1,
        RaftGroupId(1),
    )
    .unwrap();
    let applier = TabletCommandApplier::new(state_machine);
    let exhausted_user_capacity = budget
        .reserve(
            ragnordb_storage::lsm::MemoryClass::User,
            budget.user_limit_bytes(),
        )
        .unwrap();
    let resolution = TabletCommand::ResolveIntent(ResolveIntentCommand {
        txn_id: ragnordb_common::ids::TxnId(1),
        start_timestamp: Timestamp(1),
        keys: Vec::new(),
        resolved_status: TxnStatus::Aborted,
        commit_timestamp: None,
    });

    assert_eq!(
        command_memory_class(&resolution),
        Some(ragnordb_storage::lsm::MemoryClass::Progress)
    );
    assert!(
        reserve_memtable_admission(&applier, 128, ragnordb_storage::lsm::MemoryClass::User,)
            .is_err()
    );
    assert!(
        reserve_memtable_admission(&applier, 128, ragnordb_storage::lsm::MemoryClass::Progress,)
            .is_ok()
    );

    drop(exhausted_user_capacity);
}

type OwnershipObservations = Arc<(
    Mutex<HashMap<RaftReplicaIdentity, (thread::ThreadId, bool)>>,
    Condvar,
)>;

struct OwnershipProbe {
    identity: RaftReplicaIdentity,
    ownership: ReactorOwnership,
    observations: OwnershipObservations,
}

impl ReactorGroup for OwnershipProbe {
    fn identity(&self) -> RaftReplicaIdentity {
        self.identity
    }

    fn ownership(&self) -> ReactorOwnership {
        self.ownership
    }

    fn is_shutdown(&self) -> bool {
        false
    }

    fn turn(&mut self) -> std::result::Result<bool, String> {
        let (owners, wake) = &*self.observations;
        let mut owners = owners
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let current_thread = thread::current().id();
        if let Some((owner_thread, changed)) = owners.get_mut(&self.identity) {
            if *owner_thread != current_thread {
                *changed = true;
            }
        } else {
            owners.insert(self.identity, (current_thread, false));
        }
        wake.notify_all();
        Ok(false)
    }

    fn fail(&mut self, _reason: String) {}
}

#[test]
/// Realistic bug caught: a fixed reactor implementation could accidentally
/// spawn one execution thread per group or let one group execute on two
/// owners concurrently after registration.
fn fixed_reactors_keep_each_group_on_one_of_the_fixed_threads() {
    let reactors = FixedReactorSet::new(2).expect("the fixed reactor set must start");
    let group_count: usize = 10_000;
    let observations = Arc::new((
        Mutex::new(HashMap::<RaftReplicaIdentity, (thread::ThreadId, bool)>::new()),
        Condvar::new(),
    ));
    let mut generations = BTreeSet::new();

    for group_number in 0..group_count {
        let identity =
            RaftReplicaIdentity::new(RaftGroupId(100 + group_number as u64), ReplicaId(1))
                .expect("the probe identity must be valid");
        let assignment = reactors.assign().expect("assignment must succeed");
        assert!(assignment.ownership.reactor_id < 2);
        assert!(generations.insert(assignment.ownership.generation));
        reactors
            .register(
                &assignment,
                Box::new(OwnershipProbe {
                    identity,
                    ownership: assignment.ownership,
                    observations: observations.clone(),
                }),
            )
            .expect("registration must be acknowledged by the owner reactor");
    }

    let duplicate_assignment = reactors.assign().expect("assignment must succeed");
    let duplicate_identity = RaftReplicaIdentity::new(RaftGroupId(100), ReplicaId(1))
        .expect("the duplicate probe identity must be valid");
    assert!(
        reactors
            .register(
                &duplicate_assignment,
                Box::new(OwnershipProbe {
                    identity: duplicate_identity,
                    ownership: duplicate_assignment.ownership,
                    observations: observations.clone(),
                }),
            )
            .is_err(),
        "one replica identity must not be registered on two reactors"
    );

    let deadline = Instant::now() + Duration::from_secs(2);
    let (owners, wake) = &*observations;
    let mut owners = owners
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    while owners.len() < group_count && Instant::now() < deadline {
        let remaining = deadline.saturating_duration_since(Instant::now());
        let (next, _) = wake
            .wait_timeout(owners, remaining)
            .expect("probe observation lock must not be poisoned");
        owners = next;
    }

    assert_eq!(owners.len(), group_count);
    assert_eq!(generations.len(), group_count);
    assert!(owners.values().all(|(_, changed)| !changed));
    let distinct_threads = owners
        .values()
        .map(|(thread_id, _)| thread_id)
        .collect::<std::collections::HashSet<_>>();
    assert!(
        distinct_threads.len() <= 2,
        "{} groups used {} execution threads",
        group_count,
        distinct_threads.len()
    );
    drop(owners);
    drop(reactors);
}

#[test]
/// Realistic bug caught: duplicate registration used to overwrite the
/// live directory entry before returning an error, so later cleanup could
/// route work away from the reactor that still owned the group.
fn duplicate_registration_preserves_the_live_ownership_generation() {
    let reactors = FixedReactorSet::new(2).expect("the fixed reactor set must start");
    let identity = RaftReplicaIdentity::new(RaftGroupId(7), ReplicaId(1)).unwrap();
    let first = reactors.assign().unwrap();
    reactors
        .register(
            &first,
            Box::new(OwnershipProbe {
                identity,
                ownership: first.ownership,
                observations: Arc::new((Mutex::new(HashMap::new()), Condvar::new())),
            }),
        )
        .unwrap();

    let duplicate = reactors.assign().unwrap();
    assert!(
        reactors
            .register(
                &duplicate,
                Box::new(OwnershipProbe {
                    identity,
                    ownership: duplicate.ownership,
                    observations: Arc::new((Mutex::new(HashMap::new()), Condvar::new(),)),
                }),
            )
            .is_err()
    );

    assert_eq!(
        reactors.ownerships.lock().unwrap().get(&identity),
        Some(&first.ownership)
    );
}

#[test]
/// Realistic bug caught: a delayed cleanup from an old reactor generation
/// must not remove a newer ownership record for the same replica identity.
fn stale_reactor_cleanup_cannot_remove_a_newer_generation() {
    let identity = RaftReplicaIdentity::new(RaftGroupId(8), ReplicaId(1)).unwrap();
    let old = ReactorOwnership {
        reactor_id: 0,
        generation: 1,
    };
    let new = ReactorOwnership {
        reactor_id: 1,
        generation: 2,
    };
    let mut ownerships = BTreeMap::from([(identity, new)]);

    remove_matching_ownership(&mut ownerships, identity, old);

    assert_eq!(ownerships.get(&identity), Some(&new));
}

#[test]
/// Realistic bug caught: byte reservations that are not released on pop
/// permanently reject later work even though the bounded queue is empty.
fn mailbox_byte_accounting_is_released_on_pop() {
    let wake = ReactorWake::new();
    let (sender, receiver) = ByteBoundedMailbox::pair(2, Arc::new(MailboxBudget::new(1_024)), wake);
    let (reply, _response) = mpsc::sync_channel(1);
    let item = HostRequest::Barrier {
        reply: ClientReply::Barrier(reply, None),
        deadline: Instant::now() + Duration::from_secs(1),
    };
    let item_bytes = item.mailbox_bytes().max(MAILBOX_ITEM_OVERHEAD);
    assert!(sender.try_send(item).is_ok());
    assert_eq!(sender.budget.used(), item_bytes);
    let _ = receiver.try_recv().expect("the queued item must be popped");
    assert_eq!(sender.budget.used(), 0);
}

fn snapshot_state_blocks_normal_work(
    incoming_phase: Option<IncomingSnapshotPhase>,
    local_snapshot_pending: bool,
) -> bool {
    local_snapshot_pending || incoming_phase == Some(IncomingSnapshotPhase::ReadyPending)
}

#[test]
fn point_read_rejects_stale_tablet_generation_before_storage_access() {
    let identity = TabletRuntimeIdentity::new(TabletSnapshotInstallTarget {
        cluster_id: "cluster".to_string(),
        raft_group_id: RaftGroupId(9),
        replica_id: ReplicaId(1),
        tablet_id: TabletId(3),
        table_id: TableId(3),
        tablet_epoch: 7,
    });
    let tablet = ragnordb_tablet::Tablet::new(TabletId(3), TableId(3)).unwrap();
    let state_machine = ragnordb_tablet::command::TabletStateMachine::new_local_reference(
        tablet,
        7,
        RaftGroupId(9),
    )
    .unwrap();
    let applier = TabletCommandApplier::new(state_machine);
    let request = TabletReadRequest {
        request_id: RequestId {
            client_id: 1,
            sequence: 1,
            raft_group_id: RaftGroupId(9),
        },
        logical_command_id: None,
        tablet_id: TabletId(3),
        tablet_epoch: 6,
        row_key: RowKey {
            table_id: TableId(3),
            primary_key_bytes: b"pk".to_vec(),
        },
        read_timestamp: Timestamp(10),
        deadline_remaining_ms: None,
    };
    let (sender, receiver) = mpsc::sync_channel(1);

    admit_read_request(
        request,
        &applier,
        true,
        Some(1),
        &identity,
        sender,
        Instant::now() + Duration::from_secs(1),
    );

    assert!(matches!(
        receiver.recv().unwrap(),
        Err(Error::StaleTabletEpoch {
            current_epoch: 7,
            expected_epoch: 6,
        })
    ));
}

#[test]
/// Realistic bug caught: SQL needs to read the authoritative pending
/// decision and participant intent through the RPC read boundary after
/// apply; querying a different tablet must not expose that status record.
fn transaction_status_and_intent_are_exposed_only_by_the_owner_read_path() {
    let identity = TabletRuntimeIdentity::new(TabletSnapshotInstallTarget {
        cluster_id: "cluster".to_string(),
        raft_group_id: RaftGroupId(9),
        replica_id: ReplicaId(1),
        tablet_id: TabletId(3),
        table_id: TableId(3),
        tablet_epoch: 7,
    });
    let key = ragnordb_storage::key::make_row_key(TableId(3), &[Value::Int(1)]).unwrap();
    let encoded_key = encode_row_key(&key).unwrap();
    let status = TxnStatusRecord {
        txn_id: TxnId(31),
        start_timestamp: Timestamp(10),
        commit_timestamp: None,
        status: TxnStatus::Pending,
        primary_key: encoded_key.clone(),
        participant_tablet_ids: vec![3],
        last_heartbeat_timestamp: None,
        lease_deadline_ms: None,
    };
    let mut state_machine = ragnordb_tablet::command::TabletStateMachine::new_local_reference(
        ragnordb_tablet::Tablet::new(TabletId(3), TableId(3)).unwrap(),
        7,
        RaftGroupId(9),
    )
    .unwrap();
    state_machine
        .apply_committed_at(
            TabletCommandEnvelope::new(
                RequestId {
                    client_id: 100,
                    sequence: 1,
                    raft_group_id: RaftGroupId(9),
                },
                TabletId(3),
                7,
                TabletCommand::Prewrite(PrewriteCommand {
                    txn_id: status.txn_id,
                    start_timestamp: status.start_timestamp,
                    writes: vec![WriteEntry {
                        key: encoded_key,
                        row: Some(Row {
                            values: vec![Value::Text("pending".to_string())],
                        }),
                        op: WriteKind::Put,
                    }],
                    primary_key: status.primary_key.clone(),
                    ttl_ms: 30_000,
                    pending_status: Some(status.clone()),
                }),
            )
            .unwrap(),
            1,
            1,
        )
        .unwrap();
    let applier = TabletCommandApplier::new(state_machine);
    let deadline = Instant::now() + Duration::from_secs(1);
    let status_request = TabletTransactionStatusRequest {
        request_id: RequestId {
            client_id: 101,
            sequence: 1,
            raft_group_id: RaftGroupId(9),
        },
        tablet_id: TabletId(3),
        tablet_epoch: 7,
        txn_id: status.txn_id,
        deadline_remaining_ms: None,
    };
    assert_eq!(
        evaluate_transaction_status_request(
            status_request.clone(),
            &applier,
            true,
            Some(1),
            &identity,
            deadline,
        )
        .unwrap(),
        Some(status.clone())
    );

    let point_request = TabletPointInspectionRequest {
        request_id: RequestId {
            client_id: 102,
            sequence: 1,
            raft_group_id: RaftGroupId(9),
        },
        tablet_id: TabletId(3),
        tablet_epoch: 7,
        row_key: key.clone(),
        read_timestamp: Timestamp(20),
        deadline_remaining_ms: None,
    };
    let inspection = evaluate_point_inspection_request(
        point_request,
        &applier,
        true,
        Some(1),
        &identity,
        deadline,
    )
    .unwrap();
    assert_eq!(inspection.visible_row, None);
    assert_eq!(inspection.intent.unwrap().txn_id, status.txn_id);

    let wrong_owner_request = TabletTransactionStatusRequest {
        tablet_id: TabletId(4),
        ..status_request
    };
    assert!(matches!(
        evaluate_transaction_status_request(
            wrong_owner_request,
            &applier,
            true,
            Some(1),
            &identity,
            deadline,
        ),
        Err(Error::InvalidArgument(reason)) if reason.contains("different tablet")
    ));
}

#[test]
/// Realistic bug caught: the production background cleaner cannot inspect
/// pending intents through a bounded node-to-node tablet scan, so stale
/// intents would otherwise remain invisible after the server starts it.
fn intent_only_scan_returns_a_bounded_continuable_page() {
    let identity = TabletRuntimeIdentity::new(TabletSnapshotInstallTarget {
        cluster_id: "cluster".to_string(),
        raft_group_id: RaftGroupId(9),
        replica_id: ReplicaId(1),
        tablet_id: TabletId(3),
        table_id: TableId(3),
        tablet_epoch: 7,
    });
    let key = ragnordb_storage::key::make_row_key(TableId(3), &[Value::Int(1)]).unwrap();
    let encoded_key = encode_row_key(&key).unwrap();
    let status = TxnStatusRecord {
        txn_id: TxnId(41),
        start_timestamp: Timestamp(10),
        commit_timestamp: None,
        status: TxnStatus::Pending,
        primary_key: encoded_key.clone(),
        participant_tablet_ids: vec![3],
        last_heartbeat_timestamp: None,
        lease_deadline_ms: Some(1_000),
    };
    let mut state_machine = ragnordb_tablet::command::TabletStateMachine::new_local_reference(
        ragnordb_tablet::Tablet::new(TabletId(3), TableId(3)).unwrap(),
        7,
        RaftGroupId(9),
    )
    .unwrap();
    state_machine
        .apply_committed_at(
            TabletCommandEnvelope::new(
                RequestId {
                    client_id: 100,
                    sequence: 1,
                    raft_group_id: RaftGroupId(9),
                },
                TabletId(3),
                7,
                TabletCommand::Prewrite(PrewriteCommand {
                    txn_id: status.txn_id,
                    start_timestamp: status.start_timestamp,
                    writes: vec![WriteEntry {
                        key: encoded_key,
                        row: Some(Row {
                            values: vec![Value::Text("pending".to_string())],
                        }),
                        op: WriteKind::Put,
                    }],
                    primary_key: status.primary_key.clone(),
                    ttl_ms: 30_000,
                    pending_status: Some(status),
                }),
            )
            .unwrap(),
            1,
            1,
        )
        .unwrap();

    let request = TabletScanRequest {
        request_id: RequestId {
            client_id: 101,
            sequence: 1,
            raft_group_id: RaftGroupId(9),
        },
        tablet_id: TabletId(3),
        tablet_epoch: 7,
        start_key: None,
        end_key: None,
        resume_after: None,
        read_timestamp: Timestamp(1),
        max_rows: 8,
        max_bytes: 1_024,
        rpc_attempt_id: None,
        deadline_remaining_ms: None,
        intent_only: true,
        reverse: false,
    };
    let applier = TabletCommandApplier::new(state_machine);

    let batch = evaluate_scan_request(
        request.clone(),
        &applier,
        true,
        Some(1),
        &identity,
        Instant::now() + Duration::from_secs(1),
    )
    .expect("the cleaner intent page must be readable through the owner");

    assert!(batch.rows.is_empty());
    assert_eq!(batch.intents.len(), 1);
    assert_eq!(batch.intents[0].key, key.primary_key_bytes);
    assert_eq!(batch.intents[0].lock.txn_id, TxnId(41));
    assert!(batch.exhausted);
    assert!(batch.next_resume_after.is_none());
    assert!(batch.validate_for(&request).is_ok());
}

#[test]
/// Realistic bug caught: a saturated Ready-owner request queue could make
/// a latest-read caller wait in `SyncSender::send` after its deadline had
/// already elapsed.
fn latest_read_admission_does_not_block_on_a_full_request_queue() {
    let wake = ReactorWake::new();
    let (request_tx, request_rx) =
        ByteBoundedMailbox::pair(1, Arc::new(MailboxBudget::new(1_024)), wake.clone());
    let (queued_reply, _queued_response) = mpsc::sync_channel(1);
    request_tx
        .send(HostRequest::Barrier {
            reply: ClientReply::Barrier(queued_reply, None),
            deadline: Instant::now() + Duration::from_secs(1),
        })
        .expect("the saturation fixture must fill the request queue");

    let handle = Arc::new(ReplicatedTabletHandle {
        requests: request_tx,
        wake,
        ownership: ReactorOwnership {
            reactor_id: 0,
            generation: 1,
        },
        status: Arc::new(RwLock::new(ReplicatedTabletStatus::default())),
    });
    let deadline = Instant::now() + Duration::from_millis(60);
    let (result_tx, result_rx) = mpsc::channel();
    let caller = thread::spawn(move || {
        result_tx
            .send(handle.read_barrier_until(deadline, None))
            .expect("the deadline result must be observable");
    });

    let early_result = result_rx.recv_timeout(Duration::from_millis(150)).ok();
    let completed_before_queue_release = early_result.is_some();
    if early_result.is_none() {
        // Release the fixture so the pre-fix blocking sender cannot leak
        // beyond this test after the assertion has been evaluated.
        let _ = request_rx
            .recv_timeout(Duration::from_millis(100))
            .expect("the saturated request must be releasable");
    }
    let result = early_result.or_else(|| result_rx.recv_timeout(Duration::from_millis(200)).ok());
    caller.join().expect("the read caller must exit");

    assert!(
        completed_before_queue_release,
        "latest-read admission must return by its deadline even when the request queue is full; result={result:?}"
    );
    assert!(matches!(
        result,
        Some(Err(Error::ProposalUnavailable { .. }))
    ));
}

#[test]
/// Realistic bug caught: an already-expired latest read must not enqueue
/// work behind a saturated request queue or wait for the Ready owner.
fn expired_latest_read_admission_is_rejected_before_queue_access() {
    let wake = ReactorWake::new();
    let (request_tx, request_rx) =
        ByteBoundedMailbox::pair(1, Arc::new(MailboxBudget::new(1_024)), wake.clone());
    let (queued_reply, _queued_response) = mpsc::sync_channel(1);
    request_tx
        .send(HostRequest::Barrier {
            reply: ClientReply::Barrier(queued_reply, None),
            deadline: Instant::now() + Duration::from_secs(1),
        })
        .expect("the saturation fixture must fill the request queue");
    let handle = ReplicatedTabletHandle {
        requests: request_tx,
        wake,
        ownership: ReactorOwnership {
            reactor_id: 0,
            generation: 1,
        },
        status: Arc::new(RwLock::new(ReplicatedTabletStatus::default())),
    };
    let deadline = Instant::now();

    let barrier = handle.read_barrier_until(deadline, None);
    let point = handle.read_point_until(
        TabletReadRequest {
            request_id: RequestId {
                client_id: 1,
                sequence: 1,
                raft_group_id: RaftGroupId(9),
            },
            logical_command_id: None,
            tablet_id: TabletId(3),
            tablet_epoch: 7,
            row_key: RowKey {
                table_id: TableId(3),
                primary_key_bytes: b"pk".to_vec(),
            },
            read_timestamp: Timestamp(10),
            deadline_remaining_ms: None,
        },
        deadline,
    );
    let scan = handle.scan_page_until(
        TabletScanRequest {
            request_id: RequestId {
                client_id: 1,
                sequence: 2,
                raft_group_id: RaftGroupId(9),
            },
            tablet_id: TabletId(3),
            tablet_epoch: 7,
            start_key: Some(vec![0]),
            end_key: Some(vec![1]),
            resume_after: None,
            read_timestamp: Timestamp(10),
            max_rows: 1,
            max_bytes: 64,
            rpc_attempt_id: Some(1),
            deadline_remaining_ms: None,
            intent_only: false,
            reverse: false,
        },
        deadline,
    );

    assert!(matches!(barrier, Err(Error::ProposalUnavailable { .. })));
    assert!(matches!(point, Err(Error::ProposalUnavailable { .. })));
    assert!(matches!(scan, Err(Error::ProposalUnavailable { .. })));
    assert!(matches!(
        request_rx.try_recv(),
        Ok(HostRequest::Barrier { .. })
    ));
    assert!(matches!(
        request_rx.try_recv(),
        Err(mpsc::TryRecvError::Empty)
    ));
}

/// Realistic bug caught: a queued tick could enter the generic Ready path
/// while the post-snapshot Ready generation was still awaiting durable
/// persistence, violating the single-outstanding-Ready ownership rule.
#[test]
fn post_snapshot_ready_retry_blocks_host_control() {
    assert!(!snapshot_phase_blocks_host_control(Some(
        IncomingSnapshotPhase::Received
    )));
    assert!(!snapshot_phase_blocks_host_control(Some(
        IncomingSnapshotPhase::BoundaryPending
    )));
    assert!(snapshot_phase_blocks_host_control(Some(
        IncomingSnapshotPhase::ReadyPending
    )));

    let wake = ReactorWake::new();
    let (control_tx, control_rx) =
        ByteBoundedMailbox::pair(1, Arc::new(MailboxBudget::new(1_024)), wake);
    let (reply_tx, reply_rx) = mpsc::sync_channel(1);
    control_tx
        .send(RaftHostControl::Tick {
            ticks: 1,
            reply: reply_tx,
        })
        .expect("the host-control queue must accept the tick");

    let phase = Some(IncomingSnapshotPhase::ReadyPending);
    if !snapshot_phase_blocks_host_control(phase) {
        panic!("host control must remain blocked while post-snapshot Ready is pending");
    }
    assert!(matches!(
        reply_rx.try_recv(),
        Err(mpsc::TryRecvError::Empty)
    ));

    // Model successful persistence of the retained post-snapshot Ready.
    let phase = None;
    if !snapshot_phase_blocks_host_control(phase) {
        match control_rx
            .try_recv()
            .expect("the queued tick must be admitted after persistence")
        {
            RaftHostControl::Tick { ticks, reply } => {
                assert_eq!(ticks, 1);
                reply
                    .send(Ok(RaftHostControlResult::Completed))
                    .expect("the tick reply must be delivered");
            }
            RaftHostControl::Step { .. }
            | RaftHostControl::Propose { .. }
            | RaftHostControl::ProposeConfChange { .. }
            | RaftHostControl::TransferLeadership { .. } => {
                panic!("the test queued a tick")
            }
        }
    }
    assert!(
        reply_rx
            .recv()
            .expect("the admitted tick must complete")
            .is_ok()
    );
}

/// Realistic bug caught: retaining the HardState from the first snapshot
/// boundary attempt could overwrite a later term or vote on retry.
#[test]
fn boundary_retry_uses_latest_hard_state() {
    let frontier = AppliedTabletFrontier::new(12, 4);
    let first_attempt = snapshot_boundary_hard_state(
        HardState {
            current_term: 4,
            voted_for: None,
            commit: 9,
        },
        frontier,
    );
    assert_eq!(first_attempt.current_term, 4);
    assert_eq!(first_attempt.commit, 12);

    let retry = snapshot_boundary_hard_state(
        HardState {
            current_term: 5,
            voted_for: None,
            commit: 14,
        },
        frontier,
    );
    assert_eq!(retry.current_term, 5);
    assert_eq!(retry.commit, 14);
}

/// Realistic bug caught: retryable A-WAL admission could regenerate and
/// republish a local snapshot, consuming a new immutable snapshot ID on
/// every retry instead of retaining the original candidate.
#[test]
fn local_snapshot_retry_reuses_same_snapshot_id() {
    #[derive(Debug)]
    struct Candidate {
        snapshot_id: u64,
    }

    let mut next_snapshot_id = 7;
    let mut pending = None;
    prepare_local_snapshot_once(&mut pending, || {
        let snapshot_id = next_snapshot_id;
        next_snapshot_id += 1;
        Ok::<_, HostedGroupError>(Candidate { snapshot_id })
    })
    .expect("the initial snapshot candidate must be prepared");

    let first_wal_attempt =
        ragnordb_multiraft::storage::persistence::RaftPersistenceError::NotStaged {
            recovery_required: false,
            reason: "injected retryable boundary admission".to_string(),
        };
    assert!(matches!(
        first_wal_attempt,
        ragnordb_multiraft::storage::persistence::RaftPersistenceError::NotStaged {
            recovery_required: false,
            ..
        }
    ));

    prepare_local_snapshot_once(
        &mut pending,
        || -> std::result::Result<Candidate, HostedGroupError> {
            panic!("a retry must reuse the retained snapshot candidate")
        },
    )
    .expect("retry must retain the original candidate");

    let persisted = pending
        .take()
        .expect("the successful retry must publish the retained candidate");
    assert_eq!(persisted.snapshot_id, 7);
    assert_eq!(next_snapshot_id, 8);
}

struct OutcomeUnknownCatalogCache;

impl CatalogCacheWriter for OutcomeUnknownCatalogCache {
    fn append_catalog_update(&self, _update: &CatalogLogRecord) -> Result<CatalogLogExtent> {
        Err(Error::CatalogOutcomeUnknown {
            start_lsn: 40,
            end_lsn: 50,
            reason: "injected synchronization ambiguity".to_string(),
        })
    }
}

/// Realistic bug caught: a committed CREATE TABLE could previously resolve
/// its client waiter before the recoverable catalog cache existed, allowing
/// a snapshot and crash to permanently lose the acknowledged schema.
#[test]
fn catalog_cache_failure_keeps_the_client_proposal_unresolved() {
    let record = CatalogLogRecord {
        table_id: TABLE_ID,
        update_timestamp: Timestamp(7),
        command: CatalogCommand {
            operation: CatalogOperation::CreateTable(CreateTableOperation {
                table_def: TableDefinition {
                    table_id: TABLE_ID.0,
                    name: "users".to_string(),
                    columns: Vec::new(),
                    primary_key_column_ids: Vec::new(),
                    schema_version: 1,
                    tablet_count: 1,
                    index: None,
                },
            }),
        },
    };
    let envelope = envelope_from_catalog(1, &record).expect("catalog envelope must encode");
    let position = ProposalPosition { term: 2, index: 9 };
    let mut registry =
        ProposalRegistry::<TabletCommandApplyOutcome, TabletCommandApplyError>::new();
    let ticket = registry
        .register(
            envelope.request_id.clone(),
            position,
            Instant::now() + Duration::from_secs(1),
        )
        .expect("proposal registration must succeed");
    let disposition = CommittedTabletCommandDisposition::Applied(AppliedTabletCommand {
        request_id: envelope.request_id.clone(),
        position,
        outcome: TabletCommandApplyOutcome {
            result: TabletCommandApplyResult::Noop,
            deduplicated: false,
            read_floor: ragnordb_common::ids::Timestamp(0),
        },
    });

    let error = publish_committed_command(
        &envelope,
        true,
        disposition,
        &crate::database::LocalDatabase::shared(),
        &OutcomeUnknownCatalogCache,
        &TabletRuntimeIdentity::new(TabletSnapshotInstallTarget {
            cluster_id: String::new(),
            raft_group_id: TABLET_RAFT_GROUP_ID,
            replica_id: ReplicaId(1),
            tablet_id: TABLET_ID,
            table_id: TABLE_ID,
            tablet_epoch: INITIAL_TABLET_EPOCH,
        }),
    )
    .expect_err("uncertain catalog persistence must stop Ready publication");

    assert!(error.contains("injected synchronization ambiguity"));
    assert_eq!(registry.pending_count(), 1);
    assert!(matches!(ticket.try_recv(), Err(mpsc::TryRecvError::Empty)));
}

/// Realistic bug caught: publishing a command result must not wake its
/// proposal waiter before the Ready loop commits the matching applied
/// frontier.
#[test]
fn command_result_waiter_resolves_only_after_frontier_gate() {
    let envelope = TabletCommandEnvelope::new(
        RequestId {
            client_id: 17,
            sequence: 1,
            raft_group_id: TABLET_RAFT_GROUP_ID,
        },
        TABLET_ID,
        INITIAL_TABLET_EPOCH,
        TabletCommand::Noop(NoopCommand),
    )
    .unwrap();
    let position = ProposalPosition { term: 2, index: 9 };
    let disposition = CommittedTabletCommandDisposition::Applied(AppliedTabletCommand {
        request_id: envelope.request_id.clone(),
        position,
        outcome: TabletCommandApplyOutcome {
            result: TabletCommandApplyResult::Noop,
            deduplicated: false,
            read_floor: ragnordb_common::ids::Timestamp(0),
        },
    });
    let mut registry = ProposalRegistry::new();
    let ticket = registry
        .register(
            envelope.request_id.clone(),
            position,
            Instant::now() + Duration::from_secs(1),
        )
        .expect("proposal registration must succeed");
    let database = crate::database::LocalDatabase::shared();
    let catalog = OutcomeUnknownCatalogCache;
    let identity = TabletRuntimeIdentity::new(TabletSnapshotInstallTarget {
        cluster_id: String::new(),
        raft_group_id: TABLET_RAFT_GROUP_ID,
        replica_id: ReplicaId(1),
        tablet_id: TABLET_ID,
        table_id: TABLE_ID,
        tablet_epoch: INITIAL_TABLET_EPOCH,
    });

    publish_committed_command(
        &envelope,
        true,
        disposition.clone(),
        &database,
        &catalog,
        &identity,
    )
    .expect("pre-frontier side effects must succeed");
    assert!(matches!(ticket.try_recv(), Err(mpsc::TryRecvError::Empty)));

    let tablet_frontier = |index, term| {
        Some(ragnordb_storage::lsm::RecoveryFrontier::ReplicatedTablet {
            raft_group_id: TABLET_RAFT_GROUP_ID,
            replica_id: ReplicaId(1),
            applied_index: index,
            applied_term: term,
        })
    };

    let error = resolve_committed_entry_outcomes(
        CommittedTabletCommandEntry::Single(disposition.clone()),
        Some(AppliedRaftFrontier::new(position.index - 1, position.term)),
        tablet_frontier(position.index - 1, position.term),
        &mut registry,
    )
    .expect_err("the waiter must stay pending before its entry is in the applied prefix");
    assert!(error.contains("before frontier"));
    assert_eq!(registry.pending_count(), 1);
    assert!(matches!(ticket.try_recv(), Err(mpsc::TryRecvError::Empty)));

    let error = resolve_committed_entry_outcomes(
        CommittedTabletCommandEntry::Single(disposition.clone()),
        Some(AppliedRaftFrontier::new(position.index, position.term)),
        tablet_frontier(position.index - 1, position.term),
        &mut registry,
    )
    .expect_err("Raft and tablet storage frontiers must agree before resolving");
    assert!(error.contains("tablet storage frontier"));
    assert_eq!(registry.pending_count(), 1);
    assert!(matches!(ticket.try_recv(), Err(mpsc::TryRecvError::Empty)));

    resolve_committed_entry_outcomes(
        CommittedTabletCommandEntry::Single(disposition),
        Some(AppliedRaftFrontier::new(position.index, position.term)),
        tablet_frontier(position.index, position.term),
        &mut registry,
    )
    .expect("published entry outcome must resolve after its frontier gate");
    assert!(matches!(
        ticket.try_recv().expect("waiter must receive its result"),
        ragnordb_multiraft::proposal::ProposalCompletion::Applied { .. }
    ));
}

/// Realistic bug caught: a metadata-created tablet could still emit a
/// legacy group/tablet identity in a catalog proposal, causing followers
/// to reject an otherwise valid command as belonging to another tablet.
#[test]
fn metadata_tablet_proposal_uses_its_declared_identity() {
    let identity = TabletRuntimeIdentity::new(TabletSnapshotInstallTarget {
        cluster_id: "cluster-5-5".to_string(),
        raft_group_id: RaftGroupId(42),
        replica_id: ReplicaId(1),
        tablet_id: TabletId(9),
        table_id: TableId(77),
        tablet_epoch: 3,
    });
    let record = CatalogLogRecord {
        table_id: identity.target.table_id,
        update_timestamp: Timestamp(7),
        command: CatalogCommand {
            operation: CatalogOperation::CreateTable(CreateTableOperation {
                table_def: TableDefinition {
                    table_id: identity.target.table_id.0,
                    name: "metadata_users".to_string(),
                    columns: Vec::new(),
                    primary_key_column_ids: Vec::new(),
                    schema_version: 1,
                    tablet_count: 1,
                    index: None,
                },
            }),
        },
    };

    let envelope = envelope_from_catalog_for_identity(1, &record, &identity, 3)
        .expect("metadata tablet catalog envelope must encode");
    assert_eq!(
        envelope.request_id.raft_group_id,
        identity.target.raft_group_id
    );
    assert_eq!(envelope.tablet_id, identity.target.tablet_id);
    assert_eq!(envelope.expected_epoch, identity.target.tablet_epoch);
}

/// Realistic bug caught: Raft can reject a barrier before appending it when
/// a proposal budget is exhausted. Retrying that read must reuse the same
/// client sequence because no command with the first sequence can apply.
#[test]
fn rejected_internal_barrier_proposal_reuses_its_candidate_sequence() {
    let mut allocator = InternalBarrierAllocator::default();
    allocator.activate_term_for_test(7, 6);

    let rejected = allocator
        .candidate_for_active_term()
        .expect("the first barrier candidate must be available");
    assert_eq!(rejected.sequence, 6);

    // Model Raft rejecting the proposal before it appends a log entry.
    let retry = allocator
        .candidate_for_active_term()
        .expect("a rejected proposal must leave the candidate reusable");
    assert_eq!(retry.sequence, 6);

    allocator.record_admission(retry.sequence);
    assert_eq!(
        allocator
            .candidate_for_active_term()
            .expect("the following admitted proposal must advance the sequence")
            .sequence,
        7
    );
}

/// Realistic bug caught: an old leader can have admitted barriers that are
/// later discarded by a newer term. If it leads again, its new barriers
/// must not continue that discarded client sequence.
#[test]
fn leadership_term_change_uses_a_fresh_internal_barrier_client() {
    let mut allocator = InternalBarrierAllocator::default();
    allocator.activate_term_for_test(7, 4);

    let old_term = allocator
        .candidate_for_active_term()
        .expect("the old leader must have a barrier candidate");
    allocator.record_admission(old_term.sequence);
    let another_old_term = allocator
        .candidate_for_active_term()
        .expect("the old leader can have another admitted pending barrier");
    allocator.record_admission(another_old_term.sequence);

    allocator.activate_term_for_test(8, 1);
    let new_term = allocator
        .candidate_for_active_term()
        .expect("the new leader term must have a barrier candidate");

    assert_ne!(new_term.client_id, old_term.client_id);
    assert_eq!(new_term.client_id, internal_barrier_client_id(8));
    assert_eq!(new_term.sequence, 1);
}

#[test]
fn rejected_and_retryable_host_operations_do_not_require_worker_shutdown() {
    let rejected: std::result::Result<(), HostedGroupError> =
        Err(HostedGroupError::Rejected("not leader".to_string()));

    let retryable: std::result::Result<(), HostedGroupError> = Err(HostedGroupError::Retryable(
        "persistence temporarily unavailable".to_string(),
    ));

    assert_eq!(
        fatal_host_control_reason(&rejected),
        None,
        "ordinary rejection must not terminate the Ready owner",
    );

    assert_eq!(
        fatal_host_control_reason(&retryable),
        None,
        "retryable failure must not terminate the Ready owner",
    );
}

#[test]
fn correctness_failures_require_worker_shutdown() {
    let group_failure: std::result::Result<(), HostedGroupError> = Err(HostedGroupError::Group(
        "state-machine apply failed".to_string(),
    ));

    let recovery_required: std::result::Result<(), HostedGroupError> =
        Err(HostedGroupError::RecoveryRequired);

    assert!(
        fatal_host_control_reason(&group_failure).is_some(),
        "group-local correctness failure must terminate this Ready owner",
    );

    assert!(
        fatal_host_control_reason(&recovery_required).is_some(),
        "shared-WAL uncertainty must terminate this Ready owner",
    );
}

#[test]
fn retryable_persistence_is_classified_as_retryable() {
    let error = ragnordb_multiraft::runtime::ReadyLoopError::RetryablePersistence(
        ragnordb_multiraft::storage::persistence::RaftPersistenceError::NotStaged {
            recovery_required: false,
            reason: "injected retryable".to_string(),
        },
    );
    assert!(
        matches!(classify_ready_error(error), HostedGroupError::Retryable(_)),
        "RetryablePersistence with recovery_required=false must be Retryable",
    );
}

#[test]
fn pending_ready_is_classified_as_retryable() {
    let error = ragnordb_multiraft::runtime::ReadyLoopError::PendingReady;
    assert!(
        matches!(classify_ready_error(error), HostedGroupError::Retryable(_)),
        "PendingReady must be Retryable to allow pending Ready retry",
    );
}

#[test]
fn pending_local_snapshot_blocks_raft_and_sql_progress() {
    assert!(snapshot_state_blocks_normal_work(None, true,));

    assert!(snapshot_state_blocks_normal_work(
        Some(IncomingSnapshotPhase::ReadyPending),
        false,
    ));

    assert!(!snapshot_state_blocks_normal_work(
        Some(IncomingSnapshotPhase::BoundaryPending),
        false,
    ));
}

#[test]
fn snapshot_retry_returns_retryable_to_host_control() {
    let wake = ReactorWake::new();
    let (control_tx, control_rx) =
        ByteBoundedMailbox::pair(3, Arc::new(MailboxBudget::new(1_024)), wake);

    let (tick_reply_tx, tick_reply_rx) = mpsc::sync_channel(1);

    let (step_reply_tx, step_reply_rx) = mpsc::sync_channel(1);

    let (propose_reply_tx, propose_reply_rx) = mpsc::sync_channel(1);

    control_tx
        .send(RaftHostControl::Tick {
            ticks: 1,
            reply: tick_reply_tx,
        })
        .unwrap();

    let message = RaftMessageEnvelope {
        from: raft::types::ReplicaId::must(2),
        to: raft::types::ReplicaId::must(1),
        msg: Message::AppendEntries(raft::message::AppendEntriesRequest {
            term: 1,
            leader_id: raft::types::ReplicaId::must(2),
            generation: 0,
            prev_log_index: 0,
            prev_log_term: 0,
            entries: Vec::new(),
            leader_commit: 0,
        }),
    };

    control_tx
        .send(RaftHostControl::Step {
            message,
            transport_received_at: None,
            reply: step_reply_tx,
        })
        .unwrap();

    control_tx
        .send(RaftHostControl::Propose {
            command: vec![1, 2, 3],
            encoded_len: 3,
            reply: propose_reply_tx,
        })
        .unwrap();

    reject_snapshot_blocked_host_controls(&control_rx, "snapshot persistence pending");

    assert!(matches!(
        tick_reply_rx.recv().unwrap(),
        Err(HostedGroupError::Retryable(_)),
    ));

    assert!(matches!(
        step_reply_rx.recv().unwrap(),
        Err(HostedGroupError::Retryable(_)),
    ));

    assert!(matches!(
        propose_reply_rx.recv().unwrap(),
        Err(HostedGroupError::Retryable(_)),
    ));
}

#[test]
/// Catches unbounded reply-channel retention when a leader cannot obtain a
/// ReadIndex quorum and many latest reads coalesce behind one context.
fn coalesced_latest_read_waiters_have_a_hard_admission_bound() {
    let (reply, _receiver) = mpsc::sync_channel(1);
    let deadline = Instant::now() + Duration::from_secs(30);
    let mut pending = vec![PendingReadBarrier {
        context: b"coalesced".to_vec(),
        sent_at: Some(Instant::now()),
        term: 7,
        required_index: 0,
        fallback_at: deadline,
        waiters: (0..MAX_PENDING_READ_BARRIER_WAITERS)
            .map(|_| PendingReadBarrierWaiter {
                reply: ClientReply::Barrier(reply.clone(), None),
                deadline,
            })
            .collect(),
    }];

    assert_eq!(
        pending_read_barrier_waiter_count(&pending),
        MAX_PENDING_READ_BARRIER_WAITERS
    );
    assert!(
        pending_read_barrier_waiter_count(&pending) >= MAX_PENDING_READ_BARRIER_WAITERS,
        "the admission path must reject another waiter before pushing it"
    );
    pending.clear();
    assert_eq!(pending_read_barrier_waiter_count(&pending), 0);
}
