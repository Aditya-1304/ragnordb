use super::*;
use raft::{
    message::{InstallSnapshotRequest, Message, TimeoutNowRequest},
    types::{ReplicaId as RaftReplicaId, SnapshotMetadata},
};
use ragnordb_common::ids::ReplicaId;
use std::sync::{
    Arc, Condvar, Mutex,
    atomic::{AtomicU64, AtomicUsize, Ordering},
};
use wal::{
    error::{BatchAppendFailure, WalError},
    lsn::Lsn,
    types::RecordType,
    wal::{AppendResult, BatchAppendResult},
};

struct TestWal;

impl RaftWal for TestWal {
    fn append_batch_and_sync(
        &mut self,
        _: &[(RecordType, &[u8])],
    ) -> Result<BatchAppendResult, BatchAppendFailure> {
        unreachable!("host tests do not persist Ready generations")
    }
}

#[derive(Clone, Copy)]
enum TickBehavior {
    Healthy,
    GroupFailure,
    RecoveryRequired,
}

struct TestGroup {
    identity: RaftReplicaIdentity,
    tick_behavior: TickBehavior,
    ticks: Arc<AtomicU64>,
    stepped: Arc<AtomicU64>,
    outbound: Vec<RaftMessageEnvelope>,
}

impl HostedRaftGroup for TestGroup {
    fn identity(&self) -> RaftReplicaIdentity {
        self.identity
    }

    fn next_timer_delay_ticks(&self) -> Option<u64> {
        Some(1)
    }

    fn tick_and_drain(&mut self, _: u64) -> Result<Vec<RaftMessageEnvelope>, HostedGroupError> {
        match self.tick_behavior {
            TickBehavior::Healthy => {
                self.ticks.fetch_add(1, Ordering::SeqCst);
                Ok(Vec::new())
            }
            TickBehavior::GroupFailure => Err(HostedGroupError::Group(
                "injected group-local failure".to_string(),
            )),
            TickBehavior::RecoveryRequired => Err(HostedGroupError::RecoveryRequired),
        }
    }

    fn step_and_drain(
        &mut self,
        _: RaftMessageEnvelope,
    ) -> Result<Vec<RaftMessageEnvelope>, HostedGroupError> {
        self.stepped.fetch_add(1, Ordering::SeqCst);
        Ok(std::mem::take(&mut self.outbound))
    }

    fn propose_and_drain(
        &mut self,
        _: Vec<u8>,
        _: usize,
    ) -> Result<(LogIndex, Vec<RaftMessageEnvelope>), HostedGroupError> {
        Ok((0, std::mem::take(&mut self.outbound)))
    }

    fn propose_conf_change(
        &mut self,
        _: ConfChange,
    ) -> Result<(LogIndex, Vec<RaftMessageEnvelope>), HostedGroupError> {
        Ok((7, std::mem::take(&mut self.outbound)))
    }
}

#[derive(Clone)]
struct BatchWal {
    state: Arc<Mutex<BatchWalState>>,
    outcome_unknown: bool,
}

struct BatchWalState {
    next_lsn: Lsn,
    append_calls: usize,
    record_types: Vec<RecordType>,
}

impl BatchWal {
    fn new(outcome_unknown: bool) -> (Self, Arc<Mutex<BatchWalState>>) {
        let state = Arc::new(Mutex::new(BatchWalState {
            next_lsn: Lsn::new(100),
            append_calls: 0,
            record_types: Vec::new(),
        }));
        (
            Self {
                state: Arc::clone(&state),
                outcome_unknown,
            },
            state,
        )
    }
}

impl RaftWal for BatchWal {
    fn append_batch_and_sync(
        &mut self,
        records: &[(RecordType, &[u8])],
    ) -> Result<BatchAppendResult, BatchAppendFailure> {
        let mut state = self.state.lock().unwrap();
        state.append_calls += 1;

        let mut extents = Vec::with_capacity(records.len());
        for (record_type, payload) in records {
            let start_lsn = state.next_lsn;
            let end_lsn = start_lsn
                .checked_add_bytes(payload.len() as u64 + 32)
                .unwrap();
            state.next_lsn = end_lsn;
            state.record_types.push(*record_type);
            extents.push(AppendResult { start_lsn, end_lsn });
        }

        let result = BatchAppendResult {
            final_end_lsn: extents
                .last()
                .map(|extent| extent.end_lsn)
                .unwrap_or(Lsn::ZERO),
            record_extents: extents,
        };

        if self.outcome_unknown {
            Err(BatchAppendFailure::OutcomeUnknown {
                result,
                source: WalError::BrokenDurabilityContract,
            })
        } else {
            Ok(result)
        }
    }
}

#[derive(Clone)]
struct BlockingWal {
    state: Arc<(Mutex<BlockingWalState>, Condvar)>,
}

struct BlockingWalState {
    next_lsn: Lsn,
    append_calls: usize,
    started: bool,
    release: bool,
}

impl BlockingWal {
    fn new() -> (Self, Arc<(Mutex<BlockingWalState>, Condvar)>) {
        let state = Arc::new((
            Mutex::new(BlockingWalState {
                next_lsn: Lsn::new(100),
                append_calls: 0,
                started: false,
                release: false,
            }),
            Condvar::new(),
        ));
        (
            Self {
                state: Arc::clone(&state),
            },
            state,
        )
    }
}

impl RaftWal for BlockingWal {
    fn append_batch_and_sync(
        &mut self,
        records: &[(RecordType, &[u8])],
    ) -> Result<BatchAppendResult, BatchAppendFailure> {
        let (lock, wake) = &*self.state;
        let mut state = lock.lock().unwrap();
        state.append_calls += 1;
        state.started = true;
        wake.notify_all();
        while !state.release {
            state = wake.wait(state).unwrap();
        }

        let mut extents = Vec::with_capacity(records.len());
        for (_, payload) in records {
            let start_lsn = state.next_lsn;
            let end_lsn = start_lsn
                .checked_add_bytes(payload.len() as u64 + 32)
                .unwrap();
            state.next_lsn = end_lsn;
            extents.push(AppendResult { start_lsn, end_lsn });
        }

        Ok(BatchAppendResult {
            final_end_lsn: extents
                .last()
                .map(|extent| extent.end_lsn)
                .unwrap_or(Lsn::ZERO),
            record_extents: extents,
        })
    }
}

struct PersistenceGroup {
    identity: RaftReplicaIdentity,
    records: Vec<(RecordType, Vec<u8>)>,
    pending: bool,
    completions: Arc<Mutex<Vec<PersistenceCompletion>>>,
    completed: Arc<AtomicUsize>,
}

type PersistenceCompletion = Result<(usize, Option<Lsn>), String>;

impl HostedRaftGroup for PersistenceGroup {
    fn identity(&self) -> RaftReplicaIdentity {
        self.identity
    }

    fn has_pending_work(&self) -> bool {
        self.pending
    }

    fn tick_and_drain(&mut self, _: u64) -> Result<Vec<RaftMessageEnvelope>, HostedGroupError> {
        unreachable!("Slice 2 test groups use the two-phase budgeted path")
    }

    fn step_and_drain(
        &mut self,
        _: RaftMessageEnvelope,
    ) -> Result<Vec<RaftMessageEnvelope>, HostedGroupError> {
        unreachable!("Slice 2 test groups use the two-phase budgeted path")
    }

    fn propose_and_drain(
        &mut self,
        _: Vec<u8>,
        _: usize,
    ) -> Result<(LogIndex, Vec<RaftMessageEnvelope>), HostedGroupError> {
        unreachable!("Slice 2 test groups use the two-phase budgeted path")
    }

    fn tick_and_prepare_budgeted(
        &mut self,
        _: u64,
        _: MultiRaftTurnBudget,
    ) -> Result<HostedGroupTurn, HostedGroupError> {
        self.pending = true;
        Ok(HostedGroupTurn {
            ready_generations: 1,
            persistence: Some(HostedPersistenceBatch::new(self.records.clone())),
            ..HostedGroupTurn::default()
        })
    }

    fn step_and_prepare_budgeted(
        &mut self,
        _: RaftMessageEnvelope,
        budget: MultiRaftTurnBudget,
    ) -> Result<HostedGroupTurn, HostedGroupError> {
        self.tick_and_prepare_budgeted(0, budget)
    }

    fn complete_persistence(
        &mut self,
        outcome: Result<BatchAppendResult, BatchAppendFailure>,
        _: MultiRaftTurnBudget,
    ) -> Result<HostedGroupTurn, HostedGroupError> {
        let completion = match outcome {
            Ok(result) => {
                self.pending = false;
                self.completed.fetch_add(1, Ordering::SeqCst);
                Ok((
                    result.record_extents.len(),
                    result.record_extents.first().map(|extent| extent.start_lsn),
                ))
            }
            Err(error) => Err(error.to_string()),
        };
        self.completions.lock().unwrap().push(completion);
        Ok(HostedGroupTurn::default())
    }
}

fn identity(group: u64, replica: u64) -> RaftReplicaIdentity {
    RaftReplicaIdentity::new(RaftGroupId(group), ReplicaId(replica)).unwrap()
}

fn healthy_group(identity: RaftReplicaIdentity, outbound: Vec<RaftMessageEnvelope>) -> TestGroup {
    TestGroup {
        identity,
        tick_behavior: TickBehavior::Healthy,
        ticks: Arc::new(AtomicU64::new(0)),
        stepped: Arc::new(AtomicU64::new(0)),
        outbound,
    }
}

#[test]
fn route_demultiplexes_to_the_tagged_group_and_releases_only_its_messages() {
    let mut host = MultiRaftHost::new(NodeId(7), NodeRaftWal::new(TestWal));
    let first_identity = identity(10, 10);
    let second_identity = identity(11, 11);
    let _first_writer = host.issue_group_writer(first_identity).unwrap();
    let _second_writer = host.issue_group_writer(second_identity).unwrap();
    let inbound = Envelope {
        from: RaftReplicaId::must(20),
        to: RaftReplicaId::must(11),
        msg: Message::PreVoteResponse(raft::message::PreVoteResponse {
            term: 0,
            vote_granted: true,
        }),
    };
    let outbound = Envelope {
        from: RaftReplicaId::must(11),
        to: RaftReplicaId::must(21),
        msg: Message::PreVoteResponse(raft::message::PreVoteResponse {
            term: 0,
            vote_granted: true,
        }),
    };
    host.register_new_group(Box::new(healthy_group(first_identity, Vec::new())))
        .unwrap();
    host.register_new_group(Box::new(healthy_group(
        second_identity,
        vec![outbound.clone()],
    )))
    .unwrap();
    host.activate().unwrap();
    assert_eq!(
        host.route(RoutedRaftMessage {
            raft_group_id: RaftGroupId(11),
            envelope: inbound,
            diagnostics: RoutedRaftMessageDiagnostics::default(),
        })
        .unwrap(),
        vec![RoutedRaftMessage {
            raft_group_id: RaftGroupId(11),
            envelope: outbound,
            diagnostics: RoutedRaftMessageDiagnostics::default(),
        }]
    );
}

#[test]
fn active_host_can_register_a_new_group_after_retention_sealing() {
    let mut host = MultiRaftHost::new(NodeId(7), NodeRaftWal::new(TestWal));
    let first = identity(10, 10);
    let second = identity(11, 11);
    let _writer = host.issue_group_writer(first).unwrap();
    host.register_new_group(Box::new(healthy_group(first, Vec::new())))
        .unwrap();
    host.activate().unwrap();

    let _late_writer = host.issue_group_writer_after_activation(second).unwrap();
    host.register_active_group(Box::new(healthy_group(second, Vec::new())))
        .unwrap();

    assert_eq!(host.group_count(), 2);
    assert!(
        host.status()
            .groups
            .iter()
            .any(|group| group.identity == second)
    );
}

#[test]
fn quarantined_group_does_not_starve_other_groups() {
    let healthy_ticks = Arc::new(AtomicU64::new(0));
    let failing_identity = identity(10, 101);
    let healthy_identity = identity(20, 202);
    let mut host = MultiRaftHost::new(NodeId(7), NodeRaftWal::new(TestWal));
    let _failing_writer = host.issue_group_writer(failing_identity).unwrap();
    let _healthy_writer = host.issue_group_writer(healthy_identity).unwrap();

    host.register_new_group(Box::new(TestGroup {
        identity: failing_identity,
        tick_behavior: TickBehavior::GroupFailure,
        ticks: Arc::new(AtomicU64::new(0)),
        stepped: Arc::new(AtomicU64::new(0)),
        outbound: Vec::new(),
    }))
    .unwrap();
    host.register_new_group(Box::new(TestGroup {
        identity: healthy_identity,
        tick_behavior: TickBehavior::Healthy,
        ticks: Arc::clone(&healthy_ticks),
        stepped: Arc::new(AtomicU64::new(0)),
        outbound: Vec::new(),
    }))
    .unwrap();
    host.activate().unwrap();

    host.tick_all(1).unwrap();
    assert_eq!(healthy_ticks.load(Ordering::SeqCst), 1);
    assert!(host.group_failure(RaftGroupId(10)).is_some());

    host.tick_all(1).unwrap();
    assert_eq!(healthy_ticks.load(Ordering::SeqCst), 2);
}

#[test]
fn recovery_required_from_one_group_fences_whole_host() {
    let failing_identity = identity(10, 101);
    let healthy_identity = identity(20, 202);
    let mut host = MultiRaftHost::new(NodeId(7), NodeRaftWal::new(TestWal));
    let _failing_writer = host.issue_group_writer(failing_identity).unwrap();
    let _healthy_writer = host.issue_group_writer(healthy_identity).unwrap();

    host.register_new_group(Box::new(TestGroup {
        identity: failing_identity,
        tick_behavior: TickBehavior::RecoveryRequired,
        ticks: Arc::new(AtomicU64::new(0)),
        stepped: Arc::new(AtomicU64::new(0)),
        outbound: Vec::new(),
    }))
    .unwrap();
    host.register_new_group(Box::new(healthy_group(healthy_identity, Vec::new())))
        .unwrap();
    host.activate().unwrap();

    assert_eq!(
        host.tick_all(1).unwrap_err(),
        MultiRaftHostError::RecoveryRequired
    );
    assert_eq!(
        host.propose(RaftGroupId(20), vec![1], 1).unwrap_err(),
        MultiRaftHostError::RecoveryRequired
    );
}

#[test]
fn typed_membership_proposal_uses_the_hosted_group_boundary() {
    let group_identity = identity(10, 101);
    let mut host = MultiRaftHost::new(NodeId(7), NodeRaftWal::new(TestWal));
    let _writer = host.issue_group_writer(group_identity).unwrap();
    host.register_new_group(Box::new(healthy_group(group_identity, Vec::new())))
        .unwrap();
    host.activate().unwrap();

    let proposal = host
        .propose_conf_change(
            RaftGroupId(10),
            ConfChange {
                expected_version: 1,
                kind: raft::types::ConfChangeKind::AddLearner(RaftReplicaId::must(202)),
            },
        )
        .unwrap();

    assert_eq!(proposal.index, 7);
    assert!(proposal.outbound.is_empty());
}

#[test]
fn external_shared_wal_fence_stops_host_via_durability_gate() {
    use ragnordb_common::durability::{DurabilityFailureKind, DurabilityGate};
    let gate = DurabilityGate::new();
    let node_wal = NodeRaftWal::with_durability_gate(TestWal, gate.clone());
    let mut host = MultiRaftHost::new(NodeId(7), node_wal);
    let first_identity = identity(10, 10);
    let second_identity = identity(20, 20);
    let _first_writer = host.issue_group_writer(first_identity).unwrap();
    let _second_writer = host.issue_group_writer(second_identity).unwrap();
    host.register_new_group(Box::new(healthy_group(first_identity, Vec::new())))
        .unwrap();
    host.register_new_group(Box::new(healthy_group(second_identity, Vec::new())))
        .unwrap();
    host.activate().unwrap();
    let _ = gate.require_recovery(
        DurabilityFailureKind::CatalogOutcomeUnknown,
        "injected catalog WAL uncertainty",
    );
    assert_eq!(
        host.tick_all(1).unwrap_err(),
        MultiRaftHostError::RecoveryRequired,
    );
}

#[test]
fn nested_recovery_required_is_never_rejected_or_group() {
    use crate::runtime::ReadyLoopError;
    use raft::core::{
        node::{LeadershipTransferError, ProposeError, RaftError, SnapshotInstallError, StepError},
        ready::AdvanceError,
    };

    let cases = vec![
        ReadyLoopError::RecoveryRequired,
        ReadyLoopError::Tick(RaftError::RecoveryRequired),
        ReadyLoopError::Step(StepError::RecoveryRequired),
        ReadyLoopError::Proposal(ProposeError::RecoveryRequired),
        ReadyLoopError::LeadershipTransfer(LeadershipTransferError::RecoveryRequired),
        ReadyLoopError::SnapshotInstall(SnapshotInstallError::RecoveryRequired),
        ReadyLoopError::Advance(AdvanceError::RecoveryRequired),
    ];
    for error in cases {
        assert_eq!(
            classify_ready_error(error),
            HostedGroupError::RecoveryRequired,
            "nested RecoveryRequired must be classified as RecoveryRequired"
        );
    }

    // Ensure ordinary rejections are not misclassified as recovery
    let rejected = ReadyLoopError::Proposal(ProposeError::NotLeader);
    assert!(matches!(
        classify_ready_error(rejected),
        HostedGroupError::Rejected(_)
    ));

    let retryable = ReadyLoopError::RetryablePersistence(
        crate::storage::persistence::RaftPersistenceError::NotStaged {
            recovery_required: false,
            reason: "injected retryable".to_string(),
        },
    );
    assert!(matches!(
        classify_ready_error(retryable),
        HostedGroupError::Retryable(_)
    ));

    // Realistic bug caught: a caught-up requirement that is temporarily
    // false must not quarantine a healthy group; the target may become
    // eligible after normal replication progress.
    let transfer_retryable =
        ReadyLoopError::LeadershipTransfer(LeadershipTransferError::TargetNotCaughtUp {
            target: raft::types::NodeId::must(2),
            match_index: 4,
            leader_last_index: 5,
        });
    assert!(matches!(
        classify_ready_error(transfer_retryable),
        HostedGroupError::Retryable(_)
    ));
}

/// Realistic bug caught: a targeted leadership-transfer request queued
/// behind bulk replication traffic can expire before the target receives
/// it, making a healthy handoff appear to have failed.
#[test]
fn timeout_now_uses_the_host_control_lane() {
    let message = Envelope {
        from: RaftReplicaId::must(1),
        to: RaftReplicaId::must(2),
        msg: Message::TimeoutNow(TimeoutNowRequest {
            term: 3,
            leader_id: RaftReplicaId::must(1),
            target_id: RaftReplicaId::must(2),
            transfer_id: 7,
            last_log_index: 12,
            last_log_term: 3,
        }),
    };

    assert!(is_control_message(&message));
}

#[test]
fn runnable_groups_are_serviced_round_robin_with_a_group_budget() {
    let first_ticks = Arc::new(AtomicU64::new(0));
    let second_ticks = Arc::new(AtomicU64::new(0));
    let first_identity = identity(10, 101);
    let second_identity = identity(20, 202);
    let mut host = MultiRaftHost::new(NodeId(7), NodeRaftWal::new(TestWal));
    let _first_writer = host.issue_group_writer(first_identity).unwrap();
    let _second_writer = host.issue_group_writer(second_identity).unwrap();

    host.register_new_group(Box::new(TestGroup {
        identity: first_identity,
        tick_behavior: TickBehavior::Healthy,
        ticks: Arc::clone(&first_ticks),
        stepped: Arc::new(AtomicU64::new(0)),
        outbound: Vec::new(),
    }))
    .unwrap();
    host.register_new_group(Box::new(TestGroup {
        identity: second_identity,
        tick_behavior: TickBehavior::Healthy,
        ticks: Arc::clone(&second_ticks),
        stepped: Arc::new(AtomicU64::new(0)),
        outbound: Vec::new(),
    }))
    .unwrap();
    host.activate().unwrap();

    host.schedule_group_now(first_identity.raft_group_id)
        .unwrap();
    host.schedule_group_now(second_identity.raft_group_id)
        .unwrap();

    let budget = MultiRaftTurnBudget {
        max_groups: 1,
        max_messages: 0,
        max_ready_generations: 1,
        max_apply_entries: 1,
        max_apply_bytes: usize::MAX,
        max_snapshot_bytes: 1,
    };

    let first_turn = host.run_turn(1, budget).unwrap();
    let second_turn = host.run_turn(1, budget).unwrap();

    assert_eq!(first_turn.groups_serviced, 1);
    assert_eq!(second_turn.groups_serviced, 1);
    assert_eq!(
        first_ticks.load(Ordering::SeqCst) + second_ticks.load(Ordering::SeqCst),
        2
    );
    assert_eq!(first_ticks.load(Ordering::SeqCst), 1);
    assert_eq!(second_ticks.load(Ordering::SeqCst), 1);
}

#[test]
fn one_shared_wal_sync_completes_every_prepared_group_with_its_extent_range() {
    let (wal, wal_state) = BatchWal::new(false);
    let mut host = MultiRaftHost::new(NodeId(7), NodeRaftWal::new(wal));
    let first_identity = identity(10, 101);
    let second_identity = identity(20, 202);
    let first_completions = Arc::new(Mutex::new(Vec::new()));
    let second_completions = Arc::new(Mutex::new(Vec::new()));
    let completed = Arc::new(AtomicUsize::new(0));

    let _first_writer = host.issue_group_writer(first_identity).unwrap();
    let _second_writer = host.issue_group_writer(second_identity).unwrap();
    host.register_new_group(Box::new(PersistenceGroup {
        identity: first_identity,
        records: vec![
            (RecordType::new(101), b"first-entry".to_vec()),
            (RecordType::new(102), b"first-hard-state".to_vec()),
        ],
        pending: false,
        completions: Arc::clone(&first_completions),
        completed: Arc::clone(&completed),
    }))
    .unwrap();
    host.register_new_group(Box::new(PersistenceGroup {
        identity: second_identity,
        records: vec![(RecordType::new(201), b"second-entry".to_vec())],
        pending: false,
        completions: Arc::clone(&second_completions),
        completed: Arc::clone(&completed),
    }))
    .unwrap();
    host.activate().unwrap();
    host.schedule_group_now(first_identity.raft_group_id)
        .unwrap();
    host.schedule_group_now(second_identity.raft_group_id)
        .unwrap();

    let turn = host
        .run_turn(
            0,
            MultiRaftTurnBudget {
                max_groups: 2,
                max_messages: 0,
                max_ready_generations: 1,
                max_apply_entries: 1,
                max_apply_bytes: usize::MAX,
                max_snapshot_bytes: usize::MAX,
            },
        )
        .unwrap();

    assert_eq!(turn.groups_serviced, 2);
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(1);
    while completed.load(Ordering::SeqCst) < 2 {
        assert!(std::time::Instant::now() < deadline);
        std::thread::yield_now();
        host.run_turn(
            0,
            MultiRaftTurnBudget {
                max_groups: 2,
                max_messages: 0,
                max_ready_generations: 1,
                max_apply_entries: 1,
                max_apply_bytes: usize::MAX,
                max_snapshot_bytes: usize::MAX,
            },
        )
        .unwrap();
    }

    let wal_state = wal_state.lock().unwrap();
    assert_eq!(completed.load(Ordering::SeqCst), 2);
    assert_eq!(wal_state.append_calls, 1);
    assert_eq!(
        wal_state.record_types,
        vec![
            RecordType::new(101),
            RecordType::new(102),
            RecordType::new(201)
        ]
    );
    assert_eq!(
        *first_completions.lock().unwrap(),
        vec![Ok((2, Some(Lsn::new(100))))]
    );
    assert_eq!(
        *second_completions.lock().unwrap(),
        vec![Ok((1, Some(Lsn::new(100 + 11 + 32 + 16 + 32))))]
    );
}

/// Realistic bug caught: performing the shared append-and-sync on the host
/// scheduler thread prevents unrelated groups from receiving turns while
/// storage is slow. The dedicated FIFO worker must allow an independent
/// group to run before the blocked WAL operation is released.
#[test]
fn persistence_sync_does_not_block_unrelated_group_turns() {
    let (wal, wal_state) = BlockingWal::new();
    let mut host = MultiRaftHost::new(NodeId(7), NodeRaftWal::new(wal));
    let first_identity = identity(10, 101);
    let second_identity = identity(20, 202);
    let healthy_identity = identity(30, 303);
    let first_completions = Arc::new(Mutex::new(Vec::new()));
    let second_completions = Arc::new(Mutex::new(Vec::new()));
    let completed = Arc::new(AtomicUsize::new(0));
    let healthy_ticks = Arc::new(AtomicU64::new(0));

    let _first_writer = host.issue_group_writer(first_identity).unwrap();
    let _second_writer = host.issue_group_writer(second_identity).unwrap();
    let _healthy_writer = host.issue_group_writer(healthy_identity).unwrap();
    host.register_new_group(Box::new(PersistenceGroup {
        identity: first_identity,
        records: vec![(RecordType::new(101), b"first-entry".to_vec())],
        pending: false,
        completions: Arc::clone(&first_completions),
        completed: Arc::clone(&completed),
    }))
    .unwrap();
    host.register_new_group(Box::new(PersistenceGroup {
        identity: second_identity,
        records: vec![(RecordType::new(201), b"second-entry".to_vec())],
        pending: false,
        completions: Arc::clone(&second_completions),
        completed: Arc::clone(&completed),
    }))
    .unwrap();
    host.register_new_group(Box::new(TestGroup {
        identity: healthy_identity,
        tick_behavior: TickBehavior::Healthy,
        ticks: Arc::clone(&healthy_ticks),
        stepped: Arc::new(AtomicU64::new(0)),
        outbound: Vec::new(),
    }))
    .unwrap();
    host.activate().unwrap();
    host.schedule_group_now(first_identity.raft_group_id)
        .unwrap();
    host.schedule_group_now(second_identity.raft_group_id)
        .unwrap();
    host.schedule_group_now(healthy_identity.raft_group_id)
        .unwrap();

    let budget = MultiRaftTurnBudget {
        max_groups: 3,
        max_messages: 0,
        max_ready_generations: 1,
        max_apply_entries: 1,
        max_apply_bytes: usize::MAX,
        max_snapshot_bytes: usize::MAX,
    };
    let turn = host.run_turn(0, budget).unwrap();

    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(1);
    while !wal_state.0.lock().unwrap().started {
        assert!(std::time::Instant::now() < deadline);
        std::thread::yield_now();
    }
    assert_eq!(turn.groups_serviced, 3);
    assert_eq!(healthy_ticks.load(Ordering::SeqCst), 1);
    assert_eq!(wal_state.0.lock().unwrap().append_calls, 1);

    {
        let mut state = wal_state.0.lock().unwrap();
        state.release = true;
        wal_state.1.notify_all();
    }

    let completion_deadline = std::time::Instant::now() + std::time::Duration::from_secs(1);
    while completed.load(Ordering::SeqCst) < 2 {
        assert!(std::time::Instant::now() < completion_deadline);
        std::thread::yield_now();
        host.run_turn(0, budget).unwrap();
    }

    assert_eq!(completed.load(Ordering::SeqCst), 2);
    assert_eq!(first_completions.lock().unwrap().len(), 1);
    assert_eq!(second_completions.lock().unwrap().len(), 1);
}

/// Realistic bug caught: a burst of independent Ready generations must not
/// turn the host's cross-group WAL staging area into an unbounded queue.
/// The deferred group's Ready remains unacknowledged and is completed by a
/// later host turn, preserving both FIFO WAL order and per-group fencing.
#[test]
fn persistence_service_defers_ready_when_group_bound_is_full() {
    let (wal, wal_state) = BatchWal::new(false);
    let first_identity = identity(10, 101);
    let second_identity = identity(20, 202);
    let first_completions = Arc::new(Mutex::new(Vec::new()));
    let second_completions = Arc::new(Mutex::new(Vec::new()));
    let completed = Arc::new(AtomicUsize::new(0));
    let mut host = MultiRaftHost::new_with_config(
        NodeId(7),
        NodeRaftWal::new(wal),
        MultiRaftHostConfig {
            max_pending_persistence_groups: 1,
            max_pending_persistence_records: 3,
            max_pending_persistence_bytes: 128,
            ..MultiRaftHostConfig::default()
        },
    )
    .unwrap();

    let _first_writer = host.issue_group_writer(first_identity).unwrap();
    let _second_writer = host.issue_group_writer(second_identity).unwrap();
    host.register_new_group(Box::new(PersistenceGroup {
        identity: first_identity,
        records: vec![
            (RecordType::new(101), b"first-entry".to_vec()),
            (RecordType::new(102), b"first-hard-state".to_vec()),
        ],
        pending: false,
        completions: Arc::clone(&first_completions),
        completed: Arc::clone(&completed),
    }))
    .unwrap();
    host.register_new_group(Box::new(PersistenceGroup {
        identity: second_identity,
        records: vec![(RecordType::new(201), b"second-entry".to_vec())],
        pending: false,
        completions: Arc::clone(&second_completions),
        completed: Arc::clone(&completed),
    }))
    .unwrap();
    host.activate().unwrap();
    host.schedule_group_now(first_identity.raft_group_id)
        .unwrap();
    host.schedule_group_now(second_identity.raft_group_id)
        .unwrap();

    let budget = MultiRaftTurnBudget {
        max_groups: 2,
        max_messages: 0,
        max_ready_generations: 1,
        max_apply_entries: 1,
        max_apply_bytes: usize::MAX,
        max_snapshot_bytes: usize::MAX,
    };

    host.run_turn(0, budget).unwrap();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(1);
    while completed.load(Ordering::SeqCst) < 2 {
        assert!(std::time::Instant::now() < deadline);
        std::thread::yield_now();
        host.run_turn(0, budget).unwrap();
    }
    assert_eq!(wal_state.lock().unwrap().append_calls, 2);
    assert_eq!(completed.load(Ordering::SeqCst), 2);
    assert_eq!(second_completions.lock().unwrap().len(), 1);
}

/// Realistic bug caught: limiting only the number of prepared groups still
/// permits a few large Ready generations to exhaust memory. Record and
/// encoded-byte accounting must reject the next request before A-WAL is
/// called, while retaining the accepted request's exact payloads.
#[test]
fn persistence_service_bounds_records_and_encoded_bytes() {
    let (wal, wal_state) = BatchWal::new(false);
    let first_identity = identity(10, 101);
    let second_identity = identity(20, 202);
    let mut service = PersistenceService::new(
        NodeRaftWal::new(wal),
        MultiRaftHostConfig {
            max_pending_persistence_groups: 2,
            max_pending_persistence_records: 2,
            max_pending_persistence_bytes: 27,
            ..MultiRaftHostConfig::default()
        },
    );

    service
        .try_submit(PendingPersistenceGroup {
            raft_group_id: first_identity.raft_group_id,
            replica_id: first_identity.replica_id.0,
            timer_due: false,
            batch: HostedPersistenceBatch::new(vec![
                (RecordType::new(101), b"first-entry".to_vec()),
                (RecordType::new(102), b"first-hard-state".to_vec()),
            ]),
            admitted_at: Instant::now(),
            outbound: Vec::new(),
            read_states: Vec::new(),
        })
        .unwrap();
    assert_eq!(
        service.status(),
        MultiRaftPersistenceStatus {
            pending_groups: 1,
            pending_records: 2,
            pending_bytes: 27,
        }
    );

    assert!(matches!(
        service.try_submit(PendingPersistenceGroup {
            raft_group_id: second_identity.raft_group_id,
            replica_id: second_identity.replica_id.0,
            timer_due: false,
            batch: HostedPersistenceBatch::new(vec![(
                RecordType::new(201),
                b"second-entry".to_vec(),
            )]),
            admitted_at: Instant::now(),
            outbound: Vec::new(),
            read_states: Vec::new(),
        }),
        Err(PersistenceAdmissionError::Capacity(_))
    ));
    assert_eq!(wal_state.lock().unwrap().append_calls, 0);

    service.bind_host_thread();
    service.dispatch_if_idle();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(1);
    let flushed = loop {
        if let Some(completion) = service.try_take_completion() {
            break completion;
        }
        assert!(std::time::Instant::now() < deadline);
        std::thread::yield_now();
    };
    assert_eq!(flushed.groups.len(), 1);
    assert_eq!(service.status(), MultiRaftPersistenceStatus::default());
    assert_eq!(wal_state.lock().unwrap().append_calls, 1);
}

#[test]
fn unknown_cross_group_wal_outcome_is_fanned_out_before_host_fences() {
    let (wal, wal_state) = BatchWal::new(true);
    let mut host = MultiRaftHost::new(NodeId(7), NodeRaftWal::new(wal));
    let first_identity = identity(10, 101);
    let second_identity = identity(20, 202);
    let first_completions = Arc::new(Mutex::new(Vec::new()));
    let second_completions = Arc::new(Mutex::new(Vec::new()));
    let completed = Arc::new(AtomicUsize::new(0));

    let _first_writer = host.issue_group_writer(first_identity).unwrap();
    let _second_writer = host.issue_group_writer(second_identity).unwrap();
    host.register_new_group(Box::new(PersistenceGroup {
        identity: first_identity,
        records: vec![(RecordType::new(301), b"first".to_vec())],
        pending: false,
        completions: Arc::clone(&first_completions),
        completed: Arc::clone(&completed),
    }))
    .unwrap();
    host.register_new_group(Box::new(PersistenceGroup {
        identity: second_identity,
        records: vec![(RecordType::new(302), b"second".to_vec())],
        pending: false,
        completions: Arc::clone(&second_completions),
        completed: Arc::clone(&completed),
    }))
    .unwrap();
    host.activate().unwrap();
    host.schedule_group_now(first_identity.raft_group_id)
        .unwrap();
    host.schedule_group_now(second_identity.raft_group_id)
        .unwrap();

    let budget = MultiRaftTurnBudget {
        max_groups: 2,
        max_messages: 0,
        max_ready_generations: 1,
        max_apply_entries: 1,
        max_apply_bytes: usize::MAX,
        max_snapshot_bytes: usize::MAX,
    };
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(1);
    let error = loop {
        match host.run_turn(0, budget) {
            Ok(_) => {
                assert!(std::time::Instant::now() < deadline);
                std::thread::yield_now();
            }
            Err(error) => break error,
        }
    };
    assert_eq!(error, MultiRaftHostError::RecoveryRequired);

    assert_eq!(wal_state.lock().unwrap().append_calls, 1);
    assert_eq!(completed.load(Ordering::SeqCst), 0);
    assert_eq!(first_completions.lock().unwrap().len(), 1);
    assert_eq!(second_completions.lock().unwrap().len(), 1);
    assert!(first_completions.lock().unwrap()[0].is_err());
    assert!(second_completions.lock().unwrap()[0].is_err());
    assert_eq!(
        host.run_turn(0, MultiRaftTurnBudget::default()),
        Err(MultiRaftHostError::RecoveryRequired)
    );
}

#[test]
fn scheduling_same_group_twice_does_not_duplicate_runnable_work() {
    let ticks = Arc::new(AtomicU64::new(0));
    let group_identity = identity(10, 101);
    let mut host = MultiRaftHost::new(NodeId(7), NodeRaftWal::new(TestWal));
    let _writer = host.issue_group_writer(group_identity).unwrap();
    host.register_new_group(Box::new(TestGroup {
        identity: group_identity,
        tick_behavior: TickBehavior::Healthy,
        ticks: Arc::clone(&ticks),
        stepped: Arc::new(AtomicU64::new(0)),
        outbound: Vec::new(),
    }))
    .unwrap();
    host.activate().unwrap();

    host.schedule_group_now(group_identity.raft_group_id)
        .unwrap();
    host.schedule_group_now(group_identity.raft_group_id)
        .unwrap();

    let result = host
        .run_turn(
            1,
            MultiRaftTurnBudget {
                max_groups: 2,
                max_messages: 0,
                max_ready_generations: 1,
                max_apply_entries: 1,
                max_apply_bytes: usize::MAX,
                max_snapshot_bytes: 1,
            },
        )
        .unwrap();

    assert_eq!(result.groups_serviced, 1);
    assert_eq!(ticks.load(Ordering::SeqCst), 1);
}

#[test]
fn shared_timer_does_not_run_a_group_before_its_deadline() {
    let ticks = Arc::new(AtomicU64::new(0));
    let group_identity = identity(10, 101);
    let mut host = MultiRaftHost::new(NodeId(7), NodeRaftWal::new(TestWal));
    let _writer = host.issue_group_writer(group_identity).unwrap();
    host.register_new_group(Box::new(TestGroup {
        identity: group_identity,
        tick_behavior: TickBehavior::Healthy,
        ticks: Arc::clone(&ticks),
        stepped: Arc::new(AtomicU64::new(0)),
        outbound: Vec::new(),
    }))
    .unwrap();
    host.activate().unwrap();
    host.schedule_group_after(group_identity.raft_group_id, 2)
        .unwrap();

    let budget = MultiRaftTurnBudget {
        max_groups: 1,
        max_messages: 0,
        max_ready_generations: 1,
        max_apply_entries: 1,
        max_apply_bytes: usize::MAX,
        max_snapshot_bytes: 1,
    };

    assert_eq!(host.run_turn(1, budget).unwrap().groups_serviced, 0);
    assert_eq!(ticks.load(Ordering::SeqCst), 0);
    assert_eq!(host.run_turn(1, budget).unwrap().groups_serviced, 1);
    assert_eq!(ticks.load(Ordering::SeqCst), 1);
}

#[test]
/// Realistic bug caught: a sparse timer that is removed when it expires
/// but never rearmed causes a healthy Raft group to stop sending
/// heartbeats and eventually trigger avoidable elections.
fn expired_group_timer_is_rearmed_after_each_turn() {
    let ticks = Arc::new(AtomicU64::new(0));
    let group_identity = identity(10, 101);
    let mut host = MultiRaftHost::new(NodeId(7), NodeRaftWal::new(TestWal));
    let _writer = host.issue_group_writer(group_identity).unwrap();
    host.register_new_group(Box::new(TestGroup {
        identity: group_identity,
        tick_behavior: TickBehavior::Healthy,
        ticks: Arc::clone(&ticks),
        stepped: Arc::new(AtomicU64::new(0)),
        outbound: Vec::new(),
    }))
    .unwrap();
    host.activate().unwrap();
    host.schedule_group_after(group_identity.raft_group_id, 1)
        .unwrap();

    let budget = MultiRaftTurnBudget {
        max_groups: 1,
        max_messages: 0,
        ..MultiRaftTurnBudget::default()
    };

    assert_eq!(host.run_turn(1, budget).unwrap().groups_serviced, 1);
    assert_eq!(host.run_turn(1, budget).unwrap().groups_serviced, 1);
    assert_eq!(ticks.load(Ordering::SeqCst), 2);
}

#[test]
fn queued_messages_remain_bounded_and_are_not_dropped_between_turns() {
    let stepped = Arc::new(AtomicU64::new(0));
    let group_identity = identity(10, 101);
    let mut host = MultiRaftHost::new(NodeId(7), NodeRaftWal::new(TestWal));
    let _writer = host.issue_group_writer(group_identity).unwrap();
    host.register_new_group(Box::new(TestGroup {
        identity: group_identity,
        tick_behavior: TickBehavior::Healthy,
        ticks: Arc::new(AtomicU64::new(0)),
        stepped: Arc::clone(&stepped),
        outbound: Vec::new(),
    }))
    .unwrap();
    host.activate().unwrap();

    for from in [20, 21] {
        host.enqueue_message(RoutedRaftMessage {
            raft_group_id: group_identity.raft_group_id,
            envelope: Envelope {
                from: RaftReplicaId::must(from),
                to: RaftReplicaId::must(group_identity.replica_id.0),
                msg: Message::PreVoteResponse(raft::message::PreVoteResponse {
                    term: 0,
                    vote_granted: true,
                }),
            },
            diagnostics: RoutedRaftMessageDiagnostics::default(),
        })
        .unwrap();
    }

    let budget = MultiRaftTurnBudget {
        max_groups: 2,
        max_messages: 1,
        ..MultiRaftTurnBudget::default()
    };

    assert_eq!(host.run_turn(0, budget).unwrap().messages_processed, 1);
    assert_eq!(stepped.load(Ordering::SeqCst), 1);
    assert_eq!(host.run_turn(0, budget).unwrap().messages_processed, 1);
    assert_eq!(stepped.load(Ordering::SeqCst), 2);
}

/// Realistic bug caught: a slow group can keep receiving transport wakeups
/// faster than the shared scheduler services it, allowing an unbounded
/// in-memory queue while node status reports no admission pressure.
#[test]
fn pending_message_admission_enforces_node_and_group_limits() {
    let group_identity = identity(10, 101);
    let mut host = MultiRaftHost::new_with_config(
        NodeId(7),
        NodeRaftWal::new(TestWal),
        MultiRaftHostConfig {
            max_pending_messages: 1,
            max_pending_group_messages: 1,
            ..MultiRaftHostConfig::default()
        },
    )
    .unwrap();
    let _writer = host.issue_group_writer(group_identity).unwrap();
    host.register_new_group(Box::new(healthy_group(group_identity, Vec::new())))
        .unwrap();
    host.activate().unwrap();

    let message = || RoutedRaftMessage {
        raft_group_id: group_identity.raft_group_id,
        envelope: Envelope {
            from: RaftReplicaId::must(20),
            to: RaftReplicaId::must(101),
            msg: Message::PreVoteResponse(raft::message::PreVoteResponse {
                term: 0,
                vote_granted: true,
            }),
        },
        diagnostics: RoutedRaftMessageDiagnostics::default(),
    };

    host.enqueue_message(message()).unwrap();
    assert!(matches!(
        host.enqueue_message(message()),
        Err(MultiRaftHostError::PendingMessagesFull { .. })
    ));
    assert_eq!(host.status().pending_message_count, 1);

    host.run_turn(0, MultiRaftTurnBudget::default()).unwrap();
    assert_eq!(host.status().pending_message_count, 0);
    assert_eq!(host.status().pending_message_bytes, 0);
}

#[test]
fn control_message_promotes_its_group_ahead_of_bulk_work() {
    let bulk_stepped = Arc::new(AtomicU64::new(0));
    let control_stepped = Arc::new(AtomicU64::new(0));
    let bulk_identity = identity(10, 101);
    let control_identity = identity(20, 202);
    let mut host = MultiRaftHost::new(NodeId(7), NodeRaftWal::new(TestWal));
    let _bulk_writer = host.issue_group_writer(bulk_identity).unwrap();
    let _control_writer = host.issue_group_writer(control_identity).unwrap();

    host.register_new_group(Box::new(TestGroup {
        identity: bulk_identity,
        tick_behavior: TickBehavior::Healthy,
        ticks: Arc::new(AtomicU64::new(0)),
        stepped: Arc::clone(&bulk_stepped),
        outbound: Vec::new(),
    }))
    .unwrap();
    host.register_new_group(Box::new(TestGroup {
        identity: control_identity,
        tick_behavior: TickBehavior::Healthy,
        ticks: Arc::new(AtomicU64::new(0)),
        stepped: Arc::clone(&control_stepped),
        outbound: Vec::new(),
    }))
    .unwrap();
    host.activate().unwrap();

    host.enqueue_message(RoutedRaftMessage {
        raft_group_id: bulk_identity.raft_group_id,
        envelope: Envelope {
            from: RaftReplicaId::must(1),
            to: RaftReplicaId::must(101),
            msg: Message::AppendEntries(raft::message::AppendEntriesRequest {
                term: 1,
                leader_id: RaftReplicaId::must(1),
                generation: 0,
                prev_log_index: 0,
                prev_log_term: 0,
                entries: vec![raft::entry::LogEntry::normal(1, 1, vec![1])],
                leader_commit: 0,
            }),
        },
        diagnostics: RoutedRaftMessageDiagnostics::default(),
    })
    .unwrap();
    host.enqueue_message(RoutedRaftMessage {
        raft_group_id: control_identity.raft_group_id,
        envelope: Envelope {
            from: RaftReplicaId::must(1),
            to: RaftReplicaId::must(202),
            msg: Message::RequestVoteResponse(raft::message::RequestVoteResponse {
                term: 1,
                vote_granted: true,
            }),
        },
        diagnostics: RoutedRaftMessageDiagnostics::default(),
    })
    .unwrap();

    let turn = host
        .run_turn(
            0,
            MultiRaftTurnBudget {
                max_groups: 1,
                max_messages: 1,
                ..MultiRaftTurnBudget::default()
            },
        )
        .unwrap();

    assert_eq!(turn.messages_processed, 1);
    assert_eq!(bulk_stepped.load(Ordering::SeqCst), 0);
    assert_eq!(control_stepped.load(Ordering::SeqCst), 1);
}

#[test]
fn snapshot_install_requests_use_the_control_lane() {
    let message = Envelope {
        from: RaftReplicaId::must(1),
        to: RaftReplicaId::must(101),
        msg: Message::InstallSnapshot(InstallSnapshotRequest::new(
            1,
            RaftReplicaId::must(1),
            SnapshotMetadata {
                snapshot_id: 1,
                last_included_index: 1,
                last_included_term: 1,
                conf_state: raft::types::ConfState::new(1, [RaftReplicaId::must(101)], []).unwrap(),
                last_removed_replica: None,
                size_bytes: 0,
                checksum: [0; 32],
            },
        )),
    };

    assert!(is_control_message(&message));
}

#[test]
fn status_lists_every_local_group_including_quarantined_groups() {
    let failing_identity = identity(10, 101);
    let healthy_identity = identity(20, 202);
    let mut host = MultiRaftHost::new(NodeId(7), NodeRaftWal::new(TestWal));
    let _failing_writer = host.issue_group_writer(failing_identity).unwrap();
    let _healthy_writer = host.issue_group_writer(healthy_identity).unwrap();

    host.register_new_group(Box::new(TestGroup {
        identity: failing_identity,
        tick_behavior: TickBehavior::GroupFailure,
        ticks: Arc::new(AtomicU64::new(0)),
        stepped: Arc::new(AtomicU64::new(0)),
        outbound: Vec::new(),
    }))
    .unwrap();
    host.register_new_group(Box::new(TestGroup {
        identity: healthy_identity,
        tick_behavior: TickBehavior::Healthy,
        ticks: Arc::new(AtomicU64::new(0)),
        stepped: Arc::new(AtomicU64::new(0)),
        outbound: Vec::new(),
    }))
    .unwrap();
    host.activate().unwrap();
    host.tick_all(1).unwrap();

    let status = host.status();
    assert_eq!(status.node_id, NodeId(7));
    assert_eq!(status.state, MultiRaftHostState::Active);
    assert_eq!(
        status
            .groups
            .iter()
            .map(|group| group.identity.raft_group_id)
            .collect::<Vec<_>>(),
        vec![RaftGroupId(10), RaftGroupId(20)]
    );
    assert_eq!(
        status.groups[0].quarantine_reason.as_deref(),
        Some("injected group-local failure")
    );
    assert!(status.groups[1].quarantine_reason.is_none());
}

#[test]
fn bounded_summary_caps_top_groups_and_includes_pending_proposals() {
    let mut status = MultiRaftHostStatus {
        node_id: NodeId(7),
        state: MultiRaftHostState::Active,
        pending_message_count: 528,
        pending_message_bytes: 5280,
        pending_persistence_groups: 0,
        pending_persistence_records: 0,
        pending_persistence_bytes: 0,
        groups: Vec::new(),
    };
    for index in 0..32 {
        status.groups.push(MultiRaftGroupStatus {
            identity: identity(index as u64 + 10, index as u64 + 101),
            role: None,
            leader_replica_id: None,
            term: 0,
            commit_index: 0,
            last_log_index: 0,
            applied_index: 0,
            snapshot_index: 0,
            uncommitted_bytes: 0,
            replication_inflight_bytes: 0,
            pending_work: false,
            pending_proposals: 0,
            apply_backlog_entries: 0,
            apply_backlog_bytes: 0,
            apply_backlog_age_ms: 0,
            apply_backlog_generations: 0,
            pending_messages: index + 1,
            pending_message_bytes: (index + 1) * 10,
            quarantine_reason: None,
            conf_state_version: None,
            joining: false,
            voters: Vec::new(),
            learners: Vec::new(),
            outgoing_voters: Vec::new(),
            replica_match_indices: Vec::new(),
            replica_inflight_bytes: Vec::new(),
            tablet_state_diagnostics: None,
            state_diagnostics_sample_unix_nanos: None,
            pending_conf_change_index: None,
            last_conf_change: None,
            last_removed_replica: None,
        });
    }

    let summary = status.bounded_summary(8);
    assert_eq!(summary.group_count, 32);
    assert_eq!(summary.pending_message_count, 528);
    assert_eq!(summary.top_groups.len(), 8);
    assert_eq!(summary.top_groups[0].pending_message_bytes, 320);
    assert_eq!(summary.top_groups[7].pending_message_bytes, 250);

    // This catches proposal-only load disappearing from the bounded view
    // when the same group has no queued network messages.
    for group in &mut status.groups {
        group.pending_messages = 0;
        group.pending_message_bytes = 0;
    }
    status.groups[0].pending_proposals = 2;

    let proposal_only_summary = status.bounded_summary(8);
    assert_eq!(proposal_only_summary.pending_proposal_count, 2);
    assert_eq!(proposal_only_summary.top_groups.len(), 1);
    assert_eq!(proposal_only_summary.top_groups[0].pending_proposals, 2);
}

/// Realistic bug caught: after local destruction, a delayed envelope must
/// be rejected as a tombstoned lifetime instead of being treated as an
/// unknown group that a later bootstrap could accidentally recreate.
#[test]
fn tombstoned_group_fences_delayed_messages_and_re_registration() {
    let group_identity = identity(10, 101);
    let mut host = MultiRaftHost::new(NodeId(7), NodeRaftWal::new(TestWal));
    let _writer = host.issue_group_writer(group_identity).unwrap();
    host.register_new_group(Box::new(healthy_group(group_identity, Vec::new())))
        .unwrap();
    host.activate().unwrap();

    host.tombstone_group(group_identity).unwrap();
    assert_eq!(host.group_count(), 0);

    let message = RoutedRaftMessage {
        raft_group_id: group_identity.raft_group_id,
        envelope: Envelope {
            from: RaftReplicaId::must(20),
            to: RaftReplicaId::must(group_identity.replica_id.0),
            msg: Message::PreVoteResponse(raft::message::PreVoteResponse {
                term: 1,
                vote_granted: true,
            }),
        },
        diagnostics: RoutedRaftMessageDiagnostics::default(),
    };
    assert_eq!(
        host.enqueue_message(message),
        Err(MultiRaftHostError::TombstonedReplica(group_identity))
    );
    assert!(matches!(
        host.issue_group_writer_after_activation(group_identity),
        Err(MultiRaftHostError::TombstonedReplica(identity)) if identity == group_identity
    ));
}

/// Realistic bug caught: restart recovery may have no active group object
/// left, but it must still install the durable tombstone before activation
/// so the first delayed envelope cannot enter an unknown-group path.
#[test]
fn startup_tombstone_is_admitted_without_a_group_runtime() {
    let group_identity = identity(10, 101);
    let mut host = MultiRaftHost::new(NodeId(7), NodeRaftWal::new(TestWal));
    let _writer = host.issue_group_writer(group_identity).unwrap();
    host.register_tombstoned_identity(group_identity).unwrap();
    host.activate().unwrap();

    let message = RoutedRaftMessage {
        raft_group_id: group_identity.raft_group_id,
        envelope: Envelope {
            from: RaftReplicaId::must(20),
            to: RaftReplicaId::must(group_identity.replica_id.0),
            msg: Message::PreVoteResponse(raft::message::PreVoteResponse {
                term: 1,
                vote_granted: true,
            }),
        },
        diagnostics: RoutedRaftMessageDiagnostics::default(),
    };
    assert!(matches!(
        host.enqueue_message(message),
        Err(MultiRaftHostError::TombstonedReplica(identity)) if identity == group_identity
    ));
}

#[test]
/// Catches publication of a ReadState retained by the compatibility
/// adapter after a higher-term message has removed local leadership.
fn deferred_read_states_require_the_current_leader_term() {
    let local = RaftReplicaId::must(101);
    let former_term = ReadState {
        request_ctx: b"former-term".to_vec(),
        index: 10,
        term: 4,
    };
    let current_term = ReadState {
        request_ctx: b"current-term".to_vec(),
        index: 11,
        term: 5,
    };
    let mut states = vec![former_term, current_term.clone()];

    retain_current_leader_read_states(&mut states, local, Some(local), 5);
    assert_eq!(states, vec![current_term]);

    retain_current_leader_read_states(&mut states, local, Some(RaftReplicaId::must(202)), 5);
    assert!(states.is_empty());
}
