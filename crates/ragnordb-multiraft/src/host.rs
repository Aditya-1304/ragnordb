//! Physical-node host for the independent Raft replicas assigned to one server.
//!
//! The host owns the cross-group admission boundary. It schedules bounded group
//! operations, keeps inbound work tagged by group, and preserves the per-group
//! Ready ordering delegated to each [`HostedRaftGroup`]. Prepared Ready records
//! enter one bounded persistence service, which coalesces eligible groups into
//! an ordered shared A-WAL sync. Shared A-WAL uncertainty still fences every
//! local replica.

mod group;
mod persistence;
mod propose;
mod register;
mod schedule;
mod status;
mod turn;

pub use group::*;
pub use persistence::*;
pub(crate) use schedule::*;
pub use status::*;

use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    sync::{Arc, Mutex, RwLock, mpsc},
    thread,
    time::Instant,
};

use raft::{
    core::{
        node::{
            LeadershipTransferError, LeadershipTransferStatus, ProposeError, RaftError,
            SnapshotInstallError, StepError,
        },
        read_index::{ReadIndexError, ReadState},
        ready::AdvanceError,
    },
    message::{Envelope, Message},
    traits::{log_store::LogStore, stable_store::StableStore},
    types::{ConfChange, ConfState, LogIndex, Role, Term},
};
use ragnordb_common::ids::{NodeId, RaftGroupId, ReplicaId};

use crate::{
    membership::conf_change_for_action,
    meta::{MetadataReconcileAction, MetadataReconcileActionKind},
    runtime::{
        RaftReadyLoop, RaftReadyStateMachine, RaftSnapshotStore, ReadyApplyError, ReadyLoopError,
        SnapshotCourier,
    },
    storage::{
        codec::RaftReplicaIdentity,
        persistence::{NodeRaftWal, NodeRaftWalHandle, RaftWal},
        recovery::RecoveredRaftStorage,
    },
};
use wal::{error::BatchAppendFailure, types::RecordType, wal::BatchAppendResult};

/// Wire envelope used by the byte-oriented Raft runtime.
pub type RaftMessageEnvelope = Envelope<Vec<u8>, Vec<u8>>;

/// An inter-node Raft envelope tagged with its logical group.
///
/// Raft-core envelopes identify replicas but intentionally do not identify a
/// logical group. A physical node may host multiple replica lifetimes, so the
/// transport boundary must carry this tag before the envelope reaches a local
/// `RaftReadyLoop`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RoutedRaftMessage {
    pub raft_group_id: RaftGroupId,
    pub envelope: RaftMessageEnvelope,
    /// Process-local and wire-carried timestamps used only by opt-in
    /// Stage 3.5.2b diagnostics. These fields never affect Raft decisions.
    pub diagnostics: RoutedRaftMessageDiagnostics,
}

/// Diagnostic timestamps attached to one routed message while it crosses the
/// persistence, transport, and host scheduling boundaries.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RoutedRaftMessageDiagnostics {
    /// Local monotonic completion of the Ready persistence that released this
    /// message, when the message depends on a persisted Ready.
    pub persistence_completed_at: Option<Instant>,
    /// Sender wall-clock enqueue time carried across the physical connection.
    pub transport_enqueued_unix_nanos: u64,
    /// Local monotonic time at which the transport decoded the complete frame.
    pub transport_received_at: Option<Instant>,
}

/// Result of admitting one client command to a particular hosted group.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HostedProposal {
    pub index: LogIndex,
    pub outbound: Vec<RoutedRaftMessage>,
}

/// Result of requesting leadership transfer for one hosted Raft group.
///
/// A transfer has no log index because it is a control-plane protocol action,
/// not a replicated database command. Its targeted control message still
/// crosses the host's normal group routing boundary before it is released.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HostedLeadershipTransfer {
    pub status: LeadershipTransferStatus,
    pub outbound: Vec<RoutedRaftMessage>,
}

/// Work limits for one physical-node host turn.
///
/// `max_groups` limits the number of group operations, while
/// `max_messages` limits inbound message operations. The remaining limits are
/// passed to group implementations through [`HostedGroupTurn`] accounting;
/// this keeps the node-level scheduler independent from tablet-specific apply
/// and snapshot implementations.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MultiRaftTurnBudget {
    pub max_groups: usize,
    pub max_messages: usize,
    pub max_ready_generations: usize,
    pub max_apply_entries: usize,
    pub max_apply_bytes: usize,
    pub max_snapshot_bytes: usize,
}

impl Default for MultiRaftTurnBudget {
    fn default() -> Self {
        Self {
            max_groups: 64,
            max_messages: 256,
            max_ready_generations: 1,
            max_apply_entries: 128,
            max_apply_bytes: 4 * 1024 * 1024,
            max_snapshot_bytes: usize::MAX,
        }
    }
}

/// Admission limits owned by one physical MultiRaft host.
///
/// Transport queues bound bytes before the host owns a message. These limits
/// protect the second boundary: messages already admitted to a slow group's
/// scheduler queue. Without both limits, a peer can continuously refill the
/// host while that group is waiting on a retryable Ready or persistence step.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MultiRaftHostConfig {
    pub max_pending_messages: usize,
    pub max_pending_message_bytes: usize,
    pub max_pending_group_messages: usize,
    pub max_pending_group_message_bytes: usize,
    pub max_proposal_bytes: usize,
    /// Maximum number of prepared Ready generations retained by the
    /// node-local persistence service before the next group is deferred.
    pub max_pending_persistence_groups: usize,
    /// Maximum number of A-WAL records retained by the persistence service
    /// while a cross-group batch is being assembled.
    pub max_pending_persistence_records: usize,
    /// Maximum encoded payload bytes retained by the persistence service while
    /// a cross-group batch is being assembled.
    pub max_pending_persistence_bytes: usize,
}

impl Default for MultiRaftHostConfig {
    fn default() -> Self {
        Self {
            max_pending_messages: 8 * 1024,
            max_pending_message_bytes: 64 * 1024 * 1024,
            max_pending_group_messages: 2 * 1024,
            max_pending_group_message_bytes: 16 * 1024 * 1024,
            max_proposal_bytes: 1024 * 1024,
            max_pending_persistence_groups: 64,
            max_pending_persistence_records: 4096,
            max_pending_persistence_bytes: 64 * 1024 * 1024,
        }
    }
}

impl MultiRaftHostConfig {
    fn validate(self) -> Result<(), MultiRaftHostError> {
        if self.max_pending_messages == 0
            || self.max_pending_message_bytes == 0
            || self.max_pending_group_messages == 0
            || self.max_pending_group_message_bytes == 0
            || self.max_proposal_bytes == 0
            || self.max_pending_persistence_groups == 0
            || self.max_pending_persistence_records == 0
            || self.max_pending_persistence_bytes == 0
        {
            return Err(MultiRaftHostError::InvalidConfiguration(
                "MultiRaft host limits must be non-zero".to_string(),
            ));
        }

        if self.max_pending_group_messages > self.max_pending_messages
            || self.max_pending_group_message_bytes > self.max_pending_message_bytes
        {
            return Err(MultiRaftHostError::InvalidConfiguration(
                "per-group pending limits cannot exceed node limits".to_string(),
            ));
        }

        Ok(())
    }
}

/// Work performed by one hosted group operation.
///
/// The node host can enforce group and message fairness without knowing how a
/// group applies committed entries or transfers snapshots. Concrete group
/// adapters report those finer-grained counters so callers can observe the
/// same budget boundary across metadata and tablet groups.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct HostedGroupTurn {
    pub outbound: Vec<RaftMessageEnvelope>,
    /// ReadIndex results released after this Ready generation's committed
    /// entries have applied. These states authorize a future read only after
    /// the consumer independently verifies the local applied frontier.
    pub read_states: Vec<ReadState>,
    pub ready_generations: usize,
    pub apply_entries: usize,
    pub snapshot_bytes: usize,
    pub(crate) persistence: Option<HostedPersistenceBatch>,
}

/// Result of one bounded host turn.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct MultiRaftTurnResult {
    pub groups_serviced: usize,
    pub messages_processed: usize,
    pub ready_generations: usize,
    pub apply_entries: usize,
    pub snapshot_bytes: usize,
    pub outbound: Vec<RoutedRaftMessage>,
    /// Read states released by hosted groups after their local apply boundary.
    pub read_states: Vec<(RaftGroupId, ReadState)>,
}

fn group_budget_for_completion(budget: MultiRaftTurnBudget) -> MultiRaftTurnBudget {
    MultiRaftTurnBudget {
        max_groups: 1,
        max_messages: 0,
        max_ready_generations: budget.max_ready_generations,
        max_apply_entries: budget.max_apply_entries,
        max_apply_bytes: budget.max_apply_bytes,
        max_snapshot_bytes: budget.max_snapshot_bytes,
    }
}

/// Type-erased lifecycle boundary for one hosted Raft replica.
///
/// Direct operations drain the complete Ready lifecycle before returning.
/// Budgeted scheduler operations may instead prepare a Ready and return its
/// records to the host for cross-group WAL batching; the host then calls
/// [`HostedRaftGroup::complete_persistence`] before releasing dependent output.
/// This prevents another caller from interleaving work between `step()` and
/// persistence/apply.
pub trait HostedRaftGroup: Send {
    fn identity(&self) -> RaftReplicaIdentity;

    /// Return the adapter-owned portion of the node status. The host adds
    /// queue and quarantine information because those counters belong to the
    /// physical-node scheduler rather than to an individual Raft core.
    fn status(&self) -> MultiRaftGroupStatus {
        MultiRaftGroupStatus {
            identity: self.identity(),
            role: None,
            leader_replica_id: None,
            term: 0,
            commit_index: 0,
            last_log_index: 0,
            applied_index: 0,
            snapshot_index: 0,
            uncommitted_bytes: 0,
            replication_inflight_bytes: 0,
            pending_work: self.has_pending_work(),
            pending_proposals: 0,
            apply_backlog_entries: 0,
            apply_backlog_bytes: 0,
            apply_backlog_age_ms: 0,
            apply_backlog_generations: 0,
            pending_messages: 0,
            pending_message_bytes: 0,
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
        }
    }

    /// Returns whether work from an earlier operation must be resumed before a
    /// new Raft mutation is admitted. Lightweight adapters may use the
    /// compatibility default because their operation is host-atomic.
    fn has_pending_work(&self) -> bool {
        false
    }

    /// Return the next logical timer delay for this group.
    ///
    /// The host owns the shared deadline scheduler, but the group owns the
    /// Raft role-specific interval. A leader normally returns its heartbeat
    /// interval, while a follower or candidate returns its current election
    /// timeout. `None` is reserved for a passive replica that should only be
    /// driven by inbound messages or explicit local work.
    fn next_timer_delay_ticks(&self) -> Option<u64> {
        None
    }

    fn is_leader(&self) -> bool {
        false
    }

    /// Returns whether the only pending work is a compatibility-path
    /// ReadState that can be safely invalidated by processing an inbound
    /// control message first. A normal outstanding Ready must continue to
    /// block message admission because its persistence/apply ordering is
    /// still owned by the group.
    fn has_only_deferred_read_states(&self) -> bool {
        false
    }

    /// Enables ReadIndex only after the group has crossed its current-term
    /// persistence and apply boundary. Adapters which still expose their own
    /// read barrier retain the safe default and must opt into this contract
    /// explicitly.
    fn activate_read_index(&mut self, _term: Term) -> Result<(), HostedGroupError> {
        Err(HostedGroupError::Rejected(
            "hosted group does not expose Raft ReadIndex admission".to_string(),
        ))
    }

    /// Admits one opaque ReadIndex context. Completion remains asynchronous;
    /// the resulting [`ReadState`] is returned from a later fully completed
    /// [`HostedGroupTurn`].
    fn read_index(&mut self, _context: Vec<u8>) -> Result<(), HostedGroupError> {
        Err(HostedGroupError::Rejected(
            "hosted group does not expose Raft ReadIndex admission".to_string(),
        ))
    }

    fn tick_and_drain(&mut self, ticks: u64) -> Result<Vec<RaftMessageEnvelope>, HostedGroupError>;

    fn step_and_drain(
        &mut self,
        message: RaftMessageEnvelope,
    ) -> Result<Vec<RaftMessageEnvelope>, HostedGroupError>;

    fn propose_and_drain(
        &mut self,
        command: Vec<u8>,
        encoded_len: usize,
    ) -> Result<(LogIndex, Vec<RaftMessageEnvelope>), HostedGroupError>;

    /// Admits one typed membership transition through the same Ready and
    /// shared-WAL boundary as an application proposal.
    fn propose_conf_change(
        &mut self,
        _change: ConfChange,
    ) -> Result<(LogIndex, Vec<RaftMessageEnvelope>), HostedGroupError> {
        Err(HostedGroupError::Rejected(
            "hosted group does not expose Raft membership proposals".to_string(),
        ))
    }

    /// Requests leadership transfer without treating the control-plane action
    /// as an application or membership proposal.
    fn transfer_leadership(
        &mut self,
        _target: ReplicaId,
        _timeout_ticks: u64,
    ) -> Result<(LeadershipTransferStatus, Vec<RaftMessageEnvelope>), HostedGroupError> {
        Err(HostedGroupError::Rejected(
            "hosted group does not expose Raft leadership transfer".to_string(),
        ))
    }

    /// Executes one bounded group turn. Group adapters with finer-grained
    /// apply or snapshot work can override this method; the default preserves
    /// the existing host-group contract while the host still enforces
    /// cross-group fairness and inbound message limits.
    fn tick_and_drain_budgeted(
        &mut self,
        ticks: u64,
        _budget: MultiRaftTurnBudget,
    ) -> Result<HostedGroupTurn, HostedGroupError> {
        self.tick_and_drain(ticks).map(|outbound| HostedGroupTurn {
            outbound,
            ..HostedGroupTurn::default()
        })
    }

    fn step_and_drain_budgeted(
        &mut self,
        message: RaftMessageEnvelope,
        _budget: MultiRaftTurnBudget,
    ) -> Result<HostedGroupTurn, HostedGroupError> {
        self.step_and_drain(message)
            .map(|outbound| HostedGroupTurn {
                outbound,
                ..HostedGroupTurn::default()
            })
    }

    /// Prepare group work without publishing outbound messages that depend on
    /// its Ready persistence. The default keeps compatibility with lightweight
    /// host adapters that do not expose a two-phase persistence lifecycle.
    fn tick_and_prepare_budgeted(
        &mut self,
        ticks: u64,
        budget: MultiRaftTurnBudget,
    ) -> Result<HostedGroupTurn, HostedGroupError> {
        self.tick_and_drain_budgeted(ticks, budget)
    }

    fn step_and_prepare_budgeted(
        &mut self,
        message: RaftMessageEnvelope,
        budget: MultiRaftTurnBudget,
    ) -> Result<HostedGroupTurn, HostedGroupError> {
        self.step_and_drain_budgeted(message, budget)
    }

    /// Process a routed transport message while retaining its local receive
    /// timestamp through Ready creation when the adapter supports that trace.
    fn step_and_prepare_budgeted_with_receive_time(
        &mut self,
        message: RaftMessageEnvelope,
        budget: MultiRaftTurnBudget,
        _transport_received_at: Option<Instant>,
    ) -> Result<HostedGroupTurn, HostedGroupError> {
        self.step_and_prepare_budgeted(message, budget)
    }

    /// Complete a group whose records were included in the shared WAL batch.
    /// The default has no group-owned persistence to complete.
    fn complete_persistence(
        &mut self,
        _outcome: Result<BatchAppendResult, BatchAppendFailure>,
        _budget: MultiRaftTurnBudget,
    ) -> Result<HostedGroupTurn, HostedGroupError> {
        Ok(HostedGroupTurn::default())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HostState {
    Registering,
    Active,
    RecoveryRequired,
}

/// Minimum physical-node multi-Raft host.
///
/// All recovered identities must be registered before [`Self::activate`]. The
/// caller must obtain each group's writer through `NodeRaftWal::group_writer_for`
/// before activation; activation seals that registration so retention always
/// considers every replica represented in the shared WAL.
pub struct MultiRaftHost<W>
where
    W: RaftWal + Send + 'static,
{
    node_id: NodeId,

    /// The one physical Raft persistence authority for this node.
    node_wal: NodeRaftWal<W>,

    /// Node-local admission limits for work already handed to the scheduler.
    config: MultiRaftHostConfig,

    state: HostState,

    groups: BTreeMap<RaftGroupId, Box<dyn HostedRaftGroup>>,

    /// Fair FIFO work queue. Membership is deduplicated so repeated wakeups
    /// cannot turn one group into an unbounded sequence of adjacent turns.
    runnable: RunnableGroupQueue,

    /// One logical timer wheel shared by all local groups. Timer expiration
    /// only makes a group runnable; it never bypasses the group-turn budget.
    timers: GroupTimerScheduler,

    /// Prevents a scheduled wall-clock tick from being advanced twice when
    /// the caller schedules due groups and then executes their bounded turn.
    timer_advance_pending: bool,

    /// Timer work is tracked separately from ordinary queued messages. This
    /// preserves the Raft clock event when a group also has inbound traffic;
    /// a message must not accidentally consume the only turn for an expired
    /// election or heartbeat deadline.
    timer_due: BTreeMap<RaftGroupId, u64>,

    /// Inbound messages remain owned by their tagged group until that group is
    /// serviced. Control messages are kept ahead of bulk append traffic within
    /// the same group, but no message is acknowledged by merely queueing it.
    pending_messages: BTreeMap<RaftGroupId, PendingGroupMessages>,

    pending_message_count: usize,
    pending_message_bytes: usize,

    /// Durable identities discovered by the one shared-WAL scan which have
    /// not yet been accounted for by startup reconstruction.
    pending_recovered: BTreeSet<RaftReplicaIdentity>,

    /// Identities for which this host issued an identity-bound writer.
    ///
    /// A hosted group cannot be registered without first obtaining its WAL
    /// handle from the same NodeRaftWal owned by this host.
    issued_writers: BTreeSet<RaftReplicaIdentity>,

    /// Durable lifecycle tombstones mirrored into the live host admission
    /// boundary. A tombstoned identity is fenced before group lookup so stale
    /// messages cannot turn an absent group into a new allocation.
    tombstoned: BTreeSet<RaftReplicaIdentity>,

    /// Permanently isolated groups for this process lifetime.
    ///
    /// Group-local corruption/apply/snapshot failures do not stop unrelated
    /// Raft groups. Shared-WAL uncertainty still moves the entire host into
    /// RecoveryRequired.
    quarantined: BTreeMap<RaftGroupId, String>,

    /// The single bounded preparation queue used to assemble the next
    /// cross-group A-WAL batch. It shares the node-wide WAL state with the
    /// registration handle above but is the only host path that appends the
    /// prepared cross-group batch.
    persistence: PersistenceService<W>,
}

impl<W> MultiRaftHost<W>
where
    W: RaftWal + Send + 'static,
{
    pub fn new(node_id: NodeId, node_wal: NodeRaftWal<W>) -> Self {
        Self::new_with_config(node_id, node_wal, MultiRaftHostConfig::default())
            .expect("MultiRaftHostConfig::default must be valid")
    }

    pub fn new_with_config(
        node_id: NodeId,
        node_wal: NodeRaftWal<W>,
        config: MultiRaftHostConfig,
    ) -> Result<Self, MultiRaftHostError> {
        config.validate()?;
        let persistence = PersistenceService::new(node_wal.clone(), config);

        Ok(Self {
            node_id,
            node_wal,
            config,
            state: HostState::Registering,
            groups: BTreeMap::new(),
            runnable: RunnableGroupQueue::default(),
            timers: GroupTimerScheduler::default(),
            timer_advance_pending: false,
            timer_due: BTreeMap::new(),
            pending_messages: BTreeMap::new(),
            pending_message_count: 0,
            pending_message_bytes: 0,
            pending_recovered: BTreeSet::new(),
            issued_writers: BTreeSet::new(),
            tombstoned: BTreeSet::new(),
            quarantined: BTreeMap::new(),
            persistence,
        })
    }

    pub fn from_recovered(
        node_id: NodeId,
        node_wal: NodeRaftWal<W>,
        recovered: &RecoveredRaftStorage,
    ) -> Self {
        Self::from_recovered_with_config(
            node_id,
            node_wal,
            recovered,
            MultiRaftHostConfig::default(),
        )
        .expect("MultiRaftHostConfig::default must be valid")
    }

    pub fn from_recovered_with_config(
        node_id: NodeId,
        node_wal: NodeRaftWal<W>,
        recovered: &RecoveredRaftStorage,
        config: MultiRaftHostConfig,
    ) -> Result<Self, MultiRaftHostError> {
        config.validate()?;
        let persistence = PersistenceService::new(node_wal.clone(), config);

        Ok(Self {
            node_id,
            node_wal,
            config,
            state: HostState::Registering,
            groups: BTreeMap::new(),
            runnable: RunnableGroupQueue::default(),
            timers: GroupTimerScheduler::default(),
            timer_advance_pending: false,
            timer_due: BTreeMap::new(),
            pending_messages: BTreeMap::new(),
            pending_message_count: 0,
            pending_message_bytes: 0,
            pending_recovered: recovered
                .replicas()
                .map(|(identity, _)| *identity)
                .collect(),
            issued_writers: BTreeSet::new(),
            tombstoned: BTreeSet::new(),
            quarantined: BTreeMap::new(),
            persistence,
        })
    }

    pub fn node_id(&self) -> NodeId {
        self.node_id
    }

    /// Clone the node-wide WAL authority.
    ///
    /// Clones share the same physical persistence state and recovery fence.
    pub fn node_wal(&self) -> NodeRaftWal<W> {
        self.node_wal.clone()
    }

    pub fn group_count(&self) -> usize {
        self.groups.len()
    }

    pub fn group_failure(&self, raft_group_id: RaftGroupId) -> Option<&str> {
        self.quarantined.get(&raft_group_id).map(String::as_str)
    }

    pub fn config(&self) -> MultiRaftHostConfig {
        self.config
    }

    /// Capture a point-in-time view of every local group and scheduler queue.
    ///
    /// This method is observational: it does not acquire a persistence handle,
    /// advance a Ready generation, or change runnable-queue membership. A
    /// caller may therefore publish the returned value to an admin endpoint
    /// without weakening the host's durability boundary.
    pub fn group_status(&self, raft_group_id: RaftGroupId) -> Option<MultiRaftGroupStatus> {
        self.groups.get(&raft_group_id).map(|group| group.status())
    }

    pub fn status(&self) -> MultiRaftHostStatus {
        let state = match self.state {
            HostState::Registering => MultiRaftHostState::Registering,
            HostState::Active => MultiRaftHostState::Active,
            HostState::RecoveryRequired => MultiRaftHostState::RecoveryRequired,
        };
        let persistence = self.persistence.status();

        let groups = self
            .groups
            .iter()
            .map(|(raft_group_id, group)| {
                let mut status = group.status();
                let pending = self.pending_messages.get(raft_group_id);
                status.pending_messages = pending.map_or(0, PendingGroupMessages::len);
                status.pending_message_bytes = pending.map_or(0, PendingGroupMessages::wire_bytes);
                status.quarantine_reason = self.quarantined.get(raft_group_id).cloned();
                status
            })
            .collect::<Vec<_>>();

        MultiRaftHostStatus {
            node_id: self.node_id,
            state,
            pending_message_count: self.pending_message_count,
            pending_message_bytes: self.pending_message_bytes,
            pending_persistence_groups: persistence.pending_groups,
            pending_persistence_records: persistence.pending_records,
            pending_persistence_bytes: persistence.pending_bytes,
            groups,
        }
    }

    /// Makes one registered group eligible for the next host turn.
    pub fn schedule_group_now(
        &mut self,
        raft_group_id: RaftGroupId,
    ) -> Result<(), MultiRaftHostError> {
        self.ensure_active()?;
        self.ensure_schedulable_group(raft_group_id)?;
        self.runnable.enqueue(raft_group_id);
        Ok(())
    }

    /// Schedules one registered group after a number of logical host ticks.
    ///
    /// The deadline is coalesced with an earlier deadline for the same group;
    /// a later wakeup must never postpone an already-due Raft timer.
    pub fn schedule_group_after(
        &mut self,
        raft_group_id: RaftGroupId,
        delay: u64,
    ) -> Result<(), MultiRaftHostError> {
        self.ensure_active()?;
        self.ensure_schedulable_group(raft_group_id)?;
        self.timers.schedule_after(raft_group_id, delay);
        Ok(())
    }

    /// Seed the event scheduler for groups admitted during startup. This is a
    /// one-time lifecycle action; explicit per-group deadlines remain
    /// authoritative and are never postponed by the startup seed.
    pub fn schedule_all_groups_after(&mut self, delay: u64) -> Result<(), MultiRaftHostError> {
        self.ensure_active()?;
        let group_ids = self.groups.keys().copied().collect::<Vec<_>>();
        for raft_group_id in group_ids {
            self.timers.schedule_after(raft_group_id, delay);
        }
        Ok(())
    }

    /// Advance the event scheduler and enqueue only groups whose logical Raft
    /// timer expired. The production host loop uses this boundary instead of
    /// enumerating every registered group on every wall-clock tick.
    pub fn schedule_due_ticks(&mut self, ticks: u64) -> Result<(), MultiRaftHostError> {
        self.ensure_active()?;
        for (raft_group_id, due_ticks) in self.timers.advance(ticks) {
            if self.groups.contains_key(&raft_group_id)
                && !self.quarantined.contains_key(&raft_group_id)
            {
                self.timer_due
                    .entry(raft_group_id)
                    .and_modify(|pending| *pending = pending.saturating_add(due_ticks))
                    .or_insert(due_ticks);
                self.runnable.enqueue_control(raft_group_id);
            }
        }
        self.timer_advance_pending = true;
        Ok(())
    }

    /// Enables the Raft core's ReadIndex path for one hosted group after the
    /// caller has applied that group's current-term activation entry.
    ///
    /// The host owns this admission boundary so a caller cannot bypass group
    /// quarantine, shared-WAL health, or the per-group Ready ordering. The
    /// operation does not itself create a read result; a later
    /// [`Self::run_turn`] delivers any completed [`ReadState`] values.
    pub fn activate_read_index(
        &mut self,
        raft_group_id: RaftGroupId,
        term: Term,
    ) -> Result<(), MultiRaftHostError> {
        self.ensure_active()?;
        self.ensure_schedulable_group(raft_group_id)?;

        let result = self
            .groups
            .get_mut(&raft_group_id)
            .expect("schedulable group must be registered")
            .activate_read_index(term);

        self.finish_group_admission(raft_group_id, result)
    }

    /// Admits one opaque quorum-confirmed read context for a hosted group.
    ///
    /// Admission is asynchronous. The group is scheduled immediately so its
    /// outbound ReadIndex messages and, after quorum confirmation, its
    /// persisted/applied Ready read states flow through the ordinary host
    /// turn. The caller correlates completion using the returned context in
    /// [`MultiRaftTurnResult::read_states`].
    pub fn read_index(
        &mut self,
        raft_group_id: RaftGroupId,
        context: Vec<u8>,
    ) -> Result<(), MultiRaftHostError> {
        self.ensure_active()?;
        self.ensure_schedulable_group(raft_group_id)?;

        let result = self
            .groups
            .get_mut(&raft_group_id)
            .expect("schedulable group must be registered")
            .read_index(context);

        self.finish_group_admission(raft_group_id, result)
    }

    /// Return the number of logical ticks until the earliest group deadline.
    ///
    /// A zero result means the deadline is already due and the caller should
    /// run the host immediately. The method intentionally exposes no group
    /// identity: placement and timer ownership remain inside the host.
    pub fn next_timer_delay_ticks(&self) -> Option<u64> {
        self.timers
            .next_deadline()
            .map(|deadline| deadline.saturating_sub(self.timers.now))
    }

    /// Whether the host has work that should be serviced without parking.
    pub fn has_runnable_work(&self) -> bool {
        !self.runnable.is_empty()
    }

    /// Delivers an inbound group-tagged Raft message through the legacy direct
    /// path. New host loops should use [`Self::enqueue_message`] and
    /// [`Self::run_turn`] so message and group budgets remain effective.
    pub fn route(
        &mut self,
        message: RoutedRaftMessage,
    ) -> Result<Vec<RoutedRaftMessage>, MultiRaftHostError> {
        self.ensure_active()?;
        let raft_group_id = message.raft_group_id;
        self.validate_message(&message)?;

        if self
            .groups
            .get(&raft_group_id)
            .is_some_and(|group| group.has_pending_work())
            || self
                .pending_messages
                .get(&raft_group_id)
                .is_some_and(|pending| !pending.is_empty())
        {
            return Err(MultiRaftHostError::GroupRetryable {
                raft_group_id,
                reason: "group already has queued work; use the bounded host turn".to_string(),
            });
        }

        let control = is_control_message(&message.envelope);
        self.enqueue_message(message)?;
        assert!(
            self.runnable.remove(raft_group_id),
            "a newly admitted route message must make its group runnable"
        );
        if control {
            self.runnable.enqueue_control(raft_group_id);
        } else {
            self.runnable.enqueue(raft_group_id);
        }
        self.run_turn(
            0,
            MultiRaftTurnBudget {
                max_groups: 1,
                max_messages: 1,
                max_ready_generations: 1,
                max_apply_entries: 128,
                max_apply_bytes: 4 * 1024 * 1024,
                max_snapshot_bytes: usize::MAX,
            },
        )
        .map(|turn| {
            turn.outbound
                .into_iter()
                .filter(|message| message.raft_group_id == raft_group_id)
                .collect()
        })
    }

    /// Tick every healthy local group once.
    ///
    /// A group-local failure quarantines only that group and iteration
    /// continues. Shared-WAL uncertainty aborts the complete host immediately.
    pub fn tick_all(&mut self, ticks: u64) -> Result<Vec<RoutedRaftMessage>, MultiRaftHostError> {
        self.ensure_active()?;

        let group_ids: Vec<_> = self.groups.keys().copied().collect();

        // This compatibility API deliberately retains the old "tick every
        // group" contract used by standalone host callers and tests. Advance
        // the shared clock without consuming sparse deadlines, then mark each
        // healthy group with the exact tick delta it must receive. The
        // production runtime uses `run_turn` directly and never takes this
        // all-groups path.
        self.timers.advance_clock(ticks);

        for raft_group_id in group_ids.iter().copied() {
            if !self.quarantined.contains_key(&raft_group_id) {
                self.timer_due
                    .entry(raft_group_id)
                    .and_modify(|pending| *pending = pending.saturating_add(ticks))
                    .or_insert(ticks);
                self.runnable.enqueue(raft_group_id);
            }
        }

        self.run_turn(
            0,
            MultiRaftTurnBudget {
                max_groups: group_ids.len(),
                max_messages: 0,
                ..MultiRaftTurnBudget::default()
            },
        )
        .map(|turn| turn.outbound)
    }

    fn ensure_registering(&self) -> Result<(), MultiRaftHostError> {
        match self.state {
            HostState::Registering => Ok(()),
            HostState::Active => Err(MultiRaftHostError::AlreadyActive),
            HostState::RecoveryRequired => Err(MultiRaftHostError::RecoveryRequired),
        }
    }

    fn ensure_active(&mut self) -> Result<(), MultiRaftHostError> {
        // An asynchronous WAL worker may have fenced the shared owner before
        // the host has consumed its completion. Keep this active turn alive
        // long enough to fan the exact outcome out to every prepared group;
        // otherwise an unknown batch would strand their Ready generations.
        if self.node_wal.recovery_required() && !self.persistence.in_flight {
            self.state = HostState::RecoveryRequired;
        }
        match self.state {
            HostState::Active => Ok(()),
            HostState::Registering => Err(MultiRaftHostError::NotActive),
            HostState::RecoveryRequired => Err(MultiRaftHostError::RecoveryRequired),
        }
    }

    fn ensure_shared_wal_healthy(&mut self) -> Result<(), MultiRaftHostError> {
        if self.node_wal.recovery_required() {
            self.state = HostState::RecoveryRequired;
            Err(MultiRaftHostError::RecoveryRequired)
        } else {
            Ok(())
        }
    }

    fn ensure_shared_wal_healthy_for_turn(&mut self) -> Result<(), MultiRaftHostError> {
        if self.node_wal.recovery_required() && !self.persistence.in_flight {
            self.state = HostState::RecoveryRequired;
            Err(MultiRaftHostError::RecoveryRequired)
        } else {
            Ok(())
        }
    }
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum MultiRaftHostError {
    #[error("invalid MultiRaft host configuration: {0}")]
    InvalidConfiguration(String),
    #[error("the host has not completed local replica registration")]
    NotActive,
    #[error("the host is already active")]
    AlreadyActive,
    #[error("the shared Raft WAL requires full node recovery")]
    RecoveryRequired,
    #[error("no local replica is registered for Raft group {0:?}")]
    UnknownGroup(RaftGroupId),
    #[error("replica lifetime {0:?} is permanently tombstoned")]
    TombstonedReplica(RaftReplicaIdentity),
    #[error("invalid Raft envelope: {0}")]
    InvalidMessage(String),
    #[error(
        "pending Raft messages for group {raft_group_id:?} exceeded the admission limit: {reason}"
    )]
    PendingMessagesFull {
        raft_group_id: RaftGroupId,
        reason: String,
    },
    #[error(
        "proposal for Raft group {raft_group_id:?} is {encoded_len} bytes, maximum is {max_bytes}"
    )]
    ProposalTooLarge {
        raft_group_id: RaftGroupId,
        encoded_len: usize,
        max_bytes: usize,
    },
    #[error(
        "prepared persistence request for group {raft_group_id:?} exceeds the service limit: {record_count} records and {encoded_bytes} bytes (maximum {max_records} records and {max_bytes} bytes)"
    )]
    PersistenceRequestTooLarge {
        raft_group_id: RaftGroupId,
        record_count: usize,
        encoded_bytes: usize,
        max_records: usize,
        max_bytes: usize,
    },
    #[error(
        "Raft envelope for group {raft_group_id:?} targets replica {received:?}, not local replica {expected:?}"
    )]
    RecipientMismatch {
        raft_group_id: RaftGroupId,
        expected: ReplicaId,
        received: ReplicaId,
    },
    #[error("Raft group {0:?} is already registered on this node")]
    DuplicateGroup(RaftGroupId),
    #[error(
        "Raft group {raft_group_id:?} is registered for {expected:?}, not requested lifetime {received:?}"
    )]
    ReplicaIdentityMismatch {
        raft_group_id: RaftGroupId,
        expected: RaftReplicaIdentity,
        received: RaftReplicaIdentity,
    },
    #[error("recovered identity {0:?} must use the recovered startup path")]
    RecoveredIdentityRequiresRecovery(RaftReplicaIdentity),
    #[error("identity {0:?} was not discovered by shared-WAL recovery")]
    UnexpectedRecovered(RaftReplicaIdentity),
    #[error("cannot activate before recovering local replica identities: {0:?}")]
    MissingRecovered(Vec<RaftReplicaIdentity>),
    #[error("could not seal shared-WAL retention registry: {0}")]
    RetentionRegistry(String),
    #[error("hosted Raft group {raft_group_id:?} failed: {reason}")]
    Group {
        raft_group_id: RaftGroupId,
        reason: String,
    },
    #[error("Raft group {raft_group_id:?} temporarily could not complete operation: {reason}")]
    GroupRetryable {
        raft_group_id: RaftGroupId,
        reason: String,
    },

    #[error("Raft group {raft_group_id:?} rejected operation without failing: {reason}")]
    GroupRejected {
        raft_group_id: RaftGroupId,
        reason: String,
    },
    #[error(
        "membership observation for Raft group {raft_group_id:?} is stale: expected {expected}, observed {observed}"
    )]
    StaleMembershipObservation {
        raft_group_id: RaftGroupId,
        expected: u64,
        observed: u64,
    },
    #[error(
        "membership action for Raft group {raft_group_id:?} requires leadership transfer before removing replica {replica_id:?}"
    )]
    LeaderTransferRequired {
        raft_group_id: RaftGroupId,
        replica_id: ReplicaId,
    },
    #[error("membership action for Raft group {raft_group_id:?} is stale or invalid: {reason}")]
    StaleMembershipAction {
        raft_group_id: RaftGroupId,
        reason: String,
    },
    #[error(
        "Raft WAL writer for replica lifetime {0:?} \
         was not issued by this MultiRaft host"
    )]
    WalWriterNotIssued(RaftReplicaIdentity),

    #[error(
        "Raft WAL writer for replica lifetime {0:?} \
         was already issued"
    )]
    WalWriterAlreadyIssued(RaftReplicaIdentity),

    #[error("could not register replica lifetime with shared Raft WAL: {0}")]
    WalRegistration(String),

    #[error("Raft group {raft_group_id:?} is quarantined: {reason}")]
    GroupQuarantined {
        raft_group_id: RaftGroupId,
        reason: String,
    },
}

#[cfg(test)]
mod tests;
