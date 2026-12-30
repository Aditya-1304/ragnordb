use super::*;

/// Role reported by one hosted Raft replica in the node status snapshot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MultiRaftRole {
    Leader,
    Follower,
    Candidate,
}

impl MultiRaftRole {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Leader => "leader",
            Self::Follower => "follower",
            Self::Candidate => "candidate",
        }
    }
}

impl From<Role> for MultiRaftRole {
    fn from(role: Role) -> Self {
        match role {
            Role::Leader => Self::Leader,
            Role::Follower => Self::Follower,
            Role::Candidate => Self::Candidate,
        }
    }
}

/// Read-only status for one local Raft group and replica lifetime.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MultiRaftGroupStatus {
    pub identity: RaftReplicaIdentity,
    pub role: Option<MultiRaftRole>,
    pub leader_replica_id: Option<ReplicaId>,
    pub term: u64,
    pub commit_index: u64,
    pub last_log_index: u64,
    pub applied_index: u64,
    pub snapshot_index: u64,
    pub uncommitted_bytes: usize,
    pub replication_inflight_bytes: usize,
    pub pending_work: bool,
    /// Client proposals admitted by this group that still await an applied,
    /// rejected, or retryable terminal outcome.
    pub pending_proposals: usize,
    /// Incrementally tracked state-machine work waiting behind the contiguous
    /// applied frontier. These counters are diagnostic and also expose when
    /// admission is being throttled by the apply boundary.
    pub apply_backlog_entries: usize,
    pub apply_backlog_bytes: usize,
    pub apply_backlog_age_ms: u64,
    pub apply_backlog_generations: usize,
    pub pending_messages: usize,
    pub pending_message_bytes: usize,
    pub quarantine_reason: Option<String>,
    /// Durable membership epoch currently observed by the Raft core.
    pub conf_state_version: Option<u64>,
    /// True only for an explicitly bootstrapped passive joiner. A removed
    /// member is not relabeled as a joiner.
    pub joining: bool,
    pub voters: Vec<ReplicaId>,
    pub learners: Vec<ReplicaId>,
    pub outgoing_voters: Vec<ReplicaId>,
    /// Latest per-replica replication match frontier, including the local
    /// replica. This is diagnostic state and never drives host placement.
    pub replica_match_indices: Vec<(ReplicaId, u64)>,
    /// Latest per-follower replication window occupancy in encoded bytes.
    pub replica_inflight_bytes: Vec<(ReplicaId, usize)>,
    /// State-growth snapshot sampled by the tablet owner only in diagnostic
    /// mode; absent for lightweight and non-tablet group adapters.
    pub tablet_state_diagnostics: Option<ragnordb_tablet::command::TabletStateDiagnostics>,
    /// Wall-clock time of the last state-growth snapshot, in Unix nanoseconds.
    pub state_diagnostics_sample_unix_nanos: Option<u64>,
    /// First unapplied configuration entry, if one is outstanding.
    pub pending_conf_change_index: Option<u64>,
    /// Exact latest committed configuration entry `(index, term)`, when the
    /// core has retained that proof for post-removal metadata retirement.
    pub last_conf_change: Option<(u64, u64)>,
    /// Exact `(replica, index, term, resulting_conf_state_version)` proof for
    /// the latest committed removal, if one is known.
    pub last_removed_replica: Option<(ReplicaId, u64, u64, u64)>,
}

/// Lifecycle state of the physical MultiRaft host.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MultiRaftHostState {
    Registering,
    Active,
    RecoveryRequired,
}

impl MultiRaftHostState {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Registering => "registering",
            Self::Active => "active",
            Self::RecoveryRequired => "recovery_required",
        }
    }
}

/// Point-in-time node status. The group list is authoritative for every local
/// group, including groups that are quarantined and therefore no longer
/// runnable.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MultiRaftHostStatus {
    pub node_id: NodeId,
    pub state: MultiRaftHostState,
    pub pending_message_count: usize,
    pub pending_message_bytes: usize,
    pub pending_persistence_groups: usize,
    pub pending_persistence_records: usize,
    pub pending_persistence_bytes: usize,
    pub groups: Vec<MultiRaftGroupStatus>,
}

/// Bounded per-group load information suitable for continuously published
/// node metrics. Full group diagnostics remain available through
/// MultiRaftHostStatus when an operator explicitly requests them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MultiRaftGroupLoad {
    pub identity: RaftReplicaIdentity,
    pub role: Option<MultiRaftRole>,
    pub pending_proposals: usize,
    pub pending_messages: usize,
    pub pending_message_bytes: usize,
}

/// Aggregate host metrics with a bounded top-K view of queue pressure.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MultiRaftHostSummary {
    pub node_id: NodeId,
    pub state: MultiRaftHostState,
    pub pending_message_count: usize,
    pub pending_message_bytes: usize,
    pub pending_persistence_groups: usize,
    pub pending_persistence_records: usize,
    pub pending_persistence_bytes: usize,
    pub pending_proposal_count: usize,
    pub group_count: usize,
    pub leader_count: usize,
    pub candidate_count: usize,
    pub quarantined_group_count: usize,
    pub top_groups: Vec<MultiRaftGroupLoad>,
}

impl MultiRaftHostStatus {
    /// Project detailed status into a bounded aggregate. The cap prevents a
    /// continuously sampled admin/metrics response from scaling with the
    /// number of hosted tablets.
    pub fn bounded_summary(&self, max_top_groups: usize) -> MultiRaftHostSummary {
        const MAX_TOP_GROUPS: usize = 16;
        let mut top_groups = self
            .groups
            .iter()
            .filter(|group| {
                group.pending_proposals != 0
                    || group.pending_messages != 0
                    || group.pending_message_bytes != 0
            })
            .map(|group| MultiRaftGroupLoad {
                identity: group.identity,
                role: group.role,
                pending_proposals: group.pending_proposals,
                pending_messages: group.pending_messages,
                pending_message_bytes: group.pending_message_bytes,
            })
            .collect::<Vec<_>>();
        top_groups.sort_by(|left, right| {
            right
                .pending_message_bytes
                .cmp(&left.pending_message_bytes)
                .then_with(|| right.pending_messages.cmp(&left.pending_messages))
                .then_with(|| right.pending_proposals.cmp(&left.pending_proposals))
                .then_with(|| {
                    left.identity
                        .raft_group_id
                        .cmp(&right.identity.raft_group_id)
                })
                .then_with(|| left.identity.replica_id.cmp(&right.identity.replica_id))
        });
        top_groups.truncate(max_top_groups.min(MAX_TOP_GROUPS));

        MultiRaftHostSummary {
            node_id: self.node_id,
            state: self.state,
            pending_message_count: self.pending_message_count,
            pending_message_bytes: self.pending_message_bytes,
            pending_persistence_groups: self.pending_persistence_groups,
            pending_persistence_records: self.pending_persistence_records,
            pending_persistence_bytes: self.pending_persistence_bytes,
            pending_proposal_count: self
                .groups
                .iter()
                .map(|group| group.pending_proposals)
                .sum(),
            group_count: self.groups.len(),
            leader_count: self
                .groups
                .iter()
                .filter(|group| group.role == Some(MultiRaftRole::Leader))
                .count(),
            candidate_count: self
                .groups
                .iter()
                .filter(|group| group.role == Some(MultiRaftRole::Candidate))
                .count(),
            quarantined_group_count: self
                .groups
                .iter()
                .filter(|group| group.quarantine_reason.is_some())
                .count(),
            top_groups,
        }
    }
}

pub type SharedMultiRaftHostStatus = Arc<RwLock<MultiRaftHostStatus>>;
