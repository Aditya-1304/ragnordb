//! Deterministic replicated state owned by the metadata Raft group.
//!
//! Metadata contains durable desired topology and SQL catalog state.
//! Current leaders and committed Raft `ConfState` are intentionally separate
//! authorities.
//!
//! A syntactically valid committed command may be rejected by metadata
//! preconditions without damaging the Raft state machine. Such outcomes are
//! represented by `MetadataApplyOutcome::Rejected`; only malformed committed
//! bytes or an invalid snapshot are fatal state-machine errors.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

use ragnordb_common::{
    Error, Result,
    catalog_codec::{IndexDefinition, TableDefinition, dropped_name, is_dropped_name},
    ids::{
        ClientRequestId, CommandKind, LogicalCommandId, NodeId, RaftGroupId, ReplicaId, RequestId,
        TableId, TabletId, Timestamp,
    },
    metadata_codec::{
        CreateTableRequest, DesiredReplica, DesiredReplicaPlacement, DesiredReplicaRole,
        INITIAL_METADATA_RAFT_GROUP_HIGH_WATER, INITIAL_METADATA_TABLET_HIGH_WATER, MergePhase,
        MergeStep, MetadataAllocatorState, MetadataCachedOutcome, MetadataClientSession,
        MetadataCommand, MetadataGcProtection, MetadataRequestDeduplication, MetadataSnapshot,
        NodeDescriptor, NodeLifecycle, PartitionSpec, PlacementPolicy, ReplicaMove,
        RetiredReplicaLifetime, TabletDescriptor, TabletMerge, TabletSplit,
    },
};

use crate::{Catalog, ColumnSchema, TableSchema};

/// Phase 5.2 creates one initial ordered range per table. The persisted table
/// count remains only an initial topology hint; live ownership is descriptor
/// metadata and may change without changing the table identity.
const INITIAL_TABLET_COUNT: u32 = 1;

/// Initial desired replication factor. Small development clusters use every
/// available node up to this limit; larger clusters do not join every node to
/// every newly created tablet group.
const INITIAL_REPLICATION_FACTOR: usize = 3;

/// Cluster-global identities assigned by one successful atomic CREATE TABLE.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MetadataTableCreated {
    pub table_id: TableId,
    pub tablet_id: TabletId,
    pub raft_group_id: RaftGroupId,
}

/// Result of applying one already-committed metadata command.
///
/// `Rejected` is part of normal deterministic state-machine behavior. It must
/// eventually be returned to the proposal waiter, but must never quarantine the
/// metadata Raft group.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MetadataApplyOutcome {
    Applied,
    AlreadyApplied,
    ClientRegistered {
        client_id: u128,
        session_epoch: u64,
    },
    ClientRenewed,
    TimestampsReserved {
        reserved_from: Timestamp,
        reserved_until: Timestamp,
    },
    TableCreated(MetadataTableCreated),
    Rejected(MetadataRejection),
}

impl MetadataApplyOutcome {
    pub const fn changed_state(&self) -> bool {
        matches!(
            self,
            Self::Applied
                | Self::ClientRegistered { .. }
                | Self::ClientRenewed
                | Self::TimestampsReserved { .. }
                | Self::TableCreated(_)
        )
    }
}

/// Deterministic logical rejection of a committed metadata command.
///
/// These are not storage corruption and not Raft failures.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum MetadataRejection {
    #[error("metadata command is invalid: {0}")]
    InvalidCommand(String),

    #[error("metadata has not committed ClusterInitialized")]
    NotInitialized,

    #[error("metadata is already initialized for cluster {existing}, not {received}")]
    ClusterConflict { existing: String, received: String },

    #[error("metadata has no registered retry session for client {0}")]
    UnknownClient(u128),

    #[error(
        "client {client_id} session epoch conflicts with durable epoch {existing}; received {received}"
    )]
    ClientSessionEpochConflict {
        client_id: u128,
        existing: u64,
        received: u64,
    },

    #[error("client {0} session epoch space is exhausted")]
    ClientSessionEpochExhausted(u128),

    #[error("client {client_id} acknowledgement regressed from {existing} to {received}")]
    AcknowledgementRegression {
        client_id: u128,
        existing: u64,
        received: u64,
    },

    #[error("client {0} retry horizon sequence space is exhausted")]
    RetryHorizonExhausted(u128),

    #[error(
        "node {} is already registered with a different directory record",
        .0.0
    )]
    NodeIdConflict(NodeId),

    #[error(
        "node {} cannot transition from lifecycle {from} to {to}",
        .node_id.0
    )]
    InvalidNodeLifecycleTransition {
        node_id: NodeId,
        from: &'static str,
        to: &'static str,
    },

    #[error(
        "node {} cannot enter terminal lifecycle while replica {} of Raft group {} is still desired",
        .node_id.0,
        .replica_id.0,
        .raft_group_id.0
    )]
    NodeStillExpected {
        node_id: NodeId,
        raft_group_id: RaftGroupId,
        replica_id: ReplicaId,
    },

    #[error(
        "endpoint {endpoint} is already owned by node {existing_node}; node {attempted_node} cannot reuse it"
    )]
    NodeEndpointConflict {
        endpoint: String,
        existing_node: u64,
        attempted_node: u64,
    },

    #[error("table definition is invalid: {0}")]
    InvalidTable(String),

    #[error(
        "table ID {} is already assigned to another table",
        .0.0
    )]
    TableIdConflict(TableId),

    #[error("table name {0} is already assigned")]
    TableNameConflict(String),

    #[error("CREATE TABLE requires at least one registered physical node")]
    NoRegisteredNodes,

    #[error("metadata {0} identity space is exhausted")]
    IdentitySpaceExhausted(&'static str),

    #[error("timestamp reservation regressed from {current:?} to {received:?}")]
    TimestampReservationRegressed {
        current: Timestamp,
        received: Timestamp,
    },

    #[error("GC protection ({owner_id}, {protection_id}) is not registered")]
    UnknownGcProtection { owner_id: u128, protection_id: u128 },

    #[error(
        "GC protection ({owner_id}, {protection_id}) changed its protected timestamp from {existing:?} to {received:?}"
    )]
    GcProtectionIdentityConflict {
        owner_id: u128,
        protection_id: u128,
        existing: Timestamp,
        received: Timestamp,
    },

    #[error(
        "GC protection ({owner_id}, {protection_id}) is already registered; renew its lease instead of registering it again"
    )]
    GcProtectionRegistrationConflict { owner_id: u128, protection_id: u128 },

    #[error(
        "GC protection ({owner_id}, {protection_id}) expired at {deadline_ms} ms and cannot be renewed at {now_ms} ms"
    )]
    ExpiredGcProtection {
        owner_id: u128,
        protection_id: u128,
        deadline_ms: u64,
        now_ms: u64,
    },

    #[error(
        "GC protection ({owner_id}, {protection_id}) deadline regressed from {current_ms} to {received_ms} ms"
    )]
    GcProtectionDeadlineRegressed {
        owner_id: u128,
        protection_id: u128,
        current_ms: u64,
        received_ms: u64,
    },

    #[error("GC protection timestamp {protected:?} is below safe point {safe_point:?}")]
    GcProtectionBelowSafePoint {
        protected: Timestamp,
        safe_point: Timestamp,
    },

    #[error("GC safe point regressed from {current:?} to {received:?}")]
    GcSafePointRegressed {
        current: Timestamp,
        received: Timestamp,
    },

    #[error(
        "metadata references unknown table {}",
        .0.0
    )]
    UnknownTable(TableId),

    #[error(
        "tablet ID {} is already assigned differently",
        .0.0
    )]
    TabletIdConflict(TabletId),

    #[error(
        "Raft group {} is already assigned to another tablet",
        .0.0
    )]
    RaftGroupConflict(RaftGroupId),

    #[error(
        "table {} expects {expected} hash buckets but tablet metadata declares {received}",
        .table_id.0
    )]
    PartitionCountMismatch {
        table_id: TableId,
        expected: u32,
        received: u32,
    },

    #[error(
        "table {} already owns hash bucket {bucket}",
        .table_id.0
    )]
    PartitionConflict { table_id: TableId, bucket: u32 },

    #[error(
        "table {} already has all {limit} configured tablets",
        .table_id.0
    )]
    TabletCountExceeded { table_id: TableId, limit: u32 },

    #[error(
        "metadata references unknown tablet {}",
        .0.0
    )]
    UnknownTablet(TabletId),

    #[error(
        "desired placement references unknown node {}",
        .0.0
    )]
    UnknownNode(NodeId),

    #[error("desired placement references node {} in lifecycle state {lifecycle}", .node_id.0)]
    NodeNotEligible {
        node_id: NodeId,
        lifecycle: &'static str,
    },

    #[error(
        "desired placement requires {required} distinct {domain}, but only {observed} eligible values are present"
    )]
    PlacementDomainUnsatisfied {
        domain: &'static str,
        required: u32,
        observed: usize,
    },

    #[error(
        "desired placement requires storage class {required}, but node {node_id:?} has {received}"
    )]
    PlacementStorageClassMismatch {
        node_id: NodeId,
        required: String,
        received: String,
    },

    #[error(
        "first desired placement for tablet {} must use configuration epoch 1, received {received}",
        .tablet_id.0
    )]
    InitialPlacementEpoch { tablet_id: TabletId, received: u64 },

    #[error(
        "tablet {} placement must advance to epoch {expected}, received {received}",
        .tablet_id.0
    )]
    PlacementEpochMismatch {
        tablet_id: TabletId,
        expected: u64,
        received: u64,
    },

    #[error(
        "configuration epoch space is exhausted for tablet {}",
        .0.0
    )]
    PlacementEpochExhausted(TabletId),

    #[error(
        "replica {} of Raft group {} was retired and may never be reused",
        .replica_id.0,
        .raft_group_id.0
    )]
    RetiredReplicaReuse {
        raft_group_id: RaftGroupId,
        replica_id: ReplicaId,
    },

    #[error("metadata references unknown Raft group {0:?}")]
    UnknownRaftGroup(RaftGroupId),

    #[error(
        "replica {} of Raft group {} is still present in desired placement",
        .replica_id.0,
        .raft_group_id.0
    )]
    RetirementStillDesired {
        raft_group_id: RaftGroupId,
        replica_id: ReplicaId,
    },

    #[error(
        "retirement proof for replica {} of Raft group {} conflicts with the existing proof",
        .replica_id.0,
        .raft_group_id.0
    )]
    RetirementProofConflict {
        raft_group_id: RaftGroupId,
        replica_id: ReplicaId,
    },

    #[error(
        "replica {} cannot move from node {} to node {}; allocate a new ReplicaId",
        .replica_id.0,
        .previous_node.0,
        .new_node.0
    )]
    ReplicaHostChanged {
        replica_id: ReplicaId,
        previous_node: NodeId,
        new_node: NodeId,
    },

    #[error(
        "replica {} cannot transition from voter back to learner; replace the replica lifetime instead",
        .0.0
    )]
    UnsupportedVoterDemotion(ReplicaId),

    #[error(
        "schema update for table {} expected version {expected} but current version is {current}",
        .table_id.0
    )]
    SchemaPreconditionMismatch {
        table_id: TableId,
        expected: u64,
        current: u64,
    },

    #[error(
        "schema version space is exhausted for table {}",
        .0.0
    )]
    SchemaVersionExhausted(TableId),

    #[error(
        "schema update for table {} must advance to version {expected}, received {received}",
        .table_id.0
    )]
    SchemaVersionNotNext {
        table_id: TableId,
        expected: u64,
        received: u64,
    },

    #[error(
        "schema update cannot rename table {}",
        .0.0
    )]
    TableRenameNotSupported(TableId),

    #[error(
        "schema update cannot change tablet count for table {}",
        .0.0
    )]
    TabletCountChangeNotSupported(TableId),

    #[error(
        "schema update cannot change the primary key for table {}",
        .0.0
    )]
    PrimaryKeyChangeNotSupported(TableId),

    #[error(
        "schema update changed existing column {}",
        .0.0
    )]
    ExistingColumnChanged(ragnordb_common::ids::ColumnId),

    #[error(
        "new column {} must be nullable until a default/backfill protocol exists",
        .0.0
    )]
    AddedColumnMustBeNullable(ragnordb_common::ids::ColumnId),

    #[error(
        "new column ID {} must be greater than all previously allocated column IDs",
        .0.0
    )]
    ColumnIdReuse(ragnordb_common::ids::ColumnId),
}

/// Complete deterministic projection of committed metadata.
#[derive(Debug, Clone)]
pub struct MetadataState {
    cluster_id: Option<String>,

    allocator: MetadataAllocatorState,

    /// Highest timestamp endpoint durably reserved by metadata Raft. This is
    /// separate from identity allocation because timestamp ranges are consumed
    /// by transaction traffic and may contain values that are not yet visible
    /// in catalog state.
    timestamp_reserved_until: Timestamp,

    /// Monotonic MVCC history floor; unrelated to Raft/A-WAL retention.
    gc_safe_point: Timestamp,

    /// Active leased protections ordered by stable owner/protection identity.
    gc_protections: BTreeMap<(u128, u128), MetadataGcProtection>,

    nodes: BTreeMap<NodeId, NodeDescriptor>,

    tables: BTreeMap<TableId, Arc<TableSchema>>,

    table_ids_by_name: BTreeMap<String, TableId>,

    tablets: BTreeMap<TabletId, TabletDescriptor>,

    tablet_ids_by_raft_group: BTreeMap<RaftGroupId, TabletId>,

    tablet_ids_by_partition: BTreeMap<(TableId, u32), TabletId>,

    desired_placements: BTreeMap<TabletId, DesiredReplicaPlacement>,

    tablet_splits: BTreeMap<TabletId, TabletSplit>,

    replica_moves: BTreeMap<TabletId, ReplicaMove>,

    tablet_merges: BTreeMap<TabletId, TabletMerge>,

    /// Consensus identities whose removal has been authoritatively completed.
    ///
    /// Phase 5.1 does not populate this set merely because a replica disappears
    /// from desired placement. Desired topology is intent; a replica lifetime ends
    /// only after the affected Raft group has committed its removal.
    ///
    /// Phase 5.10 will connect committed membership removal to this durable
    /// retirement history so removed ReplicaIds can never be reused.
    retired_replicas: BTreeMap<(RaftGroupId, ReplicaId), RetiredReplicaLifetime>,

    /// Durable result cache for request identities accepted by metadata Raft.
    ///
    /// A replay must return the original result without re-running allocation
    /// against the current table-name map. This is what makes a retry after a
    /// leadership change different from an independent CREATE TABLE request.
    request_deduplication: BTreeMap<LogicalCommandId, MetadataCachedOutcome>,

    /// Durable retry-session authority. Tablet/gateway code must fail closed
    /// when a request carries an epoch absent from this committed map.
    client_sessions: BTreeMap<u128, MetadataClientSession>,
}

impl Default for MetadataState {
    fn default() -> Self {
        Self {
            cluster_id: None,
            allocator: MetadataAllocatorState::initial(),
            timestamp_reserved_until: Timestamp(0),
            gc_safe_point: Timestamp(0),
            gc_protections: BTreeMap::new(),
            nodes: BTreeMap::new(),
            tables: BTreeMap::new(),
            table_ids_by_name: BTreeMap::new(),
            tablets: BTreeMap::new(),
            tablet_ids_by_raft_group: BTreeMap::new(),
            tablet_ids_by_partition: BTreeMap::new(),
            desired_placements: BTreeMap::new(),
            tablet_splits: BTreeMap::new(),
            replica_moves: BTreeMap::new(),
            tablet_merges: BTreeMap::new(),
            retired_replicas: BTreeMap::new(),
            request_deduplication: BTreeMap::new(),
            client_sessions: BTreeMap::new(),
        }
    }
}

const MAX_CLIENT_REQUEST_OUTCOMES: usize = 256;

impl MetadataState {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn cluster_id(&self) -> Option<&str> {
        self.cluster_id.as_deref()
    }

    /// Return the number of durable request outcomes retained for exact replay.
    pub fn request_deduplication_count(&self) -> usize {
        self.request_deduplication.len()
    }

    pub const fn allocator_state(&self) -> MetadataAllocatorState {
        self.allocator
    }

    pub const fn timestamp_reserved_until(&self) -> Timestamp {
        self.timestamp_reserved_until
    }

    /// Return the minimum MVCC timestamp still accepted by tablet reads.
    ///
    /// This is an MVCC history boundary only; it does not imply any Raft log
    /// or A-WAL retention decision.
    pub fn tablet_split(&self, tablet_id: TabletId) -> Option<&TabletSplit> {
        self.tablet_splits.get(&tablet_id)
    }

    pub fn replica_move(&self, tablet_id: TabletId) -> Option<&ReplicaMove> {
        self.replica_moves.get(&tablet_id)
    }

    pub fn replica_moves(&self) -> impl Iterator<Item = &ReplicaMove> {
        self.replica_moves.values()
    }

    pub fn tablet_merges(&self) -> impl Iterator<Item = &TabletMerge> {
        self.tablet_merges.values()
    }

    pub fn tablet_merge(&self, tablet_id: TabletId) -> Option<&TabletMerge> {
        self.tablet_merges
            .values()
            .find(|merge| merge.tablet_id == tablet_id || merge.merged_tablet_id == tablet_id)
    }

    pub fn tablet_is_changing(&self, tablet_id: TabletId) -> bool {
        self.tablet_splits.contains_key(&tablet_id)
            || self.replica_moves.contains_key(&tablet_id)
            || self.tablet_merge(tablet_id).is_some()
    }

    pub fn merged_away_tablets(&self) -> Vec<u64> {
        let pending = self
            .tablet_splits
            .values()
            .map(|split| split.child_tablet_id.0)
            .collect::<BTreeSet<_>>();
        (INITIAL_METADATA_TABLET_HIGH_WATER + 1..=self.allocator.max_tablet_id)
            .filter(|id| !pending.contains(id) && !self.tablets.contains_key(&TabletId(*id)))
            .collect()
    }

    pub const fn gc_safe_point(&self) -> Timestamp {
        self.gc_safe_point
    }

    /// Read the currently registered GC protections in stable identity order.
    pub fn gc_protections(&self) -> impl Iterator<Item = &MetadataGcProtection> {
        self.gc_protections.values()
    }

    pub fn gc_protection(
        &self,
        owner_id: u128,
        protection_id: u128,
    ) -> Option<&MetadataGcProtection> {
        self.gc_protections.get(&(owner_id, protection_id))
    }

    /// Return the next never-published replica identity.
    ///
    /// The high-water mark is advanced when a desired placement is committed,
    /// before any Raft learner or voter transition is attempted. That ordering
    /// prevents a replacement from reusing an identity during the interval
    /// between a committed membership removal and its metadata retirement
    /// proof.
    pub fn next_replica_id(&self) -> Option<ReplicaId> {
        self.allocator
            .max_replica_id
            .checked_add(1)
            .filter(|id| *id != 0)
            .map(ReplicaId)
    }

    pub fn node(&self, node_id: NodeId) -> Option<&NodeDescriptor> {
        self.nodes.get(&node_id)
    }

    pub fn nodes(&self) -> impl Iterator<Item = &NodeDescriptor> {
        self.nodes.values()
    }

    pub fn client_session(&self, client_id: u128) -> Option<&MetadataClientSession> {
        self.client_sessions.get(&client_id)
    }

    pub fn table(&self, table_id: TableId) -> Option<&TableSchema> {
        self.tables.get(&table_id).map(Arc::as_ref)
    }

    pub fn tablet(&self, tablet_id: TabletId) -> Option<&TabletDescriptor> {
        self.tablets.get(&tablet_id)
    }

    /// Return every committed tablet descriptor in canonical tablet-ID order.
    ///
    /// Server lifecycle reconciliation needs a detached view of all tablets,
    /// not only the tablets belonging to a caller-selected table. Exposing an
    /// iterator keeps metadata as the read-only placement authority without
    /// permitting callers to mutate the state-machine maps.
    pub fn tablets(&self) -> impl Iterator<Item = &TabletDescriptor> {
        self.tablets.values()
    }

    /// Return all committed tablet descriptors for one table.
    ///
    /// The returned descriptors are detached from the state machine so a
    /// caller can validate completeness and publish an immutable routing view
    /// without holding any metadata-state borrow across execution work.
    pub fn tablets_for_table(&self, table_id: TableId) -> Vec<TabletDescriptor> {
        self.tablets
            .values()
            .filter(|tablet| tablet.table_id == table_id)
            .cloned()
            .collect()
    }

    pub fn tablet_for_raft_group(&self, raft_group_id: RaftGroupId) -> Option<&TabletDescriptor> {
        let tablet_id = self.tablet_ids_by_raft_group.get(&raft_group_id)?;

        self.tablets.get(tablet_id)
    }

    pub fn desired_placement(&self, tablet_id: TabletId) -> Option<&DesiredReplicaPlacement> {
        self.desired_placements.get(&tablet_id)
    }

    pub fn is_replica_retired(&self, raft_group_id: RaftGroupId, replica_id: ReplicaId) -> bool {
        self.retired_replicas
            .contains_key(&(raft_group_id, replica_id))
            || self.is_group_removed(raft_group_id)
    }

    fn is_group_removed(&self, raft_group_id: RaftGroupId) -> bool {
        (INITIAL_METADATA_RAFT_GROUP_HIGH_WATER + 1..=self.allocator.max_raft_group_id)
            .contains(&raft_group_id.0)
            && !self.tablet_ids_by_raft_group.contains_key(&raft_group_id)
            && !self
                .tablet_splits
                .values()
                .any(|split| split.child_raft_group_id == raft_group_id)
    }

    pub fn is_table_dropped(&self, table_id: TableId) -> bool {
        self.tables
            .get(&table_id)
            .is_some_and(|table| table.is_dropped())
    }

    pub fn dropped_tables(&self) -> BTreeSet<TableId> {
        self.tablets
            .values()
            .map(|tablet| tablet.table_id)
            .filter(|table_id| self.is_table_dropped(*table_id))
            .collect()
    }

    /// Return the committed retirement proof for one replica lifetime.
    pub fn retired_replica(
        &self,
        raft_group_id: RaftGroupId,
        replica_id: ReplicaId,
    ) -> Option<&RetiredReplicaLifetime> {
        self.retired_replicas.get(&(raft_group_id, replica_id))
    }

    /// Apply one command that has already committed in metadata Raft.
    ///
    /// Domain conflicts are deterministic rejection outcomes. They deliberately
    /// do not escape as `Result::Err`, because an ordinary stale request must
    /// not quarantine the metadata Raft group.
    pub fn apply(&mut self, command: MetadataCommand) -> MetadataApplyOutcome {
        self.apply_command(command)
    }

    /// Apply one request-bearing metadata command with durable retry
    /// deduplication.
    ///
    /// The request identity is checked before allocation. An exact replay
    /// returns the cached original outcome, while a different request identity
    /// still evaluates normal uniqueness and allocation rules independently.
    pub fn apply_with_request_id(
        &mut self,
        request_id: RequestId,
        command: MetadataCommand,
    ) -> MetadataApplyOutcome {
        let logical_command_id = compatibility_metadata_logical_id(&request_id);
        self.apply_with_logical_command_id(logical_command_id, command)
    }

    /// Apply a request using the topology-independent identity carried by the
    /// metadata envelope. Proposal/RPC correlation remains separate so a
    /// reconnect with the same sequence in a newer session cannot collide with
    /// an older durable command.
    pub fn apply_with_logical_command_id(
        &mut self,
        logical_command_id: LogicalCommandId,
        command: MetadataCommand,
    ) -> MetadataApplyOutcome {
        if let Some(outcome) = self.request_deduplication.get(&logical_command_id) {
            return metadata_outcome_from_cached(outcome);
        }

        let outcome = self.apply_command(command);

        self.request_deduplication
            .insert(logical_command_id, metadata_outcome_to_cached(&outcome));
        self.prune_request_outcomes(logical_command_id);

        outcome
    }

    fn prune_request_outcomes(&mut self, latest: LogicalCommandId) {
        let first = LogicalCommandId {
            client_request_id: ClientRequestId {
                client_id: latest.client_request_id.client_id,
                session_epoch: 0,
                request_sequence: 0,
            },
            command_ordinal: 0,
            kind: latest.kind,
        };
        if self
            .request_deduplication
            .range(first..=latest)
            .nth(MAX_CLIENT_REQUEST_OUTCOMES)
            .is_some()
            && let Some(oldest) = self
                .request_deduplication
                .range(first..=latest)
                .next()
                .map(|(id, _)| *id)
        {
            self.request_deduplication.remove(&oldest);
        }
    }

    fn apply_command(&mut self, command: MetadataCommand) -> MetadataApplyOutcome {
        if let Err(error) = command.validate() {
            return MetadataApplyOutcome::Rejected(MetadataRejection::InvalidCommand(
                error.to_string(),
            ));
        }

        match command {
            MetadataCommand::ClusterInitialized { cluster_id } => {
                self.apply_cluster_initialized(cluster_id)
            }

            MetadataCommand::RegisterClient {
                client_id,
                requested_session_epoch,
            } => self.apply_register_client(client_id, requested_session_epoch),

            MetadataCommand::RenewClient {
                client_id,
                session_epoch,
                acknowledged_through,
            } => self.apply_renew_client(client_id, session_epoch, acknowledged_through),

            MetadataCommand::ReserveTimestamps { reserved_until } => {
                self.apply_reserve_timestamps(reserved_until)
            }

            MetadataCommand::RegisterGcProtection {
                owner_id,
                protection_id,
                protected_timestamp,
                lease_deadline_ms,
                now_ms,
            } => self.apply_register_gc_protection(
                owner_id,
                protection_id,
                protected_timestamp,
                lease_deadline_ms,
                now_ms,
            ),

            MetadataCommand::UpdateGcProtection {
                owner_id,
                protection_id,
                protected_timestamp,
                lease_deadline_ms,
                now_ms,
            } => self.apply_update_gc_protection(
                owner_id,
                protection_id,
                protected_timestamp,
                lease_deadline_ms,
                now_ms,
            ),

            MetadataCommand::RenewGcProtection {
                owner_id,
                protection_id,
                lease_deadline_ms,
                now_ms,
            } => self.apply_renew_gc_protection(owner_id, protection_id, lease_deadline_ms, now_ms),

            MetadataCommand::ReleaseGcProtection {
                owner_id,
                protection_id,
            } => self.apply_release_gc_protection(owner_id, protection_id),

            MetadataCommand::AdvanceGcSafePoint { candidate, now_ms } => {
                self.apply_advance_gc_safe_point(candidate, now_ms)
            }

            MetadataCommand::RegisterNode(node) => self.apply_register_node(node),

            MetadataCommand::SetNodeLifecycle { node_id, lifecycle } => {
                self.apply_set_node_lifecycle(node_id, lifecycle)
            }

            MetadataCommand::CreateTable { table } => self.apply_create_table(table),

            MetadataCommand::CreateTablet { tablet } => self.apply_create_tablet(tablet),

            MetadataCommand::CreateTableTopology(request) => {
                self.apply_create_table_topology(request)
            }

            MetadataCommand::SetDesiredReplicaPlacement(placement) => {
                let tablet_id = placement.tablet_id;
                if self.tablet_is_changing(tablet_id)
                    && self.desired_placements.get(&tablet_id) != Some(&placement)
                {
                    return invalid("tablet is splitting, moving or merging");
                }
                self.apply_desired_placement(placement)
            }

            MetadataCommand::RecordReplicaRetirement {
                raft_group_id,
                replica_id,
                desired_configuration_epoch,
                removed_conf_state_version,
                removal_index,
                removal_term,
            } => self.apply_replica_retirement(RetiredReplicaLifetime {
                raft_group_id,
                replica_id,
                desired_configuration_epoch,
                removed_conf_state_version,
                removal_index,
                removal_term,
            }),

            MetadataCommand::UpdateTableSchema {
                expected_schema_version,
                table,
            } => self.apply_schema_update(expected_schema_version, table),

            MetadataCommand::BeginTabletSplit {
                tablet_id,
                split_key,
            } => self.apply_begin_tablet_split(tablet_id, split_key),

            MetadataCommand::FinishTabletSplit {
                tablet_id,
                child_tablet_id,
            } => self.apply_finish_tablet_split(tablet_id, child_tablet_id),

            MetadataCommand::BeginReplicaMove {
                tablet_id,
                source_replica_id,
                target_node_id,
            } => self.apply_begin_replica_move(tablet_id, source_replica_id, target_node_id),

            MetadataCommand::FinishReplicaMove {
                tablet_id,
                target_replica_id,
                abort,
            } => self.apply_finish_replica_move(tablet_id, target_replica_id, abort),

            MetadataCommand::TabletMergeStep {
                tablet_id,
                merged_tablet_id,
                step,
            } => self.apply_tablet_merge_step(tablet_id, merged_tablet_id, step),

            MetadataCommand::RemoveDroppedTable { table_id } => {
                self.apply_remove_dropped_table(table_id)
            }
        }
    }

    /// Build the canonical state-machine snapshot.
    pub fn to_snapshot(&self) -> MetadataSnapshot {
        MetadataSnapshot {
            cluster_id: self.cluster_id.clone(),

            nodes: self.nodes.values().cloned().collect(),

            tables: self
                .tables
                .values()
                .map(|table| table.to_definition())
                .collect(),

            tablets: self.tablets.values().cloned().collect(),

            desired_placements: self.desired_placements.values().cloned().collect(),

            retired_replicas: self.retired_replicas.values().copied().collect(),

            allocator: self.allocator,

            timestamp_reserved_until: self.timestamp_reserved_until,

            gc_safe_point: self.gc_safe_point,

            gc_protections: self.gc_protections.values().copied().collect(),

            tablet_splits: self.tablet_splits.values().cloned().collect(),
            replica_moves: self.replica_moves.values().copied().collect(),
            tablet_merges: self.tablet_merges.values().cloned().collect(),

            request_deduplication: self
                .request_deduplication
                .iter()
                .map(
                    |(logical_command_id, outcome)| MetadataRequestDeduplication {
                        request_id: request_id_for_logical_id(logical_command_id),
                        logical_command_id: *logical_command_id,
                        outcome: outcome.clone(),
                    },
                )
                .collect(),

            client_sessions: self.client_sessions.values().cloned().collect(),
        }
    }

    /// Restore one metadata snapshot while re-running the same semantic
    /// invariants as log replay.
    ///
    /// Unlike normal committed-command conflicts, an impossible snapshot is
    /// durable corruption and therefore returns an actual error.
    pub fn from_snapshot(snapshot: MetadataSnapshot) -> Result<Self> {
        snapshot
            .validate()
            .map_err(|error| Error::CorruptData(format!("invalid metadata snapshot: {error}")))?;

        let MetadataSnapshot {
            cluster_id,
            nodes,
            tables,
            tablets,
            desired_placements,
            retired_replicas,
            allocator,
            timestamp_reserved_until,
            gc_safe_point,
            gc_protections,
            tablet_splits,
            replica_moves,
            tablet_merges,
            request_deduplication,
            client_sessions,
        } = snapshot;

        if cluster_id.is_none() {
            let mut state = Self::new();
            state.allocator = allocator;
            state.timestamp_reserved_until = timestamp_reserved_until;
            state.gc_safe_point = gc_safe_point;
            state.gc_protections = gc_protections
                .into_iter()
                .map(|protection| ((protection.owner_id, protection.protection_id), protection))
                .collect();
            return Ok(state);
        }

        let mut state = Self::new();

        apply_snapshot_command(
            &mut state,
            MetadataCommand::ClusterInitialized {
                cluster_id: cluster_id.expect("checked above"),
            },
        )?;

        for node in nodes {
            apply_snapshot_node(&mut state, node)?;
        }

        for table in tables {
            apply_snapshot_command(&mut state, MetadataCommand::CreateTable { table })?;
        }

        for tablet in tablets {
            apply_snapshot_command(&mut state, MetadataCommand::CreateTablet { tablet })?;
        }

        for placement in desired_placements {
            // Snapshot restoration must be able to reconstitute the latest
            // placement at any epoch (e.g. epoch 2 after compaction), not just
            // epoch 1. Re-run the same domain validations as log replay except
            // for the strictly-sequential epoch progression, which is a log
            // append invariant and not a snapshot invariant.
            if !state.tablets.contains_key(&placement.tablet_id) {
                return Err(Error::CorruptData(format!(
                    "metadata snapshot references unknown tablet {}",
                    placement.tablet_id.0
                )));
            }
            for replica in &placement.replicas {
                if !state.nodes.contains_key(&replica.node_id) {
                    return Err(Error::CorruptData(format!(
                        "metadata snapshot references unknown node {}",
                        replica.node_id.0
                    )));
                }
                // Retired-replica reuse is also checked below for the retired
                // set, but a snapshot that directly reuses a retired replica
                // in its desired placement is already corrupt.
                if state.retired_replicas.contains_key(&(
                    state.tablets[&placement.tablet_id].raft_group_id,
                    replica.replica_id,
                )) {
                    return Err(Error::CorruptData(format!(
                        "metadata snapshot reuses retired replica {} of group {}",
                        replica.replica_id.0, state.tablets[&placement.tablet_id].raft_group_id.0
                    )));
                }
            }
            // Canonical ordering and voter checks are already enforced by
            // `snapshot.validate()`, which was called above.
            state.allocator.max_replica_id = state.allocator.max_replica_id.max(
                placement
                    .replicas
                    .iter()
                    .map(|replica| replica.replica_id.0)
                    .max()
                    .unwrap_or(0),
            );
            state
                .desired_placements
                .insert(placement.tablet_id, placement);
        }

        for retired in retired_replicas {
            if state
                .tablet_ids_by_raft_group
                .get(&retired.raft_group_id)
                .and_then(|tablet_id| state.desired_placements.get(tablet_id))
                .is_some_and(|placement| {
                    placement
                        .replicas
                        .iter()
                        .any(|replica| replica.replica_id == retired.replica_id)
                })
            {
                return Err(Error::CorruptData(format!(
                    "metadata snapshot marks active replica {} of group {} as retired",
                    retired.replica_id.0, retired.raft_group_id.0,
                )));
            }

            state
                .retired_replicas
                .insert((retired.raft_group_id, retired.replica_id), retired);
            state.allocator.max_replica_id =
                state.allocator.max_replica_id.max(retired.replica_id.0);
        }

        // Snapshot validation proved that these high-water marks dominate all
        // visible identities. Install them only after the semantic projection
        // has been reconstructed successfully.
        state.allocator = allocator;
        state.timestamp_reserved_until = timestamp_reserved_until;
        state.gc_safe_point = gc_safe_point;
        state.gc_protections = gc_protections
            .into_iter()
            .map(|protection| ((protection.owner_id, protection.protection_id), protection))
            .collect();

        for split in tablet_splits {
            if !state
                .tablets
                .get(&split.tablet_id)
                .is_some_and(|tablet| splits_range(&tablet.partition, &split.split_key))
            {
                return Err(Error::CorruptData(format!(
                    "metadata snapshot has an invalid split of tablet {}",
                    split.tablet_id.0
                )));
            }
            state.tablet_splits.insert(split.tablet_id, split);
        }

        state.replica_moves = replica_moves
            .into_iter()
            .map(|replica_move| (replica_move.tablet_id, replica_move))
            .collect();
        state.tablet_merges = tablet_merges
            .into_iter()
            .map(|merge| (merge.tablet_id, merge))
            .collect();
        if let Some(unknown) = state
            .replica_moves
            .keys()
            .chain(state.tablet_merges.keys())
            .find(|tablet_id| !state.tablets.contains_key(tablet_id))
        {
            return Err(Error::CorruptData(format!(
                "metadata snapshot changes unknown tablet {}",
                unknown.0
            )));
        }

        for request in request_deduplication {
            if let MetadataCachedOutcome::TableCreated {
                table_id,
                tablet_id,
                raft_group_id,
            } = request.outcome
            {
                let Some(table) = state.tables.get(&table_id) else {
                    return Err(Error::CorruptData(format!(
                        "metadata snapshot request cache references unknown table {}",
                        table_id.0,
                    )));
                };

                let tablet = state.tablets.get(&tablet_id);
                if tablet.is_none() && !table.is_dropped() {
                    return Err(Error::CorruptData(format!(
                        "metadata snapshot request cache references unknown tablet {}",
                        tablet_id.0,
                    )));
                }

                if tablet.is_some_and(|tablet| {
                    tablet.table_id != table_id || tablet.raft_group_id != raft_group_id
                }) {
                    return Err(Error::CorruptData(format!(
                        "metadata snapshot request cache has inconsistent CREATE TABLE identities for table {}",
                        table.id.0,
                    )));
                }

                state.request_deduplication.insert(
                    request.logical_command_id,
                    MetadataCachedOutcome::TableCreated {
                        table_id,
                        tablet_id,
                        raft_group_id,
                    },
                );
            } else {
                state
                    .request_deduplication
                    .insert(request.logical_command_id, request.outcome);
            }
        }

        for session in client_sessions {
            if state
                .client_sessions
                .insert(session.client_id, session)
                .is_some()
            {
                return Err(Error::CorruptData(
                    "metadata snapshot contains duplicate client sessions".to_string(),
                ));
            }
        }

        Ok(state)
    }

    fn apply_cluster_initialized(&mut self, cluster_id: String) -> MetadataApplyOutcome {
        match &self.cluster_id {
            None => {
                self.cluster_id = Some(cluster_id);

                MetadataApplyOutcome::Applied
            }

            Some(existing) if existing == &cluster_id => MetadataApplyOutcome::AlreadyApplied,

            Some(existing) => MetadataApplyOutcome::Rejected(MetadataRejection::ClusterConflict {
                existing: existing.clone(),
                received: cluster_id,
            }),
        }
    }

    fn apply_reserve_timestamps(&mut self, reserved_until: Timestamp) -> MetadataApplyOutcome {
        if let Err(rejection) = self.require_initialized() {
            return MetadataApplyOutcome::Rejected(rejection);
        }

        if reserved_until <= self.timestamp_reserved_until {
            return MetadataApplyOutcome::Rejected(
                MetadataRejection::TimestampReservationRegressed {
                    current: self.timestamp_reserved_until,
                    received: reserved_until,
                },
            );
        }

        let reserved_from = Timestamp(self.timestamp_reserved_until.0 + 1);
        self.timestamp_reserved_until = reserved_until;
        MetadataApplyOutcome::TimestampsReserved {
            reserved_from,
            reserved_until,
        }
    }

    fn apply_register_gc_protection(
        &mut self,
        owner_id: u128,
        protection_id: u128,
        protected_timestamp: Timestamp,
        lease_deadline_ms: u64,
        _now_ms: u64,
    ) -> MetadataApplyOutcome {
        if let Err(rejection) = self.require_initialized() {
            return MetadataApplyOutcome::Rejected(rejection);
        }
        if protected_timestamp < self.gc_safe_point {
            return MetadataApplyOutcome::Rejected(MetadataRejection::GcProtectionBelowSafePoint {
                protected: protected_timestamp,
                safe_point: self.gc_safe_point,
            });
        }

        let key = (owner_id, protection_id);
        if let Some(existing) = self.gc_protections.get(&key) {
            if existing.protected_timestamp != protected_timestamp {
                return MetadataApplyOutcome::Rejected(
                    MetadataRejection::GcProtectionIdentityConflict {
                        owner_id,
                        protection_id,
                        existing: existing.protected_timestamp,
                        received: protected_timestamp,
                    },
                );
            }
            return MetadataApplyOutcome::Rejected(
                MetadataRejection::GcProtectionRegistrationConflict {
                    owner_id,
                    protection_id,
                },
            );
        }

        self.gc_protections.insert(
            key,
            MetadataGcProtection {
                owner_id,
                protection_id,
                protected_timestamp,
                lease_deadline_ms,
            },
        );
        MetadataApplyOutcome::Applied
    }

    fn apply_update_gc_protection(
        &mut self,
        owner_id: u128,
        protection_id: u128,
        protected_timestamp: Timestamp,
        lease_deadline_ms: u64,
        now_ms: u64,
    ) -> MetadataApplyOutcome {
        if let Err(rejection) = self.require_initialized() {
            return MetadataApplyOutcome::Rejected(rejection);
        }
        if protected_timestamp < self.gc_safe_point {
            return MetadataApplyOutcome::Rejected(MetadataRejection::GcProtectionBelowSafePoint {
                protected: protected_timestamp,
                safe_point: self.gc_safe_point,
            });
        }

        let key = (owner_id, protection_id);
        let Some(existing) = self.gc_protections.get(&key).copied() else {
            return MetadataApplyOutcome::Rejected(MetadataRejection::UnknownGcProtection {
                owner_id,
                protection_id,
            });
        };
        if existing.lease_deadline_ms <= now_ms {
            return MetadataApplyOutcome::Rejected(MetadataRejection::ExpiredGcProtection {
                owner_id,
                protection_id,
                deadline_ms: existing.lease_deadline_ms,
                now_ms,
            });
        }
        if lease_deadline_ms < existing.lease_deadline_ms {
            return MetadataApplyOutcome::Rejected(
                MetadataRejection::GcProtectionDeadlineRegressed {
                    owner_id,
                    protection_id,
                    current_ms: existing.lease_deadline_ms,
                    received_ms: lease_deadline_ms,
                },
            );
        }
        if protected_timestamp == existing.protected_timestamp
            && lease_deadline_ms == existing.lease_deadline_ms
        {
            return MetadataApplyOutcome::AlreadyApplied;
        }

        // The timestamp and lease are replaced in one deterministic state
        // transition. A safe-point evaluator therefore never observes a
        // release gap between the old and new aggregate floor.
        self.gc_protections.insert(
            key,
            MetadataGcProtection {
                owner_id,
                protection_id,
                protected_timestamp,
                lease_deadline_ms,
            },
        );
        MetadataApplyOutcome::Applied
    }

    fn apply_renew_gc_protection(
        &mut self,
        owner_id: u128,
        protection_id: u128,
        lease_deadline_ms: u64,
        now_ms: u64,
    ) -> MetadataApplyOutcome {
        if let Err(rejection) = self.require_initialized() {
            return MetadataApplyOutcome::Rejected(rejection);
        }
        let key = (owner_id, protection_id);
        let Some(existing) = self.gc_protections.get(&key).copied() else {
            return MetadataApplyOutcome::Rejected(MetadataRejection::UnknownGcProtection {
                owner_id,
                protection_id,
            });
        };
        if existing.lease_deadline_ms <= now_ms {
            return MetadataApplyOutcome::Rejected(MetadataRejection::ExpiredGcProtection {
                owner_id,
                protection_id,
                deadline_ms: existing.lease_deadline_ms,
                now_ms,
            });
        }
        if lease_deadline_ms == existing.lease_deadline_ms {
            return MetadataApplyOutcome::AlreadyApplied;
        }
        if lease_deadline_ms < existing.lease_deadline_ms {
            return MetadataApplyOutcome::Rejected(
                MetadataRejection::GcProtectionDeadlineRegressed {
                    owner_id,
                    protection_id,
                    current_ms: existing.lease_deadline_ms,
                    received_ms: lease_deadline_ms,
                },
            );
        }

        self.gc_protections
            .get_mut(&key)
            .expect("protection was checked above")
            .lease_deadline_ms = lease_deadline_ms;
        MetadataApplyOutcome::Applied
    }

    fn apply_release_gc_protection(
        &mut self,
        owner_id: u128,
        protection_id: u128,
    ) -> MetadataApplyOutcome {
        if let Err(rejection) = self.require_initialized() {
            return MetadataApplyOutcome::Rejected(rejection);
        }
        if self
            .gc_protections
            .remove(&(owner_id, protection_id))
            .is_some()
        {
            MetadataApplyOutcome::Applied
        } else {
            MetadataApplyOutcome::AlreadyApplied
        }
    }

    fn apply_advance_gc_safe_point(
        &mut self,
        candidate: Timestamp,
        now_ms: u64,
    ) -> MetadataApplyOutcome {
        if let Err(rejection) = self.require_initialized() {
            return MetadataApplyOutcome::Rejected(rejection);
        }
        if candidate < self.gc_safe_point {
            return MetadataApplyOutcome::Rejected(MetadataRejection::GcSafePointRegressed {
                current: self.gc_safe_point,
                received: candidate,
            });
        }

        // Expiration is evaluated from the committed command's timestamp so
        // log replay applies exactly the same protection set on every replica.
        let previous = self.gc_safe_point;
        let count_before = self.gc_protections.len();
        self.gc_protections
            .retain(|_, protection| protection.lease_deadline_ms > now_ms);
        let protections_expired = count_before != self.gc_protections.len();
        let protected_floor = self
            .gc_protections
            .values()
            .map(|protection| protection.protected_timestamp)
            .min();
        self.gc_safe_point = protected_floor.map_or(candidate, |floor| candidate.min(floor));

        if previous == self.gc_safe_point && !protections_expired {
            MetadataApplyOutcome::AlreadyApplied
        } else {
            MetadataApplyOutcome::Applied
        }
    }

    fn apply_register_client(
        &mut self,
        client_id: u128,
        requested_session_epoch: u64,
    ) -> MetadataApplyOutcome {
        if let Err(rejection) = self.require_initialized() {
            return MetadataApplyOutcome::Rejected(rejection);
        }

        let next_epoch = match self.client_sessions.get(&client_id) {
            None => requested_session_epoch.max(1),
            Some(existing) if requested_session_epoch == existing.session_epoch => {
                return MetadataApplyOutcome::AlreadyApplied;
            }
            Some(existing)
                if requested_session_epoch != 0
                    && requested_session_epoch < existing.session_epoch =>
            {
                return MetadataApplyOutcome::Rejected(
                    MetadataRejection::ClientSessionEpochConflict {
                        client_id,
                        existing: existing.session_epoch,
                        received: requested_session_epoch,
                    },
                );
            }
            Some(existing) => match existing.session_epoch.checked_add(1) {
                Some(epoch) if requested_session_epoch == 0 || requested_session_epoch == epoch => {
                    epoch
                }
                Some(epoch) => {
                    return MetadataApplyOutcome::Rejected(
                        MetadataRejection::ClientSessionEpochConflict {
                            client_id,
                            existing: epoch - 1,
                            received: requested_session_epoch,
                        },
                    );
                }
                None => {
                    return MetadataApplyOutcome::Rejected(
                        MetadataRejection::ClientSessionEpochExhausted(client_id),
                    );
                }
            },
        };

        self.client_sessions.insert(
            client_id,
            MetadataClientSession {
                client_id,
                session_epoch: next_epoch,
                acknowledged_through: 0,
                first_retained_sequence: 1,
            },
        );

        MetadataApplyOutcome::ClientRegistered {
            client_id,
            session_epoch: next_epoch,
        }
    }

    fn apply_renew_client(
        &mut self,
        client_id: u128,
        session_epoch: u64,
        acknowledged_through: u64,
    ) -> MetadataApplyOutcome {
        if let Err(rejection) = self.require_initialized() {
            return MetadataApplyOutcome::Rejected(rejection);
        }

        let Some(session) = self.client_sessions.get_mut(&client_id) else {
            return MetadataApplyOutcome::Rejected(MetadataRejection::UnknownClient(client_id));
        };
        if session.session_epoch != session_epoch {
            return MetadataApplyOutcome::Rejected(MetadataRejection::ClientSessionEpochConflict {
                client_id,
                existing: session.session_epoch,
                received: session_epoch,
            });
        }
        if acknowledged_through < session.acknowledged_through {
            return MetadataApplyOutcome::Rejected(MetadataRejection::AcknowledgementRegression {
                client_id,
                existing: session.acknowledged_through,
                received: acknowledged_through,
            });
        }
        if acknowledged_through == session.acknowledged_through {
            return MetadataApplyOutcome::AlreadyApplied;
        }

        let first_retained_sequence = match acknowledged_through.checked_add(1) {
            Some(sequence) => sequence,
            None => {
                return MetadataApplyOutcome::Rejected(MetadataRejection::RetryHorizonExhausted(
                    client_id,
                ));
            }
        };
        session.acknowledged_through = acknowledged_through;
        session.first_retained_sequence = first_retained_sequence;
        MetadataApplyOutcome::ClientRenewed
    }

    fn apply_register_node(&mut self, node: NodeDescriptor) -> MetadataApplyOutcome {
        if let Err(rejection) = self.require_initialized() {
            return MetadataApplyOutcome::Rejected(rejection);
        }

        if let Some(existing) = self.nodes.get(&node.node_id) {
            return if existing == &node {
                MetadataApplyOutcome::AlreadyApplied
            } else if same_node_directory(existing, &node) {
                // Lifecycle is metadata-owned placement intent. Updating it
                // must preserve the stable directory identity so a draining
                // node cannot be accidentally reintroduced under a new
                // endpoint record. Reuse the dedicated command path so the
                // terminal-obligation check cannot be bypassed by resubmitting
                // a complete directory descriptor.
                self.apply_set_node_lifecycle(node.node_id, node.lifecycle)
            } else {
                MetadataApplyOutcome::Rejected(MetadataRejection::NodeIdConflict(node.node_id))
            };
        }

        for existing in self.nodes.values() {
            for attempted_endpoint in node_endpoints(&node) {
                if node_endpoints(existing).contains(&attempted_endpoint) {
                    return MetadataApplyOutcome::Rejected(
                        MetadataRejection::NodeEndpointConflict {
                            endpoint: attempted_endpoint.to_string(),
                            existing_node: existing.node_id.0,
                            attempted_node: node.node_id.0,
                        },
                    );
                }
            }
        }

        if node.lifecycle != NodeLifecycle::Active {
            return MetadataApplyOutcome::Rejected(
                MetadataRejection::InvalidNodeLifecycleTransition {
                    node_id: node.node_id,
                    from: "unregistered",
                    to: node_lifecycle_name(node.lifecycle),
                },
            );
        }

        self.nodes.insert(node.node_id, node);

        MetadataApplyOutcome::Applied
    }

    fn apply_set_node_lifecycle(
        &mut self,
        node_id: NodeId,
        lifecycle: NodeLifecycle,
    ) -> MetadataApplyOutcome {
        if let Err(rejection) = self.require_initialized() {
            return MetadataApplyOutcome::Rejected(rejection);
        }

        let Some(existing) = self.nodes.get(&node_id).cloned() else {
            return MetadataApplyOutcome::Rejected(MetadataRejection::UnknownNode(node_id));
        };

        if existing.lifecycle == lifecycle {
            return MetadataApplyOutcome::AlreadyApplied;
        }

        if !lifecycle_can_advance(existing.lifecycle, lifecycle) {
            return MetadataApplyOutcome::Rejected(
                MetadataRejection::InvalidNodeLifecycleTransition {
                    node_id,
                    from: node_lifecycle_name(existing.lifecycle),
                    to: node_lifecycle_name(lifecycle),
                },
            );
        }

        if matches!(
            lifecycle,
            NodeLifecycle::Decommissioned | NodeLifecycle::Tombstoned
        ) && let Some((raft_group_id, replica_id)) = self
            .tablets
            .values()
            .filter_map(|tablet| {
                self.desired_placements
                    .get(&tablet.tablet_id)
                    .map(|placement| (tablet.raft_group_id, placement))
            })
            .flat_map(|(raft_group_id, placement)| {
                placement
                    .replicas
                    .iter()
                    .map(move |replica| (raft_group_id, replica))
            })
            .find_map(|(raft_group_id, replica)| {
                (replica.node_id == node_id).then_some((raft_group_id, replica.replica_id))
            })
        {
            return MetadataApplyOutcome::Rejected(MetadataRejection::NodeStillExpected {
                node_id,
                raft_group_id,
                replica_id,
            });
        }

        let mut updated = existing;
        updated.lifecycle = lifecycle;
        self.nodes.insert(node_id, updated);
        MetadataApplyOutcome::Applied
    }

    fn apply_create_table_topology(&mut self, request: CreateTableRequest) -> MetadataApplyOutcome {
        if let Err(rejection) = self.require_initialized() {
            return MetadataApplyOutcome::Rejected(rejection);
        }

        // Duplicate-name rejection is intentionally before allocation. A
        // rejected CREATE TABLE must not consume cluster-global identities.
        if self.table_ids_by_name.contains_key(&request.table_name) {
            return MetadataApplyOutcome::Rejected(MetadataRejection::TableNameConflict(
                request.table_name,
            ));
        }

        if is_dropped_name(&request.table_name)
            || request
                .columns
                .iter()
                .any(|column| is_dropped_name(&column.name))
        {
            return invalid("names cannot contain a NUL character");
        }

        if let Some(index) = &request.index
            && self.tables.get(&index.table_id).is_none_or(|table| {
                table.index.is_some()
                    || table.is_dropped()
                    || index
                        .column_ids
                        .iter()
                        .any(|id| table.column_by_id(*id).is_none_or(ColumnSchema::is_dropped))
            })
        {
            return MetadataApplyOutcome::Rejected(MetadataRejection::UnknownTable(index.table_id));
        }

        let Some((selected_nodes, placement_policy)) = select_initial_placement(&self.nodes) else {
            return MetadataApplyOutcome::Rejected(MetadataRejection::NoRegisteredNodes);
        };

        if selected_nodes.is_empty() {
            return MetadataApplyOutcome::Rejected(MetadataRejection::NoRegisteredNodes);
        }

        // Calculate every identity before mutating state. Checked arithmetic
        // turns an exhausted identity space into a deterministic rejection.
        let table_id = match self.allocator.max_table_id.checked_add(1) {
            Some(id) => TableId(id),
            None => {
                return MetadataApplyOutcome::Rejected(MetadataRejection::IdentitySpaceExhausted(
                    "table",
                ));
            }
        };

        let tablet_id = match self.allocator.max_tablet_id.checked_add(1) {
            Some(id) => TabletId(id),
            None => {
                return MetadataApplyOutcome::Rejected(MetadataRejection::IdentitySpaceExhausted(
                    "tablet",
                ));
            }
        };

        let raft_group_id = match self.allocator.max_raft_group_id.checked_add(1) {
            Some(id) => RaftGroupId(id),
            None => {
                return MetadataApplyOutcome::Rejected(MetadataRejection::IdentitySpaceExhausted(
                    "Raft group",
                ));
            }
        };

        let table_definition = TableDefinition {
            table_id: table_id.0,
            name: request.table_name,
            columns: request.columns,
            primary_key_column_ids: request.primary_key_column_ids,
            schema_version: 1,
            tablet_count: INITIAL_TABLET_COUNT,
            index: request.index,
        };

        let schema = match TableSchema::from_definition(table_definition) {
            Ok(schema) => schema,
            Err(error) => {
                return MetadataApplyOutcome::Rejected(MetadataRejection::InvalidTable(
                    error.to_string(),
                ));
            }
        };

        let tablet = TabletDescriptor {
            tablet_id,
            table_id,
            raft_group_id,
            tablet_epoch: 1,
            partition: PartitionSpec::Range {
                start_key: Vec::new(),
                end_key: Vec::new(),
            },
        };

        if let Err(error) = tablet.validate() {
            return MetadataApplyOutcome::Rejected(MetadataRejection::InvalidCommand(
                error.to_string(),
            ));
        }

        let placement = DesiredReplicaPlacement {
            tablet_id,
            configuration_epoch: 1,
            placement_policy,
            replicas: selected_nodes
                .into_iter()
                .enumerate()
                .map(|(index, node_id)| DesiredReplica {
                    replica_id: ReplicaId((index as u64) + 1),
                    node_id,
                    role: DesiredReplicaRole::Voter,
                })
                .collect(),
        };

        if let Err(error) = placement.validate() {
            return MetadataApplyOutcome::Rejected(MetadataRejection::InvalidCommand(
                error.to_string(),
            ));
        }

        // An occupied identity would indicate state corruption because all
        // successful legacy and topology creations advance these high-water
        // marks. Do not partially publish if that invariant is violated.
        if self.tables.contains_key(&table_id)
            || self.tablets.contains_key(&tablet_id)
            || self.tablet_ids_by_raft_group.contains_key(&raft_group_id)
        {
            return MetadataApplyOutcome::Rejected(MetadataRejection::InvalidCommand(
                "metadata allocator produced an occupied identity".to_string(),
            ));
        }

        // Atomic publication boundary: every operation below is an infallible
        // ordered-map insertion, so observers cannot see a table without its
        // tablet and desired placement.
        let table_name = schema.name.clone();

        self.tables.insert(table_id, Arc::new(schema));
        self.table_ids_by_name.insert(table_name, table_id);
        self.tablet_ids_by_raft_group
            .insert(raft_group_id, tablet_id);
        self.tablets.insert(tablet_id, tablet);
        self.desired_placements.insert(tablet_id, placement);

        self.allocator.max_table_id = table_id.0;
        self.allocator.max_tablet_id = tablet_id.0;
        self.allocator.max_raft_group_id = raft_group_id.0;
        self.allocator.max_replica_id = self
            .desired_placements
            .get(&tablet_id)
            .and_then(|placement| {
                placement
                    .replicas
                    .iter()
                    .map(|replica| replica.replica_id.0)
                    .max()
            })
            .unwrap_or(0)
            .max(self.allocator.max_replica_id);

        MetadataApplyOutcome::TableCreated(MetadataTableCreated {
            table_id,
            tablet_id,
            raft_group_id,
        })
    }

    fn apply_create_table(&mut self, table: TableDefinition) -> MetadataApplyOutcome {
        if let Err(rejection) = self.require_initialized() {
            return MetadataApplyOutcome::Rejected(rejection);
        }

        let schema = match TableSchema::from_definition(table) {
            Ok(schema) => schema,

            Err(error) => {
                return MetadataApplyOutcome::Rejected(MetadataRejection::InvalidTable(
                    error.to_string(),
                ));
            }
        };

        if let Some(existing) = self.tables.get(&schema.id) {
            return if existing.as_ref() == &schema {
                MetadataApplyOutcome::AlreadyApplied
            } else {
                MetadataApplyOutcome::Rejected(MetadataRejection::TableIdConflict(schema.id))
            };
        }

        if self.table_ids_by_name.contains_key(&schema.name) {
            return MetadataApplyOutcome::Rejected(MetadataRejection::TableNameConflict(
                schema.name,
            ));
        }

        let table_id = schema.id;
        let table_name = schema.name.clone();

        self.tables.insert(table_id, Arc::new(schema));

        self.table_ids_by_name.insert(table_name, table_id);

        self.allocator.max_table_id = self.allocator.max_table_id.max(table_id.0);

        MetadataApplyOutcome::Applied
    }

    fn apply_create_tablet(&mut self, tablet: TabletDescriptor) -> MetadataApplyOutcome {
        if let Err(rejection) = self.require_initialized() {
            return MetadataApplyOutcome::Rejected(rejection);
        }

        if let Some(existing) = self.tablets.get(&tablet.tablet_id) {
            return if existing == &tablet {
                MetadataApplyOutcome::AlreadyApplied
            } else {
                MetadataApplyOutcome::Rejected(MetadataRejection::TabletIdConflict(
                    tablet.tablet_id,
                ))
            };
        }

        if self
            .tablet_ids_by_raft_group
            .contains_key(&tablet.raft_group_id)
        {
            return MetadataApplyOutcome::Rejected(MetadataRejection::RaftGroupConflict(
                tablet.raft_group_id,
            ));
        }

        let table = match self.tables.get(&tablet.table_id) {
            Some(table) => table,

            None => {
                return MetadataApplyOutcome::Rejected(MetadataRejection::UnknownTable(
                    tablet.table_id,
                ));
            }
        };

        match &tablet.partition {
            PartitionSpec::Hash {
                bucket,
                bucket_count,
            } => {
                if *bucket_count != table.tablet_count {
                    return MetadataApplyOutcome::Rejected(
                        MetadataRejection::PartitionCountMismatch {
                            table_id: tablet.table_id,
                            expected: table.tablet_count,
                            received: *bucket_count,
                        },
                    );
                }

                if self
                    .tablet_ids_by_partition
                    .contains_key(&(tablet.table_id, *bucket))
                {
                    return MetadataApplyOutcome::Rejected(MetadataRejection::PartitionConflict {
                        table_id: tablet.table_id,
                        bucket: *bucket,
                    });
                }

                let existing_count = self
                    .tablets
                    .values()
                    .filter(|existing| existing.table_id == tablet.table_id)
                    .count();
                if existing_count >= table.tablet_count as usize {
                    return MetadataApplyOutcome::Rejected(
                        MetadataRejection::TabletCountExceeded {
                            table_id: tablet.table_id,
                            limit: table.tablet_count,
                        },
                    );
                }
            }
            PartitionSpec::Range { start_key, end_key } => {
                let overlaps = self.tablets.values().filter(|existing| {
                    existing.table_id == tablet.table_id
                        && match &existing.partition {
                            PartitionSpec::Range {
                                start_key: existing_start,
                                end_key: existing_end,
                            } => ranges_overlap(start_key, end_key, existing_start, existing_end),
                            PartitionSpec::Hash { .. } => false,
                        }
                });
                if overlaps.count() != 0 {
                    return MetadataApplyOutcome::Rejected(MetadataRejection::InvalidCommand(
                        "tablet key range overlaps an existing range".to_string(),
                    ));
                }
            }
        }

        let tablet_id = tablet.tablet_id;
        let raft_group_id = tablet.raft_group_id;
        let table_id = tablet.table_id;

        self.tablet_ids_by_raft_group
            .insert(raft_group_id, tablet_id);

        if let PartitionSpec::Hash { bucket, .. } = &tablet.partition {
            self.tablet_ids_by_partition
                .insert((table_id, *bucket), tablet_id);
        }

        self.tablets.insert(tablet_id, tablet);

        self.allocator.max_tablet_id = self.allocator.max_tablet_id.max(tablet_id.0);
        self.allocator.max_raft_group_id = self.allocator.max_raft_group_id.max(raft_group_id.0);

        MetadataApplyOutcome::Applied
    }

    /// Commit the metadata half of the two-proof retirement protocol.
    ///
    /// The group-local ConfState removal is intentionally not represented by
    /// this state machine. The caller must first observe that independent
    /// Raft fact, then commit this record. Replaying the exact record is
    /// idempotent; a different proof for the same identity is corruption of
    /// the lifecycle protocol and is rejected deterministically.
    fn apply_replica_retirement(
        &mut self,
        retirement: RetiredReplicaLifetime,
    ) -> MetadataApplyOutcome {
        if let Err(rejection) = self.require_initialized() {
            return MetadataApplyOutcome::Rejected(rejection);
        }

        let Some(tablet_id) = self
            .tablet_ids_by_raft_group
            .get(&retirement.raft_group_id)
            .copied()
        else {
            return MetadataApplyOutcome::Rejected(MetadataRejection::UnknownRaftGroup(
                retirement.raft_group_id,
            ));
        };

        if self
            .desired_placements
            .get(&tablet_id)
            .is_some_and(|placement| {
                placement
                    .replicas
                    .iter()
                    .any(|replica| replica.replica_id == retirement.replica_id)
            })
        {
            return MetadataApplyOutcome::Rejected(MetadataRejection::RetirementStillDesired {
                raft_group_id: retirement.raft_group_id,
                replica_id: retirement.replica_id,
            });
        }

        let key = (retirement.raft_group_id, retirement.replica_id);
        if let Some(existing) = self.retired_replicas.get(&key) {
            return if existing == &retirement {
                MetadataApplyOutcome::AlreadyApplied
            } else {
                MetadataApplyOutcome::Rejected(MetadataRejection::RetirementProofConflict {
                    raft_group_id: retirement.raft_group_id,
                    replica_id: retirement.replica_id,
                })
            };
        }

        let Some(placement) = self.desired_placements.get(&tablet_id) else {
            return MetadataApplyOutcome::Rejected(MetadataRejection::UnknownTablet(tablet_id));
        };
        if placement.configuration_epoch != retirement.desired_configuration_epoch {
            return MetadataApplyOutcome::Rejected(MetadataRejection::PlacementEpochMismatch {
                tablet_id,
                expected: placement.configuration_epoch,
                received: retirement.desired_configuration_epoch,
            });
        }

        self.retired_replicas.insert(key, retirement);
        MetadataApplyOutcome::Applied
    }

    fn apply_begin_tablet_split(
        &mut self,
        tablet_id: TabletId,
        split_key: Vec<u8>,
    ) -> MetadataApplyOutcome {
        let Some(tablet) = self.tablets.get(&tablet_id) else {
            return MetadataApplyOutcome::Rejected(MetadataRejection::UnknownTablet(tablet_id));
        };
        if self.replica_moves.contains_key(&tablet_id) || self.tablet_merge(tablet_id).is_some() {
            return invalid("tablet is already moving or merging");
        }
        if let Some(split) = self.tablet_splits.get(&tablet_id) {
            return if split.split_key == split_key {
                MetadataApplyOutcome::AlreadyApplied
            } else {
                MetadataApplyOutcome::Rejected(MetadataRejection::InvalidCommand(
                    "tablet is already splitting at another key".to_string(),
                ))
            };
        }
        let settled = self
            .desired_placements
            .get(&tablet_id)
            .is_some_and(|placement| {
                placement
                    .replicas
                    .iter()
                    .all(|replica| replica.role == DesiredReplicaRole::Voter)
            });
        if !settled || !splits_range(&tablet.partition, &split_key) {
            return MetadataApplyOutcome::Rejected(MetadataRejection::InvalidCommand(
                "tablet cannot split at this key".to_string(),
            ));
        }
        let (Some(child_tablet_id), Some(child_raft_group_id)) = (
            self.allocator.max_tablet_id.checked_add(1),
            self.allocator.max_raft_group_id.checked_add(1),
        ) else {
            return MetadataApplyOutcome::Rejected(MetadataRejection::IdentitySpaceExhausted(
                "tablet",
            ));
        };
        self.allocator.max_tablet_id = child_tablet_id;
        self.allocator.max_raft_group_id = child_raft_group_id;
        self.tablet_splits.insert(
            tablet_id,
            TabletSplit {
                tablet_id,
                split_key,
                child_tablet_id: TabletId(child_tablet_id),
                child_raft_group_id: RaftGroupId(child_raft_group_id),
            },
        );
        MetadataApplyOutcome::Applied
    }

    fn apply_finish_tablet_split(
        &mut self,
        tablet_id: TabletId,
        child_tablet_id: TabletId,
    ) -> MetadataApplyOutcome {
        if self.tablets.contains_key(&child_tablet_id) {
            return MetadataApplyOutcome::AlreadyApplied;
        }
        let matches = self
            .tablet_splits
            .get(&tablet_id)
            .is_some_and(|split| split.child_tablet_id == child_tablet_id);
        let (Some(tablet), Some(placement), true) = (
            self.tablets.get_mut(&tablet_id),
            self.desired_placements.get(&tablet_id),
            matches,
        ) else {
            return MetadataApplyOutcome::Rejected(MetadataRejection::UnknownTablet(tablet_id));
        };
        let PartitionSpec::Range { end_key, .. } = &mut tablet.partition else {
            return MetadataApplyOutcome::Rejected(MetadataRejection::UnknownTablet(tablet_id));
        };
        let split = self
            .tablet_splits
            .remove(&tablet_id)
            .expect("the pending split was checked");
        let child = TabletDescriptor {
            tablet_id: child_tablet_id,
            table_id: tablet.table_id,
            raft_group_id: split.child_raft_group_id,
            tablet_epoch: tablet.tablet_epoch,
            partition: PartitionSpec::Range {
                start_key: split.split_key.clone(),
                end_key: std::mem::replace(end_key, split.split_key),
            },
        };
        tablet.tablet_epoch += 1;
        let placement = DesiredReplicaPlacement {
            tablet_id: child_tablet_id,
            configuration_epoch: 2,
            ..placement.clone()
        };
        self.tablet_ids_by_raft_group
            .insert(child.raft_group_id, child_tablet_id);
        self.tablets.insert(child_tablet_id, child);
        self.desired_placements.insert(child_tablet_id, placement);
        MetadataApplyOutcome::Applied
    }

    fn apply_begin_replica_move(
        &mut self,
        tablet_id: TabletId,
        source_replica_id: ReplicaId,
        target_node_id: NodeId,
    ) -> MetadataApplyOutcome {
        let Some(mut placement) = self.desired_placements.get(&tablet_id).cloned() else {
            return MetadataApplyOutcome::Rejected(MetadataRejection::UnknownTablet(tablet_id));
        };
        if let Some(pending) = self.replica_moves.get(&tablet_id) {
            return if (pending.source_replica_id, pending.target_node_id)
                == (source_replica_id, target_node_id)
            {
                MetadataApplyOutcome::AlreadyApplied
            } else {
                invalid("another replica of this tablet is moving")
            };
        }
        if self.tablet_splits.contains_key(&tablet_id) {
            return invalid("tablet is splitting");
        }
        let node_of = |replica_id| {
            placement
                .replicas
                .iter()
                .find(|replica| replica.replica_id == replica_id)
                .map(|replica| replica.node_id)
        };
        let Some(source_node) = node_of(source_replica_id) else {
            return invalid("tablet has no such replica to move");
        };
        if placement
            .replicas
            .iter()
            .any(|replica| replica.node_id == target_node_id)
        {
            return invalid("tablet already has a replica on the target node");
        }
        if let Some(merge) = self.tablet_merge(tablet_id) {
            let keeps = |node_id| {
                self.desired_placements
                    .get(&merge.tablet_id)
                    .is_some_and(|placement| {
                        placement
                            .replicas
                            .iter()
                            .any(|replica| replica.node_id == node_id)
                    })
            };
            if merge.phase != MergePhase::Preparing
                || merge.merged_tablet_id != tablet_id
                || !keeps(target_node_id)
                || keeps(source_node)
            {
                return invalid("tablet is merging");
            }
        }
        let Some(target_replica_id) = self.next_replica_id() else {
            return MetadataApplyOutcome::Rejected(MetadataRejection::IdentitySpaceExhausted(
                "replica",
            ));
        };
        placement.configuration_epoch += 1;
        placement.placement_policy.replication_factor += 1;
        placement.replicas.push(DesiredReplica {
            replica_id: target_replica_id,
            node_id: target_node_id,
            role: DesiredReplicaRole::Voter,
        });
        placement.replicas.sort_by_key(|replica| replica.replica_id);
        let outcome = self.apply_desired_placement(placement);
        if outcome == MetadataApplyOutcome::Applied {
            self.replica_moves.insert(
                tablet_id,
                ReplicaMove {
                    tablet_id,
                    source_replica_id,
                    target_replica_id,
                    target_node_id,
                },
            );
        }
        outcome
    }

    fn apply_finish_replica_move(
        &mut self,
        tablet_id: TabletId,
        target_replica_id: ReplicaId,
        abort: bool,
    ) -> MetadataApplyOutcome {
        let (Some(pending), Some(mut placement)) = (
            self.replica_moves
                .get(&tablet_id)
                .copied()
                .filter(|pending| pending.target_replica_id == target_replica_id),
            self.desired_placements.get(&tablet_id).cloned(),
        ) else {
            return MetadataApplyOutcome::AlreadyApplied;
        };
        let removed = if abort {
            target_replica_id
        } else {
            pending.source_replica_id
        };
        placement.configuration_epoch += 1;
        placement.placement_policy.replication_factor -= 1;
        placement
            .replicas
            .retain(|replica| replica.replica_id != removed);
        let remaining = placement
            .replicas
            .iter()
            .map(|replica| replica.node_id)
            .collect::<BTreeSet<_>>();
        placement
            .placement_policy
            .preferred_leader_nodes
            .retain(|node_id| remaining.contains(node_id));
        let outcome = self.apply_desired_placement(placement);
        if outcome == MetadataApplyOutcome::Applied {
            self.replica_moves.remove(&tablet_id);
        }
        outcome
    }

    fn placement_nodes(&self, tablet_id: TabletId) -> BTreeSet<NodeId> {
        self.desired_placements
            .get(&tablet_id)
            .into_iter()
            .flat_map(|placement| &placement.replicas)
            .map(|replica| replica.node_id)
            .collect()
    }

    fn apply_tablet_merge_step(
        &mut self,
        tablet_id: TabletId,
        merged_tablet_id: TabletId,
        step: MergeStep,
    ) -> MetadataApplyOutcome {
        if step == MergeStep::Begin {
            return self.apply_begin_tablet_merge(tablet_id, merged_tablet_id);
        }
        let nodes = self.placement_nodes(tablet_id);
        let aligned = nodes == self.placement_nodes(merged_tablet_id)
            && !self.replica_moves.contains_key(&merged_tablet_id);
        let Some(merge) = self
            .tablet_merges
            .get_mut(&tablet_id)
            .filter(|merge| merge.merged_tablet_id == merged_tablet_id)
        else {
            return MetadataApplyOutcome::AlreadyApplied;
        };
        let node_id = match (step, merge.phase) {
            (MergeStep::Ready(node_id), MergePhase::Preparing) if aligned => node_id,
            (MergeStep::Sealed(node_id), MergePhase::Sealing)
            | (MergeStep::Absorbed(node_id), MergePhase::Merged) => node_id,
            (MergeStep::Abort, MergePhase::Preparing) => {
                self.tablet_merges.remove(&tablet_id);
                return MetadataApplyOutcome::Applied;
            }
            (MergeStep::Abort, MergePhase::Sealing) => {
                merge.phase = MergePhase::Aborting;
                return MetadataApplyOutcome::Applied;
            }
            (MergeStep::Aborted, MergePhase::Aborting) => {
                let epoch = merge.merged_epoch + 2;
                self.tablet_merges.remove(&tablet_id);
                if let Some(merged) = self.tablets.get_mut(&merged_tablet_id) {
                    merged.tablet_epoch = epoch;
                }
                return MetadataApplyOutcome::Applied;
            }
            _ => return invalid("tablet merge is in another phase"),
        };
        if !nodes.contains(&node_id) {
            return invalid("node does not hold the merging tablets");
        }
        let Err(at) = merge.acknowledged.binary_search(&node_id) else {
            return MetadataApplyOutcome::AlreadyApplied;
        };
        merge.acknowledged.insert(at, node_id);
        if merge.acknowledged.len() < nodes.len() {
            return MetadataApplyOutcome::Applied;
        }
        merge.acknowledged.clear();
        match merge.phase {
            MergePhase::Preparing => merge.phase = MergePhase::Sealing,
            MergePhase::Sealing => {
                merge.phase = MergePhase::Merged;
                self.publish_tablet_merge(tablet_id, merged_tablet_id);
            }
            MergePhase::Merged | MergePhase::Aborting => {
                self.tablet_merges.remove(&tablet_id);
            }
        }
        MetadataApplyOutcome::Applied
    }

    fn apply_begin_tablet_merge(
        &mut self,
        tablet_id: TabletId,
        merged_tablet_id: TabletId,
    ) -> MetadataApplyOutcome {
        if self
            .tablet_merges
            .get(&tablet_id)
            .is_some_and(|merge| merge.merged_tablet_id == merged_tablet_id)
        {
            return MetadataApplyOutcome::AlreadyApplied;
        }
        let (Some(tablet), Some(merged)) = (
            self.tablets.get(&tablet_id),
            self.tablets.get(&merged_tablet_id),
        ) else {
            return MetadataApplyOutcome::Rejected(MetadataRejection::UnknownTablet(
                merged_tablet_id,
            ));
        };
        let (
            PartitionSpec::Range { start_key, end_key },
            PartitionSpec::Range {
                start_key: boundary,
                end_key: merged_end,
            },
        ) = (&tablet.partition, &merged.partition)
        else {
            return invalid("only range tablets merge");
        };
        let settled = |tablet_id| {
            !self.tablet_is_changing(tablet_id)
                && self
                    .desired_placements
                    .get(&tablet_id)
                    .is_some_and(|placement| {
                        placement.replicas.iter().all(|replica| {
                            replica.role == DesiredReplicaRole::Voter
                                && self
                                    .nodes
                                    .get(&replica.node_id)
                                    .is_some_and(|node| node.lifecycle == NodeLifecycle::Active)
                        })
                    })
        };
        if tablet.table_id != merged.table_id
            || end_key.is_empty()
            || end_key != boundary
            || !settled(tablet_id)
            || !settled(merged_tablet_id)
            || self.placement_nodes(tablet_id).len() != self.placement_nodes(merged_tablet_id).len()
        {
            return invalid("tablets cannot merge");
        }
        let merge = TabletMerge {
            tablet_id,
            merged_tablet_id,
            merged_raft_group_id: merged.raft_group_id,
            merged_epoch: merged.tablet_epoch,
            epoch: tablet.tablet_epoch,
            start_key: start_key.clone(),
            boundary: boundary.clone(),
            end_key: merged_end.clone(),
            phase: MergePhase::Preparing,
            acknowledged: Vec::new(),
        };
        self.tablet_merges.insert(tablet_id, merge);
        MetadataApplyOutcome::Applied
    }

    fn publish_tablet_merge(&mut self, tablet_id: TabletId, merged_tablet_id: TabletId) {
        let Some(merged) = self.retire_tablet(merged_tablet_id) else {
            return;
        };
        if let Some(tablet) = self.tablets.get_mut(&tablet_id) {
            tablet.tablet_epoch += 1;
            tablet.partition = match (&tablet.partition, merged.partition) {
                (PartitionSpec::Range { start_key, .. }, PartitionSpec::Range { end_key, .. }) => {
                    PartitionSpec::Range {
                        start_key: start_key.clone(),
                        end_key,
                    }
                }
                (partition, _) => partition.clone(),
            };
        }
    }

    fn apply_remove_dropped_table(&mut self, table_id: TableId) -> MetadataApplyOutcome {
        if !self.is_table_dropped(table_id) {
            return invalid("only a dropped table can be removed");
        }
        let tablets = self.tablets_for_table(table_id);
        if tablets.is_empty() {
            return MetadataApplyOutcome::AlreadyApplied;
        }
        if tablets
            .iter()
            .any(|tablet| self.tablet_is_changing(tablet.tablet_id))
        {
            return invalid("a tablet of the dropped table is still changing");
        }
        for tablet in tablets {
            self.retire_tablet(tablet.tablet_id);
        }
        MetadataApplyOutcome::Applied
    }

    fn retire_tablet(&mut self, tablet_id: TabletId) -> Option<TabletDescriptor> {
        let merged = self.tablets.remove(&tablet_id)?;
        let placement = self.desired_placements.remove(&tablet_id)?;
        self.tablet_ids_by_raft_group.remove(&merged.raft_group_id);
        for replica in &placement.replicas {
            self.retired_replicas.insert(
                (merged.raft_group_id, replica.replica_id),
                RetiredReplicaLifetime {
                    raft_group_id: merged.raft_group_id,
                    replica_id: replica.replica_id,
                    desired_configuration_epoch: placement.configuration_epoch,
                    removed_conf_state_version: 1,
                    removal_index: 1,
                    removal_term: 1,
                },
            );
        }
        Some(merged)
    }

    fn apply_desired_placement(
        &mut self,
        placement: DesiredReplicaPlacement,
    ) -> MetadataApplyOutcome {
        if let Err(rejection) = self.require_initialized() {
            return MetadataApplyOutcome::Rejected(rejection);
        }

        let tablet = match self.tablets.get(&placement.tablet_id) {
            Some(tablet) => tablet.clone(),

            None => {
                return MetadataApplyOutcome::Rejected(MetadataRejection::UnknownTablet(
                    placement.tablet_id,
                ));
            }
        };

        let existing = self.desired_placements.get(&placement.tablet_id).cloned();

        if existing
            .as_ref()
            .is_some_and(|existing| existing == &placement)
        {
            return MetadataApplyOutcome::AlreadyApplied;
        }

        for replica in &placement.replicas {
            let Some(node) = self.nodes.get(&replica.node_id) else {
                return MetadataApplyOutcome::Rejected(MetadataRejection::UnknownNode(
                    replica.node_id,
                ));
            };

            let retained_from_existing = existing.as_ref().is_some_and(|previous| {
                previous.replicas.iter().any(|old_replica| {
                    old_replica.replica_id == replica.replica_id
                        && old_replica.node_id == replica.node_id
                })
            });

            if node.lifecycle != NodeLifecycle::Active
                && !(retained_from_existing
                    && matches!(
                        node.lifecycle,
                        NodeLifecycle::Draining | NodeLifecycle::Decommissioning
                    ))
            {
                return MetadataApplyOutcome::Rejected(MetadataRejection::NodeNotEligible {
                    node_id: replica.node_id,
                    lifecycle: node_lifecycle_name(node.lifecycle),
                });
            }

            if let Some(required) = placement.placement_policy.required_storage_class.as_ref()
                && &node.storage_class != required
            {
                return MetadataApplyOutcome::Rejected(
                    MetadataRejection::PlacementStorageClassMismatch {
                        node_id: replica.node_id,
                        required: required.clone(),
                        received: node.storage_class.clone(),
                    },
                );
            }

            if self
                .retired_replicas
                .contains_key(&(tablet.raft_group_id, replica.replica_id))
            {
                return MetadataApplyOutcome::Rejected(MetadataRejection::RetiredReplicaReuse {
                    raft_group_id: tablet.raft_group_id,
                    replica_id: replica.replica_id,
                });
            }
        }

        for preferred_node_id in &placement.placement_policy.preferred_leader_nodes {
            let Some(node) = self.nodes.get(preferred_node_id) else {
                return MetadataApplyOutcome::Rejected(MetadataRejection::UnknownNode(
                    *preferred_node_id,
                ));
            };

            if node.lifecycle != NodeLifecycle::Active {
                return MetadataApplyOutcome::Rejected(MetadataRejection::NodeNotEligible {
                    node_id: *preferred_node_id,
                    lifecycle: node_lifecycle_name(node.lifecycle),
                });
            }
        }

        for (domain, required, observed) in [
            (
                "regions",
                placement.placement_policy.min_distinct_regions,
                placement
                    .replicas
                    .iter()
                    .filter_map(|replica| self.nodes[&replica.node_id].region.as_deref())
                    .collect::<BTreeSet<_>>()
                    .len(),
            ),
            (
                "zones",
                placement.placement_policy.min_distinct_zones,
                placement
                    .replicas
                    .iter()
                    .filter_map(|replica| self.nodes[&replica.node_id].zone.as_deref())
                    .collect::<BTreeSet<_>>()
                    .len(),
            ),
            (
                "racks",
                placement.placement_policy.min_distinct_racks,
                placement
                    .replicas
                    .iter()
                    .filter_map(|replica| self.nodes[&replica.node_id].rack.as_deref())
                    .collect::<BTreeSet<_>>()
                    .len(),
            ),
        ] {
            if required > 0 && observed < required as usize {
                return MetadataApplyOutcome::Rejected(
                    MetadataRejection::PlacementDomainUnsatisfied {
                        domain,
                        required,
                        observed,
                    },
                );
            }
        }

        match &existing {
            None => {
                if placement.configuration_epoch != 1 {
                    return MetadataApplyOutcome::Rejected(
                        MetadataRejection::InitialPlacementEpoch {
                            tablet_id: placement.tablet_id,
                            received: placement.configuration_epoch,
                        },
                    );
                }
            }

            Some(existing) => {
                let expected = match existing.configuration_epoch.checked_add(1) {
                    Some(expected) => expected,

                    None => {
                        return MetadataApplyOutcome::Rejected(
                            MetadataRejection::PlacementEpochExhausted(placement.tablet_id),
                        );
                    }
                };

                if placement.configuration_epoch != expected {
                    return MetadataApplyOutcome::Rejected(
                        MetadataRejection::PlacementEpochMismatch {
                            tablet_id: placement.tablet_id,
                            expected,
                            received: placement.configuration_epoch,
                        },
                    );
                }

                let old_by_id: BTreeMap<ReplicaId, _> = existing
                    .replicas
                    .iter()
                    .map(|replica| (replica.replica_id, replica))
                    .collect();

                for new_replica in &placement.replicas {
                    let Some(old_replica) = old_by_id.get(&new_replica.replica_id) else {
                        continue;
                    };

                    if old_replica.node_id != new_replica.node_id {
                        return MetadataApplyOutcome::Rejected(
                            MetadataRejection::ReplicaHostChanged {
                                replica_id: new_replica.replica_id,
                                previous_node: old_replica.node_id,
                                new_node: new_replica.node_id,
                            },
                        );
                    }

                    if old_replica.role == DesiredReplicaRole::Voter
                        && new_replica.role == DesiredReplicaRole::Learner
                    {
                        return MetadataApplyOutcome::Rejected(
                            MetadataRejection::UnsupportedVoterDemotion(new_replica.replica_id),
                        );
                    }
                }
            }
        }

        self.allocator.max_replica_id = self.allocator.max_replica_id.max(
            placement
                .replicas
                .iter()
                .map(|replica| replica.replica_id.0)
                .max()
                .unwrap_or(0),
        );
        self.desired_placements
            .insert(placement.tablet_id, placement);

        MetadataApplyOutcome::Applied
    }

    fn apply_schema_update(
        &mut self,
        expected_schema_version: u64,
        table: ragnordb_common::catalog_codec::TableDefinition,
    ) -> MetadataApplyOutcome {
        if let Err(rejection) = self.require_initialized() {
            return MetadataApplyOutcome::Rejected(rejection);
        }

        let updated = match TableSchema::from_definition(table) {
            Ok(schema) => schema,

            Err(error) => {
                return MetadataApplyOutcome::Rejected(MetadataRejection::InvalidTable(
                    error.to_string(),
                ));
            }
        };

        let existing = match self.tables.get(&updated.id) {
            Some(existing) => existing.clone(),

            None => {
                return MetadataApplyOutcome::Rejected(MetadataRejection::UnknownTable(updated.id));
            }
        };

        // Exact replay must succeed even if its expected-version precondition is
        // now stale.
        if existing.as_ref() == &updated {
            return MetadataApplyOutcome::AlreadyApplied;
        }

        if expected_schema_version != existing.schema_version {
            return MetadataApplyOutcome::Rejected(MetadataRejection::SchemaPreconditionMismatch {
                table_id: updated.id,
                expected: expected_schema_version,
                current: existing.schema_version,
            });
        }

        let next_schema_version = match existing.schema_version.checked_add(1) {
            Some(version) => version,

            None => {
                return MetadataApplyOutcome::Rejected(MetadataRejection::SchemaVersionExhausted(
                    updated.id,
                ));
            }
        };

        if updated.schema_version != next_schema_version {
            return MetadataApplyOutcome::Rejected(MetadataRejection::SchemaVersionNotNext {
                table_id: updated.id,
                expected: next_schema_version,
                received: updated.schema_version,
            });
        }

        let without_state = |schema: &TableSchema| {
            schema
                .index
                .as_ref()
                .map(|index| (index.table_id, index.column_ids.clone(), index.unique))
        };
        if existing.is_dropped() || without_state(&existing) != without_state(&updated) {
            return invalid("only the state of a live index or table can change");
        }

        if updated.name != existing.name {
            if updated.is_dropped() {
                if updated.name != dropped_name(&existing.name, existing.id.0) {
                    return invalid("names cannot contain a NUL character");
                }
            } else if updated.index.is_some() {
                return MetadataApplyOutcome::Rejected(MetadataRejection::TableRenameNotSupported(
                    updated.id,
                ));
            }
            if self.table_ids_by_name.contains_key(&updated.name) {
                return MetadataApplyOutcome::Rejected(MetadataRejection::TableNameConflict(
                    updated.name,
                ));
            }
        }

        if updated.tablet_count != existing.tablet_count {
            return MetadataApplyOutcome::Rejected(
                MetadataRejection::TabletCountChangeNotSupported(updated.id),
            );
        }

        if updated.primary_key_column_ids != existing.primary_key_column_ids {
            return MetadataApplyOutcome::Rejected(
                MetadataRejection::PrimaryKeyChangeNotSupported(updated.id),
            );
        }

        if updated.columns.len() < existing.columns.len() {
            return MetadataApplyOutcome::Rejected(MetadataRejection::ExistingColumnChanged(
                existing.columns[updated.columns.len()].id,
            ));
        }

        for (existing_column, updated_column) in existing.columns.iter().zip(updated.columns.iter())
        {
            let droppable = existing.index.is_none()
                && !existing
                    .primary_key_column_ids
                    .contains(&existing_column.id);
            let allowed = if existing_column.is_dropped() {
                existing_column == updated_column
            } else if updated_column.is_dropped() {
                droppable
                    && updated_column.nullable
                    && updated_column.name
                        == dropped_name(&existing_column.name, existing_column.id.0)
            } else {
                (existing.index.is_none() || existing_column.name == updated_column.name)
                    && (existing_column.nullable == updated_column.nullable
                        || droppable && updated_column.nullable)
            };
            if !allowed
                || existing_column.id != updated_column.id
                || existing_column.ty != updated_column.ty
            {
                return MetadataApplyOutcome::Rejected(MetadataRejection::ExistingColumnChanged(
                    existing_column.id,
                ));
            }
        }

        let max_existing_column_id = existing
            .columns
            .iter()
            .map(|column| column.id.0)
            .max()
            .unwrap_or(0);

        for added_column in updated.columns.iter().skip(existing.columns.len()) {
            if added_column.is_dropped() {
                return invalid("names cannot contain a NUL character");
            }

            if added_column.id.0 <= max_existing_column_id {
                return MetadataApplyOutcome::Rejected(MetadataRejection::ColumnIdReuse(
                    added_column.id,
                ));
            }

            // Adding NOT NULL without a default/backfill protocol would make old
            // encoded rows immediately violate the new schema.
            if !added_column.nullable {
                return MetadataApplyOutcome::Rejected(
                    MetadataRejection::AddedColumnMustBeNullable(added_column.id),
                );
            }
        }

        if updated.index.is_none() {
            self.update_indexes_of(&updated);
        }
        self.replace_table(updated);

        MetadataApplyOutcome::Applied
    }

    fn replace_table(&mut self, updated: TableSchema) {
        if let Some(existing) = self.tables.get(&updated.id) {
            self.table_ids_by_name.remove(&existing.name);
        }
        self.table_ids_by_name
            .insert(updated.name.clone(), updated.id);
        self.tables.insert(updated.id, Arc::new(updated));
    }

    fn update_indexes_of(&mut self, table: &TableSchema) {
        let mut changed = Vec::new();
        for schema in self.tables.values() {
            let Some(index) = schema
                .index
                .as_ref()
                .filter(|index| index.table_id == table.id && !index.is_dropped())
            else {
                continue;
            };
            let mut updated = schema.as_ref().clone();
            updated.columns = schema
                .columns
                .iter()
                .filter_map(|column| table.column_by_id(column.id).cloned())
                .collect();
            if table.is_dropped() || updated.columns.iter().any(ColumnSchema::is_dropped) {
                updated.columns = schema.columns.clone();
                updated.name = dropped_name(&schema.name, schema.id.0);
                updated.index = Some(IndexDefinition {
                    ready_ts: IndexDefinition::DROPPED,
                    ..index.clone()
                });
            }
            if updated != **schema {
                updated.schema_version += 1;
                changed.push(updated);
            }
        }
        for index in changed {
            self.replace_table(index);
        }
    }

    fn require_initialized(&self) -> std::result::Result<(), MetadataRejection> {
        if self.cluster_id.is_none() {
            return Err(MetadataRejection::NotInitialized);
        }

        Ok(())
    }
}

/// Select the initial voter set deterministically while spreading replicas
/// across the locality labels that metadata actually knows. Empty labels are
/// never counted as a diversity guarantee: placement must not claim failure
/// isolation that bootstrap configuration did not provide.
fn select_initial_placement(
    nodes: &BTreeMap<NodeId, NodeDescriptor>,
) -> Option<(Vec<NodeId>, PlacementPolicy)> {
    let mut candidates = nodes
        .values()
        .filter(|node| node.lifecycle == NodeLifecycle::Active)
        .collect::<Vec<_>>();
    if candidates.is_empty() {
        return None;
    }

    let target_count = candidates.len().min(INITIAL_REPLICATION_FACTOR);
    let mut selected = Vec::with_capacity(target_count);
    while selected.len() < target_count {
        let best_index = (0..candidates.len()).max_by(|left, right| {
            let left_score = locality_gain(candidates[*left], &selected, nodes);
            let right_score = locality_gain(candidates[*right], &selected, nodes);
            left_score
                .cmp(&right_score)
                .then_with(|| candidates[*right].node_id.cmp(&candidates[*left].node_id))
        })?;
        selected.push(candidates.swap_remove(best_index).node_id);
    }

    let selected_nodes = selected
        .iter()
        .filter_map(|node_id| nodes.get(node_id))
        .collect::<Vec<_>>();
    let distinct = |value: fn(&NodeDescriptor) -> Option<&str>| {
        selected_nodes
            .iter()
            .filter_map(|node| value(node))
            .collect::<BTreeSet<_>>()
            .len() as u32
    };

    Some((
        selected,
        PlacementPolicy {
            replication_factor: target_count as u32,
            min_distinct_regions: distinct(|node| node.region.as_deref()),
            min_distinct_zones: distinct(|node| node.zone.as_deref()),
            min_distinct_racks: distinct(|node| node.rack.as_deref()),
            required_storage_class: None,
            preferred_leader_nodes: Vec::new(),
        },
    ))
}

fn locality_gain(
    candidate: &NodeDescriptor,
    selected: &[NodeId],
    nodes: &BTreeMap<NodeId, NodeDescriptor>,
) -> usize {
    let selected_nodes = selected.iter().filter_map(|node_id| nodes.get(node_id));
    let regions = selected_nodes
        .clone()
        .filter_map(|node| node.region.as_deref())
        .collect::<BTreeSet<_>>();
    let zones = selected_nodes
        .clone()
        .filter_map(|node| node.zone.as_deref())
        .collect::<BTreeSet<_>>();
    let racks = selected_nodes
        .filter_map(|node| node.rack.as_deref())
        .collect::<BTreeSet<_>>();
    usize::from(
        candidate
            .region
            .as_deref()
            .is_some_and(|value| !regions.contains(value)),
    ) + usize::from(
        candidate
            .zone
            .as_deref()
            .is_some_and(|value| !zones.contains(value)),
    ) + usize::from(
        candidate
            .rack
            .as_deref()
            .is_some_and(|value| !racks.contains(value)),
    )
}

fn invalid(reason: &str) -> MetadataApplyOutcome {
    MetadataApplyOutcome::Rejected(MetadataRejection::InvalidCommand(reason.to_string()))
}

/// Return whether two half-open ranges overlap. Empty starts/ends represent
/// negative/positive infinity respectively, matching the metadata wire model.
fn splits_range(partition: &PartitionSpec, split_key: &[u8]) -> bool {
    match partition {
        PartitionSpec::Range { start_key, end_key } => {
            split_key > start_key.as_slice()
                && (end_key.is_empty() || split_key < end_key.as_slice())
        }
        PartitionSpec::Hash { .. } => false,
    }
}

fn ranges_overlap(
    left_start: &[u8],
    left_end: &[u8],
    right_start: &[u8],
    right_end: &[u8],
) -> bool {
    let left_before_right =
        !left_end.is_empty() && !right_start.is_empty() && left_end <= right_start;
    let right_before_left =
        !right_end.is_empty() && !left_start.is_empty() && right_end <= left_start;
    !(left_before_right || right_before_left)
}

fn compatibility_metadata_logical_id(request_id: &RequestId) -> LogicalCommandId {
    LogicalCommandId {
        client_request_id: ClientRequestId {
            client_id: request_id.client_id,
            session_epoch: 1,
            request_sequence: request_id.sequence,
        },
        command_ordinal: 1,
        kind: CommandKind::Catalog,
    }
}

fn request_id_for_logical_id(logical_command_id: &LogicalCommandId) -> RequestId {
    RequestId {
        client_id: logical_command_id.client_request_id.client_id,
        sequence: logical_command_id.client_request_id.request_sequence,
        raft_group_id: ragnordb_common::metadata_codec::RESERVED_METADATA_RAFT_GROUP_ID,
    }
}

impl MetadataState {
    pub fn index_generation(&self) -> u64 {
        crate::index_generation(self.tables.values())
    }
}

impl Catalog for MetadataState {
    fn table_by_name(&self, name: &str) -> Option<Arc<TableSchema>> {
        let table_id = self.table_ids_by_name.get(name)?;

        self.tables.get(table_id).cloned()
    }

    fn table_by_id(&self, id: TableId) -> Option<Arc<TableSchema>> {
        self.tables.get(&id).cloned()
    }

    fn list_tables(&self) -> Vec<Arc<TableSchema>> {
        self.tables.values().cloned().collect()
    }
}

fn metadata_outcome_to_cached(outcome: &MetadataApplyOutcome) -> MetadataCachedOutcome {
    match outcome {
        MetadataApplyOutcome::Applied => MetadataCachedOutcome::Applied,
        MetadataApplyOutcome::AlreadyApplied => MetadataCachedOutcome::AlreadyApplied,
        MetadataApplyOutcome::ClientRegistered {
            client_id,
            session_epoch,
        } => MetadataCachedOutcome::ClientRegistered {
            client_id: *client_id,
            session_epoch: *session_epoch,
        },
        MetadataApplyOutcome::ClientRenewed => MetadataCachedOutcome::ClientRenewed,
        MetadataApplyOutcome::TimestampsReserved {
            reserved_from,
            reserved_until,
        } => MetadataCachedOutcome::TimestampsReserved {
            reserved_from: *reserved_from,
            reserved_until: *reserved_until,
        },
        MetadataApplyOutcome::TableCreated(created) => MetadataCachedOutcome::TableCreated {
            table_id: created.table_id,
            tablet_id: created.tablet_id,
            raft_group_id: created.raft_group_id,
        },
        MetadataApplyOutcome::Rejected(MetadataRejection::TimestampReservationRegressed {
            current,
            received,
        }) => MetadataCachedOutcome::TimestampReservationRegressed {
            current: *current,
            received: *received,
        },
        MetadataApplyOutcome::Rejected(rejection) => {
            MetadataCachedOutcome::Rejected(rejection.to_string())
        }
    }
}

fn metadata_outcome_from_cached(outcome: &MetadataCachedOutcome) -> MetadataApplyOutcome {
    match outcome {
        MetadataCachedOutcome::Applied => MetadataApplyOutcome::Applied,
        MetadataCachedOutcome::AlreadyApplied => MetadataApplyOutcome::AlreadyApplied,
        MetadataCachedOutcome::ClientRegistered {
            client_id,
            session_epoch,
        } => MetadataApplyOutcome::ClientRegistered {
            client_id: *client_id,
            session_epoch: *session_epoch,
        },
        MetadataCachedOutcome::ClientRenewed => MetadataApplyOutcome::ClientRenewed,
        MetadataCachedOutcome::TimestampsReserved {
            reserved_from,
            reserved_until,
        } => MetadataApplyOutcome::TimestampsReserved {
            reserved_from: *reserved_from,
            reserved_until: *reserved_until,
        },
        MetadataCachedOutcome::TableCreated {
            table_id,
            tablet_id,
            raft_group_id,
        } => MetadataApplyOutcome::TableCreated(MetadataTableCreated {
            table_id: *table_id,
            tablet_id: *tablet_id,
            raft_group_id: *raft_group_id,
        }),
        MetadataCachedOutcome::TimestampReservationRegressed { current, received } => {
            MetadataApplyOutcome::Rejected(MetadataRejection::TimestampReservationRegressed {
                current: *current,
                received: *received,
            })
        }
        MetadataCachedOutcome::Rejected(reason) => {
            MetadataApplyOutcome::Rejected(MetadataRejection::InvalidCommand(reason.clone()))
        }
    }
}

fn node_endpoints(node: &NodeDescriptor) -> [&str; 4] {
    [
        node.raft_addr.as_str(),
        node.snapshot_addr.as_str(),
        node.sql_addr.as_str(),
        node.admin_addr.as_str(),
    ]
}

fn same_node_directory(left: &NodeDescriptor, right: &NodeDescriptor) -> bool {
    left.node_id == right.node_id
        && left.raft_addr == right.raft_addr
        && left.snapshot_addr == right.snapshot_addr
        && left.sql_addr == right.sql_addr
        && left.admin_addr == right.admin_addr
        && left.region == right.region
        && left.zone == right.zone
        && left.rack == right.rack
        && left.storage_class == right.storage_class
}

fn lifecycle_can_advance(from: NodeLifecycle, to: NodeLifecycle) -> bool {
    matches!(
        (from, to),
        (NodeLifecycle::Active, NodeLifecycle::Draining)
            | (NodeLifecycle::Draining, NodeLifecycle::Decommissioning)
            | (
                NodeLifecycle::Decommissioning,
                NodeLifecycle::Decommissioned
            )
            | (NodeLifecycle::Decommissioned, NodeLifecycle::Tombstoned)
    )
}

const fn lifecycle_rank(lifecycle: NodeLifecycle) -> u8 {
    match lifecycle {
        NodeLifecycle::Active => 0,
        NodeLifecycle::Draining => 1,
        NodeLifecycle::Decommissioning => 2,
        NodeLifecycle::Decommissioned => 3,
        NodeLifecycle::Tombstoned => 4,
    }
}

fn node_lifecycle_name(lifecycle: NodeLifecycle) -> &'static str {
    match lifecycle {
        NodeLifecycle::Active => "active",
        NodeLifecycle::Draining => "draining",
        NodeLifecycle::Decommissioning => "decommissioning",
        NodeLifecycle::Decommissioned => "decommissioned",
        NodeLifecycle::Tombstoned => "tombstoned",
    }
}

fn apply_snapshot_node(state: &mut MetadataState, mut node: NodeDescriptor) -> Result<()> {
    let node_id = node.node_id;
    let target_lifecycle = node.lifecycle;
    node.lifecycle = NodeLifecycle::Active;
    apply_snapshot_command(state, MetadataCommand::RegisterNode(node))?;

    for lifecycle in [
        NodeLifecycle::Draining,
        NodeLifecycle::Decommissioning,
        NodeLifecycle::Decommissioned,
        NodeLifecycle::Tombstoned,
    ] {
        if lifecycle_rank(lifecycle) <= lifecycle_rank(target_lifecycle) {
            apply_snapshot_command(
                state,
                MetadataCommand::SetNodeLifecycle { node_id, lifecycle },
            )?;
        }
    }

    Ok(())
}

fn apply_snapshot_command(state: &mut MetadataState, command: MetadataCommand) -> Result<()> {
    match state.apply(command) {
        MetadataApplyOutcome::Applied
        | MetadataApplyOutcome::AlreadyApplied
        | MetadataApplyOutcome::ClientRegistered { .. }
        | MetadataApplyOutcome::ClientRenewed
        | MetadataApplyOutcome::TimestampsReserved { .. }
        | MetadataApplyOutcome::TableCreated(_) => Ok(()),

        MetadataApplyOutcome::Rejected(rejection) => Err(Error::CorruptData(format!(
            "metadata snapshot violates state-machine invariant: {rejection}"
        ))),
    }
}
