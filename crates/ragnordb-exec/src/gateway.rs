use super::*;

/// Metadata-owned CREATE TABLE authority used by replicated SQL execution.
///
/// The executor supplies only schema semantics and a request identity. The
/// implementation must submit those semantics to metadata Raft and return the
/// fully assigned definition only after the corresponding entry has applied.
pub trait MetadataTableCreator: Send + Sync {
    /// Return the committed metadata publication generation when the creator
    /// has one. A generation lets the executor retain precompiled routing
    /// boundaries across requests instead of reconstructing them merely to
    /// discover that metadata is unchanged.
    fn metadata_generation(&self) -> Option<u64> {
        None
    }

    fn create_table(
        &self,
        request: CreateTableRequest,
        request_id: ragnordb_common::ids::RequestId,
        timeout: Duration,
    ) -> Result<ragnordb_common::catalog_codec::TableDefinition>;

    /// Register one durable retry session in metadata control state. The
    /// request identity is separate from SQL table allocation so reconnects
    /// cannot silently invent an executable old session epoch.
    fn register_client(
        &self,
        _request_id: ragnordb_common::ids::RequestId,
        _client_id: u128,
        _requested_session_epoch: u64,
        _timeout: Duration,
    ) -> Result<u64> {
        Err(Error::NotImplemented(
            "metadata-backed client registration is unavailable",
        ))
    }

    fn create_index(
        &self,
        _request: CreateTableRequest,
        _timeout: Duration,
    ) -> Result<MetadataTableTopology> {
        Err(Error::NotImplemented(
            "indexes need a metadata-backed table",
        ))
    }

    fn update_table(&self, _definition: TableDefinition, _timeout: Duration) -> Result<()> {
        Err(Error::NotImplemented(
            "schema changes need a metadata-backed table",
        ))
    }

    /// Read the committed session epoch used to fence stale connections. A
    /// missing session is distinct from an expired epoch so a caller can
    /// choose registration or fail closed explicitly.
    fn active_client_session_epoch(&self, _client_id: u128) -> Result<Option<u64>> {
        Ok(None)
    }

    /// Return the committed tablet descriptors for one metadata-owned table.
    ///
    /// A schema definition without its complete partition map is not a usable
    /// routing view. Implementations that can create tables should override
    /// this method, while the default keeps older test doubles fail-closed.
    fn table_descriptors(&self, _table_id: TableId) -> Result<Vec<TabletDescriptor>> {
        Err(Error::NotImplemented(
            "metadata tablet topology lookup is unavailable",
        ))
    }

    /// Return the schema and the topology observed for one CREATE TABLE.
    ///
    /// The default composes the legacy schema method with the topology lookup
    /// so existing metadata clients can adopt the stronger contract
    /// incrementally. The server implementation overrides this at the
    /// proposal/apply boundary to return both values from one committed view.
    fn create_table_topology(
        &self,
        request: CreateTableRequest,
        request_id: ragnordb_common::ids::RequestId,
        timeout: Duration,
    ) -> Result<MetadataTableTopology> {
        let definition = self.create_table(request, request_id, timeout)?;
        let table_id = TableId(definition.table_id);
        let tablets = self.table_descriptors(table_id)?;

        Ok(MetadataTableTopology {
            definition,
            tablets,
        })
    }

    /// Identity-aware CREATE TABLE boundary. The legacy method remains the
    /// compatibility entry point for embedded callers; replicated V2 sessions
    /// override this method so metadata deduplication includes the session
    /// epoch and root request sequence.
    fn create_table_topology_with_identity(
        &self,
        request: CreateTableRequest,
        request_id: ragnordb_common::ids::RequestId,
        logical_request_id: Option<ClientRequestId>,
        timeout: Duration,
    ) -> Result<MetadataTableTopology> {
        let _ = logical_request_id;
        self.create_table_topology(request, request_id, timeout)
    }

    /// Return the latest committed metadata definitions for local catalog
    /// cache refresh. Definitions are authoritative but remain read-only here.
    fn list_tables(&self) -> Vec<ragnordb_common::catalog_codec::TableDefinition>;
}

/// Shared metadata CREATE TABLE client installed by the server runtime.
pub type SharedMetadataTableCreator = Arc<dyn MetadataTableCreator>;

pub type PointReadCallback = Box<dyn FnOnce(Result<TabletPointReadInspection>) + Send>;

pub type PointReadTicket = Box<dyn std::any::Any + Send>;

/// Gateway operations required by SQL execution for a metadata-routed tablet.
///
/// The executor owns SQL semantics but must not depend on the server crate. The
/// server therefore supplies this narrow object-safe boundary, backed by the
/// Slice 2 local/remote tablet RPC client. Implementations must preserve the
/// supplied request identity when forwarding commands so a retry cannot become
/// a second logical mutation at the tablet.
pub trait TabletGateway: Send + Sync {
    fn lookup_tablet_route(&self, table_id: TableId, key: &[u8]) -> Result<TabletRoute>;

    fn start_point_read(
        &self,
        _row_key: RowKey,
        _client_id: u128,
        _read_timestamp: Timestamp,
        _timeout: Duration,
        _done: PointReadCallback,
    ) -> Result<PointReadTicket> {
        Err(Error::NotImplemented(
            "asynchronous point reads are unavailable",
        ))
    }

    /// Inspect the visible MVCC value and any read-conflicting intent from one
    /// participant apply frontier. Production implementations execute this
    /// after a Raft read barrier so the row and lock cannot come from different
    /// owner-thread states.
    fn inspect_point(
        &self,
        route: &TabletRoute,
        request_id: RequestId,
        row_key: RowKey,
        read_timestamp: Timestamp,
        timeout: Duration,
    ) -> Result<TabletPointReadInspection> {
        Ok(TabletPointReadInspection {
            visible_row: self.read_point(route, request_id, row_key, read_timestamp, timeout)?,
            intent: None,
        })
    }

    /// Read the durable status record from the tablet that owns the
    /// transaction's primary key. Implementations must cross the same current
    /// term/read barrier as a point read; absence is returned as `None` and
    /// must never be interpreted as Aborted.
    fn transaction_status(
        &self,
        _route: &TabletRoute,
        _request_id: RequestId,
        _txn_id: TxnId,
        _timeout: Duration,
    ) -> Result<Option<TxnStatusRecord>> {
        Err(Error::NotImplemented(
            "authoritative transaction status reads are unavailable",
        ))
    }

    fn read_point(
        &self,
        route: &TabletRoute,
        request_id: RequestId,
        row_key: RowKey,
        read_timestamp: Timestamp,
        timeout: Duration,
    ) -> Result<Option<Vec<u8>>>;

    /// Resolve the current owners of one logical scan span.
    ///
    /// Implementations must return a complete ordered range cover. The
    /// executor intentionally asks again after a stale epoch instead of
    /// retaining tablet IDs as scan progress.
    fn lookup_scan_routes(
        &self,
        _table_id: TableId,
        _span: &ScanSpan,
    ) -> Result<Vec<TabletScanRoute>> {
        Err(Error::NotImplemented(
            "distributed tablet scan routing is unavailable",
        ))
    }

    /// Read one bounded page from a previously resolved tablet fragment.
    #[allow(clippy::too_many_arguments)]
    fn scan_page(
        &self,
        _route: &TabletRoute,
        _request_id: RequestId,
        _span: &ScanSpan,
        _resume_after: Option<&[u8]>,
        _read_timestamp: Timestamp,
        _max_rows: u32,
        _max_bytes: u32,
        _timeout: Duration,
        _reverse: bool,
    ) -> Result<TabletScanBatch> {
        Err(Error::NotImplemented(
            "distributed tablet scan execution is unavailable",
        ))
    }

    fn submit_command(
        &self,
        route: &TabletRoute,
        request_id: RequestId,
        command: TabletCommand,
        timeout: Duration,
    ) -> Result<TabletCommandApplyOutcome>;

    /// Submit a command with its topology-independent V2 identity. The
    /// default keeps compatibility gateways source-compatible while ensuring
    /// new gateways can carry the identity through every retry hop.
    fn submit_command_with_identity(
        &self,
        route: &TabletRoute,
        request_id: RequestId,
        logical_command_id: LogicalCommandId,
        command: TabletCommand,
        timeout: Duration,
    ) -> Result<TabletCommandApplyOutcome> {
        let _ = logical_command_id;
        self.submit_command(route, request_id, command, timeout)
    }

    /// Submit a V2 command together with the durable acknowledgement floor
    /// observed by the client. Compatibility gateways may ignore the optional
    /// watermark, but the production gateway persists it with the command.
    fn submit_command_with_identity_and_ack(
        &self,
        route: &TabletRoute,
        request_id: RequestId,
        logical_command_id: LogicalCommandId,
        acknowledged_through: Option<u64>,
        command: TabletCommand,
        timeout: Duration,
    ) -> Result<TabletCommandApplyOutcome> {
        let _ = acknowledged_through;
        self.submit_command_with_identity(route, request_id, logical_command_id, command, timeout)
    }

    /// Resolve an indeterminate mutation by its stable logical identity. A
    /// missing outcome must remain unknown; implementations must not convert
    /// that result into permission to execute a fresh command.
    fn query_original_outcome(
        &self,
        _route: &TabletRoute,
        _request_id: RequestId,
        _logical_command_id: LogicalCommandId,
        _timeout: Duration,
    ) -> Result<Option<CachedTabletCommandOutcome>> {
        Err(Error::NotImplemented(
            "tablet logical outcome lookup is unavailable",
        ))
    }
}

/// One current physical route for a logical scan fragment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TabletScanRoute {
    pub route: TabletRoute,
    pub span: ScanSpan,
}

/// Shared server-provided gateway used by metadata-backed SQL tables.
pub type SharedTabletGateway = Arc<dyn TabletGateway>;

/// Per-connection request identity used for tablet RPCs.
///
/// Request sequences are scoped to one client identity and carried into the
/// destination Raft group. Reads and commands use independent sequence
/// counters because only commands populate the tablet's contiguous
/// deduplication state; consuming a command sequence for a read would make the
/// first subsequent commit look like a gap to the Raft state machine.
#[derive(Debug, Clone)]
pub struct TabletRequestContext {
    pub(super) client_id: u128,
    pub(super) session_epoch: u64,
    next_read_sequence: u64,
    next_command_sequence: u64,
    root_request_sequence: u64,
    next_command_ordinal: u32,
    pub(super) acknowledged_through: Option<u64>,
    pub(super) client_owns_identity: bool,

    /// Process-local monotonic deadline for the current SQL statement.
    ///
    /// This value never crosses the network. Remote RPCs receive only a
    /// conservative remaining-duration budget.
    pub(super) deadline: Instant,

    /// Shared with the streaming transport owner. A failed socket/frame write
    /// sets this flag so execution stops before requesting another page or
    /// participant operation.
    pub(super) cancelled: Arc<AtomicBool>,

    /// Runtime-wide validity of the durable MVCC history lease. Only
    /// statements that can depend on protected row history consult this flag.
    gc_protection_lease_healthy: Option<Arc<AtomicBool>>,
    /// Shared replicated lease deadline, checked on every foreground
    /// operation so process suspension cannot leave an old `true` health bit
    /// authorizing reads after passive expiry.
    gc_protection_lease_deadline_ms: Option<Arc<AtomicU64>>,
    gc_protection_clock_skew_guard_ms: u64,
    gc_protection_required: bool,

    /// Original configured timeout, retained for stable timeout diagnostics.
    pub(super) configured_timeout_ms: u64,
    pub(super) memory: Arc<MemoryCharge>,
}

pub(super) fn charge_row(
    memory: Option<&Arc<MemoryCharge>>,
    key: &RowKey,
    row: &Row,
) -> Result<()> {
    let Some(memory) = memory else {
        return Ok(());
    };
    let bytes = key.primary_key_bytes.len() + size_of::<RowKey>() + row_bytes(row);
    memory.try_grow(bytes * MATERIALIZED_ROW_COPIES)
}

pub(super) fn row_bytes(row: &Row) -> usize {
    let values = row.values.iter().map(|value| match value {
        Value::Text(text) => text.len() + size_of::<Value>(),
        _ => size_of::<Value>(),
    });
    size_of::<Row>() + values.sum::<usize>()
}

impl TabletRequestContext {
    pub fn release_memory(&self) {
        self.memory.release();
    }

    pub fn new(client_id: u128) -> Result<Self> {
        Self::new_with_session_epoch(client_id, 1)
    }

    pub fn new_with_session_epoch(client_id: u128, session_epoch: u64) -> Result<Self> {
        if client_id == 0 {
            return Err(Error::InvalidArgument(
                "tablet request client ID 0 is reserved".to_string(),
            ));
        }
        if session_epoch == 0 {
            return Err(Error::InvalidArgument(
                "tablet request session epoch 0 is reserved".to_string(),
            ));
        }

        let default_timeout = Duration::from_secs(30);
        let deadline = Instant::now().checked_add(default_timeout).ok_or_else(|| {
            Error::Configuration("default tablet request deadline overflowed".to_string())
        })?;

        Ok(Self {
            client_id,
            session_epoch,
            next_read_sequence: 1,
            next_command_sequence: 1,
            root_request_sequence: 1,
            next_command_ordinal: 1,
            acknowledged_through: None,
            client_owns_identity: false,
            deadline,
            cancelled: Arc::new(AtomicBool::new(false)),
            gc_protection_lease_healthy: None,
            gc_protection_lease_deadline_ms: None,
            gc_protection_clock_skew_guard_ms: 0,
            gc_protection_required: false,
            configured_timeout_ms: 30_000,
            memory: Arc::new(node_memory().charge(MemoryUse::Query)),
        })
    }

    pub fn client_id(&self) -> u128 {
        self.client_id
    }

    pub fn session_epoch(&self) -> u64 {
        self.session_epoch
    }

    /// Return the client request identity that owns logical participant
    /// commands emitted for the current SQL root request.
    pub fn root_request_id(&self) -> ClientRequestId {
        ClientRequestId {
            client_id: self.client_id,
            session_epoch: self.session_epoch,
            request_sequence: self.root_request_sequence,
        }
    }

    pub fn acknowledged_through(&self) -> Option<u64> {
        self.acknowledged_through
    }

    pub fn reset_for_root_request(
        &mut self,
        client_id: u128,
        session_epoch: u64,
        request_sequence: u64,
    ) -> Result<()> {
        self.reset_for_root_request_with_ack(client_id, session_epoch, request_sequence, None)
    }

    pub fn reset_for_root_request_with_ack(
        &mut self,
        client_id: u128,
        session_epoch: u64,
        request_sequence: u64,
        acknowledged_through: Option<u64>,
    ) -> Result<()> {
        if client_id == 0 {
            return Err(Error::InvalidArgument(
                "tablet request client ID 0 is reserved".to_string(),
            ));
        }

        if session_epoch == 0 {
            return Err(Error::InvalidArgument(
                "tablet request session epoch 0 is reserved".to_string(),
            ));
        }

        if request_sequence == 0 {
            return Err(Error::InvalidArgument(
                "tablet root request sequence 0 is reserved".to_string(),
            ));
        }

        self.client_id = client_id;
        self.session_epoch = session_epoch;
        self.next_read_sequence = request_sequence;
        self.next_command_sequence = request_sequence;
        self.root_request_sequence = request_sequence;
        self.next_command_ordinal = 1;
        self.acknowledged_through = acknowledged_through;
        self.client_owns_identity = true;

        // Request identity changes must never restart the statement budget.
        Ok(())
    }

    pub(super) fn next_logical_command_id(
        &mut self,
        kind: CommandKind,
    ) -> Result<LogicalCommandId> {
        let command_ordinal = self.next_command_ordinal;
        self.next_command_ordinal = command_ordinal.checked_add(1).ok_or_else(|| {
            Error::Configuration("logical command ordinal space is exhausted".to_string())
        })?;

        Ok(LogicalCommandId {
            client_request_id: ClientRequestId {
                client_id: self.client_id,
                session_epoch: self.session_epoch,
                request_sequence: self.root_request_sequence,
            },
            command_ordinal,
            kind,
        })
    }

    pub fn set_timeout(&mut self, timeout: Duration) {
        if timeout.is_zero() {
            return;
        }

        let now = Instant::now();
        self.deadline = now.checked_add(timeout).unwrap_or(now);
        self.cancelled = Arc::new(AtomicBool::new(false));
        self.configured_timeout_ms = u64::try_from(timeout.as_millis()).unwrap_or(u64::MAX);
    }

    /// Install the one authoritative process-local deadline for this statement.
    pub fn set_statement_deadline(
        &mut self,
        deadline: Instant,
        cancelled: Arc<AtomicBool>,
        configured_timeout_ms: u64,
    ) -> Result<()> {
        if configured_timeout_ms == 0 {
            return Err(Error::InvalidArgument(
                "statement timeout must be non-zero".to_string(),
            ));
        }

        self.deadline = deadline;
        self.cancelled = cancelled;
        self.configured_timeout_ms = configured_timeout_ms;
        self.gc_protection_required = false;

        self.check_active()
    }

    /// Bind protected foreground work to the owning runtime's aggregate GC
    /// lease. Control statements can leave `required` false so rollback stays
    /// available after a lease has been fenced.
    pub fn set_gc_protection_lease_health(
        &mut self,
        healthy: Option<Arc<AtomicBool>>,
        deadline_ms: Option<Arc<AtomicU64>>,
        clock_skew_guard_ms: u64,
        required: bool,
    ) {
        self.gc_protection_lease_healthy = healthy;
        self.gc_protection_lease_deadline_ms = deadline_ms;
        self.gc_protection_clock_skew_guard_ms = clock_skew_guard_ms;
        self.gc_protection_required = required;
    }

    pub fn remaining_timeout(&self) -> Result<Duration> {
        let mut remaining = remaining_statement_budget(
            self.deadline,
            self.cancelled.as_ref(),
            self.configured_timeout_ms,
        )?;

        if self.gc_protection_required
            && let Some(healthy) = self.gc_protection_lease_healthy.as_ref()
        {
            if !healthy.load(Ordering::Acquire) {
                return Err(Error::ProposalUnavailable {
                    reason: "MVCC history protection lease is not safely renewed".to_string(),
                });
            }

            let deadline_ms = self
                .gc_protection_lease_deadline_ms
                .as_ref()
                .map_or(0, |deadline| deadline.load(Ordering::Acquire));
            let conservative_now_ms =
                wall_clock_millis().saturating_add(self.gc_protection_clock_skew_guard_ms);
            if deadline_ms == 0 || conservative_now_ms >= deadline_ms {
                return Err(Error::ProposalUnavailable {
                    reason: "MVCC history protection lease is expired or too close to expiry"
                        .to_string(),
                });
            }

            // Bound the operation itself so it cannot outlive the locally
            // conservative lease-validity horizon.
            remaining = remaining.min(Duration::from_millis(deadline_ms - conservative_now_ms));
        }

        Ok(remaining)
    }

    pub fn check_active(&self) -> Result<()> {
        self.remaining_timeout().map(|_| ())
    }

    fn next_request_id(
        &mut self,
        raft_group_id: RaftGroupId,
        sequence: &mut u64,
    ) -> Result<RequestId> {
        if raft_group_id.0 == 0 {
            return Err(Error::InvalidArgument(
                "tablet request Raft group ID 0 is reserved".to_string(),
            ));
        }

        let current_sequence = *sequence;
        *sequence = current_sequence.checked_add(1).ok_or_else(|| {
            Error::Configuration("tablet request sequence space is exhausted".to_string())
        })?;

        Ok(RequestId {
            client_id: self.client_id,
            sequence: current_sequence,
            raft_group_id,
        })
    }

    pub(super) fn next_read_request_id(&mut self, raft_group_id: RaftGroupId) -> Result<RequestId> {
        let mut sequence = self.next_read_sequence;
        let request_id = self.next_request_id(raft_group_id, &mut sequence)?;
        self.next_read_sequence = sequence;
        Ok(request_id)
    }

    pub(super) fn next_command_request_id(
        &mut self,
        raft_group_id: RaftGroupId,
    ) -> Result<RequestId> {
        let mut sequence = self.next_command_sequence;
        let request_id = self.next_request_id(raft_group_id, &mut sequence)?;
        self.next_command_sequence = sequence;
        Ok(request_id)
    }
}

impl Default for TabletRequestContext {
    fn default() -> Self {
        Self::new(1).expect("default tablet request identity is non-zero")
    }
}

/// Authoritative schema and complete tablet partition map returned by metadata
/// after a committed CREATE TABLE apply.
#[derive(Debug, Clone, PartialEq)]
pub struct MetadataTableTopology {
    pub definition: TableDefinition,
    pub tablets: Vec<TabletDescriptor>,
}
