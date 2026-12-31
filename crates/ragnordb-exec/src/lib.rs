//! Local SQL plan execution.
//!
//! it consumes parser-independent logical plans and executes them through
//! the catalog, transaction, and tablet APIs implemented in earlier phases.
//!
//! The local executor owns:
//!
//! - the mutable `MemoryCatalog`,
//! - one in-memory tablet for every locally materialized table,
//! - physical access-path selection between point lookup and table scan,
//! - the optional server-provided gateway for remote metadata-routed points.
//!
//! The `session` module owns implicit and explicit SQL transaction lifecycles.
//! `SqlSession` contains transaction policy, active transaction state, and the
//! request identity context needed to make remote tablet calls deterministic.
//! Transport ownership remains in the server crate.
//!
//! The executor never depends directly on `sqlparser`. Unsupported SQL clauses
//! remain the analyzer's responsibility and cannot reach this layer as a Plan.

mod expression;
mod result;
mod session;

mod access_path;
mod background_commit;
mod catalog_sync;
mod dispatch;
mod gateway;
mod index;
mod point_read;
mod query;
mod rows;
mod scan;
mod statement;
mod transaction;
mod view;
mod window;

use access_path::*;
use dispatch::*;
pub use gateway::*;
use index::*;
pub use point_read::*;
use rows::*;
use scan::*;
pub use statement::*;
pub use view::*;

use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    sync::{
        Arc, Mutex, RwLock,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use expression::evaluate;
use ragnordb_catalog::{
    Catalog, CatalogCreateOutcome, CatalogLogExtent, CatalogLogRecord, ColumnSchema,
    DurableCatalog, DurableCatalogLog, MemoryCatalog, TableSchema,
};
use ragnordb_common::{
    Error, Result,
    catalog_codec::DataType,
    catalog_codec::TableDefinition,
    codec::{LockRecord, Row, TxnStatusRecord, Value, WriteKind},
    command_codec::{
        CachedTabletCommandOutcome, CachedTabletCommandRejectionKind, CachedTabletCommandResult,
        CommitCommand, PrewriteCommand, PublishAbortedTransactionStatus, RollbackCommand,
        SingleShardCommitCommand, TabletCommand, WriteEntry,
    },
    decimal::Decimal,
    encoding::{decode_row, encode_row},
    ids::{
        ClientRequestId, ColumnId, CommandKind, LogicalCommandId, ParticipantCommandPhase,
        RaftGroupId, RequestId, RowKey, TableId, TabletId, Timestamp, TxnId,
        participant_logical_command_id, request_id_for_logical_command,
    },
    memory::{MemoryCharge, MemoryUse, node_memory},
    metadata_codec::{CreateTableRequest, MetadataCommandCodecError, TabletDescriptor},
    proto::snapshot as snapshot_proto,
    rpc_codec::{TabletPointReadInspection, TabletRoute, TabletScanBatch},
};
use ragnordb_sql::{
    BoundBinaryOperator, BoundColumnRef, BoundExpr, BoundExprKind, BoundTableRef, ConflictOn,
    CreateTablePlan, DeletePlan, ExpressionType, InsertPlan, Plan, QueryColumn, Returning,
    SelectPlan, UpdateAssignmentPlan, UpdatePlan,
};

use ragnordb_storage::{
    checkpoint::CapturedMvccState,
    key::{decode_row_key, make_row_key},
    mvcc::{InMemoryMvcc, Mutation},
    wal::{DurableCommitLog, DurableWalExtent, SingleNodeTxnCommit},
};

use ragnordb_tablet::command::TabletCommandApplyOutcome;
use ragnordb_tablet::{RowMutation, ScanProgress, ScanSpan, Tablet, TabletRouter};
use ragnordb_txn::{
    CommitPhaseDispatcher, CommitTimestampAllocator, DistributedTransactionCoordinator,
    IntentResolutionDecision, ParticipantCommandPlan, ParticipantDispatchError, ParticipantRoute,
    ParticipantRouteRefresher, PrewriteBatchDispatcher, RollbackPhaseDispatcher,
    SingleNodeCommitCoordinator, SingleNodeCommitOutcome, Transaction, TransactionManager,
    TransactionReadSpan,
};

pub use result::{
    DmlOperation, ExecutionResult, QueryResultSink, QueryStreamSummary, ResultColumn, ResultSet,
};
pub use session::SqlSession;

/// Columns shared by the local empty result and the server's bounded
/// transaction-lifecycle snapshot. The projection contains operational
/// metadata only and never includes keys or row values.
pub fn transaction_diagnostic_columns() -> Vec<ResultColumn> {
    [
        ("transaction_id", DataType::Int, false),
        ("status", DataType::Text, false),
        ("age_ms", DataType::Int, false),
        ("participant_tablets", DataType::Int, false),
        ("write_keys", DataType::Int, false),
        ("write_bytes", DataType::Int, false),
        ("read_spans", DataType::Int, false),
        ("intent_accounting_bytes", DataType::Int, false),
        ("participant_command_bytes", DataType::Int, false),
        ("lease_deadline_ms", DataType::Int, true),
        ("lease_remaining_ms", DataType::Int, true),
        ("last_heartbeat_timestamp", DataType::Int, true),
        ("last_heartbeat_age_ms", DataType::Int, true),
    ]
    .into_iter()
    .map(|(name, data_type, nullable)| ResultColumn {
        name: name.to_string(),
        data_type,
        nullable,
    })
    .collect()
}

/// Process-wide semantic commit boundary used by every local tablet.
///
/// The trait object lets server startup replace the initial A-WAL sink with the
/// replicated tablet proposal sink after Raft recovery is complete.
pub type SharedCommitLog = Arc<dyn DurableCommitLog + Send + Sync>;

type LocalTablet = SingleNodeCommitCoordinator<Tablet, SharedCommitLog>;

/// Process-wide catalog publication boundary.
pub type SharedCatalogLog = Arc<dyn DurableCatalogLog + Send + Sync>;

type LocalCatalog = DurableCatalog<SharedCatalogLog>;

#[derive(Default)]
struct InMemoryCatalogLog {
    next_lsn: Mutex<u64>,
}

impl DurableCatalogLog for InMemoryCatalogLog {
    fn append_catalog_update(&self, _update: &CatalogLogRecord) -> Result<CatalogLogExtent> {
        let mut next_lsn = self
            .next_lsn
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());

        let start_lsn = *next_lsn;
        let end_lsn = start_lsn.checked_add(1).ok_or_else(|| {
            Error::Configuration("in-memory catalog-log LSN space is exhausted".to_string())
        })?;

        *next_lsn = end_lsn;

        Ok(CatalogLogExtent { start_lsn, end_lsn })
    }
}

/// In-memory semantic commit log used by executor unit tests
///
/// production node construction should inject `RagnorDbWalAdapter`. This
/// implementation exists so parser, planner, and executor tests remain
/// independent from filesystem setup while still exercising the exact same
/// coordinator path
#[derive(Default)]
struct InMemoryCommitLog {
    next_lsn: Mutex<u64>,
}

impl DurableCommitLog for InMemoryCommitLog {
    fn append_single_node_commit(&self, commit: &SingleNodeTxnCommit) -> Result<DurableWalExtent> {
        commit.encode()?;

        let mut next_lsn = self
            .next_lsn
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());

        let start_lsn = *next_lsn;
        let end_lsn = start_lsn.checked_add(1).ok_or_else(|| {
            Error::Configuration("in-memory commit-log LSN space is exhausted".to_string())
        })?;

        *next_lsn = end_lsn;

        Ok(DurableWalExtent::from_raw(start_lsn, end_lsn))
    }
}

/// Local single-node executor
///
/// Every locally created table receives one dedicated compatibility tablet.
/// Metadata-backed routes are stored separately and are consulted by every
/// point lookup and scan; physical multi-tablet ownership remains a later
/// lifecycle concern and is never guessed from the table ID.
pub struct LocalExecutor {
    catalog: LocalCatalog,
    tablets: BTreeMap<TableId, LocalTablet>,
    tablet_routers: BTreeMap<TableId, TabletRouter>,
    published_view: Arc<RwLock<Arc<ExecutorView>>>,
    metadata_table_creator: Option<SharedMetadataTableCreator>,
    metadata_generation: Option<u64>,
    tablet_gateway: Option<SharedTabletGateway>,
    metadata_table_ids: BTreeSet<TableId>,
    commit_log: SharedCommitLog,
    next_local_catalog_timestamp: u64,
    replay_from_end_lsn: u64,
}

impl std::fmt::Debug for LocalExecutor {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("LocalExecutor")
            .field(
                "catalog_table_count",
                &self.catalog.catalog().list_tables().len(),
            )
            .field("tablet_count", &self.tablets.len())
            .finish_non_exhaustive()
    }
}

impl Default for LocalExecutor {
    fn default() -> Self {
        Self::new()
    }
}

impl LocalExecutor {
    /// an in-memory executor for unit and local semantic tests
    pub fn new() -> Self {
        Self::with_logs(
            Arc::new(InMemoryCommitLog::default()),
            Arc::new(InMemoryCatalogLog::default()),
        )
    }

    /// an executor using the supplied durable commit log
    ///
    /// A running database node supplies one shared `RagnorDbWalAdapter`, while
    /// tests may inject deterministic success and failure implementations
    pub fn with_commit_log(commit_log: SharedCommitLog) -> Self {
        Self::with_logs(commit_log, Arc::new(InMemoryCatalogLog::default()))
    }

    pub fn with_logs(commit_log: SharedCommitLog, catalog_log: SharedCatalogLog) -> Self {
        let mut executor = Self {
            catalog: DurableCatalog::new(catalog_log),
            tablets: BTreeMap::new(),
            tablet_routers: BTreeMap::new(),
            published_view: Arc::new(RwLock::new(Arc::new(ExecutorView {
                generation: 0,
                schema: Arc::new(SchemaSnapshot {
                    generation: 0,
                    catalog: Arc::new(MemoryCatalog::new()),
                }),
                routing: Arc::new(RoutingSnapshot {
                    generation: 0,
                    routers: Arc::new(BTreeMap::new()),
                }),
            }))),
            metadata_table_creator: None,
            metadata_generation: None,
            tablet_gateway: None,
            metadata_table_ids: BTreeSet::new(),
            commit_log,
            next_local_catalog_timestamp: 0,
            replay_from_end_lsn: 0,
        };
        executor.publish_view();
        executor
    }

    fn publish_view(&mut self) {
        let current_generation = self
            .published_view
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .generation;
        let generation = current_generation.saturating_add(1);
        let schema = Arc::new(SchemaSnapshot {
            generation,
            catalog: Arc::new(self.catalog.catalog().clone()),
        });
        let routers = self
            .tablet_routers
            .iter()
            .map(|(table_id, router)| (*table_id, Arc::new(router.clone())))
            .collect();
        let routing = Arc::new(RoutingSnapshot {
            generation,
            routers: Arc::new(routers),
        });
        let view = Arc::new(ExecutorView {
            generation,
            schema,
            routing,
        });
        *self
            .published_view
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = view;
    }

    /// Load the latest complete schema/routing publication. The lock is held
    /// only long enough to clone the immutable Arc, never across SQL work.
    pub fn published_view(&self) -> Arc<ExecutorView> {
        self.published_view
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    /// Build an immutable executor view for metadata-routed work.
    ///
    /// The returned executor owns no local tablet coordinators and must only be
    /// used for operations whose table is already known to be remote. Its
    /// schema, routing map, metadata creator, and tablet gateway are cloned
    /// from one published generation, so RPC waits cannot retain the server's
    /// executor mutation lock. Local-table commits continue to use the live
    /// executor because their coordinator requires exclusive ownership.
    pub fn detached_remote_execution_view(&self) -> Self {
        let published_view = self.published_view();

        Self {
            catalog: DurableCatalog::from_recovered(
                MemoryCatalog::new(),
                Arc::new(InMemoryCatalogLog::default()),
            ),
            tablets: BTreeMap::new(),
            tablet_routers: BTreeMap::new(),
            published_view: Arc::new(RwLock::new(published_view)),
            metadata_table_creator: self.metadata_table_creator.clone(),
            metadata_generation: self.metadata_generation,
            tablet_gateway: self.tablet_gateway.clone(),
            metadata_table_ids: self.metadata_table_ids.clone(),
            commit_log: self.commit_log.clone(),
            next_local_catalog_timestamp: 0,
            replay_from_end_lsn: 0,
        }
    }

    pub fn schema_snapshot(&self) -> Arc<SchemaSnapshot> {
        self.published_view().schema()
    }

    pub fn routing_snapshot(&self) -> Arc<RoutingSnapshot> {
        self.published_view().routing()
    }

    /// Route every future table commit through a new semantic durability sink.
    ///
    /// Existing coordinators must be updated together with the template stored
    /// for later `CREATE TABLE` operations. Updating only one side would allow
    /// tables created before startup wiring to bypass replication.
    pub fn replace_commit_log(&mut self, commit_log: SharedCommitLog) {
        for tablet in self.tablets.values_mut() {
            tablet.replace_commit_log(commit_log.clone());
        }
        self.commit_log = commit_log;
    }

    /// Route future catalog publications through the replicated host.
    pub fn replace_catalog_log(&mut self, catalog_log: SharedCatalogLog) {
        self.catalog.replace_durable_log(catalog_log);
    }

    /// Install the metadata Raft client used for replicated CREATE TABLE.
    pub fn replace_metadata_table_creator(&mut self, creator: SharedMetadataTableCreator) {
        self.metadata_table_creator = Some(creator);
        self.metadata_generation = None;
    }

    /// Install the server-owned gateway used for metadata-routed tablet
    /// operations. Local compatibility tablets continue to use their direct
    /// coordinator path; only tables without a local materialized tablet cross
    /// this boundary.
    pub fn replace_tablet_gateway(&mut self, gateway: SharedTabletGateway) {
        self.tablet_gateway = Some(gateway);
    }

    pub(crate) fn metadata_table_creator_installed(&self) -> bool {
        self.metadata_table_creator.is_some()
    }

    /// Return whether a table is owned by the metadata-routed distributed
    /// path. Replicated apply uses this read-only predicate to avoid taking a
    /// catalog write lock for a command whose authoritative state lives in the
    /// remote tablet.
    pub fn is_metadata_table(&self, table_id: TableId) -> bool {
        self.metadata_table_ids.contains(&table_id)
    }

    /// Execute a data plan against an already-owned transaction without taking
    /// mutable ownership of the executor.
    ///
    /// Distributed SQL uses this boundary after the catalog and routing view
    /// has been published. The executor may therefore be shared by unrelated
    /// sessions while tablet RPCs run; the transaction remains session-local
    /// and the tablet gateway owns the remote mutable state.
    pub fn execute_data_plan_with_request_context(
        &self,
        plan: Plan,
        transaction: &mut Transaction,
        request_context: &mut TabletRequestContext,
    ) -> Result<ExecutionResult> {
        match plan {
            Plan::Insert(plan) => self.execute_insert(plan, transaction, Some(request_context)),
            Plan::Select(plan) => self.execute_select(plan, transaction, Some(request_context)),
            Plan::Query(query) => self
                .execute_query(
                    *query,
                    transaction,
                    Some(request_context),
                    MAX_MATERIALIZED_RESULT_ROWS,
                )
                .map(ExecutionResult::Query),
            Plan::Update(plan) => self.execute_update(plan, transaction, Some(request_context)),
            Plan::Delete(plan) => self.execute_delete(plan, transaction, Some(request_context)),
            _ => Err(Error::InvalidArgument(
                "shared executor data path received a non-data plan".to_string(),
            )),
        }
    }

    /// Execute the catalog-only SHOW TABLES operation through the immutable
    /// published view. This is intentionally separate from the compatibility
    /// `execute` method, whose mutable receiver is retained for single-node
    /// callers and DDL installation.
    pub fn execute_show_tables_read_only(&self) -> Result<ExecutionResult> {
        self.execute_show_tables()
    }

    fn is_local_compatibility_table(&self, table_id: TableId) -> bool {
        !self.metadata_table_ids.contains(&table_id) && self.tablets.contains_key(&table_id)
    }

    fn is_local_compatibility_route(&self, table_id: TableId, tablet_id: TabletId) -> bool {
        self.tablets.contains_key(&table_id) && tablet_id == TabletId(table_id.0)
    }

    /// Replace the SQL mirror for the Milestone 4 tablet with Raft-recovered
    /// state. Returns `false` when its catalog table has not been created yet.
    pub fn install_replicated_storage(
        &mut self,
        table_id: TableId,
        storage: InMemoryMvcc,
    ) -> Result<bool> {
        let Some(schema) = self.catalog.catalog().table_by_id(table_id) else {
            return Ok(false);
        };

        if !self.tablet_routers.contains_key(&table_id) && schema.tablet_count != 1 {
            return Err(Error::CorruptData(format!(
                "table {} declares {} tablets but has no authoritative routing map",
                table_id.0, schema.tablet_count
            )));
        }

        let tablet = Tablet::with_storage(TabletId(table_id.0), table_id, storage)?;
        let coordinator =
            SingleNodeCommitCoordinator::with_participant(tablet, self.commit_log.clone())?;
        self.tablets.insert(table_id, coordinator);

        if !self.tablet_routers.contains_key(&table_id) {
            self.install_single_tablet_router(table_id)?;
        }

        Ok(true)
    }

    /// constructs the live executor from completely recovered database state
    ///
    /// every recovered catalog table must have exactly one corresponding MVCC
    /// store. The method creates all tablets and durable coordinators before
    /// returning, so the caller cannot publish a partially initialized
    /// executor
    pub fn from_recovered(
        catalog: MemoryCatalog,
        mvcc_by_table: BTreeMap<TableId, InMemoryMvcc>,
        commit_log: SharedCommitLog,
        catalog_log: SharedCatalogLog,
        catalog_timestamp_high_water: Timestamp,
        replay_from_end_lsn: u64,
    ) -> Result<Self> {
        let catalog_table_ids = catalog
            .list_tables()
            .into_iter()
            .map(|schema| {
                if schema.tablet_count != 1 {
                    return Err(Error::CorruptData(format!(
                        "recovered local table {} declares {} tablets; \
                         single-node recovery requires exactly one",
                        schema.id.0, schema.tablet_count
                    )));
                }

                Ok(schema.id)
            })
            .collect::<Result<BTreeSet<_>>>()?;

        let storage_table_ids = mvcc_by_table.keys().copied().collect::<BTreeSet<_>>();

        if catalog_table_ids != storage_table_ids {
            return Err(Error::CorruptData(format!(
                "recovered catalog table set {:?} does not match recovered \
                 MVCC table set {:?}",
                catalog_table_ids, storage_table_ids
            )));
        }

        let mut tablets = BTreeMap::new();
        let mut tablet_routers = BTreeMap::new();

        for (table_id, storage) in mvcc_by_table {
            let tablet = Tablet::with_storage(TabletId(table_id.0), table_id, storage).map_err(
                |source| {
                    Error::CorruptData(format!(
                        "failed to construct recovered tablet for table {}: {}",
                        table_id.0, source
                    ))
                },
            )?;

            let coordinator =
                SingleNodeCommitCoordinator::with_participant(tablet, commit_log.clone()).map_err(
                    |source| {
                        Error::CorruptData(format!(
                            "failed to construct recovered commit coordinator \
                         for table {}: {}",
                            table_id.0, source
                        ))
                    },
                )?;

            tablets.insert(table_id, coordinator);
            tablet_routers.insert(
                table_id,
                TabletRouter::for_single_tablet(table_id, TabletId(table_id.0)).map_err(
                    |source| {
                        Error::CorruptData(format!(
                            "failed to construct recovered tablet router for table {}: {}",
                            table_id.0, source
                        ))
                    },
                )?,
            );
        }

        let mut executor = Self {
            catalog: DurableCatalog::from_recovered(catalog, catalog_log),
            tablets,
            tablet_routers,
            published_view: Arc::new(RwLock::new(Arc::new(ExecutorView {
                generation: 0,
                schema: Arc::new(SchemaSnapshot {
                    generation: 0,
                    catalog: Arc::new(MemoryCatalog::new()),
                }),
                routing: Arc::new(RoutingSnapshot {
                    generation: 0,
                    routers: Arc::new(BTreeMap::new()),
                }),
            }))),
            metadata_table_creator: None,
            metadata_generation: None,
            tablet_gateway: None,
            metadata_table_ids: BTreeSet::new(),
            commit_log,
            next_local_catalog_timestamp: catalog_timestamp_high_water.0,
            replay_from_end_lsn,
        };
        executor.publish_view();
        Ok(executor)
    }

    /// Return the catalog snapshot used by SQL analysis.
    ///
    /// The mutable catalog remains private so table creation cannot bypass
    /// corresponding tablet creation.
    pub fn catalog(&self) -> &MemoryCatalog {
        self.catalog.catalog()
    }

    /// Freeze catalog and MVCC state into detached per-table snapshot messages.
    ///
    /// `LocalDatabase` invokes this while it exclusively owns the complete
    /// runtime, which is the same serialized boundary used by commits and
    /// catalog publication.
    pub fn capture_snapshot_tables(&self) -> Result<Vec<snapshot_proto::SnapshotTable>> {
        self.catalog
            .catalog()
            .list_tables()
            .into_iter()
            .filter_map(|schema| {
                if self.metadata_table_ids.contains(&schema.id) {
                    return None;
                }

                Some(schema)
            })
            .map(|schema| {
                let coordinator = self.tablets.get(&schema.id).ok_or_else(|| {
                    Error::CorruptData(format!(
                        "catalog table {} has no local commit coordinator",
                        schema.id.0
                    ))
                })?;

                let mvcc: CapturedMvccState = coordinator
                    .participant()
                    .storage()
                    .capture_snapshot_state()?;

                Ok(mvcc.into_snapshot_table(schema.to_definition()))
            })
            .collect()
    }

    /// Return the first WAL position not represented by the current state.
    pub fn replay_from_end_lsn(&self) -> u64 {
        self.replay_from_end_lsn
    }

    fn resolve_table(&self, table: &BoundTableRef) -> Result<Arc<TableSchema>> {
        let schema = self
            .schema_snapshot()
            .table_by_id(table.table_id)
            .ok_or_else(|| {
                Error::SchemaMismatch(format!(
                    "plan references unknown table ID {}",
                    table.table_id.0
                ))
            })?;

        if schema.name != table.name {
            return Err(Error::SchemaMismatch(format!(
                "table ID {} is named {}, but plan expects {}",
                table.table_id.0, schema.name, table.name
            )));
        }

        if schema.schema_version != table.schema_version {
            return Err(Error::SchemaMismatch(format!(
                "table {} is at schema version {}, but plan was \
                 bound against version {}",
                schema.name, schema.schema_version, table.schema_version
            )));
        }

        Ok(schema)
    }

    fn route_row_key(&self, row_key: &RowKey) -> Result<TabletId> {
        self.router_for(row_key.table_id)?
            .route_point(&row_key.primary_key_bytes)
    }

    fn local_tablet_id(&self, table_id: TableId) -> Result<TabletId> {
        self.tablets
            .get(&table_id)
            .map(|_| TabletId(table_id.0))
            .ok_or_else(|| {
                Error::CorruptData(format!(
                    "catalog table {} has no local commit coordinator",
                    table_id.0
                ))
            })
    }

    fn local_tablet_for_route(&self, table_id: TableId, tablet_id: TabletId) -> Result<&Tablet> {
        let local_tablet_id = self.local_tablet_id(table_id)?;
        if tablet_id != local_tablet_id {
            return Err(Error::UnsupportedSql(format!(
                "tablet {} for table {} is not installed on this local executor",
                tablet_id.0, table_id.0
            )));
        }

        self.tablets
            .get(&table_id)
            .map(SingleNodeCommitCoordinator::participant)
            .ok_or_else(|| {
                Error::CorruptData(format!(
                    "catalog table {} has no local commit coordinator",
                    table_id.0
                ))
            })
    }

    fn single_destination<'a, I>(&self, table_id: TableId, keys: I) -> Result<TabletId>
    where
        I: IntoIterator<Item = &'a RowKey>,
    {
        let mut destinations = BTreeSet::new();
        for key in keys {
            if key.table_id != table_id {
                return Err(Error::CorruptData(format!(
                    "row key belongs to table {}, expected table {}",
                    key.table_id.0, table_id.0
                )));
            }

            destinations.insert(self.route_row_key(key)?);
        }

        match destinations.len() {
            0 => self.local_tablet_id(table_id),
            1 => Ok(*destinations
                .first()
                .expect("single destination set contains one tablet")),
            _ => Err(Error::UnsupportedSql(
                "one local statement may buffer mutations for only one routed tablet; \
                 distributed transaction coordination is required for a multi-tablet mutation"
                    .to_string(),
            )),
        }
    }
}

#[cfg(test)]
mod tests;
