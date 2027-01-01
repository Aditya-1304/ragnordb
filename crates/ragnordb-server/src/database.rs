//! server owned local database runtime
//!
//! a running node owns exactly one executor, transaction manager, WAL adapter,
//! and checkpoint publication coordinator. Every connection shares this runtime,
//! while each connection retains its own `SqlSession` and explicit transaction
//!
//! startup recovery reconstructs catalog, MVCC, allocator, and WAL-writer state
//! privately. No client-facing runtime is returned until every recovery boundary
//! has succeeded

use std::{
    collections::{BTreeMap, HashMap},
    fmt, fs,
    path::{Path, PathBuf},
    sync::{
        Arc, LockResult, Mutex as StdMutex, MutexGuard as StdMutexGuard, RwLock, RwLockReadGuard,
        RwLockWriteGuard,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use crate::data_directory_lock::DataDirectoryLock;
use crate::replicated_tablet::LATEST_READ_TIMESTAMP;
use crate::transaction_lifecycle::TransactionRuntime;
use raft::types::ConfState;
use ragnordb_catalog::Catalog;
use ragnordb_common::{
    Error, Result,
    command_codec::SingleShardCommitCommand,
    durability::{DurabilityFailureKind, DurabilityGate},
    ids::{NodeId, RequestId, Timestamp, TxnId},
    proto::snapshot as snapshot_proto,
};
use ragnordb_exec::{
    ExecutionResult, LocalExecutor, PointReadTemplate, QueryResultSink, QueryStreamSummary,
    SchemaSnapshot, SharedCatalogLog, SharedCommitLog, SharedMetadataTableCreator,
    SharedTabletGateway, SqlSession, own_point_write, split_point_literal,
};
use ragnordb_multiraft::storage::persistence::NodeRaftWal;
use ragnordb_multiraft::storage::{
    codec::RaftReplicaIdentity, recovery::RecoveredRaftStorage,
    shared_recovery::recover_shared_storage_from_state,
};
use ragnordb_sql::{Plan, PlanTemplate, analyze, parse_one, plan, split_literals};
use ragnordb_storage::{
    checkpoint::{
        PublishedCheckpoint, cleanup_orphan_snapshot_files,
        publish_checkpoint as publish_checkpoint_metadata, publish_snapshot_file,
    },
    recovery::{
        RecoveryState, load_recovery_checkpoint, replay_recovery_stream_from_state,
        scan_recovery_records, select_recovery_checkpoint,
    },
    wal::{CheckpointRetentionPin, RagnorDbWalAdapter},
};
use ragnordb_txn::{
    ClusterTimestampTransactionManager, LocalTransactionManager, SharedTransactionManager,
    SharedTransactionManagerHandle, TimestampAllocator, TransactionManager,
};
use tokio::sync::{Mutex, Semaphore};
use wal::{
    config::WalConfig,
    io::directory::FsSegmentDirectory,
    lsn::Lsn,
    types::WalIdentity,
    wal::{WalHandle, report::RecoveryReport},
};

mod index;

/// concrete local WAL adapter shared by transaction, catalog, checkpoint, and
/// recovery-owned runtime paths
type LocalWalAdapter = RagnorDbWalAdapter<FsSegmentDirectory, ()>;

/// shared server-wide local database runtime
pub type SharedLocalDatabase = Arc<Mutex<LocalDatabase>>;

/// Shared distributed SQL services. The service owns independent boundaries
/// for immutable executor/catalog reads, transaction identity allocation, and
/// bounded statement admission. It deliberately does not expose the
/// compatibility `LocalDatabase` mutex to request handlers.
pub type SharedDatabaseServices = Arc<DatabaseServices>;

/// Distributed SQL execution services split out of the serialized local
/// compatibility runtime.
pub struct DatabaseServices {
    executor: Arc<RwLock<LocalExecutor>>,
    transaction_manager: Arc<StdMutex<Box<dyn TransactionManager + Send>>>,
    shared_transaction_manager: Option<Arc<dyn SharedTransactionManager>>,
    durability_gate: DurabilityGate,
    statement_permits: Arc<Semaphore>,
    published_view_generation: AtomicU64,
    index_generation: AtomicU64,
    timestamp_allocations_reported: AtomicU64,
    timestamp_reservations_reported: AtomicU64,
    timestamp_allocation_latency_reported: AtomicU64,
    timestamp_reservation_latency_reported: AtomicU64,
    timestamp_refill_waits_reported: AtomicU64,
    timestamp_refill_wait_latency_reported: AtomicU64,
    transaction_runtime: Option<Arc<TransactionRuntime>>,
    point_reads: RwLock<HashMap<Box<str>, Arc<PointReadTemplate>>>,
    plans: RwLock<Option<PlanCache>>,
}

struct PlanCache {
    schema: Arc<SchemaSnapshot>,
    templates: HashMap<String, Arc<PlanTemplate>>,
}

const MAX_PLAN_TEMPLATES: usize = 1024;

const MAX_POINT_MUTATION_BYTES: usize = 64 * 1024;
const MAX_POINT_READ_TEMPLATES: usize = 1024;
const POINT_READ_ATTEMPT_TIMEOUT: Duration = Duration::from_secs(1);

impl fmt::Debug for DatabaseServices {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("DatabaseServices")
            .field(
                "statement_permits",
                &self.statement_permits.available_permits(),
            )
            .field(
                "published_view_generation",
                &self.published_view_generation.load(Ordering::Acquire),
            )
            .finish_non_exhaustive()
    }
}

const SCHEMA_CHANGE_RETRIES: usize = 10;
const MOVED_TABLET_RETRY: Duration = Duration::from_millis(5);

impl DatabaseServices {
    pub(crate) fn gc_protection_runtime(&self) -> Option<Arc<TransactionRuntime>> {
        self.transaction_runtime.clone()
    }

    fn with_transaction_manager<R>(
        &self,
        operation: impl FnOnce(&mut dyn TransactionManager) -> Result<R>,
    ) -> Result<R> {
        if let Some(manager) = self.shared_transaction_manager.as_deref() {
            let mut adapter = SharedTransactionManagerAdapter { manager };
            operation(&mut adapter)
        } else {
            let mut manager = fail_closed(
                &self.durability_gate,
                "transaction manager",
                self.transaction_manager.lock(),
            )?;
            operation(&mut **manager)
        }
    }

    fn gc_lease_state(&self) -> Option<(Arc<AtomicBool>, Arc<AtomicU64>, u64)> {
        self.transaction_runtime
            .as_ref()
            .map(|runtime| runtime.gc_protection_lease_state())
    }

    fn ensure_gc_protected(&self, txn_id: ragnordb_common::ids::TxnId) -> Result<()> {
        self.transaction_runtime
            .as_ref()
            .map_or(Ok(()), |runtime| runtime.ensure_gc_protected(txn_id))
    }

    fn begin_transaction(&self) -> Result<ragnordb_txn::Transaction> {
        self.with_transaction_manager(|manager| {
            self.observe_gc_safe_point(manager);
            manager.begin_transaction()
        })
        .and_then(|mut transaction| {
            self.sync_schema(&mut transaction)?;
            Ok(transaction)
        })
    }

    fn with_gc_protection_admission<R>(&self, operation: impl FnOnce() -> Result<R>) -> Result<R> {
        let _admission = self
            .transaction_runtime
            .as_ref()
            .map(|runtime| runtime.gc_protection_admission());
        operation()
    }

    fn allocate_commit_timestamp(
        &self,
        start_ts: Timestamp,
        schema_generation: u64,
    ) -> Result<Timestamp> {
        let _timer =
            crate::metrics::HistogramTimer::start("ragnordb_commit_timestamp_allocation_seconds");
        let timestamp =
            self.with_transaction_manager(|manager| manager.allocate_commit_timestamp(start_ts))?;
        if self.schema_generation() != schema_generation {
            return Err(Error::WriteConflict(
                "the schema changed while the transaction was running".to_string(),
            ));
        }
        Ok(timestamp)
    }

    fn timestamp_oracle_stats(&self) -> ragnordb_txn::TimestampOracleStats {
        self.shared_transaction_manager
            .as_deref()
            .map(SharedTransactionManager::timestamp_oracle_stats_shared)
            .unwrap_or_else(|| {
                self.transaction_manager
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .timestamp_oracle_stats()
            })
    }

    /// Acquire one bounded statement slot. The timeout is part of the
    /// statement deadline, so overload is reported as a normal SQL timeout
    /// instead of creating unbounded blocking-pool work.
    pub async fn acquire_statement(
        self: &Arc<Self>,
        timeout: std::time::Duration,
    ) -> Result<tokio::sync::OwnedSemaphorePermit> {
        tokio::time::timeout(timeout, self.statement_permits.clone().acquire_owned())
            .await
            .map_err(|_| Error::StatementTimeout {
                timeout_ms: timeout.as_millis().try_into().unwrap_or(u64::MAX),
            })?
            .map_err(|_| Error::Configuration("database statement service is closed".to_string()))
    }

    fn refresh_metadata_catalog(&self) -> Result<()> {
        match self.executor.try_write() {
            Ok(mut executor) => {
                if executor.refresh_metadata_catalog_changed()? {
                    self.publish(&executor);
                }
                Ok(())
            }
            Err(std::sync::TryLockError::WouldBlock) => {
                // An in-flight statement holds a stable read view. Deferring a
                // metadata publication keeps unrelated tablet requests from
                // waiting behind that statement; the next request retries the
                // short refresh section.
                Ok(())
            }
            Err(std::sync::TryLockError::Poisoned(poisoned)) => {
                fail_closed(&self.durability_gate, "SQL executor", Err(poisoned)).map(drop)
            }
        }
    }

    fn record_timestamp_metrics(&self) {
        let stats = self.timestamp_oracle_stats();
        let allocations =
            take_counter_delta(&self.timestamp_allocations_reported, stats.allocations);
        let reservations =
            take_counter_delta(&self.timestamp_reservations_reported, stats.reservations);
        let allocation_latency = take_counter_delta(
            &self.timestamp_allocation_latency_reported,
            stats.allocation_latency_nanos,
        );
        let reservation_latency = take_counter_delta(
            &self.timestamp_reservation_latency_reported,
            stats.reservation_latency_nanos,
        );
        let refill_waits = take_counter_delta(
            &self.timestamp_refill_waits_reported,
            stats.refill_lock_waits,
        );
        let refill_wait_latency = take_counter_delta(
            &self.timestamp_refill_wait_latency_reported,
            stats.refill_lock_wait_nanos,
        );

        if allocations != 0 {
            crate::metrics::counter_add("ragnordb_timestamp_allocations_total", allocations);
            crate::metrics::histogram_record(
                "ragnordb_timestamp_allocation_latency_seconds",
                allocation_latency as f64 / allocations as f64 / 1_000_000_000.0,
            );
        }
        if reservations != 0 {
            crate::metrics::counter_add("ragnordb_timestamp_reservations_total", reservations);
            crate::metrics::counter_add("ragnordb_timestamp_refill_total", reservations);
            let refill_seconds = reservation_latency as f64 / reservations as f64 / 1_000_000_000.0;
            crate::metrics::histogram_record(
                "ragnordb_timestamp_reservation_latency_seconds",
                refill_seconds,
            );
            crate::metrics::histogram_record("ragnordb_timestamp_refill_seconds", refill_seconds);
        }
        if refill_waits != 0 {
            crate::metrics::histogram_record(
                "ragnordb_timestamp_refill_wait_seconds",
                refill_wait_latency as f64 / refill_waits as f64 / 1_000_000_000.0,
            );
        }
        crate::metrics::gauge_set(
            "ragnordb_timestamp_last_allocated",
            stats.last_allocated.0 as f64,
        );
        crate::metrics::gauge_set(
            "ragnordb_timestamp_reserved_until",
            stats.reserved_until.0 as f64,
        );
        crate::metrics::gauge_set(
            "ragnordb_timestamp_unused_reserved_gap",
            stats
                .reserved_until
                .0
                .saturating_sub(stats.last_allocated.0) as f64,
        );
    }

    /// Return the generation pinned by the next shared executor read section.
    /// A generation changes only after a complete schema/routing publication.
    pub fn published_view_generation(&self) -> u64 {
        self.published_view_generation.load(Ordering::Acquire)
    }

    fn read_executor(&self) -> Result<RwLockReadGuard<'_, LocalExecutor>> {
        fail_closed(&self.durability_gate, "SQL executor", self.executor.read())
    }

    fn write_executor(&self) -> Result<RwLockWriteGuard<'_, LocalExecutor>> {
        fail_closed(&self.durability_gate, "SQL executor", self.executor.write())
    }

    /// Detach metadata-table work from the executor lock; only compatibility
    /// tables keep the guard, which must be dropped before commit.
    fn statement_executor(&self, plan: &Plan) -> Result<StatementExecutor<'_>> {
        let executor = self.read_executor()?;
        let remote = plan.data_table_ids().is_some_and(|tables| {
            tables
                .iter()
                .all(|table| executor.is_metadata_table(*table))
        });
        Ok(if remote {
            StatementExecutor::Detached(Box::new(executor.detached_remote_execution_view()))
        } else {
            StatementExecutor::Shared(executor)
        })
    }

    fn plan_statement(&self, sql: &str) -> Result<Plan> {
        let schema = self.read_executor()?.schema_snapshot();
        let split = split_literals(sql);
        let cached = split.as_ref().and_then(|(shape, _)| {
            self.plans
                .read()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .as_ref()
                .filter(|cache| Arc::ptr_eq(&cache.schema, &schema))?
                .templates
                .get(shape)
                .cloned()
        });
        let plan = match (cached, split) {
            (Some(template), Some((_, literals))) => template.bind(literals),
            (_, split) => {
                let plan = plan(analyze(&parse_one(sql)?, schema.as_ref())?);
                if let Some((shape, literals)) = split
                    && let Some(template) = PlanTemplate::new(&plan, &shape, &literals)
                {
                    self.cache_plan(schema, shape, template);
                }
                plan
            }
        };
        self.cache_point_read(sql, &plan)?;
        Ok(plan)
    }

    fn cache_plan(&self, schema: Arc<SchemaSnapshot>, shape: String, template: PlanTemplate) {
        let mut plans = self
            .plans
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let cache = match &mut *plans {
            Some(cache)
                if Arc::ptr_eq(&cache.schema, &schema)
                    && cache.templates.len() < MAX_PLAN_TEMPLATES =>
            {
                cache
            }
            stale => stale.insert(PlanCache {
                schema,
                templates: HashMap::new(),
            }),
        };
        cache.templates.insert(shape, Arc::new(template));
    }

    fn cache_point_read(&self, sql: &str, plan: &Plan) -> Result<()> {
        if !matches!(plan, Plan::Select(_)) {
            return Ok(());
        }
        let Some((prefix, literal)) = split_point_literal(sql) else {
            return Ok(());
        };
        if self
            .point_reads
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(prefix)
            .is_some_and(|template| template.is_current())
        {
            return Ok(());
        }
        if let Some(template) = self.read_executor()?.point_read_template(plan, &literal)? {
            let mut cache = self
                .point_reads
                .write()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if cache.len() >= MAX_POINT_READ_TEMPLATES {
                cache.clear();
            }
            cache.insert(prefix.into(), Arc::new(template));
        }
        Ok(())
    }

    /// Serve a primary-key read without a blocking thread: at the latest
    /// applied state in autocommit, otherwise at the transaction's snapshot.
    /// `None` means the statement needs the general path.
    pub(crate) async fn point_read(
        &self,
        session: &mut SqlSession,
        sql: &str,
        client_id: u128,
        deadline: Instant,
        statement_timeout_ms: u64,
    ) -> Option<ExecutionResult> {
        let (prefix, literal) = split_point_literal(sql)?;
        let template = self
            .point_reads
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(prefix)
            .cloned()?;
        if !template.is_current() || self.durability_gate.ensure_healthy().is_err() {
            return None;
        }
        let key = template.key(literal).ok()?;
        let row = self
            .fetch_point_row(
                session,
                template.gateway(),
                &key,
                client_id,
                deadline,
                statement_timeout_ms,
            )
            .await?;
        template.finish(key, row).ok()
    }

    pub(crate) async fn point_mutation(
        &self,
        session: &mut SqlSession,
        sql: &str,
        client_id: u128,
        deadline: Instant,
        statement_timeout_ms: u64,
    ) -> Option<ExecutionResult> {
        let verb = sql.get(..6)?;
        if !(verb.eq_ignore_ascii_case("update") || verb.eq_ignore_ascii_case("delete"))
            || sql.len() > MAX_POINT_MUTATION_BYTES
            || !session.has_active_transaction()
            || self.durability_gate.ensure_healthy().is_err()
        {
            return None;
        }
        let plan = self.plan_statement(sql).ok()?;
        let mutation = self.read_executor().ok()?.point_mutation(plan).ok()??;
        let row = self
            .fetch_point_row(
                session,
                mutation.gateway(),
                mutation.key(),
                client_id,
                deadline,
                statement_timeout_ms,
            )
            .await?;
        mutation.apply(session.current_transaction_mut()?, row).ok()
    }

    async fn fetch_point_row(
        &self,
        session: &mut SqlSession,
        gateway: &SharedTabletGateway,
        key: &ragnordb_common::ids::RowKey,
        client_id: u128,
        deadline: Instant,
        statement_timeout_ms: u64,
    ) -> Option<Option<Vec<u8>>> {
        let mut timeout = deadline.saturating_duration_since(Instant::now());
        let mut read_timestamp = LATEST_READ_TIMESTAMP;
        let in_transaction = session.has_active_transaction();
        if in_transaction {
            session
                .set_tablet_request_deadline(deadline, Arc::default(), statement_timeout_ms)
                .ok()?;
            session.set_tablet_request_gc_protection_health(self.gc_lease_state(), true);
            timeout = session.remaining_tablet_request_timeout().ok()?;
            let transaction = session.current_transaction_mut()?;
            self.ensure_gc_protected(transaction.id()).ok()?;
            read_timestamp = transaction.start_ts();
            if let Some(row) = own_point_write(transaction, key).ok()? {
                return Some(row);
            }
        }
        let timeout = timeout.min(POINT_READ_ATTEMPT_TIMEOUT);
        let (sender, receiver) = tokio::sync::oneshot::channel();
        let _ticket = gateway
            .start_point_read(
                key.clone(),
                client_id,
                read_timestamp,
                timeout,
                Box::new(move |result| {
                    let _ = sender.send(result);
                }),
            )
            .ok()?;
        let inspection = tokio::time::timeout(timeout, receiver)
            .await
            .ok()?
            .ok()?
            .ok()?;
        if inspection.intent.is_some()
            || in_transaction && session.remaining_tablet_request_timeout().is_err()
        {
            return None;
        }
        Some(inspection.visible_row)
    }

    /// The single outer boundary of every distributed statement: admission,
    /// planning, the final read-lease check, durability classification and
    /// metrics happen here on every path.
    fn run_statement<R>(
        &self,
        session: &mut SqlSession,
        sql: &str,
        statement: impl FnOnce(&mut SqlSession, Plan) -> Result<R>,
    ) -> Result<R> {
        let result = self.run_admitted_statement(session, sql, statement);
        if let Err(error) = &result {
            self.durability_gate.observe_error(error);
        }
        self.record_timestamp_metrics();
        result
    }

    fn run_admitted_statement<R>(
        &self,
        session: &mut SqlSession,
        sql: &str,
        statement: impl FnOnce(&mut SqlSession, Plan) -> Result<R>,
    ) -> Result<R> {
        session.set_tablet_request_gc_protection_health(self.gc_lease_state(), false);
        self.durability_gate.ensure_healthy()?;
        self.refresh_metadata_catalog()?;
        let published = self.index_generation.load(Ordering::Acquire);
        let plan = match self.plan_statement(sql) {
            Err(error @ (Error::SchemaMismatch(_) | Error::ConstraintViolation(_))) => {
                if self.sync_latest_schema().is_err()
                    || self.index_generation.load(Ordering::Acquire) == published
                {
                    return Err(error);
                }
                self.plan_statement(sql)?
            }
            Ok(Plan::DropTables(_) | Plan::AlterTable(_)) if !session.has_active_transaction() => {
                self.sync_latest_schema()?;
                self.plan_statement(sql)?
            }
            plan => plan?,
        };
        let protected = session.has_active_transaction()
            && (plan.data_table_ids().is_some() || matches!(plan, Plan::Commit));
        let read = matches!(plan, Plan::Select(_) | Plan::Query(_));
        if protected {
            session.set_tablet_request_gc_protection_health(self.gc_lease_state(), true);
            if let Some(txn_id) = session.current_transaction_id() {
                self.ensure_gc_protected(txn_id)?;
            }
            session.remaining_tablet_request_timeout()?;
        }
        let result = statement(session, plan)?;
        if read {
            session.remaining_tablet_request_timeout()?;
        }
        Ok(result)
    }

    /// Run one statement in its own transaction. The history pin is released
    /// on every exit unless durable recovery state took it over.
    fn run_autocommit<R>(
        &self,
        session: &mut SqlSession,
        statement: impl FnOnce(&mut SqlSession, &mut ragnordb_txn::Transaction) -> Result<R>,
    ) -> Result<R> {
        let mut transaction = self.with_gc_protection_admission(|| {
            let mut transaction = self.begin_transaction()?;
            transaction.set_footprint_policy(
                self.transaction_runtime
                    .as_ref()
                    .map_or_else(Default::default, |runtime| runtime.config.footprint),
            )?;
            if let Some(runtime) = &self.transaction_runtime {
                runtime.register_gc_protection(transaction.id(), transaction.start_ts())?;
            }
            Ok(transaction)
        })?;
        let _gc_protection_ownership = self
            .transaction_runtime
            .as_ref()
            .map(|runtime| runtime.gc_protection_ownership(transaction.id()));
        session.set_tablet_request_gc_protection_health(self.gc_lease_state(), true);
        self.ensure_gc_protected(transaction.id())?;
        session.remaining_tablet_request_timeout()?;
        let result = statement(session, &mut transaction)?;
        let _ = self.commit_transaction(transaction, session.request_context_mut())?;
        Ok(result)
    }

    /// Execute one distributed SQL statement after the frontend has acquired a
    /// bounded statement permit.
    ///
    /// Catalog refresh/publication uses a short write section. Planning and
    /// data execution use a shared immutable executor view; only the
    /// compatibility local-table commit path takes mutable ownership. Remote
    /// Raft/RPC waits therefore never hold the node-global `LocalDatabase`
    /// mutex.
    pub fn execute_sql(
        &self,
        session: &mut SqlSession,
        sql: &str,
        metadata_request_id: Option<RequestId>,
        logical_request_id: Option<ragnordb_common::ids::ClientRequestId>,
        metadata_timeout: std::time::Duration,
    ) -> Result<ExecutionResult> {
        self.retry_schema_changes(session.has_active_transaction(), || {
            self.execute_sql_once(
                session,
                sql,
                metadata_request_id.clone(),
                logical_request_id,
                metadata_timeout,
            )
        })
    }

    fn retry_schema_changes<R>(
        &self,
        explicit: bool,
        mut execute: impl FnMut() -> Result<R>,
    ) -> Result<R> {
        if !explicit {
            for _ in 0..SCHEMA_CHANGE_RETRIES {
                let generation = self.schema_generation();
                let published = self.index_generation.load(Ordering::Acquire);
                match execute() {
                    Err(Error::WriteConflict(_)) if self.schema_generation() != generation => {}
                    Err(Error::SchemaMismatch(_))
                        if self.index_generation.load(Ordering::Acquire) != published => {}
                    result => return result,
                }
                self.sync_latest_schema()?;
            }
        }
        execute()
    }

    fn execute_sql_once(
        &self,
        session: &mut SqlSession,
        sql: &str,
        metadata_request_id: Option<RequestId>,
        logical_request_id: Option<ragnordb_common::ids::ClientRequestId>,
        metadata_timeout: std::time::Duration,
    ) -> Result<ExecutionResult> {
        self.run_statement(session, sql, |session, plan| match plan {
            Plan::Begin => {
                let _timer = crate::metrics::HistogramTimer::start("ragnordb_txn_begin_seconds");
                self.with_gc_protection_admission(|| {
                    let started = self.with_transaction_manager(|manager| {
                        self.observe_gc_safe_point(manager);
                        session.begin_with_transaction_manager(manager)
                    })?;
                    let transaction = session.current_transaction_mut().ok_or_else(|| {
                        Error::CorruptData("BEGIN did not retain its allocated transaction".into())
                    })?;
                    if let Err(error) = self.sync_schema(transaction) {
                        let _ = session.rollback_current_transaction();
                        return Err(error);
                    }
                    transaction.set_footprint_policy(
                        self.transaction_runtime
                            .as_ref()
                            .map_or_else(Default::default, |runtime| runtime.config.footprint),
                    )?;
                    if let Some(runtime) = &self.transaction_runtime
                        && let Err(error) =
                            runtime.register_gc_protection(transaction.id(), transaction.start_ts())
                    {
                        let _ = session.rollback_current_transaction();
                        return Err(error);
                    }
                    Ok(started)
                })
            }
            Plan::Rollback => {
                let txn_id = session.current_transaction_id();
                let result = session.rollback_current_transaction();
                if result.is_ok()
                    && let (Some(runtime), Some(txn_id)) = (&self.transaction_runtime, txn_id)
                {
                    release_gc_protection_best_effort(runtime, txn_id);
                }
                result
            }
            Plan::ShowTransactions => {
                let snapshot = self.transaction_status_snapshot(100);
                Ok(ExecutionResult::Query(snapshot.into_result_set()))
            }
            Plan::ShowTables => {
                let executor = self.read_executor()?;
                executor.execute_show_tables_read_only()
            }
            Plan::CreateIndex(_)
            | Plan::DropIndex { .. }
            | Plan::DropTables(_)
            | Plan::AlterTable(_)
                if session.has_active_transaction() =>
            {
                Err(Error::InvalidArgument(
                    "schema changes cannot run inside a transaction".to_string(),
                ))
            }
            Plan::DropTables(tables) => self
                .change_tables(tables)
                .map(|()| ExecutionResult::DroppedTables),
            Plan::AlterTable(table) => self
                .change_tables(table.into_iter().collect())
                .map(|()| ExecutionResult::AlteredTable),
            Plan::CreateIndex(plan) => self.create_index(&plan),
            Plan::DropIndex { name, if_exists } => self.drop_index(&name, if_exists),
            Plan::CreateTable(mut create_plan) => {
                if session.has_active_transaction() {
                    Err(Error::InvalidArgument(
                        "CREATE TABLE is autocommit-only and must not receive a transaction context"
                            .to_string(),
                    ))
                } else {
                    let request_id = metadata_request_id.ok_or_else(|| {
                        Error::InvalidArgument(
                            "distributed CREATE TABLE requires a metadata request identity"
                                .to_string(),
                        )
                    })?;
                    let remaining = session.remaining_tablet_request_timeout()?;
                    let metadata_timeout = if metadata_timeout.is_zero() {
                        remaining
                    } else {
                        metadata_timeout.min(remaining)
                    };
                    let unique = std::mem::take(&mut create_plan.unique);
                    let topology = {
                        let executor = self.read_executor()?;
                        let detached = executor.detached_remote_execution_view();
                        drop(executor);
                        detached.prepare_create_table_with_metadata_and_identity(
                            create_plan,
                            request_id,
                            logical_request_id,
                            metadata_timeout,
                        )?
                    };
                    let table_id = ragnordb_common::ids::TableId(topology.definition.table_id);
                    let result = {
                        let mut executor = self.write_executor()?;
                        let result = executor.install_metadata_table_topology(topology)?;
                        self.publish(&executor);
                        result
                    };
                    for (name, column_ids) in unique {
                        self.create_index(&ragnordb_sql::BoundCreateIndex {
                            name,
                            table_id,
                            column_ids,
                            unique: true,
                            if_not_exists: false,
                        })?;
                    }
                    Ok(result)
                }
            }
            Plan::Commit => {
                let transaction = session.take_transaction_for_commit()?;
                let transaction_id = transaction.id();
                let outcome =
                    self.commit_transaction(transaction, session.request_context_mut())?;
                if let Some(runtime) = &self.transaction_runtime {
                    release_gc_protection_best_effort(runtime, transaction_id);
                }
                Ok(ExecutionResult::TransactionCommitted {
                    transaction_id: outcome.transaction_id,
                    commit_ts: outcome.commit_timestamp,
                    committed_writes: outcome.committed_writes,
                })
            }
            data_plan @ (Plan::Insert(_)
            | Plan::Select(_)
            | Plan::Query(_)
            | Plan::Update(_)
            | Plan::Delete(_)) => {
                if session.has_active_transaction() {
                    let executor = self.statement_executor(&data_plan)?;
                    session.execute_data_plan_with_shared_executor(data_plan, &executor)
                } else {
                    self.run_autocommit(session, |session, transaction| {
                        self.statement_executor(&data_plan)?
                            .execute_data_plan_with_request_context(
                                data_plan,
                                transaction,
                                session.request_context_mut(),
                            )
                    })
                }
            }
        })
    }

    fn commit_transaction(
        &self,
        transaction: ragnordb_txn::Transaction,
        request_context: &mut ragnordb_exec::TabletRequestContext,
    ) -> Result<ragnordb_txn::SingleNodeCommitOutcome> {
        let _timer = crate::metrics::HistogramTimer::start("ragnordb_txn_commit_service_seconds");
        let transaction_id = transaction.id();
        if let Err(error) = request_context.check_active() {
            if let Some(runtime) = &self.transaction_runtime
                && !runtime.lifecycle.is_active(transaction_id)
            {
                // No durable participant state owns this transaction yet, so
                // refusing commit also retires its local history membership.
                runtime.lifecycle.unregister(transaction_id);
                release_gc_protection_best_effort(runtime, transaction_id);
            }
            return Err(error);
        }

        if let Some(runtime) = &self.transaction_runtime
            && !transaction.is_empty()
            && let Err(error) = runtime
                .lifecycle
                .record_transaction_footprint(transaction.id(), transaction.footprint())
        {
            release_gc_protection_best_effort(runtime, transaction_id);
            return Err(error);
        }

        let result = self.commit_transaction_inner(transaction, request_context);
        if let Some(runtime) = &self.transaction_runtime {
            match &result {
                Ok(_) => {
                    // SQL success is terminal. A distributed primary COMMIT
                    // may already have unregistered this ID; unregister is
                    // idempotent and also releases SingleShardCommit staging.
                    runtime.lifecycle.unregister(transaction_id);
                }
                Err(_) if !runtime.lifecycle.is_active(transaction_id) => {
                    // A definite rejection before durable participant state
                    // existed needs no recovery authority or history pin.
                    runtime.lifecycle.unregister(transaction_id);
                    release_gc_protection_best_effort(runtime, transaction_id);
                }
                Err(_) => {
                    // Prepared or outcome-unknown work remains registered so
                    // authoritative recovery retains its bounded state and pin.
                    runtime.lifecycle.abandon(transaction_id);
                }
            }
        }
        result
    }

    fn commit_transaction_inner(
        &self,
        transaction: ragnordb_txn::Transaction,
        request_context: &mut ragnordb_exec::TabletRequestContext,
    ) -> Result<ragnordb_txn::SingleNodeCommitOutcome> {
        if transaction.is_empty() {
            return Ok(ragnordb_txn::SingleNodeCommitOutcome {
                transaction_id: transaction.id(),
                commit_timestamp: None,
                committed_writes: 0,
                wal_extent: None,
            });
        }

        let schema_generation = transaction.schema_generation();
        loop {
            let (local_target, distributed_target) = {
                let executor = self.read_executor()?;
                (
                    executor.transaction_targets_local_table(&transaction)?,
                    executor.transaction_requires_distributed_coordination(&transaction)?,
                )
            };
            return if local_target {
                request_context.check_active()?;
                let mut executor = self.write_executor()?;
                let commit_timestamp =
                    self.allocate_commit_timestamp(transaction.start_ts(), schema_generation)?;
                // Once the local commit method is entered, it owns the authoritative
                // durability outcome and must not be interrupted by later fencing.
                request_context.check_active()?;
                executor.commit_transaction_outcome(transaction, commit_timestamp)
            } else {
                let executor = {
                    let executor = self.read_executor()?;
                    executor.detached_remote_execution_view()
                };
                if distributed_target {
                    let prewrite_started = Instant::now();
                    let coordinator =
                        executor.prepare_distributed_transaction(transaction, request_context);
                    crate::metrics::histogram_record(
                        "ragnordb_txn_prewrite_seconds",
                        prewrite_started.elapsed().as_secs_f64(),
                    );
                    let coordinator = coordinator?;
                    crate::metrics::counter_add(
                        "ragnordb_txn_participant_batches_total",
                        coordinator.participant_tablets().len() as u64,
                    );

                    let commit_timestamp = self
                        .allocate_commit_timestamp(coordinator.commit_floor(), schema_generation);
                    let commit_started = Instant::now();
                    let result = match commit_timestamp {
                        Ok(commit_timestamp) => executor.commit_prepared_distributed_transaction(
                            coordinator,
                            commit_timestamp,
                            request_context,
                        ),
                        Err(error) => {
                            let rollback_started = Instant::now();
                            let rollback_result = executor
                                .rollback_prepared_distributed_transaction(
                                    coordinator,
                                    request_context,
                                );
                            crate::metrics::histogram_record(
                                "ragnordb_txn_rollback_seconds",
                                rollback_started.elapsed().as_secs_f64(),
                            );
                            rollback_result?;
                            Err(error)
                        }
                    };
                    crate::metrics::histogram_record(
                        "ragnordb_txn_commit_seconds",
                        commit_started.elapsed().as_secs_f64(),
                    );
                    result
                } else {
                    let mut floor = transaction.start_ts();
                    let result = loop {
                        let commit_timestamp =
                            self.allocate_commit_timestamp(floor, schema_generation)?;
                        match executor.commit_remote_transaction_outcome_with_timestamp(
                            &transaction,
                            commit_timestamp,
                            request_context,
                        ) {
                            Err(Error::CommitTimestampTooOld { floor: required }) => {
                                floor = floor.max(required);
                            }
                            result => break result,
                        }
                    };
                    if matches!(result, Err(Error::StaleTabletEpoch { .. }))
                        && request_context.check_active().is_ok()
                    {
                        std::thread::sleep(MOVED_TABLET_RETRY);
                        self.refresh_schema()?;
                        continue;
                    }
                    result
                }
            };
        }
    }

    fn observe_gc_safe_point(&self, transaction_manager: &mut dyn TransactionManager) {
        if let Some(runtime) = &self.transaction_runtime {
            transaction_manager.observe_replicated_high_water(
                ragnordb_common::ids::TxnId(0),
                runtime.gc_safe_point(),
            );
        }
    }

    pub fn transaction_status_snapshot(
        &self,
        limit: usize,
    ) -> crate::transaction_lifecycle::TransactionStatusSnapshot {
        self.transaction_runtime.as_ref().map_or(
            crate::transaction_lifecycle::TransactionStatusSnapshot {
                active_count: 0,
                truncated: false,
                transactions: Vec::new(),
            },
            |runtime| runtime.lifecycle.status_snapshot(limit),
        )
    }

    /// Execute a bounded streaming SELECT through the same split ownership
    /// contract as materialized statements.
    pub fn execute_sql_streaming(
        &self,
        session: &mut SqlSession,
        sql: &str,
        sink: &mut dyn QueryResultSink,
        max_rows: usize,
        max_bytes: usize,
    ) -> Result<QueryStreamSummary> {
        self.retry_schema_changes(session.has_active_transaction(), || {
            self.stream_once(session, sql, sink, max_rows, max_bytes)
        })
    }

    fn stream_once(
        &self,
        session: &mut SqlSession,
        sql: &str,
        sink: &mut dyn QueryResultSink,
        max_rows: usize,
        max_bytes: usize,
    ) -> Result<QueryStreamSummary> {
        self.run_statement(session, sql, |session, plan| {
            if !matches!(plan, Plan::Select(_) | Plan::Query(_)) {
                return Err(Error::UnsupportedSql(
                    "streaming result mode currently supports SELECT only".to_string(),
                ));
            }
            if session.has_active_transaction() {
                let executor = self.statement_executor(&plan)?;
                session.execute_select_streaming_with_shared_executor(
                    plan, &executor, sink, max_rows, max_bytes,
                )
            } else {
                self.run_autocommit(session, |session, transaction| {
                    self.statement_executor(&plan)?.execute_select_streaming(
                        plan,
                        transaction,
                        session.request_context_mut(),
                        sink,
                        max_rows,
                        max_bytes,
                    )
                })
            }
        })
    }
}

enum StatementExecutor<'a> {
    Detached(Box<LocalExecutor>),
    Shared(RwLockReadGuard<'a, LocalExecutor>),
}

impl std::ops::Deref for StatementExecutor<'_> {
    type Target = LocalExecutor;

    fn deref(&self) -> &LocalExecutor {
        match self {
            Self::Detached(executor) => executor,
            Self::Shared(executor) => executor,
        }
    }
}

/// A poisoned lock means a thread panicked halfway through changing `owner`.
/// Stop the node's database work until recovery rebuilds it.
fn fail_closed<T>(gate: &DurabilityGate, owner: &str, lock: LockResult<T>) -> Result<T> {
    lock.map_err(|_| {
        gate.require_recovery(
            DurabilityFailureKind::RecoveryRequired,
            format!("a thread panicked while changing the {owner}; restart to recover"),
        )
    })
}

fn take_counter_delta(counter: &AtomicU64, current: u64) -> u64 {
    loop {
        let previous = counter.load(Ordering::Acquire);
        if current <= previous {
            return 0;
        }
        if counter
            .compare_exchange(previous, current, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            return current - previous;
        }
    }
}

fn release_gc_protection_best_effort(runtime: &TransactionRuntime, txn_id: TxnId) {
    if let Err(error) = runtime.release_gc_protection(txn_id) {
        crate::metrics::counter_inc("ragnordb_txn_gc_protection_release_failures_total");
        tracing::warn!(transaction_id = txn_id.0, error = %error,
            "failed to release durable transaction GC protection; its lease will expire safely");
    }
}

/// Point-in-time storage state exposed through administrative health endpoints.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DatabaseStatus {
    pub durable_lsn: u64,
    pub replay_frontier: u64,
    pub latest_checkpoint_id: Option<u64>,
    pub wal_retained_bytes: u64,
    pub retention_pins_active: usize,
    pub oldest_retention_pin_lsn: Option<u64>,
    pub wal_last_append_nanos: u64,
    pub wal_last_sync_nanos: u64,
}

const CHECKPOINT_INTERVAL_BYTES: u64 = 64 * 1024 * 1024;

/// result returned only after the complete live checkpoint workflow succeeds
#[must_use = "checkpoint publication contains the durable and retention boundaries"]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LiveCheckpointPublication {
    /// snapshot pointer and matching marker proven durable by WAL
    pub checkpoint: PublishedCheckpoint,

    /// retention floor installed after the checkpoint marker became durable
    pub retention_advanced_to: Lsn,

    /// sealed WAL segments physically removed during this advancement
    ///
    /// active readers may keep this value at zero even though the retention floor
    /// was advanced successfully
    pub pruned_segments: usize,
}

/// in memory state owned by one running local database node
///
/// the executor and transaction manager must remain paired. Constructing either
/// per connection would isolate catalog/tablet state or reuse transaction IDs and
/// MVCC timestamps
///
/// checkpoint publication has its own mutex because the database state lock is
/// deliberately released while the immutable snapshot file is written. This
/// permits later commits to proceed without allowing two checkpoints to publish
/// out of order
pub struct LocalDatabase {
    executor: Arc<RwLock<LocalExecutor>>,
    transaction_manager: Arc<StdMutex<Box<dyn TransactionManager + Send>>>,
    shared_transaction_manager: Option<Arc<dyn SharedTransactionManager>>,
    next_snapshot_id: Option<u64>,
    data_dir: Option<PathBuf>,
    checkpoint_adapter: Option<Arc<LocalWalAdapter>>,
    checkpoint_publication_lock: Arc<Mutex<()>>,
    data_directory_lock: Option<DataDirectoryLock>,
    durability_gate: DurabilityGate,
    latest_checkpoint_id: Option<u64>,
    checkpoint_replay_frontier: Lsn,
    node_wal: Option<NodeRaftWal<WalHandle<FsSegmentDirectory, ()>>>,
}

impl fmt::Debug for LocalDatabase {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("LocalDatabase")
            .field("executor", &self.executor)
            .field("has_transaction_manager", &true)
            .field("next_snapshot_id", &self.next_snapshot_id)
            .field("data_dir", &self.data_dir)
            .field("has_checkpoint_adapter", &self.checkpoint_adapter.is_some())
            .field("owns_data_directory", &self.data_directory_lock.is_some())
            .finish_non_exhaustive()
    }
}

impl Default for LocalDatabase {
    fn default() -> Self {
        Self {
            executor: Arc::new(RwLock::new(LocalExecutor::default())),
            transaction_manager: Arc::new(StdMutex::new(Box::new(
                LocalTransactionManager::default(),
            ))),
            shared_transaction_manager: None,
            next_snapshot_id: Some(1),
            data_dir: None,
            checkpoint_adapter: None,
            checkpoint_publication_lock: Arc::new(Mutex::new(())),
            data_directory_lock: None,
            durability_gate: DurabilityGate::new(),
            latest_checkpoint_id: None,
            checkpoint_replay_frontier: Lsn::ZERO,
            node_wal: None,
        }
    }
}

impl LocalDatabase {
    /// construct an in memory runtime for tests that do not exercise durability
    pub fn new() -> Self {
        Self::default()
    }

    /// Replace the compatibility allocator with the metadata-backed oracle
    /// before distributed SQL admission begins. The replacement is startup-only
    /// so no active session can retain a reference to the previous allocator.
    pub fn install_timestamp_allocator<P>(&mut self, allocator: P, durable_frontier: Timestamp)
    where
        P: TimestampAllocator + 'static,
    {
        let manager = Arc::new(ClusterTimestampTransactionManager::new(
            allocator,
            durable_frontier,
        ));
        self.transaction_manager = Arc::new(StdMutex::new(Box::new(
            SharedTransactionManagerHandle::new(manager.clone()),
        )));
        self.shared_transaction_manager = Some(manager);
    }

    /// recover a complete local runtime from the node's A-WAL directory
    ///
    /// A-WAL first establishes and repairs its physically valid prefix. RagnorDB
    /// then selects and loads the newest published checkpoint, when one exists,
    /// replays its exact WAL suffix into private state, and publishes the runtime
    /// only after every recovery boundary succeeds
    pub fn recover(data_dir: impl AsRef<Path>, node_id: NodeId) -> Result<(Self, RecoveryReport)> {
        let (database, report, _) = Self::recover_internal(data_dir, node_id, None, None)?;
        Ok((database, report))
    }

    /// Recover database and Raft semantic state from one retained A-WAL cursor.
    /// Database records below a selected checkpoint are skipped while Raft
    /// records remain visible to their independent recovery owner.
    pub fn recover_shared_with_raft(
        data_dir: impl AsRef<Path>,
        node_id: NodeId,
        configurations: &BTreeMap<RaftReplicaIdentity, ConfState>,
    ) -> Result<(Self, RecoveryReport, RecoveredRaftStorage)> {
        let (database, report, raft) =
            Self::recover_internal(data_dir, node_id, Some(configurations), None)?;
        Ok((
            database,
            report,
            raft.expect("shared recovery always returns Raft state"),
        ))
    }

    /// Recover a replicated runtime while consuming an exclusive directory
    /// guard already acquired by the physical server startup path.
    ///
    /// This permits bootstrap discovery and WAL recovery to occur under one
    /// continuous process-ownership lifetime.
    pub fn recover_shared_with_raft_with_lock(
        data_dir: impl AsRef<Path>,
        node_id: NodeId,
        configurations: &BTreeMap<RaftReplicaIdentity, ConfState>,
        data_directory_lock: DataDirectoryLock,
    ) -> Result<(Self, RecoveryReport, RecoveredRaftStorage)> {
        let (database, report, raft) = Self::recover_internal(
            data_dir,
            node_id,
            Some(configurations),
            Some(data_directory_lock),
        )?;

        Ok((
            database,
            report,
            raft.expect("shared recovery always returns Raft state"),
        ))
    }

    fn recover_internal(
        data_dir: impl AsRef<Path>,
        node_id: NodeId,
        configurations: Option<&BTreeMap<RaftReplicaIdentity, ConfState>>,
        preacquired_lock: Option<DataDirectoryLock>,
    ) -> Result<(Self, RecoveryReport, Option<RecoveredRaftStorage>)> {
        if node_id.0 == 0 {
            return Err(Error::Configuration(
                "node ID 0 cannot identify a recovery WAL".to_string(),
            ));
        }

        let data_dir = data_dir.as_ref().to_path_buf();

        // the directory must exist before its persistent lock file can be opened
        // ownership is acquired before A-WAL is opened, preventing two database
        // runtimes or an offline inspector from overlapping storage lifetimes
        fs::create_dir_all(&data_dir).map_err(|source| Error::RecoveryFailed {
            reason: format!(
                "failed to create data directory {}: {}",
                data_dir.display(),
                source
            ),
        })?;

        let data_directory_lock = match preacquired_lock {
            Some(lock) => {
                if lock.data_dir() != data_dir.as_path() {
                    return Err(Error::Configuration(format!(
                        "pre-acquired data-directory lock protects {}, \
                         but recovery requested {}",
                        lock.data_dir().display(),
                        data_dir.display(),
                    )));
                }

                lock
            }

            None => DataDirectoryLock::acquire(&data_dir)?,
        };
        let wal_dir = data_dir.join("wal");

        fs::create_dir_all(&wal_dir).map_err(|source| Error::RecoveryFailed {
            reason: format!(
                "failed to create WAL directory {}: {}",
                wal_dir.display(),
                source
            ),
        })?;

        let wal_config = WalConfig {
            dir: wal_dir.clone(),
            identity: WalIdentity::new(node_id.0, 1, 1),
            max_record_size: 2 * wal::config::DEFAULT_MAX_RECORD_SIZE,
            ..WalConfig::default()
        };

        let directory = FsSegmentDirectory::new(wal_dir);

        let (wal, recovery_report) =
            WalHandle::open(directory, wal_config, ()).map_err(|source| {
                Error::RecoveryFailedWithSource {
                    context: "failed to open and physically recover A-WAL".to_string(),
                    source: Box::new(source),
                }
            })?;

        // recovery begins at the first retained record rather than assuming that
        // the WAL prefix still begins at zero
        let first_retained_lsn = recovery_report.first_lsn.unwrap_or(Lsn::ZERO);

        let recovery_pin = wal
            .acquire_retention_pin("ragnordb-startup-recovery", first_retained_lsn)
            .map_err(|source| Error::RecoveryFailedWithSource {
                context: format!(
                    "failed to pin WAL retention at startup LSN {}",
                    first_retained_lsn.as_u64()
                ),
                source: Box::new(source),
            })?;

        let checkpoint_stream = scan_recovery_records(&wal, first_retained_lsn)?;
        let checkpoint_candidate = select_recovery_checkpoint(checkpoint_stream)?;
        let selected_snapshot_path = checkpoint_candidate
            .as_ref()
            .map(|candidate| candidate.pointer.relative_path.clone());
        let selected_snapshot_id = checkpoint_candidate
            .as_ref()
            .map(|candidate| candidate.pointer.snapshot_id);

        let (recovered_state, replay_from_lsn) = match checkpoint_candidate {
            Some(candidate) => {
                // loading validates the snapshot envelope, checksum, identity,
                // metadata, allocator maxima, and replay boundary before state is
                // accepted
                let loaded = load_recovery_checkpoint(&data_dir, &candidate)?;
                (loaded.state, loaded.replay_from_lsn)
            }

            None if first_retained_lsn != Lsn::ZERO => {
                return Err(Error::RecoveryFailed {
                    reason: format!(
                        "retained WAL begins at LSN {}, but no published \
                         checkpoint can reconstruct the pruned prefix",
                        first_retained_lsn.as_u64()
                    ),
                });
            }

            None => (RecoveryState::new(), Lsn::ZERO),
        };

        let (recovered_state, recovered_raft) = match configurations {
            Some(configurations) => {
                let mut replay_stream = wal.iter_from(first_retained_lsn).map_err(|source| {
                    Error::RecoveryFailedWithSource {
                        context: "open shared database/Raft recovery stream".to_string(),
                        source: Box::new(source),
                    }
                })?;
                let recovered = recover_shared_storage_from_state(
                    &mut replay_stream,
                    recovered_state,
                    replay_from_lsn,
                    configurations,
                )
                .map_err(|source| Error::RecoveryFailedWithSource {
                    context: "replay shared database/Raft recovery stream".to_string(),
                    source: Box::new(source),
                })?;
                (recovered.database, Some(recovered.raft))
            }
            None => {
                let replay_stream = scan_recovery_records(&wal, replay_from_lsn)?;
                (
                    replay_recovery_stream_from_state(replay_stream, recovered_state)?,
                    None,
                )
            }
        };

        // Cleanup follows complete snapshot validation and WAL-suffix replay.
        // Until this point every final file may still be the only recoverable
        // image for a candidate discovered during startup.
        cleanup_orphan_snapshot_files(&data_dir, selected_snapshot_path.as_deref())?;

        let high_water_marks = recovered_state.high_water_marks();
        let floors = high_water_marks.checked_allocator_floors()?;

        let (mut catalog, mvcc_by_table, recovered_marks) = recovered_state.into_parts();

        catalog.restore_table_id_floor(floors.next_table_id)?;

        let transaction_manager = LocalTransactionManager::from_recovered_floors(
            floors.next_transaction_id,
            floors.next_timestamp,
        )?;

        let replay_from_end_lsn = wal.durable_lsn().as_u64();

        // every startup reader has reached the immutable durable frontier. The
        // live runtime establishes separate retention protection for checkpoint
        // publication
        drop(recovery_pin);

        let adapter = Arc::new(RagnorDbWalAdapter::new(wal));

        let executor = LocalExecutor::from_recovered(
            catalog,
            mvcc_by_table,
            adapter.clone(),
            adapter.clone(),
            recovered_marks.max_timestamp,
            replay_from_end_lsn,
        )?;

        Ok((
            Self {
                executor: Arc::new(RwLock::new(executor)),
                transaction_manager: Arc::new(StdMutex::new(Box::new(transaction_manager))),
                shared_transaction_manager: None,
                next_snapshot_id: Some(floors.next_snapshot_id),
                data_dir: Some(data_dir),
                checkpoint_adapter: Some(adapter),
                checkpoint_publication_lock: Arc::new(Mutex::new(())),
                data_directory_lock: Some(data_directory_lock),
                durability_gate: DurabilityGate::new(),
                latest_checkpoint_id: selected_snapshot_id,
                checkpoint_replay_frontier: replay_from_lsn,
                node_wal: None,
            },
            recovery_report,
            recovered_raft,
        ))
    }

    /// construct an empty shared runtime for tests without durable storage
    pub fn shared() -> SharedLocalDatabase {
        Arc::new(Mutex::new(Self::new()))
    }

    /// publish an already recovered runtime to connection tasks
    pub fn into_shared(self) -> SharedLocalDatabase {
        Arc::new(Mutex::new(self))
    }

    /// Publish the split distributed SQL services for request handlers.
    ///
    /// The returned handles share the recovered executor and allocator with
    /// lifecycle/recovery code, but statement execution no longer needs the
    /// outer `SharedLocalDatabase` mutex. A fixed permit set bounds parsing,
    /// planning, CPU operators, and blocking tablet waits as one admission
    /// domain until dedicated query workers are introduced.
    pub fn database_services(&self) -> SharedDatabaseServices {
        self.build_database_services(None)
    }

    /// Build distributed SQL services with the metadata-owned transaction
    /// lifecycle and MVCC history-protection boundary installed.
    pub fn database_services_with_transaction_runtime(
        &self,
        runtime: Arc<TransactionRuntime>,
    ) -> SharedDatabaseServices {
        self.build_database_services(Some(runtime))
    }

    fn build_database_services(
        &self,
        transaction_runtime: Option<Arc<TransactionRuntime>>,
    ) -> SharedDatabaseServices {
        let parallelism = std::thread::available_parallelism()
            .map(usize::from)
            .unwrap_or(1)
            .max(1);
        let published_view_generation = self
            .executor
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .published_view()
            .generation();

        Arc::new(DatabaseServices {
            executor: self.executor.clone(),
            transaction_manager: self.transaction_manager.clone(),
            shared_transaction_manager: self.shared_transaction_manager.clone(),
            durability_gate: self.durability_gate.clone(),
            statement_permits: Arc::new(Semaphore::new(parallelism)),
            published_view_generation: AtomicU64::new(published_view_generation),
            index_generation: AtomicU64::new(0),
            timestamp_allocations_reported: AtomicU64::new(0),
            timestamp_reservations_reported: AtomicU64::new(0),
            timestamp_allocation_latency_reported: AtomicU64::new(0),
            timestamp_reservation_latency_reported: AtomicU64::new(0),
            timestamp_refill_waits_reported: AtomicU64::new(0),
            timestamp_refill_wait_latency_reported: AtomicU64::new(0),
            transaction_runtime,
            point_reads: RwLock::default(),
            plans: RwLock::default(),
        })
    }

    /// Connect future SQL commits to the server-owned replicated tablet host.
    ///
    /// Catalog durability and checkpoint metadata remain on the shared A-WAL;
    /// only row-commit authority moves to Raft for the Milestone 4 replicated
    /// runtime.
    pub fn replace_commit_log(&mut self, commit_log: SharedCommitLog) {
        self.executor
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .replace_commit_log(commit_log);
    }

    /// Connect future SQL catalog changes to the replicated tablet host.
    pub fn replace_catalog_log(&mut self, catalog_log: SharedCatalogLog) {
        self.executor
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .replace_catalog_log(catalog_log);
    }

    /// Install the metadata-Raft authority used by replicated SQL CREATE TABLE.
    ///
    /// The legacy catalog log remains available for the M4 compatibility table,
    /// but metadata-owned schema creation is routed through this boundary and
    /// therefore receives its identity only from the metadata state machine.
    pub fn replace_metadata_table_creator(&mut self, creator: SharedMetadataTableCreator) {
        self.executor
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .replace_metadata_table_creator(creator);
    }

    /// Install the node-level gateway used when a metadata-routed tablet is not
    /// materialized in this process. Existing local-table compatibility paths
    /// remain unchanged and continue to use their direct coordinators.
    pub fn replace_tablet_gateway(&mut self, gateway: SharedTabletGateway) {
        self.executor
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .replace_tablet_gateway(gateway);
    }

    /// Clone the serialized A-WAL handle for the Raft persistence owner.
    ///
    /// `WalHandle` clones share one synchronized engine, so database records and
    /// group-owned Raft records retain a single physical ordering and recovery
    /// stream.
    pub fn wal_handle(&self) -> Result<WalHandle<FsSegmentDirectory, ()>> {
        self.checkpoint_adapter
            .as_ref()
            .map(|adapter| adapter.wal_handle())
            .ok_or_else(|| {
                Error::Configuration(
                    "the in-memory database runtime does not own an A-WAL handle".to_string(),
                )
            })
    }

    /// Install the sole physical-retention owner for a shared database/Raft
    /// WAL. Database checkpoints publish their logical floor through this
    /// coordinator instead of truncating segments independently.
    pub fn install_node_wal(
        &mut self,
        node_wal: NodeRaftWal<WalHandle<FsSegmentDirectory, ()>>,
    ) -> Result<()> {
        node_wal
            .advance_database_retention(self.checkpoint_replay_frontier)
            .map_err(|reason| Error::RecoveryRequired { reason })?;
        self.node_wal = Some(node_wal);
        Ok(())
    }

    /// Update the SQL-visible MVCC mirror from one committed Raft command.
    fn read_executor(&self) -> Result<RwLockReadGuard<'_, LocalExecutor>> {
        fail_closed(&self.durability_gate, "SQL executor", self.executor.read())
    }

    fn write_executor(&self) -> Result<RwLockWriteGuard<'_, LocalExecutor>> {
        fail_closed(&self.durability_gate, "SQL executor", self.executor.write())
    }

    fn transactions(&self) -> Result<StdMutexGuard<'_, Box<dyn TransactionManager + Send>>> {
        fail_closed(
            &self.durability_gate,
            "transaction manager",
            self.transaction_manager.lock(),
        )
    }

    pub(crate) fn apply_replicated_commit(
        &mut self,
        command: &SingleShardCommitCommand,
    ) -> Result<usize> {
        self.durability_gate.ensure_healthy()?;
        let table_id = command
            .writes
            .first()
            .and_then(|write| ragnordb_storage::key::decode_row_key(&write.key).ok())
            .map(|row_key| row_key.table_id);
        let result = if let Some(table_id) = table_id
            && self.read_executor()?.is_metadata_table(table_id)
        {
            // Metadata-owned row state is authoritative in the replicated
            // tablet. The SQL gateway has no local MVCC mirror to publish, so
            // a follower only advances its allocator high-water floor.
            Ok(0)
        } else {
            self.write_executor()?.apply_replicated_commit(command)
        };
        if result.is_ok() {
            self.transactions()?
                .observe_replicated_high_water(command.txn_id, command.commit_timestamp);
        }
        if let Err(error) = &result {
            self.durability_gate.observe_error(error);
        }
        result
    }

    /// Advance transaction and timestamp allocation floors for a replicated
    /// commit whose tablet is authoritative outside the local SQL mirror.
    /// Metadata-owned tablets still contribute durable MVCC timestamps that a
    /// follower must observe before it starts a routed read or becomes leader.
    pub(crate) fn observe_replicated_commit_high_water(
        &mut self,
        command: &SingleShardCommitCommand,
    ) -> Result<()> {
        self.durability_gate.ensure_healthy()?;
        self.transactions()?
            .observe_replicated_high_water(command.txn_id, command.commit_timestamp);
        Ok(())
    }

    /// Install the authoritative tablet image reconstructed by Raft startup.
    pub(crate) fn install_replicated_storage(
        &mut self,
        table_id: ragnordb_common::ids::TableId,
        storage: ragnordb_storage::mvcc::InMemoryMvcc,
    ) -> Result<bool> {
        let (transaction_id, timestamp) = storage.allocator_high_water_marks();
        let installed = self
            .write_executor()?
            .install_replicated_storage(table_id, storage)?;
        if installed {
            self.transactions()?
                .observe_replicated_high_water(transaction_id, timestamp);
        }
        Ok(installed)
    }

    /// Materialize a Raft-authoritative catalog update on a follower.
    pub(crate) fn apply_replicated_catalog(
        &mut self,
        command: &ragnordb_common::command_codec::CatalogCommand,
        update_timestamp: ragnordb_common::ids::Timestamp,
    ) -> Result<()> {
        let ragnordb_common::command_codec::CatalogOperation::CreateTable(operation) =
            &command.operation;
        let table_id = ragnordb_common::ids::TableId(operation.table_def.table_id);
        // The local catalog WAL is a derived recovery cache. Startup can see
        // the cached definition before replaying the still-retained Raft entry,
        // so repeated installation must be an exact no-op.
        if self
            .read_executor()?
            .catalog()
            .table_by_id(table_id)
            .is_some()
        {
            self.transactions()?
                .observe_replicated_high_water(ragnordb_common::ids::TxnId(0), update_timestamp);
            return Ok(());
        }
        self.write_executor()?.apply_replicated_catalog(command)?;
        self.transactions()?
            .observe_replicated_high_water(ragnordb_common::ids::TxnId(0), update_timestamp);
        Ok(())
    }

    /// publish one complete checkpoint through the live database owner
    ///
    /// the workflow owns the complete correctness sequence:
    ///
    /// 1. serialize against another checkpoint publication,
    /// 2. pin the existing WAL recovery path,
    /// 3. capture catalog, MVCC, allocators, and replay frontier under the
    ///    database state barrier,
    /// 4. release the state barrier while writing and synchronizing the detached
    ///    snapshot file,
    /// 5. append and synchronize the snapshot pointer,
    /// 6. append and synchronize the exactly matching checkpoint marker,
    /// 7. release the old-history retention pin,
    /// 8. advance retention to the published replay boundary and prune only
    ///    complete segments allowed by remaining pins.
    ///
    /// the separate publication mutex prevents an older snapshot from publishing
    /// its marker after a newer snapshot and incorrectly becoming recovery's last
    /// checkpoint candidate
    pub async fn publish_checkpoint(
        database: &SharedLocalDatabase,
    ) -> Result<LiveCheckpointPublication> {
        let (publication_lock, durability_gate) = {
            let runtime = database.lock().await;
            runtime.durability_gate.ensure_healthy()?;

            (
                runtime.checkpoint_publication_lock.clone(),
                runtime.durability_gate.clone(),
            )
        };

        let _publication_guard = publication_lock.lock_owned().await;
        durability_gate.ensure_healthy()?;

        let (data_dir, snapshot, adapter, retention_pin, node_wal) = {
            let mut runtime = database.lock().await;
            runtime.durability_gate.ensure_healthy()?;

            let data_dir = runtime.data_dir.clone().ok_or_else(|| {
                Error::Configuration(
                    "checkpoint publication requires a recovered durable database runtime"
                        .to_string(),
                )
            })?;

            let adapter = runtime.checkpoint_adapter.clone().ok_or_else(|| {
                Error::Configuration(
                    "checkpoint publication requires the live database WAL adapter".to_string(),
                )
            })?;

            let retention_pin: CheckpointRetentionPin =
                adapter.acquire_checkpoint_retention_pin()?;
            let snapshot = runtime.capture_checkpoint_image()?;

            (
                data_dir,
                snapshot,
                adapter,
                retention_pin,
                runtime.node_wal.clone(),
            )
        };

        let worker_gate = durability_gate.clone();
        let join_gate = durability_gate.clone();

        let worker = tokio::task::spawn_blocking(move || -> Result<LiveCheckpointPublication> {
            let result = (|| {
                // snapshot file failure occurs before authoritative WAL
                // publication and is therefore retryable without fencing
                let snapshot_file = publish_snapshot_file(&data_dir, &snapshot)?;

                // a concurrent SQL durability failure may have fenced the
                // node while the immutable file was being written
                worker_gate.ensure_healthy()?;

                let checkpoint = publish_checkpoint_metadata(adapter.as_ref(), &snapshot_file)?;

                // the marker is durable, so the new snapshot is now a valid
                // recovery source. Releasing the old-history pin is safe even
                // if another operation fenced the node immediately afterward
                drop(retention_pin);

                worker_gate.ensure_healthy()?;

                let pruned_segments = match node_wal {
                    Some(owner) => owner
                        .advance_database_retention(checkpoint.replay_from_lsn)
                        .map_err(|reason| Error::RecoveryRequired { reason })?,
                    None => adapter.advance_checkpoint_retention(checkpoint.replay_from_lsn)?,
                };

                Ok(LiveCheckpointPublication {
                    checkpoint,
                    retention_advanced_to: checkpoint.replay_from_lsn,
                    pruned_segments,
                })
            })();

            if let Err(error) = &result {
                worker_gate.observe_error(error);
            }

            result
        })
        .await;

        match worker {
            Ok(Ok(publication)) => {
                let mut runtime = database.lock().await;
                runtime.latest_checkpoint_id = Some(publication.checkpoint.snapshot_id);
                runtime.checkpoint_replay_frontier = publication.checkpoint.replay_from_lsn;
                crate::metrics::counter_inc("ragnordb_checkpoint_success_total");
                crate::metrics::gauge_set(
                    "ragnordb_checkpoint_replay_frontier",
                    publication.checkpoint.replay_from_lsn.as_u64() as f64,
                );
                Ok(publication)
            }

            Ok(Err(error)) => {
                crate::metrics::counter_inc("ragnordb_checkpoint_failure_total");
                Err(error)
            }

            Err(source) => Err(join_gate.require_recovery(
                ragnordb_common::durability::DurabilityFailureKind::RecoveryRequired,
                format!("checkpoint publication worker failed: {source}"),
            )),
        }
    }

    pub(crate) async fn checkpoint_if_due(database: &SharedLocalDatabase) -> Result<()> {
        let due = {
            let runtime = database.lock().await;
            runtime.checkpoint_adapter.as_ref().is_some_and(|adapter| {
                adapter.durable_lsn().as_u64()
                    >= runtime
                        .checkpoint_replay_frontier
                        .as_u64()
                        .saturating_add(CHECKPOINT_INTERVAL_BYTES)
            })
        };
        if due {
            let _ = Self::publish_checkpoint(database).await?;
        }
        Ok(())
    }

    /// execute one SQL statement through the connection's SQL session
    ///
    /// every statement, including reads and metadata inspection, is rejected
    /// after authoritative durable state becomes uncertain. The error that
    /// first crosses this boundary fences every later connection
    pub fn execute_sql(&mut self, session: &mut SqlSession, sql: &str) -> Result<ExecutionResult> {
        self.execute_sql_with_metadata_request(session, sql, None, std::time::Duration::ZERO)
    }

    /// Execute one SQL statement after refreshing committed metadata state and
    /// optionally carrying a request identity to metadata Raft.
    pub fn execute_sql_with_metadata_request(
        &mut self,
        session: &mut SqlSession,
        sql: &str,
        metadata_request_id: Option<RequestId>,
        metadata_timeout: std::time::Duration,
    ) -> Result<ExecutionResult> {
        self.execute_sql_with_metadata_request_and_identity(
            session,
            sql,
            metadata_request_id,
            None,
            metadata_timeout,
        )
    }

    pub fn execute_sql_with_metadata_request_and_identity(
        &mut self,
        session: &mut SqlSession,
        sql: &str,
        metadata_request_id: Option<RequestId>,
        logical_request_id: Option<ragnordb_common::ids::ClientRequestId>,
        metadata_timeout: std::time::Duration,
    ) -> Result<ExecutionResult> {
        self.durability_gate.ensure_healthy()?;
        self.write_executor()?.refresh_metadata_catalog()?;

        let result = {
            let mut executor = self.write_executor()?;
            let mut transaction_manager = self.transactions()?;

            session.execute_sql_with_metadata_request_and_identity(
                sql,
                &mut executor,
                &mut *transaction_manager,
                metadata_request_id,
                logical_request_id,
                metadata_timeout,
            )
        };

        if let Err(error) = &result {
            self.durability_gate.observe_error(error);
        }

        result
    }

    /// Execute one SELECT through the bounded streaming executor. The caller
    /// keeps the database guard while the sink applies backpressure, so tablet
    /// pages stop advancing when the client stops consuming output.
    pub fn execute_sql_streaming(
        &mut self,
        session: &mut SqlSession,
        sql: &str,
        sink: &mut dyn QueryResultSink,
        max_rows: usize,
        max_bytes: usize,
    ) -> Result<QueryStreamSummary> {
        self.durability_gate.ensure_healthy()?;
        self.write_executor()?.refresh_metadata_catalog()?;
        let mut executor = self.write_executor()?;
        let mut transaction_manager = self.transactions()?;
        let result = session.execute_sql_streaming(
            sql,
            &mut executor,
            &mut *transaction_manager,
            sink,
            max_rows,
            max_bytes,
        );
        if let Err(error) = &result {
            self.durability_gate.observe_error(error);
        }
        result
    }

    /// capture one immutable database image under the runtime's write barrier.
    ///
    /// this operation fixes catalog state, MVCC state, allocator maxima, and the
    /// exact replay frontier as one consistent cut. It does not perform file or
    /// WAL publication; the live `publish_checkpoint` workflow owns those later
    /// stages
    pub fn capture_checkpoint_image(&mut self) -> Result<snapshot_proto::DatabaseSnapshot> {
        self.durability_gate.ensure_healthy()?;

        let snapshot_id = self.next_snapshot_id.ok_or_else(|| {
            Error::Configuration("snapshot ID allocator is exhausted".to_string())
        })?;

        let previous_timestamp = self.transactions()?.last_allocated_timestamp();

        let snapshot_timestamp = if self.shared_transaction_manager.is_some() {
            previous_timestamp.max(Timestamp(1))
        } else {
            self.transactions()?
                .allocate_commit_timestamp(previous_timestamp)?
        };

        let executor = self.read_executor()?;
        let tables = executor.capture_snapshot_tables()?;
        // durable runtimes use A-WAL's complete physical frontier. This includes
        // previously published checkpoint pointer and marker records, allowing
        // later checkpoints to make obsolete checkpoint metadata reclaimable
        //
        // in memory executor tests have no A-WAL adapter and retain their
        // semantic state-changing frontier
        let replay_from_lsn = self
            .checkpoint_adapter
            .as_ref()
            .map(|adapter| adapter.durable_lsn().as_u64())
            .unwrap_or_else(|| executor.replay_from_end_lsn());
        let max_table_id = executor.catalog().table_id_high_water_mark();
        drop(executor);
        let max_transaction_id = self.transactions()?.last_allocated_transaction_id();

        self.next_snapshot_id = snapshot_id.checked_add(1);

        Ok(snapshot_proto::DatabaseSnapshot {
            snapshot_id,
            snapshot_timestamp: Some(snapshot_timestamp.to_proto()),
            replay_from_lsn,
            high_water_marks: Some(snapshot_proto::AllocatorHighWaterMarks {
                max_transaction_id: Some(max_transaction_id.to_proto()),
                max_timestamp: Some(snapshot_timestamp.to_proto()),
                max_table_id: Some(max_table_id.to_proto()),
                max_snapshot_id: snapshot_id,
            }),
            tables,
        })
    }

    /// return the node-wide durability gate used by SQL, checkpoint publication,
    /// retention, and administrative health reporting
    pub fn durability_gate(&self) -> DurabilityGate {
        self.durability_gate.clone()
    }

    /// return storage progress without exposing mutable database internals
    pub fn status(&self) -> DatabaseStatus {
        match &self.checkpoint_adapter {
            Some(adapter) => {
                let wal_metrics = adapter.metrics();

                DatabaseStatus {
                    durable_lsn: adapter.durable_lsn().as_u64(),
                    replay_frontier: self.checkpoint_replay_frontier.as_u64(),
                    latest_checkpoint_id: self.latest_checkpoint_id,
                    wal_retained_bytes: wal_metrics.current_wal_size,
                    retention_pins_active: wal_metrics.retention_pins_active,
                    //  only live RagnorDB-owned retention pin protects LSN
                    // zero during checkpoint publication
                    oldest_retention_pin_lsn: (wal_metrics.retention_pins_active != 0).then_some(0),
                    wal_last_append_nanos: adapter.last_append_duration_nanos(),
                    wal_last_sync_nanos: wal_metrics
                        .last_sync_duration
                        .as_nanos()
                        .try_into()
                        .unwrap_or(u64::MAX),
                }
            }
            None => DatabaseStatus {
                durable_lsn: self
                    .executor
                    .read()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .replay_from_end_lsn(),
                replay_frontier: self
                    .executor
                    .read()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .replay_from_end_lsn(),
                latest_checkpoint_id: self.latest_checkpoint_id,
                wal_retained_bytes: 0,
                retention_pins_active: 0,
                oldest_retention_pin_lsn: None,
                wal_last_append_nanos: 0,
                wal_last_sync_nanos: 0,
            },
        }
    }

    /// complete the durable clean shutdown protocol for the owned A-WAL
    pub fn shutdown(&mut self) -> Result<()> {
        self.durability_gate.ensure_healthy()?;

        if let Some(adapter) = &self.checkpoint_adapter {
            adapter.shutdown()?;
        }

        Ok(())
    }
}

struct SharedTransactionManagerAdapter<'a> {
    manager: &'a dyn SharedTransactionManager,
}

impl TransactionManager for SharedTransactionManagerAdapter<'_> {
    fn begin_transaction(&mut self) -> Result<ragnordb_txn::Transaction> {
        self.manager.begin_transaction_shared()
    }

    fn allocate_commit_timestamp(&mut self, start_ts: Timestamp) -> Result<Timestamp> {
        self.manager.allocate_commit_timestamp_shared(start_ts)
    }

    fn observe_replicated_high_water(&mut self, transaction_id: TxnId, timestamp: Timestamp) {
        self.manager
            .observe_replicated_high_water_shared(transaction_id, timestamp);
    }

    fn last_allocated_transaction_id(&self) -> TxnId {
        self.manager.last_allocated_transaction_id_shared()
    }

    fn last_allocated_timestamp(&self) -> Timestamp {
        self.manager.last_allocated_timestamp_shared()
    }

    fn timestamp_oracle_stats(&self) -> ragnordb_txn::TimestampOracleStats {
        self.manager.timestamp_oracle_stats_shared()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Barrier, Mutex as TestMutex, atomic::AtomicBool};

    use ragnordb_common::{
        catalog_codec::{ColumnDefinition, DataType, TableDefinition},
        codec::Value,
        ids::{RaftGroupId, ReplicaId, TableId, TabletId},
        metadata_codec::{PartitionSpec, TabletDescriptor},
        rpc_codec::{ReplicaRoute, TabletRoute},
    };
    use ragnordb_exec::{MetadataTableCreator, TabletGateway};

    struct TestMetadata {
        definitions: Vec<TableDefinition>,
        descriptors: BTreeMap<TableId, Vec<TabletDescriptor>>,
    }

    impl MetadataTableCreator for TestMetadata {
        fn create_table(
            &self,
            _request: ragnordb_common::metadata_codec::CreateTableRequest,
            _request_id: RequestId,
            _timeout: std::time::Duration,
        ) -> Result<TableDefinition> {
            Err(Error::NotImplemented("CREATE TABLE is unused by this test"))
        }

        fn table_descriptors(&self, table_id: TableId) -> Result<Vec<TabletDescriptor>> {
            self.descriptors.get(&table_id).cloned().ok_or_else(|| {
                Error::CorruptData(format!("missing test descriptors for table {}", table_id.0))
            })
        }

        fn list_tables(&self) -> Vec<TableDefinition> {
            self.definitions.clone()
        }
    }

    struct BlockingGateway {
        slow_table: TableId,
        entered: Arc<Barrier>,
        release: Arc<Barrier>,
        reads: TestMutex<Vec<TableId>>,
    }

    struct LeaseFencingTimestampProvider {
        lease_healthy: Arc<AtomicBool>,
    }

    impl TimestampAllocator for LeaseFencingTimestampProvider {
        fn allocate_timestamps(&self, after: Timestamp, _count: u64) -> Result<Timestamp> {
            self.lease_healthy.store(false, Ordering::Release);
            Ok(Timestamp(after.0 + 1))
        }
    }

    impl BlockingGateway {
        fn route(table_id: TableId) -> TabletRoute {
            TabletRoute {
                raft_group_id: RaftGroupId(table_id.0 + 1_000),
                tablet_id: TabletId(table_id.0 + 100),
                tablet_epoch: 1,
                leader_replica_id: ReplicaId(1),
                replicas: vec![ReplicaRoute {
                    replica_id: ReplicaId(1),
                    node_id: ragnordb_common::ids::NodeId(1),
                }]
                .into(),
            }
        }
    }

    impl TabletGateway for BlockingGateway {
        fn lookup_tablet_route(&self, table_id: TableId, _key: &[u8]) -> Result<TabletRoute> {
            Ok(Self::route(table_id))
        }

        fn read_point(
            &self,
            route: &TabletRoute,
            _request_id: RequestId,
            _row_key: ragnordb_common::ids::RowKey,
            _read_timestamp: ragnordb_common::ids::Timestamp,
            _timeout: std::time::Duration,
        ) -> Result<Option<Vec<u8>>> {
            let table_id = TableId(route.tablet_id.0 - 100);
            self.reads.lock().unwrap().push(table_id);
            if table_id == self.slow_table {
                self.entered.wait();
                self.release.wait();
            }
            Ok(None)
        }

        fn submit_command(
            &self,
            _route: &TabletRoute,
            _request_id: RequestId,
            _command: ragnordb_common::command_codec::TabletCommand,
            _timeout: std::time::Duration,
        ) -> Result<ragnordb_tablet::command::TabletCommandApplyOutcome> {
            Err(Error::NotImplemented("commands are unused by this test"))
        }
    }

    fn test_table(table_id: u64, name: &str) -> (TableDefinition, TabletDescriptor) {
        let table_id = TableId(table_id);
        (
            TableDefinition {
                table_id: table_id.0,
                name: name.to_string(),
                columns: vec![ColumnDefinition {
                    column_id: ragnordb_common::ids::ColumnId(1),
                    name: "id".to_string(),
                    ty: DataType::Int,
                    nullable: false,
                }],
                primary_key_column_ids: vec![ragnordb_common::ids::ColumnId(1)],
                schema_version: 1,
                tablet_count: 1,
                index: None,
            },
            TabletDescriptor {
                tablet_id: TabletId(table_id.0 + 100),
                table_id,
                raft_group_id: RaftGroupId(table_id.0 + 1_000),
                tablet_epoch: 1,
                partition: PartitionSpec::Hash {
                    bucket: 0,
                    bucket_count: 1,
                },
            },
        )
    }

    /// Realistic bug caught:
    ///
    /// A slow remote read on one metadata-routed tablet used to retain the
    /// node-global `LocalDatabase` mutex, so an unrelated tablet statement
    /// could not even parse and route. This proves the distributed service
    /// keeps the session and remote tablet wait outside that mutable owner.
    #[test]
    fn unrelated_metadata_table_reads_do_not_head_of_line_block() {
        let (slow_definition, slow_descriptor) = test_table(42, "slow_table");
        let (fast_definition, fast_descriptor) = test_table(43, "fast_table");
        let definitions = vec![slow_definition, fast_definition];
        let descriptors = BTreeMap::from([
            (slow_descriptor.table_id, vec![slow_descriptor]),
            (fast_descriptor.table_id, vec![fast_descriptor]),
        ]);

        let mut database = LocalDatabase::new();
        database.replace_metadata_table_creator(Arc::new(TestMetadata {
            definitions,
            descriptors,
        }));
        let entered = Arc::new(Barrier::new(2));
        let release = Arc::new(Barrier::new(2));
        database.replace_tablet_gateway(Arc::new(BlockingGateway {
            slow_table: TableId(42),
            entered: entered.clone(),
            release: release.clone(),
            reads: TestMutex::new(Vec::new()),
        }));
        let services = database.database_services();

        let slow_services = services.clone();
        let slow = std::thread::spawn(move || {
            let mut session = SqlSession::with_client_id(101);
            slow_services.execute_sql(
                &mut session,
                "SELECT id FROM slow_table WHERE id = 1",
                None,
                None,
                std::time::Duration::from_secs(1),
            )
        });

        entered.wait();

        let fast_services = services.clone();
        let fast = std::thread::spawn(move || {
            let mut session = SqlSession::with_client_id(102);
            fast_services.execute_sql(
                &mut session,
                "SELECT id FROM fast_table WHERE id = 1",
                None,
                None,
                std::time::Duration::from_secs(1),
            )
        });

        let fast_result = fast.join().expect("fast statement thread panicked");
        assert!(
            fast_result.is_ok(),
            "fast tablet statement was blocked: {fast_result:?}"
        );

        release.wait();
        assert!(slow.join().expect("slow statement thread panicked").is_ok());
    }

    /// Realistic bug caught: a local compatibility commit must not allocate a
    /// commit timestamp after its process-local history protection is fenced.
    #[test]
    fn local_commit_rejects_an_unsafe_gc_lease_before_timestamp_allocation() {
        let database = LocalDatabase::new();
        let services = database.database_services();
        let previous_timestamp = database
            .transaction_manager
            .lock()
            .unwrap()
            .last_allocated_timestamp();
        let row_key = ragnordb_storage::key::make_row_key(TableId(1), &[Value::Int(1)]).unwrap();
        let encoded_key = ragnordb_storage::key::encode_row_key(&row_key).unwrap();
        let mut transaction = ragnordb_txn::Transaction::new(TxnId(91), Timestamp(100)).unwrap();
        transaction.buffer_delete(encoded_key).unwrap();

        let mut request_context = ragnordb_exec::TabletRequestContext::new(91).unwrap();
        request_context.set_gc_protection_lease_health(
            Some(Arc::new(AtomicBool::new(false))),
            Some(Arc::new(AtomicU64::new(0))),
            0,
            true,
        );

        assert!(matches!(
            services.commit_transaction(transaction, &mut request_context),
            Err(Error::ProposalUnavailable { reason })
                if reason.contains("history protection lease")
        ));
        assert_eq!(
            database
                .transaction_manager
                .lock()
                .unwrap()
                .last_allocated_timestamp(),
            previous_timestamp,
        );
    }

    /// Realistic bug caught: the timestamp oracle can block while the lease
    /// expires, so local commit must recheck after reservation and before the
    /// executor takes authoritative commit ownership.
    #[test]
    fn local_commit_rechecks_gc_lease_after_timestamp_reservation() {
        let mut database = LocalDatabase::new();
        let mut setup_session = SqlSession::with_client_id(93);
        database
            .execute_sql(
                &mut setup_session,
                "CREATE TABLE items (id INT PRIMARY KEY, value INT)",
            )
            .unwrap();

        let lease_healthy = Arc::new(AtomicBool::new(true));
        database.install_timestamp_allocator(
            LeaseFencingTimestampProvider {
                lease_healthy: Arc::clone(&lease_healthy),
            },
            Timestamp(1_000),
        );

        let row_key = ragnordb_storage::key::make_row_key(TableId(1), &[Value::Int(1)]).unwrap();
        let encoded_key = ragnordb_storage::key::encode_row_key(&row_key).unwrap();
        let encoded_row = ragnordb_common::encoding::encode_row(&ragnordb_common::codec::Row {
            values: vec![Value::Int(1), Value::Int(55)],
        })
        .unwrap();
        let mut transaction =
            ragnordb_txn::Transaction::new(TxnId(1_001), Timestamp(1_001)).unwrap();
        transaction.buffer_put(encoded_key, encoded_row).unwrap();

        let services = database.database_services();
        let mut request_context = ragnordb_exec::TabletRequestContext::new(93).unwrap();
        request_context.set_gc_protection_lease_health(
            Some(Arc::clone(&lease_healthy)),
            Some(Arc::new(AtomicU64::new(u64::MAX))),
            0,
            true,
        );

        assert!(matches!(
            services.commit_transaction(transaction, &mut request_context),
            Err(Error::ProposalUnavailable { reason })
                if reason.contains("history protection lease")
        ));
        assert!(!lease_healthy.load(Ordering::Acquire));

        let mut verify_session = SqlSession::with_client_id(94);
        let result = database
            .execute_sql(&mut verify_session, "SELECT value FROM items WHERE id = 1")
            .unwrap();
        let ExecutionResult::Query(result_set) = result else {
            panic!("SELECT did not return rows");
        };
        assert!(result_set.rows.is_empty());
    }

    /// Realistic bug caught: rollback must remain available as cleanup after
    /// history-dependent work is fenced by an expired aggregate lease.
    #[test]
    fn explicit_rollback_remains_available_with_an_unhealthy_gc_lease() {
        let database = LocalDatabase::new();
        let mut session = SqlSession::with_client_id(92);
        let mut executor = database
            .executor
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let mut transaction_manager = database
            .transaction_manager
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());

        session
            .execute_sql("BEGIN", &mut executor, &mut **transaction_manager)
            .unwrap();
        session
            .request_context_mut()
            .set_gc_protection_lease_health(
                Some(Arc::new(AtomicBool::new(false))),
                Some(Arc::new(AtomicU64::new(0))),
                0,
                true,
            );

        let result = session
            .execute_sql("ROLLBACK", &mut executor, &mut **transaction_manager)
            .unwrap();

        assert!(matches!(
            result,
            ExecutionResult::TransactionRolledBack { .. }
        ));
        assert!(!session.has_active_transaction());
    }

    #[test]
    fn a_panic_while_changing_the_executor_stops_database_work() {
        let mut database = LocalDatabase::new();
        let services = database.database_services();
        let executor = Arc::clone(&database.executor);
        let writer = std::thread::spawn(move || {
            let _executor = executor.write().unwrap();
            panic!("executor writer stopped halfway");
        });
        assert!(writer.join().is_err());

        let error = services
            .execute_sql(
                &mut SqlSession::with_client_id(95),
                "SHOW TABLES",
                None,
                None,
                std::time::Duration::from_secs(1),
            )
            .unwrap_err();
        assert!(matches!(error, Error::RecoveryRequired { .. }));
        assert!(!database.durability_gate().is_healthy());
        assert!(matches!(
            database.execute_sql(&mut SqlSession::with_client_id(96), "SHOW TABLES"),
            Err(Error::RecoveryRequired { .. })
        ));
    }
}
