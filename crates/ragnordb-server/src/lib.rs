pub mod admin;
mod bootstrap;
pub mod build_info;
pub mod config;
pub mod data_directory_lock;
pub mod database;
pub mod drain_jobs;
pub mod metrics;
pub mod multiraft_runtime;
pub mod node_lifecycle;
pub mod protocol;
pub(crate) mod replica_join;
pub mod replica_registry;
pub mod replicated_tablet;
pub mod rpc;
pub mod session;
mod snapshot_transport;
pub mod tasks;
pub mod transaction_lifecycle;

use admin::AdminState;
use build_info::BUILD_INFO;
use config::{NodeConfig, StatementLogging};
use data_directory_lock::DataDirectoryLock;
use database::{LocalDatabase, SharedDatabaseServices, SharedLocalDatabase};
use multiraft_runtime::{MetadataTimestampClient, MultiRaftRuntime};
use protocol::{error_response, execution_response, execution_stats, internal_error_response};
use ragnordb_common::protocol::{
    ClientRequestFrame, ClientRequestV2, StreamingResultFrame, encode_streaming_result_frame,
    read_client_frame, write_frame,
};
use ragnordb_common::{
    Error, Result as CommonResult,
    codec::Row,
    encoding::encode_row,
    ids::TxnId,
    memory::{MemoryCharge, MemoryUse, configure_node_memory, node_memory},
};
use ragnordb_exec::{QueryResultSink, SharedMetadataTableCreator};
use replicated_tablet::ReplicatedTabletHandle;
use session::Session;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::io::AsyncWriteExt;
use tokio::net::TcpListener;
use tokio::sync::{Semaphore, mpsc};
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
use tracing::{error, info, warn};
use transaction_lifecycle::{
    IntentCleanerProgress, LifecycleTabletGateway, TransactionRuntime, TransactionRuntimeConfig,
    clean_intents_once, run_gc_safe_point_loop, run_status_pruner_loop,
    run_transaction_heartbeat_loop,
};

const STREAMED_BATCH_COPIES: usize = 4;
const CHECKPOINT_POLL: Duration = Duration::from_secs(10);

#[derive(Debug)]
pub struct Server {
    config: NodeConfig,
}

impl Server {
    pub fn new(config: NodeConfig) -> Self {
        Self { config }
    }

    pub async fn start(&self) -> Result<(), Box<dyn std::error::Error>> {
        let max_connections = self.config.max_connections;
        let data_dir = self.config.data_dir.clone();
        let listen_addr = self.config.listen_addr;
        let admin_addr = self.config.admin_addr;
        let statement_timeout_ms = self.config.statement_timeout_ms;
        let shutdown_grace = Duration::from_millis(self.config.shutdown_grace_period_ms);
        let statement_logging = self.config.statement_logging;

        metrics::init_metrics();
        configure_node_memory(usize::try_from(self.config.memory_limit_bytes)?)?;

        info!(
            node_id = self.config.node_id.0,
            data_dir = %data_dir.display(),
            listen = %listen_addr,
            admin = %admin_addr,
            max_connections,
            ragnordb_version = BUILD_INFO.ragnordb_version,
            ragnordb_revision = BUILD_INFO.ragnordb_revision,
            raft_version = BUILD_INFO.raft_version,
            raft_revision = BUILD_INFO.raft_revision,
            wal_version = BUILD_INFO.wal_version,
            wal_revision = BUILD_INFO.wal_revision,
            bloom_version = BUILD_INFO.bloom_version,
            bloom_revision = BUILD_INFO.bloom_revision,
            feature_flags = BUILD_INFO.feature_flags,
            "node starting",
        );

        info!(
            cluster_id = self.config.cluster_id.as_deref().unwrap_or("single-node"),
            bootstrap = self.config.bootstrap,
            seed_nodes = self.config.seed_nodes.len(),
            "cluster configuration loaded",
        );

        tokio::fs::create_dir_all(&data_dir).await?;
        info!("data directory ready");

        let started_at = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|duration| duration.as_secs())
            .unwrap_or(0);

        let connection_semaphore = Arc::new(Semaphore::new(max_connections as usize));

        // recover the complete runtime before binding client facing listeners
        // no session can allocate identifiers or observe state while physical
        // WAL recovery, semantic replay, or allocator restoration is incomplete
        let replicated = self.config.cluster_id.is_some() && !self.config.seed_nodes.is_empty();
        let transaction_runtime_config = if replicated {
            Some(TransactionRuntimeConfig::from_environment(
                statement_timeout_ms,
            )?)
        } else {
            None
        };
        let (database, recovery_report, recovered_raft) = if replicated {
            // Acquire process ownership before touching any bootstrap or WAL
            // state. The same guard is transferred into LocalDatabase and held
            // for the entire live database lifetime.
            let data_directory_lock = DataDirectoryLock::acquire(&data_dir)?;

            let configurations =
                MultiRaftRuntime::recovery_configurations(&self.config, &data_directory_lock)?;

            let (database, report, recovered) = LocalDatabase::recover_shared_with_raft_with_lock(
                &data_dir,
                self.config.node_id,
                &configurations,
                data_directory_lock,
            )?;

            (database, report, Some(recovered))
        } else {
            let (database, report) = LocalDatabase::recover(&data_dir, self.config.node_id)?;
            (database, report, None)
        };
        let replicated_wal = replicated.then(|| database.wal_handle()).transpose()?;

        metrics::histogram_record(
            "ragnordb_recovery_duration_seconds",
            recovery_report.recovery_duration.as_secs_f64(),
        );
        metrics::counter_add(
            "ragnordb_recovery_records_replayed_total",
            recovery_report.records_scanned,
        );
        metrics::gauge_set(
            "ragnordb_wal_durable_lsn",
            recovery_report.next_lsn.as_u64() as f64,
        );

        let database = database.into_shared();
        let mut transaction_runtime = None;
        let replicated_runtime = match (replicated_wal, recovered_raft) {
            (Some(wal), Some(recovered)) => {
                let runtime = MultiRaftRuntime::start_from_shared_recovery(
                    &self.config,
                    wal,
                    database.clone(),
                    recovered,
                )?;
                database.lock().await.replace_commit_log(runtime.handle());
                database.lock().await.replace_catalog_log(runtime.handle());
                database
                    .lock()
                    .await
                    .replace_metadata_table_creator(runtime.metadata_table_creator());
                let transaction_services = Arc::new(TransactionRuntime::new(
                    self.config.node_id,
                    transaction_runtime_config.expect("replicated runtime has transaction config"),
                    runtime.metadata_handle(),
                    runtime.metadata_control(),
                )?);
                database.lock().await.replace_tablet_gateway(Arc::new(
                    LifecycleTabletGateway::new(
                        runtime.tablet_rpc_client(),
                        transaction_services.lifecycle.clone(),
                    ),
                ));
                transaction_runtime = Some(transaction_services);
                Some(runtime)
            }
            (None, None) => None,
            _ => unreachable!("replicated WAL and shared Raft recovery are created together"),
        };
        let replicated_handle = replicated_runtime.as_ref().map(MultiRaftRuntime::handle);
        if let Some(runtime) = replicated_runtime.as_ref() {
            let durable_frontier = runtime
                .metadata_handle()
                .state_snapshot()
                .timestamp_reserved_until();
            let allocator =
                MetadataTimestampClient::new(runtime.metadata_control(), Duration::from_secs(5));
            database
                .lock()
                .await
                .install_timestamp_allocator(allocator, durable_frontier);
        }
        let database_services = if let Some(transaction_runtime) = transaction_runtime.as_ref() {
            Some(
                database
                    .lock()
                    .await
                    .database_services_with_transaction_runtime(transaction_runtime.clone()),
            )
        } else {
            None
        };
        let metadata_creator = replicated_runtime
            .as_ref()
            .map(MultiRaftRuntime::metadata_table_creator);
        let multiraft_status = replicated_runtime
            .as_ref()
            .map(MultiRaftRuntime::host_status_handle);
        let node_lifecycle =
            replicated_runtime
                .as_ref()
                .map(|runtime| admin::NodeLifecycleAdminState {
                    node_id: self.config.node_id,
                    metadata: runtime.metadata_handle(),
                    control: runtime.metadata_control(),
                });
        let admin_state = Arc::new(AdminState {
            started_at,
            connection_semaphore: connection_semaphore.clone(),
            max_connections,
            durability_gate: database.lock().await.durability_gate(),
            database: database.clone(),
            replicated_tablet: replicated_handle.clone(),
            multiraft_status,
            node_lifecycle,
            transaction_runtime: transaction_runtime.clone(),
        });

        info!(
            segments_scanned = recovery_report.segments_scanned,
            records_scanned = recovery_report.records_scanned,
            corrupt_records_found = recovery_report.corrupt_records_found,
            truncated_bytes = recovery_report.truncated_bytes,
            next_lsn = recovery_report.next_lsn.as_u64(),
            clean_shutdown = recovery_report.clean_shutdown,
            recovery_skipped = recovery_report.recovery_skipped,
            "database recovery completed",
        );

        // Bind every required endpoint before starting background work. The node
        // must not report successful startup when either endpoint is unavailable.
        let admin_listener = TcpListener::bind(admin_addr).await?;
        let sql_listener = TcpListener::bind(listen_addr).await?;

        let admin_shutdown = CancellationToken::new();
        let server_shutdown = CancellationToken::new();
        let background_shutdown = CancellationToken::new();
        let admin_task_shutdown = admin_shutdown.clone();
        let mut connection_tasks = JoinSet::new();
        let mut background_tasks = JoinSet::new();
        let mut shutdown_signal = Box::pin(wait_for_shutdown_signal());

        if let (Some(transaction_runtime), Some(replicated_runtime)) =
            (transaction_runtime.clone(), replicated_runtime.as_ref())
        {
            let heartbeat_shutdown = background_shutdown.clone();
            let heartbeat_gateway = replicated_runtime.tablet_rpc_client();
            let heartbeat_runtime = transaction_runtime.clone();
            background_tasks.spawn(async move {
                if let Err(error) = run_transaction_heartbeat_loop(
                    heartbeat_runtime,
                    heartbeat_gateway,
                    heartbeat_shutdown,
                )
                .await
                {
                    warn!(error = %error, "transaction heartbeat loop stopped with an error");
                }
            });

            let gc_shutdown = background_shutdown.clone();
            let gc_runtime = transaction_runtime.clone();
            background_tasks.spawn(async move {
                if let Err(error) = run_gc_safe_point_loop(gc_runtime, gc_shutdown).await {
                    warn!(error = %error, "MVCC GC safe-point loop stopped with an error");
                }
            });

            background_tasks.spawn(
                replicated_runtime
                    .tablet_splitter()
                    .run(background_shutdown.clone()),
            );

            background_tasks.spawn(run_status_pruner_loop(
                transaction_runtime.clone(),
                replicated_runtime.tablet_rpc_client(),
                replicated_runtime.host_status_handle(),
                background_shutdown.clone(),
            ));

            let cleaner_shutdown = background_shutdown.clone();
            let cleaner_gateway = replicated_runtime.tablet_rpc_client();
            let cleaner_progress =
                Arc::new(std::sync::Mutex::new(IntentCleanerProgress::default()));
            let cleaner_schedule =
                tasks::IntentCleanerSchedule::new(transaction_runtime.config.cleaner_interval)?;
            let cleaner_policy = transaction_runtime.config.cleaner_policy;
            background_tasks.spawn(async move {
                let callback_shutdown = cleaner_shutdown.clone();
                if let Err(error) =
                    tasks::run_intent_cleaner_loop(cleaner_schedule, cleaner_shutdown, move || {
                        let gateway = cleaner_gateway.clone();
                        let progress = cleaner_progress.clone();
                        let shutdown = callback_shutdown.clone();
                        async move {
                            tokio::task::spawn_blocking(move || {
                                let mut progress = progress
                                    .lock()
                                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                                clean_intents_once(
                                    &gateway,
                                    &mut progress,
                                    cleaner_policy,
                                    &shutdown,
                                )
                            })
                            .await
                            .map_err(|error| {
                                Error::Configuration(format!(
                                    "intent cleaner worker failed: {error}"
                                ))
                            })?
                        }
                    })
                    .await
                {
                    warn!(error = %error, "intent cleaner loop stopped with an error");
                }
            });
        }

        let checkpoint_shutdown = background_shutdown.clone();
        let checkpoint_database = database.clone();
        background_tasks.spawn(async move {
            let mut ticker = tokio::time::interval(CHECKPOINT_POLL);
            loop {
                tokio::select! {
                    _ = checkpoint_shutdown.cancelled() => return,
                    _ = ticker.tick() => {
                        if let Err(error) =
                            LocalDatabase::checkpoint_if_due(&checkpoint_database).await
                        {
                            warn!(error = %error, "database checkpoint failed");
                        }
                    }
                }
            }
        });

        let admin_task = tokio::spawn(async move {
            admin::serve_admin(admin_listener, admin_state, admin_task_shutdown).await
        });

        info!(listen = %listen_addr, "listening (SQL protocol)");

        loop {
            tokio::select! {
                result = sql_listener.accept() => {
                    match result {
                        Ok((stream, address)) => {
                            let semaphore = connection_semaphore.clone();

                            match semaphore.try_acquire_owned() {
                                Ok(permit) => {
                                    metrics::counter_inc(
                                        "RagnorDB_connections_accepted_total"
                                    );

                                    let active_connections =
                                        max_connections as usize
                                            - connection_semaphore.available_permits();

                                    metrics::gauge_set(
                                        "RagnorDB_connections_active",
                                        active_connections as f64,
                                    );

                                    info!(
                                        from = %address,
                                        active_connections,
                                        "accepted connection"
                                    );

                                    let connection_semaphore =
                                        connection_semaphore.clone();

                                    let connection_database = database.clone();
                                    let connection_database_services = database_services.clone();
                                    let connection_replicated = replicated_handle.clone();
                                    let connection_metadata_creator = metadata_creator.clone();

                                    let connection_shutdown = server_shutdown.clone();

                                    connection_tasks.spawn(async move {
                                        if let Err(connection_error) =
                                            handle_connection_with_policy(
                                                stream,
                                                connection_database,
                                                connection_database_services,
                                                connection_replicated,
                                                connection_metadata_creator,
                                                connection_shutdown,
                                                statement_timeout_ms,
                                                statement_logging,
                                            )
                                            .await
                                        {
                                            warn!(
                                                from = %address,
                                                error = %connection_error,
                                                "connection error"
                                            );
                                        }

                                        drop(permit);

                                        let active_connections =
                                            max_connections as usize
                                                - connection_semaphore
                                                    .available_permits();

                                        metrics::gauge_set(
                                            "RagnorDB_connections_active",
                                            active_connections as f64,
                                        );

                                        info!(
                                            from = %address,
                                            "connection closed"
                                        );
                                    });
                                }

                                Err(_) => {
                                    warn!(
                                        from = %address,
                                        max = max_connections,
                                        "connection limit reached; rejecting client"
                                    );

                                    let response = error_response(
                                        "CONNECTION_LIMIT",
                                        &format!(
                                            "server has reached its configured \
                                             max connection count \
                                             ({max_connections})"
                                        ),
                                        true,
                                    );

                                    let mut stream = stream;
                                    let _ = write_frame(&mut stream, &response).await;
                                }
                            }
                        }

                        Err(accept_error) => {
                            error!(
                                error = %accept_error,
                                "SQL connection accept error"
                            );

                            tokio::time::sleep(
                                std::time::Duration::from_millis(100),
                            )
                            .await;
                        }
                    }
                }

                signal = &mut shutdown_signal => {
                    info!(signal, "received shutdown signal; draining server");
                    server_shutdown.cancel();
                    admin_shutdown.cancel();
                    break;
                }
            }
        }

        let drain_connections = async {
            while let Some(join_result) = connection_tasks.join_next().await {
                if let Err(join_error) = join_result {
                    warn!(error = %join_error, "connection task failed while draining");
                }
            }
        };

        if tokio::time::timeout(shutdown_grace, drain_connections)
            .await
            .is_err()
        {
            warn!(
                grace_period_ms = shutdown_grace.as_millis(),
                "connection drain deadline expired; aborting remaining tasks"
            );
            connection_tasks.abort_all();
            while connection_tasks.join_next().await.is_some() {}
        }

        // Maintenance remains available while SQL requests drain. Once client
        // work has stopped, cancel these bounded loops and wait for their
        // in-flight operations before releasing the Raft and WAL owners.
        background_shutdown.cancel();
        while let Some(join_result) = background_tasks.join_next().await {
            if let Err(join_error) = join_result {
                warn!(error = %join_error, "transaction maintenance task failed during shutdown");
            }
        }

        match admin_task.await {
            Ok(Ok(())) => {}

            Ok(Err(admin_error)) => {
                return Err(admin_error);
            }

            Err(join_error) => {
                return Err(Box::new(join_error));
            }
        }

        // Client work has drained, so the Ready owner can stop before A-WAL's
        // clean-shutdown witness is published. No background tick may append a
        // later Raft record beyond that witness.
        drop(replicated_handle);
        drop(replicated_runtime);

        let shutdown_database = database.clone().lock_owned().await;
        tokio::task::spawn_blocking(move || {
            let mut database = shutdown_database;
            database.shutdown()
        })
        .await??;

        info!("goodbye");
        Ok(())
    }
}

/// Tracks the explicit SQL transaction whose read-history pin is owned by a
/// client connection. Connection teardown drops the scoped owner, while a
/// transaction already registered for recovery keeps its protection.
struct ConnectionGcProtectionOwnership {
    runtime: Option<Arc<TransactionRuntime>>,
    transaction_id: Option<TxnId>,
}

impl ConnectionGcProtectionOwnership {
    fn new(runtime: Option<Arc<TransactionRuntime>>) -> Self {
        Self {
            runtime,
            transaction_id: None,
        }
    }

    fn update(&mut self, transaction_id: Option<TxnId>) {
        if self.transaction_id == transaction_id {
            return;
        }

        self.release_current();
        self.transaction_id = transaction_id;
    }

    fn release_current(&mut self) {
        if let (Some(runtime), Some(transaction_id)) =
            (self.runtime.as_ref(), self.transaction_id.take())
        {
            drop(runtime.gc_protection_ownership(transaction_id));
        }
    }
}

impl Drop for ConnectionGcProtectionOwnership {
    fn drop(&mut self) {
        self.release_current();
    }
}

/// Handle one framed SQL client connection.
///
/// Each connection owns one server session and processes at most one statement
/// at a time. Single-node compatibility connections use the serialized local
/// runtime; distributed connections use the split `DatabaseServices` owner.
///
/// The compatibility database mutex is released before the response is written
/// so a slow client cannot block SQL execution for every other connection.
pub async fn handle_connection(
    stream: tokio::net::TcpStream,
    database: SharedLocalDatabase,
) -> Result<(), Box<dyn std::error::Error>> {
    handle_connection_with_policy(
        stream,
        database,
        None,
        None,
        None,
        CancellationToken::new(),
        30_000,
        StatementLogging::MetadataOnly,
    )
    .await
}

enum StreamingEvent {
    Start {
        columns: Vec<String>,
        read_ts: u64,
    },
    Batch {
        rows: Vec<Vec<u8>>,
        byte_count: u32,
        memory: MemoryCharge,
    },
}

struct ChannelQuerySink {
    sender: mpsc::Sender<StreamingEvent>,
    cancelled: Arc<AtomicBool>,
    deadline: Instant,
    max_rows: usize,
    max_bytes: usize,
}

impl ChannelQuerySink {
    fn send(&self, mut event: StreamingEvent) -> CommonResult<()> {
        loop {
            if self.cancelled.load(Ordering::Acquire) || Instant::now() >= self.deadline {
                return Err(Error::StatementTimeout {
                    timeout_ms: self
                        .deadline
                        .saturating_duration_since(Instant::now())
                        .as_millis() as u64,
                });
            }
            match self.sender.try_send(event) {
                Ok(()) => return Ok(()),
                Err(mpsc::error::TrySendError::Full(returned)) => {
                    event = returned;
                    std::thread::sleep(Duration::from_millis(2));
                }
                Err(mpsc::error::TrySendError::Closed(_)) => {
                    return Err(Error::ProposalUnavailable {
                        reason: "streaming client disconnected".to_string(),
                    });
                }
            }
        }
    }
}

impl QueryResultSink for ChannelQuerySink {
    fn start(
        &mut self,
        columns: Vec<ragnordb_exec::ResultColumn>,
        read_ts: ragnordb_common::ids::Timestamp,
    ) -> CommonResult<()> {
        self.send(StreamingEvent::Start {
            columns: columns.into_iter().map(|column| column.name).collect(),
            read_ts: read_ts.0,
        })
    }

    fn push_batch(&mut self, rows: Vec<Row>) -> CommonResult<()> {
        if rows.is_empty() || rows.len() > self.max_rows {
            return Err(Error::InvalidArgument(
                "streaming sink received an invalid row batch size".to_string(),
            ));
        }
        let encoded_rows = rows
            .iter()
            .map(encode_row)
            .collect::<CommonResult<Vec<_>>>()?;
        let byte_count = encoded_rows.iter().map(Vec::len).sum::<usize>();
        if byte_count > self.max_bytes {
            return Err(Error::InvalidArgument(
                "streaming sink received an oversized row batch".to_string(),
            ));
        }
        let memory = node_memory().charge(MemoryUse::Query);
        memory.try_grow(byte_count * STREAMED_BATCH_COPIES)?;
        self.send(StreamingEvent::Batch {
            memory,
            rows: encoded_rows,
            byte_count: u32::try_from(byte_count).unwrap_or(u32::MAX),
        })
    }

    fn cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire) || Instant::now() >= self.deadline
    }
}

/// Encodes and publishes one complete streaming frame before its deadline.
///
/// Encoding errors are reported as InvalidData before touching the socket.
/// Any write or flush error is returned to the connection owner, which must
/// close the connection because a partial frame may already have been sent.
async fn write_streaming_frame_until<W>(
    writer: &mut W,
    frame: &StreamingResultFrame,
    deadline: Instant,
) -> std::io::Result<()>
where
    W: tokio::io::AsyncWrite + Unpin,
{
    if Instant::now() >= deadline {
        return Err(std::io::Error::new(
            std::io::ErrorKind::TimedOut,
            "streaming statement deadline elapsed before frame encoding",
        ));
    }

    let encoded = encode_streaming_result_frame(frame).map_err(|error| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("streaming result frame encoding failed: {error}"),
        )
    })?;

    let remaining = deadline.saturating_duration_since(Instant::now());
    if remaining.is_zero() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::TimedOut,
            "streaming statement deadline elapsed before frame write",
        ));
    }

    match tokio::time::timeout(remaining, async {
        writer.write_all(&encoded).await?;
        writer.flush().await
    })
    .await
    {
        Ok(write_result) => write_result,
        Err(_) => Err(std::io::Error::new(
            std::io::ErrorKind::TimedOut,
            "streaming frame write exceeded its deadline",
        )),
    }
}

async fn client_disconnected(reader: &mut tokio::net::tcp::OwnedReadHalf) {
    if matches!(reader.peek(&mut [0]).await, Ok(1..)) {
        std::future::pending::<()>().await;
    }
}

async fn finish_unless_disconnected<T>(
    mut work: tokio::task::JoinHandle<T>,
    reader: &mut tokio::net::tcp::OwnedReadHalf,
    cancelled: &AtomicBool,
    read_only: bool,
) -> std::result::Result<T, tokio::task::JoinError> {
    tokio::select! {
        finished = &mut work => return finished,
        _ = client_disconnected(reader), if read_only => {
            cancelled.store(true, Ordering::Release);
        }
    }
    work.await
}

/// Publishes queued result events in order and returns only rows whose complete
/// frames were successfully written. Any failure cancels and drops the producer
/// channel so no later page or terminal-success frame can be published.
async fn write_streaming_events<W>(
    writer: &mut W,
    disconnected: impl Future<Output = ()>,
    mut receiver: mpsc::Receiver<StreamingEvent>,
    shutdown: &CancellationToken,
    cancelled: Arc<AtomicBool>,
    deadline: Instant,
) -> std::io::Result<u64>
where
    W: tokio::io::AsyncWrite + Unpin,
{
    let mut rows_emitted = 0_u64;
    tokio::pin!(disconnected);

    loop {
        let event = tokio::select! {
            _ = &mut disconnected => {
                cancelled.store(true, Ordering::Release);
                return Err(std::io::ErrorKind::ConnectionReset.into());
            }
            _ = shutdown.cancelled() => {
                cancelled.store(true, Ordering::Release);
                return Ok(rows_emitted);
            }
            event = receiver.recv() => event,
        };

        let Some(event) = event else {
            return Ok(rows_emitted);
        };

        let (frame, rows_in_frame, _memory) = match event {
            StreamingEvent::Start { columns, read_ts } => (
                StreamingResultFrame::ResultStart { columns, read_ts },
                0,
                None,
            ),
            StreamingEvent::Batch {
                rows,
                byte_count,
                memory,
            } => {
                let row_count = rows.len() as u32;
                (
                    StreamingResultFrame::RowBatch {
                        rows,
                        row_count,
                        byte_count,
                    },
                    u64::from(row_count),
                    Some(memory),
                )
            }
        };

        if let Err(error) = write_streaming_frame_until(writer, &frame, deadline).await {
            cancelled.store(true, Ordering::Release);
            return Err(error);
        }

        // A row is emitted only after its entire frame and flush succeeded.
        rows_emitted = rows_emitted.saturating_add(rows_in_frame);
    }
}

#[allow(clippy::too_many_arguments)]
async fn handle_streaming_request(
    database: SharedLocalDatabase,
    database_services: Option<SharedDatabaseServices>,
    session: &mut Session,
    reader: &mut tokio::net::tcp::OwnedReadHalf,
    writer: &mut tokio::net::tcp::OwnedWriteHalf,
    shutdown: &CancellationToken,
    statement: String,
    root_request_sequence: Option<u64>,
    statement_timeout_ms: u64,
    statement_deadline: Instant,
    cancelled: Arc<AtomicBool>,
    max_rows: u32,
    max_bytes: u32,
) -> Result<(), Box<dyn std::error::Error>> {
    let tokio_deadline = tokio::time::Instant::from_std(statement_deadline);
    let database_guard = if database_services.is_none() {
        match tokio::time::timeout_at(tokio_deadline, database.lock_owned()).await {
            Ok(guard) => Some(guard),
            Err(_) => {
                write_streaming_frame_until(
                    writer,
                    &streaming_error_frame(
                        &Error::StatementTimeout {
                            timeout_ms: statement_timeout_ms,
                        },
                        0,
                    ),
                    statement_deadline,
                )
                .await?;
                return Ok(());
            }
        }
    } else {
        None
    };
    let statement_permit = if let Some(services) = database_services.as_ref() {
        let remaining = statement_deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            write_streaming_frame_until(
                writer,
                &streaming_error_frame(
                    &Error::StatementTimeout {
                        timeout_ms: statement_timeout_ms,
                    },
                    0,
                ),
                statement_deadline,
            )
            .await?;
            return Ok(());
        }

        match services.acquire_statement(remaining).await {
            Ok(permit) => Some(permit),
            Err(error) => {
                write_streaming_frame_until(
                    writer,
                    &streaming_error_frame(&error, 0),
                    statement_deadline,
                )
                .await?;
                return Ok(());
            }
        }
    } else {
        None
    };
    // Admission bounds CPU-side setup only; the blocking worker must not hold
    // this permit while it waits on tablet/Raft completion.
    drop(statement_permit);
    if shutdown.is_cancelled() {
        cancelled.store(true, Ordering::Release);
        return Ok(());
    }

    let (sender, receiver) = mpsc::channel(2);
    let producer_cancelled = Arc::clone(&cancelled);
    let mut sql_session = std::mem::take(&mut session.sql);
    if let Some(root_sequence) = root_request_sequence {
        sql_session.set_client_request_identity_with_ack(
            session.client_id(),
            session
                .v2_session_epoch()
                .ok_or(Error::ClientSessionExpired { session_epoch: 0 })?,
            root_sequence,
            session.acknowledged_through(),
        )?;
    }
    sql_session.set_tablet_request_deadline(
        statement_deadline,
        Arc::clone(&cancelled),
        statement_timeout_ms,
    )?;
    let producer = if let Some(services) = database_services {
        tokio::task::spawn_blocking(move || {
            let mut sink = ChannelQuerySink {
                sender,
                cancelled: producer_cancelled,
                deadline: statement_deadline,
                max_rows: max_rows as usize,
                max_bytes: max_bytes as usize,
            };
            let result = services.execute_sql_streaming(
                &mut sql_session,
                &statement,
                &mut sink,
                max_rows as usize,
                max_bytes as usize,
            );
            (sql_session, result)
        })
    } else {
        let database_guard =
            database_guard.expect("compatibility path acquired its database guard");
        tokio::task::spawn_blocking(move || {
            let mut sink = ChannelQuerySink {
                sender,
                cancelled: producer_cancelled,
                deadline: statement_deadline,
                max_rows: max_rows as usize,
                max_bytes: max_bytes as usize,
            };
            let mut database = database_guard;
            let result = database.execute_sql_streaming(
                &mut sql_session,
                &statement,
                &mut sink,
                max_rows as usize,
                max_bytes as usize,
            );
            (sql_session, result)
        })
    };

    let stream_write = write_streaming_events(
        writer,
        client_disconnected(reader),
        receiver,
        shutdown,
        cancelled,
        statement_deadline,
    )
    .await;

    // Always join the producer and restore its SQL session before returning a
    // transport error to the connection owner.
    let (returned_session, execution) = producer.await?;
    session.sql = returned_session;

    // Propagating this error exits the connection handler. In particular, a
    // possibly partial frame is never followed by another frame or ResultEnd.
    let rows_emitted = stream_write?;

    if shutdown.is_cancelled() {
        return Ok(());
    }

    match execution {
        Ok(_) => {
            write_streaming_frame_until(
                writer,
                &StreamingResultFrame::ResultEnd {
                    row_count: rows_emitted,
                },
                statement_deadline,
            )
            .await?;
        }
        Err(error) => {
            write_streaming_frame_until(
                writer,
                &streaming_error_frame(&error, rows_emitted),
                statement_deadline,
            )
            .await?;
        }
    }

    Ok(())
}

fn streaming_error_frame(error: &Error, rows_emitted: u64) -> StreamingResultFrame {
    let (code, retryable) = match error {
        Error::DistributedScanFailed { retryable, .. } => ("DISTRIBUTED_SCAN_FAILED", *retryable),
        Error::StatementTimeout { .. } => ("STATEMENT_TIMEOUT", true),
        Error::UnsupportedSql(_) => ("UNSUPPORTED_SQL", false),
        Error::SqlParse(_) => ("SQL_PARSE_ERROR", false),
        Error::SchemaMismatch(_) => ("SCHEMA_MISMATCH", false),
        Error::InvalidArgument(_) => ("INVALID_ARGUMENT", false),
        _ => ("STREAM_ERROR", false),
    };
    StreamingResultFrame::ResultError {
        code: code.to_string(),
        message: error.to_string(),
        retryable,
        rows_emitted,
    }
}

// Keep the compatibility database and split distributed services explicit at
// this boundary: hiding either owner in a broad connection context would make
// it easy to reacquire the node-global mutex around distributed execution.
#[allow(clippy::too_many_arguments)]
async fn handle_connection_with_policy(
    stream: tokio::net::TcpStream,
    database: SharedLocalDatabase,
    database_services: Option<SharedDatabaseServices>,
    replicated_tablet: Option<Arc<ReplicatedTabletHandle>>,
    metadata_creator: Option<SharedMetadataTableCreator>,
    shutdown: CancellationToken,
    statement_timeout_ms: u64,
    statement_logging: StatementLogging,
) -> Result<(), Box<dyn std::error::Error>> {
    stream.set_nodelay(true)?;
    let (mut reader, mut writer) = stream.into_split();
    let protection_runtime = database_services
        .as_ref()
        .and_then(|services| services.gc_protection_runtime());
    let mut connection_gc_protection = ConnectionGcProtectionOwnership::new(protection_runtime);
    let mut session = Session::new();
    session.statement_timeout_ms = statement_timeout_ms;
    let request_memory = node_memory().charge(MemoryUse::Request);

    loop {
        request_memory.release();
        session.sql.release_statement_memory();
        let transaction_expires_at = session.sql.transaction_expires_at();
        let request_frame = tokio::select! {
            _ = shutdown.cancelled() => break,
            _ = async {
                match transaction_expires_at {
                    Some(expiry) => tokio::time::sleep_until(expiry.into()).await,
                    None => std::future::pending().await,
                }
            } => {
                metrics::counter_inc("ragnordb_txn_idle_expired_total");
                break;
            }
            frame = read_client_frame(&mut reader, &request_memory) => match frame {
                Ok(frame) => Ok(frame),
                Err(error) => match error.downcast::<Error>() {
                    Ok(error) => Err(internal_error_response(&error)),
                    Err(_) => break,
                },
            },
        };
        let request_frame = match request_frame {
            Ok(frame) => frame,
            Err(response) => {
                write_frame(&mut writer, &response).await?;
                continue;
            }
        };

        let prepared = match request_frame {
            ClientRequestFrame::V1(sql) => Ok((sql, None, None)),
            ClientRequestFrame::V2(request) => {
                prepare_v2_request(request, &mut session, metadata_creator.as_ref())
                    .map(|(sql, sequence)| (sql, sequence, None))
            }
            ClientRequestFrame::V2Streaming(request) => {
                let stream_limits = Some((request.max_rows_per_batch, request.max_bytes_per_batch));
                let request = ClientRequestV2 {
                    protocol_version: request.protocol_version,
                    client_id: request.client_id,
                    client_session_epoch: request.client_session_epoch,
                    request_sequence: request.request_sequence,
                    acknowledged_through: request.acknowledged_through,
                    statement_timeout_ms: request.statement_timeout_ms,
                    sql: request.sql,
                };
                prepare_v2_request(request, &mut session, metadata_creator.as_ref())
                    .map(|(sql, sequence)| (sql, sequence, stream_limits))
            }
        };
        let (sql, root_request_sequence, streaming_limits) = match prepared {
            Ok(value) => value,
            Err(error) => {
                write_frame(&mut writer, &internal_error_response(&error)).await?;
                continue;
            }
        };
        let statement_timeout_ms = session.statement_timeout_ms;
        let statement_timeout = Duration::from_millis(statement_timeout_ms);
        let statement_deadline = Instant::now()
            .checked_add(statement_timeout)
            .ok_or("statement deadline overflowed")?;
        let statement_cancelled = Arc::new(AtomicBool::new(false));

        let trimmed = sql.trim().to_string();

        // Allocate the identity before parsing so leading SQL comments or
        // equivalent parser syntax cannot accidentally fall back to the local
        // catalog path. Non-CREATE statements simply carry and ignore this
        // optional identity at the executor boundary.
        let metadata_request_id = if replicated_tablet.is_some() {
            Some(match root_request_sequence {
                Some(sequence) => session.metadata_request_id_for_sequence(sequence)?,
                None => session.next_metadata_request_id()?,
            })
        } else {
            None
        };
        let metadata_logical_request_id =
            metadata_request_id
                .as_ref()
                .map(|request_id| ragnordb_common::ids::ClientRequestId {
                    client_id: session.client_id(),
                    session_epoch: session.v2_session_epoch().unwrap_or(1),
                    request_sequence: request_id.sequence,
                });

        metrics::counter_inc("RagnorDB_requests_received_total");
        let _sql_request_timer =
            metrics::HistogramTimer::start("ragnordb_sql_request_to_execution_complete_seconds");

        log_statement(statement_logging, session.session_id.0, &trimmed);

        if let Some((max_rows, max_bytes)) = streaming_limits {
            let stream_timeout_ms = session.statement_timeout_ms;
            handle_streaming_request(
                database.clone(),
                database_services.clone(),
                &mut session,
                &mut reader,
                &mut writer,
                &shutdown,
                trimmed,
                root_request_sequence,
                stream_timeout_ms,
                statement_deadline,
                Arc::clone(&statement_cancelled),
                max_rows,
                max_bytes,
            )
            .await?;
            continue;
        }

        let point_result = match &database_services {
            Some(services) => {
                let client_id = session.client_id();
                let read = services
                    .point_read(
                        &mut session.sql,
                        &trimmed,
                        client_id,
                        statement_deadline,
                        statement_timeout_ms,
                    )
                    .await;
                if read.is_some() {
                    read
                } else {
                    services
                        .point_mutation(
                            &mut session.sql,
                            &trimmed,
                            client_id,
                            statement_deadline,
                            statement_timeout_ms,
                        )
                        .await
                }
            }
            _ => None,
        };

        // Latest reads are served only after an exact no-op has committed and
        // applied on the current leader. This check happens before database
        // admission so the Ready owner never waits on the SQL state mutex.
        let read_barrier_error =
            if point_result.is_none() && metadata_creator.is_none() && is_latest_read(&trimmed) {
                if let Some(replicated) = replicated_tablet.clone() {
                    let remaining = statement_deadline.saturating_duration_since(Instant::now());
                    if remaining.is_zero() {
                        Some(Error::StatementTimeout {
                            timeout_ms: statement_timeout_ms,
                        })
                    } else {
                        tokio::task::spawn_blocking(move || replicated.read_barrier(remaining))
                            .await?
                            .err()
                    }
                } else {
                    None
                }
            } else {
                None
            };

        // One root deadline covers admission and all foreground SQL work. If a
        // mutation may already have crossed its durability boundary, executor
        // paths preserve an unknown outcome when the remaining budget expires.
        // Synchronous SQL and fsync execute on the blocking pool so Tokio
        // workers remain available to network tasks.
        let execution = if let Some(result) = point_result {
            Ok(result)
        } else if let Some(error) = read_barrier_error {
            Err(error)
        } else if let Some(services) = database_services.clone() {
            let remaining = statement_deadline.saturating_duration_since(Instant::now());
            let admission = if remaining.is_zero() {
                Err(Error::StatementTimeout {
                    timeout_ms: statement_timeout_ms,
                })
            } else {
                services.acquire_statement(remaining).await
            };

            match admission {
                Ok(statement_permit) if !shutdown.is_cancelled() => {
                    let mut sql_session = std::mem::take(&mut session.sql);
                    if let Some(root_sequence) = root_request_sequence {
                        sql_session.set_client_request_identity_with_ack(
                            session.client_id(),
                            session.v2_session_epoch().ok_or(
                                ragnordb_common::Error::ClientSessionExpired { session_epoch: 0 },
                            )?,
                            root_sequence,
                            session.acknowledged_through(),
                        )?;
                    }
                    sql_session.set_tablet_request_deadline(
                        statement_deadline,
                        Arc::clone(&statement_cancelled),
                        statement_timeout_ms,
                    )?;
                    // Release CPU admission before entering the blocking RPC/Raft wait.
                    drop(statement_permit);
                    let started = Instant::now();
                    let statement = trimmed.clone();
                    let (returned_session, result) = finish_unless_disconnected(
                        tokio::task::spawn_blocking(move || {
                            let result = match sql_session.remaining_tablet_request_timeout() {
                                Ok(metadata_timeout) => services.execute_sql(
                                    &mut sql_session,
                                    &statement,
                                    metadata_request_id,
                                    metadata_logical_request_id,
                                    metadata_timeout,
                                ),
                                Err(error) => Err(error),
                            };
                            (sql_session, result)
                        }),
                        &mut reader,
                        &statement_cancelled,
                        is_latest_read(&trimmed),
                    )
                    .await?;
                    session.sql = returned_session;
                    metrics::histogram_record(
                        "ragnordb_statement_execution_seconds",
                        started.elapsed().as_secs_f64(),
                    );
                    if metrics::wal_status_due() {
                        let status = database.lock().await.status();
                        metrics::gauge_set("ragnordb_wal_durable_lsn", status.durable_lsn as f64);
                        metrics::gauge_set(
                            "ragnordb_wal_retained_bytes",
                            status.wal_retained_bytes as f64,
                        );
                        metrics::histogram_record(
                            "ragnordb_wal_append_latency_seconds",
                            status.wal_last_append_nanos as f64 / 1_000_000_000.0,
                        );
                        metrics::histogram_record(
                            "ragnordb_wal_sync_latency_seconds",
                            status.wal_last_sync_nanos as f64 / 1_000_000_000.0,
                        );
                        metrics::gauge_set(
                            "ragnordb_wal_oldest_retention_pin",
                            status.oldest_retention_pin_lsn.unwrap_or(0) as f64,
                        );
                    }
                    result
                }
                Ok(_) => Err(Error::Configuration(
                    "database statement service is shutting down".to_string(),
                )),
                Err(error) => Err(error),
            }
        } else {
            match tokio::time::timeout_at(
                tokio::time::Instant::from_std(statement_deadline),
                database.clone().lock_owned(),
            )
            .await
            {
                Ok(database_guard) if !shutdown.is_cancelled() => {
                    let mut sql_session = std::mem::take(&mut session.sql);
                    if let Some(root_sequence) = root_request_sequence {
                        sql_session.set_client_request_identity_with_ack(
                            session.client_id(),
                            session.v2_session_epoch().ok_or(
                                ragnordb_common::Error::ClientSessionExpired { session_epoch: 0 },
                            )?,
                            root_sequence,
                            session.acknowledged_through(),
                        )?;
                    }
                    sql_session.set_tablet_request_deadline(
                        statement_deadline,
                        Arc::clone(&statement_cancelled),
                        statement_timeout_ms,
                    )?;
                    let started = Instant::now();
                    let statement = trimmed.clone();
                    let (returned_session, result, status) = finish_unless_disconnected(
                        tokio::task::spawn_blocking(move || {
                            let mut database = database_guard;
                            let result = match sql_session.remaining_tablet_request_timeout() {
                                Ok(metadata_timeout) => database
                                    .execute_sql_with_metadata_request_and_identity(
                                        &mut sql_session,
                                        &statement,
                                        metadata_request_id,
                                        metadata_logical_request_id,
                                        metadata_timeout,
                                    ),
                                Err(error) => Err(error),
                            };
                            let status = database.status();
                            (sql_session, result, status)
                        }),
                        &mut reader,
                        &statement_cancelled,
                        is_latest_read(&trimmed),
                    )
                    .await?;
                    session.sql = returned_session;
                    metrics::histogram_record(
                        "ragnordb_statement_execution_seconds",
                        started.elapsed().as_secs_f64(),
                    );
                    metrics::gauge_set("ragnordb_wal_durable_lsn", status.durable_lsn as f64);
                    metrics::gauge_set(
                        "ragnordb_wal_retained_bytes",
                        status.wal_retained_bytes as f64,
                    );
                    metrics::histogram_record(
                        "ragnordb_wal_append_latency_seconds",
                        status.wal_last_append_nanos as f64 / 1_000_000_000.0,
                    );
                    metrics::histogram_record(
                        "ragnordb_wal_sync_latency_seconds",
                        status.wal_last_sync_nanos as f64 / 1_000_000_000.0,
                    );
                    metrics::gauge_set(
                        "ragnordb_wal_oldest_retention_pin",
                        status.oldest_retention_pin_lsn.unwrap_or(0) as f64,
                    );
                    result
                }
                Ok(_) => break,
                Err(_) => Err(ragnordb_common::Error::StatementTimeout {
                    timeout_ms: session.statement_timeout_ms,
                }),
            }
        };

        connection_gc_protection.update(session.current_transaction_id());

        let response = match execution {
            Ok(result) => {
                match &result {
                    ragnordb_exec::ExecutionResult::TransactionCommitted { .. } => {
                        metrics::counter_inc("ragnordb_txn_commits_total");
                    }
                    ragnordb_exec::ExecutionResult::TransactionRolledBack { .. } => {
                        metrics::counter_inc("ragnordb_txn_aborts_total");
                    }
                    _ => {}
                }
                let stats = execution_stats(&result);

                metrics::counter_inc("RagnorDB_requests_success_total");

                if stats.rows_read > 0 {
                    metrics::counter_add("RagnorDB_response_rows_read_total", stats.rows_read);
                }

                if stats.rows_written > 0 {
                    metrics::counter_add(
                        "RagnorDB_response_rows_written_total",
                        stats.rows_written,
                    );
                }

                execution_response(&result)
            }

            Err(execution_error) => {
                if matches!(
                    execution_error,
                    ragnordb_common::Error::CommitOutcomeUnknown { .. }
                ) {
                    metrics::counter_inc("ragnordb_txn_commit_unknown_total");
                }
                metrics::counter_inc("RagnorDB_requests_error_total");

                warn!(
                    session_id = session.session_id.0,
                    error = %execution_error,
                    "SQL execution failed"
                );

                internal_error_response(&execution_error)
            }
        };

        // No database guard is held while awaiting network I/O.
        write_frame(&mut writer, &response).await?;
    }

    if let Some(transaction_id) = session.current_transaction_id() {
        info!(
            session_id = session.session_id.0,
            transaction_id = transaction_id.0,
            "connection closed with an active transaction; discarding buffered writes"
        );
    }

    Ok(())
}

fn prepare_v2_request(
    request: ClientRequestV2,
    session: &mut Session,
    metadata_creator: Option<&SharedMetadataTableCreator>,
) -> ragnordb_common::Result<(String, Option<u64>)> {
    if let Some(creator) = metadata_creator
        && let Some(active_epoch) = creator.active_client_session_epoch(request.client_id)?
        && request.client_session_epoch < active_epoch
    {
        return Err(ragnordb_common::Error::ClientSessionExpired {
            session_epoch: request.client_session_epoch,
        });
    }
    if let Some(creator) = metadata_creator
        && !session.v2_metadata_registered()
    {
        let registration_request_id = session.metadata_registration_request_id(
            request.client_id,
            request.client_session_epoch,
            request.request_sequence,
        )?;
        let registered_epoch = creator.register_client(
            registration_request_id,
            request.client_id,
            request.client_session_epoch,
            Duration::from_millis(request.statement_timeout_ms),
        )?;
        if registered_epoch != request.client_session_epoch {
            return Err(ragnordb_common::Error::ClientSessionExpired {
                session_epoch: request.client_session_epoch,
            });
        }
        session.mark_v2_metadata_registered();
    }
    session.accept_v2_request(
        request.client_id,
        request.client_session_epoch,
        request.request_sequence,
        request.acknowledged_through,
        request.statement_timeout_ms,
    )?;
    Ok((request.sql, Some(request.request_sequence)))
}

fn log_statement(policy: StatementLogging, session_id: u64, statement: &str) {
    let operation = statement.split_whitespace().next().unwrap_or("empty");

    match policy {
        StatementLogging::Off => {}
        StatementLogging::MetadataOnly => info!(
            session_id,
            operation,
            statement_bytes = statement.len(),
            "received SQL"
        ),
        StatementLogging::Redacted => info!(
            session_id,
            operation,
            statement_bytes = statement.len(),
            statement = "<redacted>",
            "received SQL"
        ),
        StatementLogging::Full => {
            info!(session_id, statement = %statement, "received SQL");
        }
    }
}

fn is_latest_read(statement: &str) -> bool {
    statement
        .split_whitespace()
        .next()
        .is_some_and(|operation| {
            operation.eq_ignore_ascii_case("SELECT") || operation.eq_ignore_ascii_case("WITH")
        })
}

async fn wait_for_shutdown_signal() -> &'static str {
    #[cfg(unix)]
    {
        let mut terminate =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                .expect("installing the SIGTERM handler must succeed");

        tokio::select! {
            result = tokio::signal::ctrl_c() => {
                let _ = result;
                "SIGINT"
            }
            _ = terminate.recv() => "SIGTERM",
        }
    }

    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
        "interrupt"
    }
}

#[cfg(test)]
mod operational_tests {
    use super::*;
    use ragnordb_common::protocol::{
        ClientRequestV2, ClientRequestV2Streaming, encode_client_request_v2,
        encode_client_request_v2_streaming, read_frame, read_streaming_result_frame,
    };
    use tokio::io::AsyncWriteExt;

    use std::{
        pin::Pin,
        task::{Context, Poll},
    };

    /// Test writer that accepts a limited prefix, then simulates a broken socket.
    struct FailAfterBytes {
        remaining: usize,
        write_calls: usize,
    }

    impl tokio::io::AsyncWrite for FailAfterBytes {
        fn poll_write(
            mut self: Pin<&mut Self>,
            _context: &mut Context<'_>,
            bytes: &[u8],
        ) -> Poll<std::io::Result<usize>> {
            self.write_calls += 1;

            if self.remaining == 0 {
                return Poll::Ready(Err(std::io::Error::new(
                    std::io::ErrorKind::BrokenPipe,
                    "injected client disconnect",
                )));
            }

            let written = bytes.len().min(self.remaining);
            self.remaining -= written;
            Poll::Ready(Ok(written))
        }

        fn poll_flush(
            self: Pin<&mut Self>,
            _context: &mut Context<'_>,
        ) -> Poll<std::io::Result<()>> {
            Poll::Ready(Ok(()))
        }

        fn poll_shutdown(
            self: Pin<&mut Self>,
            _context: &mut Context<'_>,
        ) -> Poll<std::io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }
    /// Realistic bug caught:
    ///
    /// A configured statement timeout could remain passive session metadata,
    /// allowing a request queued behind another database owner to wait forever.
    /// The response must also prove execution never started by remaining safely
    /// retryable instead of reporting an uncertain commit.
    #[tokio::test]
    async fn statement_deadline_rejects_before_database_admission() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let database = LocalDatabase::shared();
        let held_database_owner = database.lock().await;
        let handler_database = database.clone();

        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            handle_connection_with_policy(
                stream,
                handler_database,
                None,
                None,
                None,
                CancellationToken::new(),
                20,
                StatementLogging::Off,
            )
            .await
            .unwrap();
        });

        let mut client = tokio::net::TcpStream::connect(address).await.unwrap();
        let sql = b"SELECT 1";
        client
            .write_all(&(sql.len() as u32).to_le_bytes())
            .await
            .unwrap();
        client.write_all(sql).await.unwrap();
        client.flush().await.unwrap();

        let response = read_frame(&mut client).await.unwrap();
        let response: serde_json::Value = serde_json::from_str(&response).unwrap();

        assert_eq!(response["error"]["code"], "STATEMENT_TIMEOUT");
        assert_eq!(response["error"]["retryable"], true);

        drop(client);
        drop(held_database_owner);
        server.await.unwrap();
    }

    /// Realistic bug caught:
    ///
    /// A V2 client envelope could be parsed successfully but silently fall
    /// back to the legacy session path, losing the client session identity
    /// before SQL execution. This exercises the actual TCP handler boundary.
    #[tokio::test]
    async fn v2_client_frame_executes_through_the_session_boundary() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let database = LocalDatabase::shared();
        let handler_database = database.clone();

        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            handle_connection_with_policy(
                stream,
                handler_database,
                None,
                None,
                None,
                CancellationToken::new(),
                1_000,
                StatementLogging::Off,
            )
            .await
            .unwrap();
        });

        let mut client = tokio::net::TcpStream::connect(address).await.unwrap();
        let request = ClientRequestV2 {
            protocol_version: 2,
            client_id: 0x1234,
            client_session_epoch: 7,
            request_sequence: 1,
            acknowledged_through: None,
            statement_timeout_ms: 1_000,
            sql: "BEGIN".to_string(),
        };
        client
            .write_all(&encode_client_request_v2(&request).unwrap())
            .await
            .unwrap();
        client.flush().await.unwrap();

        let response: serde_json::Value =
            serde_json::from_str(&read_frame(&mut client).await.unwrap()).unwrap();
        assert_eq!(response["ok"], true, "V2 response: {response}");
        assert!(
            response["result"]["transaction_id"].is_number(),
            "V2 response: {response}"
        );

        drop(client);
        server.await.unwrap();
    }

    /// Realistic bug caught: a streaming request could be accepted by the
    /// common protocol but silently fall back to one materialized JSON result,
    /// losing the fixed-snapshot start/end framing and bounded batch contract.
    #[tokio::test]
    async fn v2_streaming_request_emits_start_batch_and_end_frames() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let database = LocalDatabase::shared();
        let handler_database = database.clone();

        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            handle_connection_with_policy(
                stream,
                handler_database,
                None,
                None,
                None,
                CancellationToken::new(),
                1_000,
                StatementLogging::Off,
            )
            .await
            .unwrap();
        });

        let mut client = tokio::net::TcpStream::connect(address).await.unwrap();
        for sql in [
            "CREATE TABLE streamed (id INT PRIMARY KEY)",
            "INSERT INTO streamed (id) VALUES (1)",
        ] {
            let bytes = sql.as_bytes();
            client
                .write_all(&(bytes.len() as u32).to_le_bytes())
                .await
                .unwrap();
            client.write_all(bytes).await.unwrap();
            client.flush().await.unwrap();
            let response: serde_json::Value =
                serde_json::from_str(&read_frame(&mut client).await.unwrap()).unwrap();
            assert_eq!(response["ok"], true, "setup response: {response}");
        }
        for (request_sequence, sql) in [
            (1, "SELECT id FROM streamed"),
            (2, "SELECT COUNT(*) FROM streamed"),
        ] {
            let request = ClientRequestV2Streaming {
                protocol_version: 2,
                client_id: 0x2345,
                client_session_epoch: 1,
                request_sequence,
                acknowledged_through: None,
                statement_timeout_ms: 1_000,
                sql: sql.to_string(),
                max_rows_per_batch: 8,
                max_bytes_per_batch: 1024,
            };
            client
                .write_all(&encode_client_request_v2_streaming(&request).unwrap())
                .await
                .unwrap();
            client.flush().await.unwrap();

            let start = read_streaming_result_frame(&mut client).await.unwrap();
            assert!(matches!(
                start,
                StreamingResultFrame::ResultStart { read_ts, .. } if read_ts > 0
            ));
            let end = loop {
                match read_streaming_result_frame(&mut client).await.unwrap() {
                    StreamingResultFrame::ResultEnd { row_count } => break row_count,
                    StreamingResultFrame::RowBatch { .. } => {}
                    other => panic!("unexpected streaming frame: {other:?}"),
                }
            };
            assert_eq!(end, 1);
        }

        drop(client);
        server.await.unwrap();
    }

    /// Realistic bug caught: a disconnected slow client could leave the
    /// blocking SQL producer parked forever on a full result queue, retaining
    /// the database owner and all scan state. Cancellation must wake it.
    #[tokio::test]
    async fn streaming_sink_cancellation_releases_a_full_queue() {
        let (sender, _receiver) = tokio::sync::mpsc::channel(1);
        let cancelled = Arc::new(AtomicBool::new(false));
        let mut sink = ChannelQuerySink {
            sender,
            cancelled: cancelled.clone(),
            deadline: Instant::now() + Duration::from_secs(1),
            max_rows: 1,
            max_bytes: 128,
        };
        sink.start(Vec::new(), ragnordb_common::ids::Timestamp(1))
            .unwrap();
        let producer = tokio::task::spawn_blocking(move || {
            sink.push_batch(vec![Row {
                values: vec![ragnordb_common::codec::Value::Int(1)],
            }])
        });
        tokio::time::sleep(Duration::from_millis(10)).await;
        cancelled.store(true, Ordering::Release);
        assert!(producer.await.unwrap().is_err());
    }

    #[tokio::test]
    async fn immediate_stream_write_failure_cancels_backpressured_producer() {
        let (sender, receiver) = mpsc::channel(1);
        assert!(
            sender
                .try_send(StreamingEvent::Start {
                    columns: Vec::new(),
                    read_ts: 1,
                })
                .is_ok()
        );

        let cancelled = Arc::new(AtomicBool::new(false));
        let producer_cancelled = cancelled.clone();
        let producer = tokio::task::spawn_blocking(move || {
            let mut sink = ChannelQuerySink {
                sender,
                cancelled: producer_cancelled,
                deadline: Instant::now() + Duration::from_secs(2),
                max_rows: 1,
                max_bytes: 128,
            };
            let make_row = || Row {
                values: vec![ragnordb_common::codec::Value::Int(1)],
            };

            // The second push remains blocked if the first one occupies the queue.
            sink.push_batch(vec![make_row()])?;
            sink.push_batch(vec![make_row()])
        });

        let shutdown = CancellationToken::new();
        let mut writer = FailAfterBytes {
            remaining: 0,
            write_calls: 0,
        };

        let result = write_streaming_events(
            &mut writer,
            std::future::pending(),
            receiver,
            &shutdown,
            cancelled.clone(),
            Instant::now() + Duration::from_secs(1),
        )
        .await;

        assert!(matches!(
            result,
            Err(ref error) if error.kind() == std::io::ErrorKind::BrokenPipe
        ));
        assert!(cancelled.load(Ordering::Acquire));
        assert!(producer.await.unwrap().is_err());
    }

    #[tokio::test]
    async fn partial_stream_frame_write_returns_error_without_continuing() {
        let (sender, receiver) = mpsc::channel(1);
        assert!(
            sender
                .try_send(StreamingEvent::Batch {
                    rows: vec![vec![1, 2, 3]],
                    byte_count: 3,
                    memory: node_memory().charge(MemoryUse::Query),
                })
                .is_ok()
        );

        let cancelled = Arc::new(AtomicBool::new(false));
        let shutdown = CancellationToken::new();
        let mut writer = FailAfterBytes {
            remaining: 1,
            write_calls: 0,
        };

        let result = write_streaming_events(
            &mut writer,
            std::future::pending(),
            receiver,
            &shutdown,
            cancelled.clone(),
            Instant::now() + Duration::from_secs(1),
        )
        .await;

        assert!(matches!(
            result,
            Err(ref error) if error.kind() == std::io::ErrorKind::BrokenPipe
        ));
        assert_eq!(writer.write_calls, 2);
        assert!(cancelled.load(Ordering::Acquire));
    }

    #[tokio::test]
    async fn oversized_json_row_batch_is_rejected_before_socket_write() {
        let (sender, receiver) = mpsc::channel(1);
        let payload_len = ragnordb_common::protocol::MAX_FRAME_SIZE / 4 + 1;

        // JSON renders each 255 as three digits plus a separator. This payload
        // stays under the existing streaming payload cap but expands beyond the
        // existing JSON frame-body limit.
        assert!(payload_len <= ragnordb_common::protocol::MAX_STREAMING_BATCH_BYTES as usize);
        assert!(
            sender
                .try_send(StreamingEvent::Batch {
                    rows: vec![vec![u8::MAX; payload_len]],
                    byte_count: payload_len as u32,
                    memory: node_memory().charge(MemoryUse::Query),
                })
                .is_ok()
        );

        let cancelled = Arc::new(AtomicBool::new(false));
        let shutdown = CancellationToken::new();
        let mut writer = FailAfterBytes {
            remaining: usize::MAX,
            write_calls: 0,
        };

        let result = write_streaming_events(
            &mut writer,
            std::future::pending(),
            receiver,
            &shutdown,
            cancelled.clone(),
            Instant::now() + Duration::from_secs(2),
        )
        .await;

        assert!(matches!(
            result,
            Err(ref error) if error.kind() == std::io::ErrorKind::InvalidData
        ));
        assert_eq!(writer.write_calls, 0);
        assert!(cancelled.load(Ordering::Acquire));
    }

    async fn connected_pair() -> (tokio::net::TcpStream, tokio::net::TcpStream) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = tokio::net::TcpStream::connect(listener.local_addr().unwrap());
        let (client, accepted) = tokio::join!(client, listener.accept());
        (client.unwrap(), accepted.unwrap().0)
    }

    #[tokio::test]
    async fn disconnect_stops_a_stream_that_has_nothing_to_write() {
        let (client, server) = connected_pair().await;
        let (mut reader, mut writer) = server.into_split();
        let (_producer, receiver) = mpsc::channel(2);
        let cancelled = Arc::new(AtomicBool::new(false));
        let shutdown = CancellationToken::new();
        drop(client);

        let result = write_streaming_events(
            &mut writer,
            client_disconnected(&mut reader),
            receiver,
            &shutdown,
            cancelled.clone(),
            Instant::now() + Duration::from_secs(30),
        );
        let result = tokio::time::timeout(Duration::from_secs(5), result).await;

        assert_eq!(
            result.unwrap().unwrap_err().kind(),
            std::io::ErrorKind::ConnectionReset
        );
        assert!(cancelled.load(Ordering::Acquire));
    }

    #[tokio::test]
    async fn disconnect_cancels_reads_but_not_writes_or_pipelined_requests() {
        for (read_only, pipelined, expected) in [
            (true, false, true),
            (false, false, false),
            (true, true, false),
        ] {
            let (mut client, server) = connected_pair().await;
            let (mut reader, _writer) = server.into_split();
            if pipelined {
                client.write_all(b"next").await.unwrap();
            }
            drop(client);
            let cancelled = Arc::new(AtomicBool::new(false));
            let observed = Arc::clone(&cancelled);
            let work = tokio::task::spawn_blocking(move || {
                let deadline = Instant::now() + Duration::from_millis(500);
                while Instant::now() < deadline && !observed.load(Ordering::Acquire) {
                    std::thread::sleep(Duration::from_millis(5));
                }
                observed.load(Ordering::Acquire)
            });
            let stopped = finish_unless_disconnected(work, &mut reader, &cancelled, read_only)
                .await
                .unwrap();
            assert_eq!(stopped, expected);
        }
    }

    #[tokio::test]
    async fn stalled_final_frame_ends_at_the_statement_deadline() {
        let (mut writer, _unread) = tokio::io::duplex(8);
        let result = write_streaming_frame_until(
            &mut writer,
            &StreamingResultFrame::ResultEnd { row_count: 1 },
            Instant::now() + Duration::from_millis(100),
        );
        let result = tokio::time::timeout(Duration::from_secs(5), result).await;

        assert_eq!(
            result.unwrap().unwrap_err().kind(),
            std::io::ErrorKind::TimedOut
        );
    }
}
