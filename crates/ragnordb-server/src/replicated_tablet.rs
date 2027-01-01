//! Production Ready owner for one replicated tablet Raft group.
//!
//! The physical MultiRaft scheduler owns cross-group fairness. This module
//! owns the tablet group's reactor boundary: SQL, snapshot, and Ready state
//! transitions remain serialized here while the scheduler interacts through
//! bounded, non-blocking mailboxes.

mod admission;
mod completion;
mod handle;
mod mailbox;
mod owner;
mod proxy;
mod reactor;
mod read;
mod snapshot;
mod status;

use admission::*;
use completion::*;
pub use handle::*;
pub(crate) use mailbox::*;
use owner::*;
pub(crate) use proxy::*;
pub use reactor::*;
pub(crate) use read::*;
use snapshot::*;
use status::*;

use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    sync::{
        Arc, Mutex, OnceLock, RwLock,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
        mpsc::{self, Receiver, SyncSender},
    },
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use raft::{
    core::{
        node::LeadershipTransferStatus,
        read_index::{ReadIndexError, ReadState},
        ready::Ready,
    },
    entry::EntryPayload,
    message::{Envelope, Message},
    traits::{log_store::LogStore, stable_store::StableStore},
    types::{ConfChange, ConfState, HardState, LogIndex, SnapshotMetadata},
};

use ragnordb_catalog::{CatalogLogExtent, CatalogLogRecord, DurableCatalogLog};
use ragnordb_common::{
    Error, Result,
    codec::{TxnStatusRecord, WriteKind},
    command_codec::{
        CachedTabletCommandOutcome, MAX_TABLET_COMMAND_BATCH_BYTES,
        MAX_TABLET_COMMAND_BATCH_COMMANDS, NoopCommand, SingleShardCommitCommand, TabletCommand,
        TabletCommandBatchEnvelope, TabletCommandEnvelope, WriteEntry,
    },
    disk::NodeDisk,
    durability::DurabilityGate,
    encoding::{decode_row, encode_row},
    ids::{RaftGroupId, ReplicaId, RequestId, TableId, TabletId, Timestamp, TxnId},
    raft_bootstrap::RaftGroupBootstrap,
    rpc_codec::{
        TabletCommandRequest, TabletOutcomeQueryRequest, TabletPointInspectionRequest,
        TabletPointReadInspection, TabletReadRequest, TabletScanBatch, TabletScanIntent,
        TabletScanRequest, TabletScanRow, TabletTransactionStatusRequest,
    },
};
use ragnordb_multiraft::{
    bootstrap::{FileBootstrapStore, load_durable_group_bootstrap},
    host::{
        HostedGroupError, HostedGroupTurn, HostedRaftGroup, MultiRaftGroupStatus, MultiRaftRole,
        MultiRaftTurnBudget, RaftMessageEnvelope, classify_ready_error,
    },
    proposal::{ProposalCompletion, ProposalRegistry, ProposalTicket},
    replica_startup::{
        bootstrap_joining_tablet_replica, bootstrap_tablet_replica, persist_split_seed,
        recover_joining_tablet_replica, recover_tablet_replica,
    },
    runtime::{AppliedRaftFrontier, RaftReadyLoop, ReadyLoopError, classify_ready_messages},
    snapshot::{
        PreparedIncomingTabletSnapshotInstall, SnapshotWorkController, SnapshotWorkError,
        SnapshotWorkKind, TabletSnapshotIntegrationError, TabletSnapshotTransfer,
        generate_tablet_snapshot_from_ready_loop, install_incoming_tablet_snapshot,
        persist_tablet_snapshot_boundary_via_ready_loop,
        prepare_incoming_tablet_snapshot_with_memtable_budget, raft_metadata_for_tablet,
        raft_pointer_for_tablet,
    },
    storage::{
        codec::{RaftReplicaIdentity, RaftSnapshotPointerRecord},
        persistence::{NodeRaftWalHandle, RaftWal},
        recovery::RecoveredRaftStorage,
    },
    tablet_apply::{
        CommittedTabletCommandDisposition, CommittedTabletCommandEntry, TabletCommandApplier,
    },
    transport::GroupRaftTransport,
};

use prost::Message as ProstMessage;
use ragnordb_storage::wal::{
    DurableCommitLog, DurableWalExtent, RagnorDbWalAdapter, SingleNodeTxnCommit, WalMutation,
};
use ragnordb_storage::{
    key::{decode_row_key, encode_row_key},
    mvcc::{InMemoryMvcc, MemtableMvcc, MvccStorage},
};
use ragnordb_tablet::{
    command::{TabletCommandApplyError, TabletCommandApplyOutcome},
    snapshot::{
        AppliedTabletFrontier, FileTabletSnapshotStore, TabletSnapshotConfState,
        TabletSnapshotImage, TabletSnapshotInstallTarget, TabletSnapshotPointer,
        generate_table_snapshot,
    },
};
use tracing::warn;
use wal::{io::directory::FsSegmentDirectory, lsn::Lsn, wal::WalHandle};

use crate::{
    config::NodeConfig,
    database::SharedLocalDatabase,
    snapshot_transport::{GroupSnapshotEndpoint, ReceivedTabletSnapshot},
};

pub(crate) const TABLET_RAFT_GROUP_ID: RaftGroupId = RaftGroupId(1);
const DISK_WRITES_PER_BYTE: u64 = 3;
const TABLE_SNAPSHOT_MIN_BYTES: u64 = 16 * 1024 * 1024;
const TABLET_ID: TabletId = TabletId(1);
const TABLE_ID: TableId = TableId(1);
pub(crate) const INITIAL_TABLET_EPOCH: u64 = 1;
const ELECTION_TIMEOUT_TICKS: u64 = 10;
const HEARTBEAT_INTERVAL_TICKS: u64 = 3;
const CHANNEL_CAPACITY: usize = 1_024;
const TABLET_CONTROL_BUDGET: usize = 64;
const TABLET_REQUEST_BUDGET: usize = 64;
const REACTOR_REGISTRATION_CAPACITY: usize = 256;
const REACTOR_TURN_GROUP_BUDGET: usize = 32;
const INTERNAL_BARRIER_CLIENT_NAMESPACE: u64 = 0x5241_474e_4f52_4442;
const READ_INDEX_CONTEXT_NAMESPACE: u64 = 0x5241_474e_4944_5801;
const READ_INDEX_FALLBACK_GRACE: Duration = Duration::from_millis(5);
const MAX_READ_INDEX_IN_FLIGHT: usize = 4;
const READ_INDEX_RESEND_INTERVAL: Duration = Duration::from_millis(50);
/// Do not spend an additional wait interval on a command whose deadline is
/// already close. Batches are formed from work already queued in this owner
/// turn, so the normal path remains immediate at low load.
const TABLET_BATCH_DEADLINE_GRACE: Duration = Duration::from_millis(1);
/// Batch formation never waits for a future request. This bound additionally
/// limits time spent inspecting already-queued compatible requests in one
/// owner turn when the queue is continuously busy.
const TABLET_BATCH_MAX_DELAY: Duration = Duration::from_millis(1);

fn protobuf_varint_len(mut value: usize) -> usize {
    let mut length = 1;
    while value >= 0x80 {
        value >>= 7;
        length += 1;
    }
    length
}

/// Bound the number of caller reply channels retained while one coalesced
/// ReadIndex request waits for quorum or its fallback barrier.
const MAX_PENDING_READ_BARRIER_WAITERS: usize = 1_024;

/// Identity that must remain consistent across the Raft Ready owner and the
/// tablet snapshot contract. Keeping these values together prevents a reactor
/// for a metadata-created tablet from accidentally publishing legacy group
/// identifiers in proposals, snapshots, or replicated SQL storage.
#[derive(Clone)]
struct TabletRuntimeIdentity {
    target: TabletSnapshotInstallTarget,
    fence_floor: Option<FenceFloorSource>,
    /// Whether follower apply must materialize a derived SQL mirror. Metadata
    /// tablets are authoritative in their Raft state machine and are read via
    /// the gateway, so they deliberately set this to false.
    sql_mirror_enabled: bool,
}

impl TabletRuntimeIdentity {
    #[cfg(test)]
    fn new(target: TabletSnapshotInstallTarget) -> Self {
        Self {
            target,
            fence_floor: None,
            sql_mirror_enabled: true,
        }
    }

    fn with_sql_mirror(
        target: TabletSnapshotInstallTarget,
        sql_mirror_enabled: bool,
        fence_floor: Option<FenceFloorSource>,
    ) -> Self {
        Self {
            target,
            fence_floor,
            sql_mirror_enabled,
        }
    }
}

type FenceFloor = Arc<OnceLock<Timestamp>>;

pub(crate) struct FenceFloorRequest {
    floor: FenceFloor,
    wake: ReactorWake,
    identity: RaftReplicaIdentity,
}

#[derive(Clone)]
struct FenceFloorSource {
    requests: mpsc::Sender<FenceFloorRequest>,
    wake: ReactorWake,
    identity: RaftReplicaIdentity,
    pending: Arc<Mutex<Option<(u64, FenceFloor)>>>,
}

impl FenceFloorSource {
    fn poll(&self, term: u64) -> Option<Timestamp> {
        let mut pending = self
            .pending
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if pending.as_ref().is_none_or(|(asked, _)| *asked != term) {
            let floor = Arc::new(OnceLock::new());
            let _ = self.requests.send(FenceFloorRequest {
                floor: floor.clone(),
                wake: self.wake.clone(),
                identity: self.identity,
            });
            *pending = Some((term, floor));
        }
        pending.as_ref().and_then(|(_, floor)| floor.get().copied())
    }
}

pub(crate) fn run_fence_floor_worker(
    requests: Receiver<FenceFloorRequest>,
    allocate: impl Fn() -> Result<Timestamp>,
) {
    while let Ok(first) = requests.recv() {
        let mut batch = vec![first];
        batch.extend(requests.try_iter());
        loop {
            batch.retain(|request| Arc::strong_count(&request.floor) > 1);
            if batch.is_empty() {
                break;
            }
            match allocate() {
                Ok(floor) => {
                    for request in batch {
                        let _ = request.floor.set(floor);
                        request.wake.wake_group(request.identity);
                    }
                    break;
                }
                Err(error) => {
                    tracing::debug!(error = %error, "tablet fence floor is not available yet");
                    thread::sleep(Duration::from_millis(20));
                }
            }
        }
    }
}

type LocalWal = WalHandle<FsSegmentDirectory, ()>;
type Completion = ProposalCompletion<TabletCommandApplyOutcome, TabletCommandApplyError>;

/// Point-in-time routing state published without exposing the Ready owner.
#[derive(Debug, Clone, Default)]
pub struct ReplicatedTabletStatus {
    pub role: Option<MultiRaftRole>,
    /// Current Raft election timeout in logical ticks. The host scheduler uses
    /// this published value for follower and candidate deadlines so wall-clock
    /// parking never changes the Raft core's abstract timing contract.
    pub current_election_timeout_ticks: u64,
    pub leader_replica_id: Option<u64>,
    pub term: u64,
    pub commit_index: u64,
    pub last_log_index: u64,
    pub applied_index: u64,
    pub applied_term: u64,
    pub snapshot_index: u64,
    pub tablet_epoch: u64,
    pub absorbed_index: u64,
    pub snapshot_term: u64,
    pub uncommitted_bytes: usize,
    pub replication_inflight_bytes: usize,
    /// Per-replica replication-window occupancy, sampled with the Raft frontier.
    pub replica_inflight_bytes: Vec<(u64, usize)>,
    /// Sampled retained tablet state, populated only when Stage 3.5 diagnostics
    /// are enabled for a short profiling run.
    pub tablet_state_diagnostics: Option<ragnordb_tablet::command::TabletStateDiagnostics>,
    /// Wall-clock timestamp for the latest state-growth sample.
    pub state_diagnostics_sample_unix_nanos: Option<u64>,
    /// Locally admitted client proposals that still await a terminal outcome.
    pub pending_proposals: usize,
    pub apply_backlog_entries: usize,
    pub apply_backlog_bytes: usize,
    pub apply_backlog_age_ms: u64,
    pub apply_backlog_generations: usize,
    pub serving_leader: bool,
    pub runtime_error: Option<String>,
    /// Whether the local replica is present in the latest durable ConfState.
    /// `None` means no Ready-owned membership has been published yet, so
    /// lifecycle destruction must wait rather than infer removal from
    /// metadata placement alone.
    pub replica_in_conf_state: Option<bool>,
    pub conf_state_version: Option<u64>,
    pub joining: bool,
    pub voters: Vec<u64>,
    pub learners: Vec<u64>,
    pub outgoing_voters: Vec<u64>,
    pub replica_match_indices: Vec<(u64, u64)>,
    pub pending_conf_change_index: Option<u64>,
    pub last_conf_change: Option<(u64, u64)>,
    pub last_removed_replica: Option<(u64, u64, u64, u64)>,
    /// Reactor assignment published with the same status snapshot as the
    /// Raft frontier. A replacement lifetime must use a newer generation.
    pub reactor_id: usize,
    pub owner_generation: u64,
    /// True while an incoming or locally generated snapshot still owns a
    /// persistence boundary. Promotion must wait for this to clear.
    pub snapshot_install_pending: bool,
}

/// Durable catalog-cache boundary owned by the Ready reactor.
///
/// Catalog cache publication is part of applying a committed catalog entry,
/// not a SQL-side follow-up. Any uncertain cache append therefore fences the
/// same node-wide durability gate used by database and Raft WAL ownership.
trait CatalogCacheWriter: Send + Sync {
    fn append_catalog_update(&self, update: &CatalogLogRecord) -> Result<CatalogLogExtent>;
}

struct FencedCatalogCache {
    adapter: RagnorDbWalAdapter<FsSegmentDirectory, ()>,
    durability_gate: DurabilityGate,
}

impl CatalogCacheWriter for FencedCatalogCache {
    fn append_catalog_update(&self, update: &CatalogLogRecord) -> Result<CatalogLogExtent> {
        let result = self.adapter.append_catalog_update(update);
        if let Err(error) = &result {
            self.durability_gate.observe_error(error);
        }
        result
    }
}

/// Lifecycle guard for the background Ready owner and its cloneable SQL handle.
pub struct ReplicatedTabletRuntime {
    handle: Arc<ReplicatedTabletHandle>,
    identity: RaftReplicaIdentity,
    host_control: ByteBoundedSender<RaftHostControl>,
    shutdown: Arc<AtomicBool>,
    _reactors: Arc<FixedReactorSet>,
}

impl ReplicatedTabletRuntime {
    pub(crate) fn hosted_group(&self) -> ReplicatedTabletGroupProxy {
        ReplicatedTabletGroupProxy {
            identity: self.identity,
            control: self.host_control.clone(),
            status: self.handle.status.clone(),
            pending: None,
        }
    }

    /// Resolve the bootstrap authority used to construct the existing M4
    /// tablet as the first group hosted by the M5 MultiRaft node.
    ///
    /// Static seed membership is used only for a genuinely new group. If WAL
    /// state for this group already exists without its durable bootstrap,
    /// startup fails closed rather than silently recreating membership.
    pub(crate) fn resolve_tablet_bootstrap(
        config: &NodeConfig,
        recovered: &RecoveredRaftStorage,
    ) -> Result<RaftGroupBootstrap> {
        let store =
            FileBootstrapStore::open(config.data_dir.join("raft-bootstrap")).map_err(|source| {
                Error::RecoveryFailed {
                    reason: source.to_string(),
                }
            })?;

        if let Some(bootstrap) = load_durable_group_bootstrap(&store, TABLET_RAFT_GROUP_ID)
            .map_err(|source| Error::RecoveryFailed {
                reason: source.to_string(),
            })?
        {
            return Ok(bootstrap);
        }

        let recovered_group_exists = recovered
            .replicas()
            .any(|(identity, _)| identity.raft_group_id == TABLET_RAFT_GROUP_ID);

        if recovered_group_exists {
            return Err(Error::RecoveryFailed {
                reason: format!(
                    "Raft WAL contains group {} state but its \
                     durable bootstrap is missing; refusing \
                     static membership reconstruction",
                    TABLET_RAFT_GROUP_ID.0,
                ),
            });
        }

        if !config.bootstrap {
            return Err(Error::Configuration(format!(
                "Raft group {} has no durable bootstrap and \
                 bootstrap=false",
                TABLET_RAFT_GROUP_ID.0,
            )));
        }

        requested_bootstrap(config)
    }

    #[allow(clippy::needless_borrow, clippy::too_many_arguments)]
    pub(crate) fn start_hosted_from_shared_recovery(
        config: &NodeConfig,
        wal: LocalWal,
        database: SharedLocalDatabase,
        bootstrap: RaftGroupBootstrap,
        group_wal: NodeRaftWalHandle<LocalWal>,
        transport: GroupRaftTransport,
        snapshot_store: Arc<FileTabletSnapshotStore>,
        snapshot_work: SnapshotWorkController,
        snapshot_endpoint: GroupSnapshotEndpoint,
        recovered: &RecoveredRaftStorage,
        start_gate: Arc<AtomicBool>,
        reactors: Arc<FixedReactorSet>,
        memtable_budget: ragnordb_storage::lsm::NodeMemtableBudget,
    ) -> Result<Self> {
        let cluster_id = config.cluster_id.clone().ok_or_else(|| {
            Error::Configuration("replicated tablet runtime requires cluster_id".to_string())
        })?;
        let target = TabletSnapshotInstallTarget {
            cluster_id,
            raft_group_id: TABLET_RAFT_GROUP_ID,
            replica_id: ReplicaId(1),
            tablet_id: TABLET_ID,
            table_id: TABLE_ID,
            tablet_epoch: INITIAL_TABLET_EPOCH,
        };
        Self::start_hosted_tablet_from_shared_recovery(
            config,
            wal,
            database,
            bootstrap,
            target,
            group_wal,
            transport,
            snapshot_store,
            snapshot_work,
            snapshot_endpoint,
            recovered,
            start_gate,
            reactors,
            true,
            None,
            memtable_budget,
        )
    }

    /// Start a tablet reactor-owned group whose identity comes from metadata rather than
    /// the legacy Milestone 4 constants. The bootstrap and snapshot target
    /// are checked together so a Raft group cannot be paired with another
    /// tablet's state machine or snapshot files.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn start_hosted_tablet_from_shared_recovery(
        config: &NodeConfig,
        wal: LocalWal,
        database: SharedLocalDatabase,
        bootstrap: RaftGroupBootstrap,
        target: TabletSnapshotInstallTarget,
        group_wal: NodeRaftWalHandle<LocalWal>,
        transport: GroupRaftTransport,
        snapshot_store: Arc<FileTabletSnapshotStore>,
        snapshot_work: SnapshotWorkController,
        snapshot_endpoint: GroupSnapshotEndpoint,
        recovered: &RecoveredRaftStorage,
        start_gate: Arc<AtomicBool>,
        reactors: Arc<FixedReactorSet>,
        install_sql_mirror: bool,
        provided_durability_gate: Option<DurabilityGate>,
        memtable_budget: ragnordb_storage::lsm::NodeMemtableBudget,
    ) -> Result<Self> {
        let cluster_id = config.cluster_id.clone().ok_or_else(|| {
            Error::Configuration("replicated tablet runtime requires cluster_id".to_string())
        })?;

        if target.cluster_id != cluster_id {
            return Err(Error::RecoveryFailed {
                reason: format!(
                    "tablet snapshot target belongs to cluster {}, \
                     configured cluster is {}",
                    target.cluster_id, cluster_id,
                ),
            });
        }

        if bootstrap.cluster_id != cluster_id || bootstrap.raft_group_id != target.raft_group_id {
            return Err(Error::RecoveryFailed {
                reason: format!(
                    "tablet bootstrap identity ({}, {}) does not match target ({}, {})",
                    bootstrap.cluster_id,
                    bootstrap.raft_group_id.0,
                    target.cluster_id,
                    target.raft_group_id.0,
                ),
            });
        }

        let local_replica_id = bootstrap.replica_on_node(config.node_id).ok_or_else(|| {
            Error::Configuration(format!(
                "physical node {} is not assigned a replica \
                     in Raft group {}",
                config.node_id.0, bootstrap.raft_group_id.0,
            ))
        })?;

        let raft_identity = RaftReplicaIdentity::new(bootstrap.raft_group_id, local_replica_id)
            .map_err(|source| Error::Configuration(source.to_string()))?;
        let assignment = reactors.assign()?;

        let runtime_identity = TabletRuntimeIdentity::with_sql_mirror(
            target,
            install_sql_mirror,
            reactors.fence_floor_source(&assignment.wake, raft_identity),
        );

        let mut bootstrap_store = FileBootstrapStore::open(config.data_dir.join("raft-bootstrap"))
            .map_err(|source| Error::RecoveryFailed {
                reason: source.to_string(),
            })?;

        let durable_bootstrap =
            load_durable_group_bootstrap(&bootstrap_store, runtime_identity.target.raft_group_id)
                .map_err(|source| Error::RecoveryFailed {
                reason: source.to_string(),
            })?;

        let (request_tx, request_rx) = ByteBoundedMailbox::pair_for_group(
            CHANNEL_CAPACITY,
            assignment.mailbox_budget.clone(),
            assignment.wake.clone(),
            raft_identity,
        );
        let (host_control_tx, host_control_rx) = ByteBoundedMailbox::pair_for_group(
            CHANNEL_CAPACITY,
            assignment.mailbox_budget.clone(),
            assignment.wake.clone(),
            raft_identity,
        );

        let status = Arc::new(RwLock::new(ReplicatedTabletStatus::default()));

        let shutdown = Arc::new(AtomicBool::new(false));

        let snapshot_policy = SnapshotPolicy {
            interval_entries: config.snapshot_interval_entries,
            interval_bytes: config.snapshot_interval_bytes,
            min_elapsed: Duration::from_millis(config.snapshot_min_elapsed_ms),
            applied_bytes: Arc::new(AtomicU64::new(0)),
            configuration_seen: Arc::default(),
        };

        let handle = Arc::new(ReplicatedTabletHandle {
            requests: request_tx,
            wake: assignment.wake.clone(),
            ownership: assignment.ownership,
            status: status.clone(),
        });

        let durability_gate = match provided_durability_gate {
            Some(gate) => gate,
            None => database
                .try_lock()
                .map_err(|_| {
                    Error::Configuration("database is busy during tablet startup".to_string())
                })?
                .durability_gate(),
        };

        let catalog_cache: Arc<dyn CatalogCacheWriter> = Arc::new(FencedCatalogCache {
            adapter: RagnorDbWalAdapter::new(wal.clone()),
            durability_gate,
        });

        let worker_shutdown = shutdown.clone();
        let owner: Box<dyn ReactorGroup> = if recovered.replica(raft_identity).is_some() {
            let durable_bootstrap = durable_bootstrap.ok_or_else(|| Error::RecoveryFailed {
                reason: format!(
                    "Raft WAL contains {:?} state but its durable bootstrap is missing",
                    raft_identity,
                ),
            })?;
            if durable_bootstrap != bootstrap {
                return Err(Error::RecoveryFailed {
                    reason: format!(
                        "resolved bootstrap for Raft group {} \
                         changed during startup",
                        runtime_identity.target.raft_group_id.0,
                    ),
                });
            }

            let replica = recovered.replica(raft_identity).expect("checked above");

            if install_sql_mirror {
                install_recovered_catalog(&database, replica)?;
            }

            let recovered_replica = recover_tablet_replica(
                durable_bootstrap,
                local_replica_id,
                group_wal,
                wal.durable_lsn(),
                replica,
                &snapshot_store,
                &runtime_identity.target,
                ELECTION_TIMEOUT_TICKS,
                HEARTBEAT_INTERVAL_TICKS,
                memtable_budget.clone(),
            )
            .map_err(|source| Error::RecoveryFailed {
                reason: source.to_string(),
            })?;

            if install_sql_mirror {
                install_recovered_sql_mirror(
                    &database,
                    runtime_identity.target.table_id,
                    &recovered_replica.tablet,
                )?;
            }

            Box::new(ReadyOwner::new(
                recovered_replica.ready_loop,
                recovered_replica.tablet,
                None,
                transport,
                host_control_rx,
                request_rx,
                database,
                status,
                worker_shutdown,
                start_gate,
                snapshot_store,
                snapshot_work,
                snapshot_endpoint,
                cluster_id,
                runtime_identity.clone(),
                catalog_cache,
                snapshot_policy,
                assignment.ownership,
            )?)
        } else {
            let bootstrapped = bootstrap_tablet_replica(
                &mut bootstrap_store,
                &bootstrap,
                local_replica_id,
                group_wal,
                &runtime_identity.target,
                ELECTION_TIMEOUT_TICKS,
                HEARTBEAT_INTERVAL_TICKS,
                memtable_budget.clone(),
            )
            .map_err(|source| Error::RecoveryFailed {
                reason: source.to_string(),
            })?;

            if install_sql_mirror {
                install_recovered_sql_mirror(
                    &database,
                    runtime_identity.target.table_id,
                    &bootstrapped.tablet,
                )?;
            }

            Box::new(ReadyOwner::new(
                bootstrapped.ready_loop,
                bootstrapped
                    .tablet
                    .with_split_seeds(snapshot_store.clone(), cluster_id.clone()),
                bootstrapped.initial_ready,
                transport,
                host_control_rx,
                request_rx,
                database,
                status,
                worker_shutdown,
                start_gate,
                snapshot_store,
                snapshot_work,
                snapshot_endpoint,
                cluster_id,
                runtime_identity.clone(),
                catalog_cache,
                snapshot_policy,
                assignment.ownership,
            )?)
        };

        reactors.register(&assignment, owner)?;

        Ok(Self {
            handle,
            identity: raft_identity,
            host_control: host_control_tx,
            shutdown,
            _reactors: reactors,
        })
    }

    pub fn handle(&self) -> Arc<ReplicatedTabletHandle> {
        self.handle.clone()
    }

    /// Start a post-bootstrap replica from a committed membership witness.
    ///
    /// This path never opens or rewrites `RaftGroupBootstrap`: the witness is
    /// lifecycle authority for this new replica only. A fresh target starts in
    /// passive joining mode; a target with recovered WAL selects joining or
    /// ordinary restart from its recovered committed ConfState.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn start_hosted_joining_tablet_from_shared_recovery(
        config: &NodeConfig,
        wal: LocalWal,
        database: SharedLocalDatabase,
        local_replica_id: ReplicaId,
        witness: ConfState,
        target: TabletSnapshotInstallTarget,
        group_wal: NodeRaftWalHandle<LocalWal>,
        transport: GroupRaftTransport,
        snapshot_store: Arc<FileTabletSnapshotStore>,
        snapshot_work: SnapshotWorkController,
        snapshot_endpoint: GroupSnapshotEndpoint,
        recovered: &RecoveredRaftStorage,
        start_gate: Arc<AtomicBool>,
        reactors: Arc<FixedReactorSet>,
        provided_durability_gate: Option<DurabilityGate>,
        memtable_budget: ragnordb_storage::lsm::NodeMemtableBudget,
    ) -> Result<Self> {
        let cluster_id = config.cluster_id.clone().ok_or_else(|| {
            Error::Configuration("replicated tablet runtime requires cluster_id".to_string())
        })?;
        if target.cluster_id != cluster_id {
            return Err(Error::RecoveryFailed {
                reason: "dynamic tablet target belongs to another cluster".to_string(),
            });
        }
        witness.validate().map_err(|error| Error::RecoveryFailed {
            reason: format!("invalid dynamic membership witness: {error:?}"),
        })?;
        let identity = RaftReplicaIdentity::new(target.raft_group_id, local_replica_id)
            .map_err(|source| Error::Configuration(source.to_string()))?;
        let assignment = reactors.assign()?;
        let (request_tx, request_rx) = ByteBoundedMailbox::pair_for_group(
            CHANNEL_CAPACITY,
            assignment.mailbox_budget.clone(),
            assignment.wake.clone(),
            identity,
        );
        let (host_control_tx, host_control_rx) = ByteBoundedMailbox::pair_for_group(
            CHANNEL_CAPACITY,
            assignment.mailbox_budget.clone(),
            assignment.wake.clone(),
            identity,
        );
        let status = Arc::new(RwLock::new(ReplicatedTabletStatus::default()));
        let shutdown = Arc::new(AtomicBool::new(false));
        let snapshot_policy = SnapshotPolicy {
            interval_entries: config.snapshot_interval_entries,
            interval_bytes: config.snapshot_interval_bytes,
            min_elapsed: Duration::from_millis(config.snapshot_min_elapsed_ms),
            applied_bytes: Arc::new(AtomicU64::new(0)),
            configuration_seen: Arc::default(),
        };
        let handle = Arc::new(ReplicatedTabletHandle {
            requests: request_tx,
            wake: assignment.wake.clone(),
            ownership: assignment.ownership,
            status: status.clone(),
        });
        let durability_gate = match provided_durability_gate {
            Some(gate) => gate,
            None => database
                .try_lock()
                .map_err(|_| Error::Configuration("database is busy during tablet startup".into()))?
                .durability_gate(),
        };
        let catalog_cache: Arc<dyn CatalogCacheWriter> = Arc::new(FencedCatalogCache {
            adapter: RagnorDbWalAdapter::new(wal.clone()),
            durability_gate,
        });
        let worker_shutdown = shutdown.clone();
        let runtime_identity = TabletRuntimeIdentity::with_sql_mirror(
            target,
            false,
            reactors.fence_floor_source(&assignment.wake, identity),
        );
        let recovery_failed = |reason: String| Error::RecoveryFailed { reason };
        let seed = if recovered.replica(identity).is_some() {
            None
        } else {
            snapshot_store
                .latest_snapshot(
                    identity.raft_group_id,
                    local_replica_id,
                    runtime_identity.target.tablet_id,
                )
                .map_err(|error| recovery_failed(error.to_string()))?
                .map(|pointer| persist_split_seed(group_wal.clone(), local_replica_id, &pointer))
                .transpose()
                .map_err(|error| recovery_failed(error.to_string()))?
        };
        let durable_replica = match &seed {
            Some((replica, end)) => Some((replica, *end)),
            None => recovered
                .replica(identity)
                .map(|replica| (replica, wal.durable_lsn())),
        };
        let owner: Box<dyn ReactorGroup> =
            if let Some((recovered_replica, durable_lsn)) = durable_replica {
                let recovered = recover_joining_tablet_replica(
                    local_replica_id,
                    group_wal,
                    durable_lsn,
                    recovered_replica,
                    &snapshot_store,
                    &runtime_identity.target,
                    ELECTION_TIMEOUT_TICKS,
                    HEARTBEAT_INTERVAL_TICKS,
                    memtable_budget.clone(),
                )
                .map_err(|source| Error::RecoveryFailed {
                    reason: source.to_string(),
                })?;
                Box::new(ReadyOwner::new(
                    recovered.ready_loop,
                    recovered.tablet,
                    None,
                    transport,
                    host_control_rx,
                    request_rx,
                    database,
                    status,
                    worker_shutdown,
                    start_gate,
                    snapshot_store,
                    snapshot_work,
                    snapshot_endpoint,
                    cluster_id,
                    runtime_identity,
                    catalog_cache,
                    snapshot_policy,
                    assignment.ownership,
                )?)
            } else {
                let bootstrapped = bootstrap_joining_tablet_replica(
                    local_replica_id,
                    witness,
                    group_wal,
                    &runtime_identity.target,
                    ELECTION_TIMEOUT_TICKS,
                    HEARTBEAT_INTERVAL_TICKS,
                    memtable_budget.clone(),
                )
                .map_err(|source| Error::RecoveryFailed {
                    reason: source.to_string(),
                })?;
                Box::new(ReadyOwner::new(
                    bootstrapped.ready_loop,
                    bootstrapped
                        .tablet
                        .with_split_seeds(snapshot_store.clone(), cluster_id.clone()),
                    bootstrapped.initial_ready,
                    transport,
                    host_control_rx,
                    request_rx,
                    database,
                    status,
                    worker_shutdown,
                    start_gate,
                    snapshot_store,
                    snapshot_work,
                    snapshot_endpoint,
                    cluster_id,
                    runtime_identity,
                    catalog_cache,
                    snapshot_policy,
                    assignment.ownership,
                )?)
            };
        reactors.register(&assignment, owner)?;
        Ok(Self {
            handle,
            identity,
            host_control: host_control_tx,
            shutdown,
            _reactors: reactors,
        })
    }
}

fn requested_bootstrap(config: &NodeConfig) -> Result<RaftGroupBootstrap> {
    let cluster_id = config.cluster_id.clone().ok_or_else(|| {
        Error::Configuration("replicated tablet runtime requires cluster_id".to_string())
    })?;
    let replica_to_node = config
        .seed_nodes
        .iter()
        .map(|seed| (ReplicaId(seed.id.0), seed.id))
        .collect::<BTreeMap<_, _>>();
    let voters = replica_to_node.keys().copied().collect::<BTreeSet<_>>();
    RaftGroupBootstrap::new(
        cluster_id,
        TABLET_RAFT_GROUP_ID,
        1,
        replica_to_node,
        voters,
        BTreeSet::new(),
    )
    .map_err(|source| Error::Configuration(source.to_string()))
}

fn install_recovered_sql_mirror(
    database: &SharedLocalDatabase,
    table_id: TableId,
    tablet: &TabletCommandApplier<impl MvccStorage>,
) -> Result<()> {
    let storage = reference_storage_mirror(tablet.state_machine().tablet().storage(), table_id)?;
    let mut database = database.try_lock().map_err(|_| {
        Error::Configuration(
            "database owner is busy while replicated startup installs its recovered tablet"
                .to_string(),
        )
    })?;
    database.install_replicated_storage(table_id, storage)?;
    Ok(())
}

fn reference_storage_mirror(storage: &impl MvccStorage, table_id: TableId) -> Result<InMemoryMvcc> {
    let snapshot = storage.pin_read_generation()?.export_snapshot()?;
    let (default_values, locks, writes) = snapshot.into_snapshot_entries();
    InMemoryMvcc::restore_from_snapshot_entries(table_id, default_values, locks, writes)
}

fn install_recovered_catalog(
    database: &SharedLocalDatabase,
    recovered: &ragnordb_multiraft::storage::recovery::RecoveredRaftReplica,
) -> Result<()> {
    let commit_index = recovered
        .hard_state()
        .map(|hard_state| hard_state.commit)
        .unwrap_or(0);
    let mut database = database.try_lock().map_err(|_| {
        Error::Configuration(
            "database owner is busy while replicated startup restores its catalog".to_string(),
        )
    })?;

    for entry in recovered.log_view().entries() {
        if entry.record.index > commit_index {
            break;
        }
        let ragnordb_multiraft::storage::codec::DurableRaftEntryPayload::Normal(bytes) =
            &entry.record.payload
        else {
            continue;
        };
        match TabletCommandEnvelope::decode(bytes) {
            Ok(envelope) => {
                if let TabletCommand::Catalog(command) = envelope.command {
                    database.apply_replicated_catalog(
                        &command,
                        ragnordb_common::ids::Timestamp(
                            (envelope.request_id.client_id >> 64) as u64,
                        ),
                    )?;
                }
            }
            Err(single_error) => {
                // Mutation batches never contain catalog entries, so they do
                // not contribute to the startup SQL-catalog projection. They
                // are replayed by the tablet state-machine recovery pass.
                TabletCommandBatchEnvelope::decode(bytes)
                    .map_err(|_| Error::CorruptData(single_error.to_string()))?;
            }
        }
    }
    Ok(())
}

impl Drop for ReplicatedTabletRuntime {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::Release);
        self.handle.wake.wake_group(self.identity);
    }
}

#[cfg(test)]
mod tests;
