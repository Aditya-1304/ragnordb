//! Physical-node owner for the minimum Milestone 5 MultiRaft runtime.
//!
//! Phase 5.1a adds the metadata Raft group through exactly the same host,
//! transport, and shared-WAL ownership boundary already established by Phase
//! 5.0.
//!
//! Static seed configuration may create the metadata group's durable bootstrap
//! exactly once. Restart membership comes from that durable bootstrap plus
//! committed Raft ConfState, never from the current seed voter list.

mod drain;
mod host;
mod join;
mod lifecycle;
mod merge;
mod metadata_client;
mod rebalance;
mod retire;
mod split;
mod timestamp;

pub(crate) use host::*;
use lifecycle::*;
pub use metadata_client::*;
pub use split::TabletSplitter;
pub use timestamp::*;

use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    sync::{
        Arc, Mutex, RwLock,
        atomic::{AtomicBool, AtomicU64, Ordering},
        mpsc,
    },
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use raft::types::Snapshot;
use ragnordb_catalog::{Catalog, MetadataApplyOutcome, MetadataState};
use ragnordb_common::{
    Error, Result,
    disk::NodeDisk,
    ids::{
        ClientRequestId, CommandKind, LogicalCommandId, NodeId, RaftGroupId, ReplicaId, RequestId,
        TabletId, Timestamp,
    },
    metadata_codec::{
        CreateTableRequest, DesiredReplica, DesiredReplicaPlacement, DesiredReplicaRole,
        MetadataCommand, MetadataCommandEnvelope, NodeDescriptor, NodeLifecycle, TabletDescriptor,
    },
    raft_bootstrap::RaftGroupBootstrap,
};

use ragnordb_multiraft::{
    bootstrap::{FileBootstrapStore, load_durable_group_bootstrap},
    host::{
        MultiRaftGroupStatus, MultiRaftHost, MultiRaftHostConfig, MultiRaftHostError,
        MultiRaftHostStatus, MultiRaftRole, MultiRaftTurnBudget, RoutedRaftMessage,
        SharedMultiRaftHostStatus,
    },
    membership::{MembershipDecision, MembershipObservation, plan_membership_reconciliation},
    meta::{
        MetadataReconcileAction, MetadataReconcileActionKind, MetadataRuntimeHandle,
        bootstrap_metadata_group, recover_metadata_group,
    },
    runtime::SnapshotCourier,
    snapshot::{SnapshotWorkController, TabletSnapshotTransfer},
    storage::{
        codec::RaftReplicaIdentity,
        persistence::{NodeRaftWal, NodeRaftWalHandle, RaftWal},
        recovery::RecoveredRaftStorage,
    },
    transport::{NodeRaftEndpoint, NodeRaftInbound, NodeRaftTransport, NodeRaftTransportConfig},
};

use ragnordb_exec::{MetadataTableCreator, MetadataTableTopology, SharedMetadataTableCreator};
use ragnordb_tablet::snapshot::{
    AppliedTabletFrontier, FileTabletSnapshotStore, TabletSnapshotConfState, TabletSnapshotImage,
    TabletSnapshotInstallTarget, TabletSnapshotMetadata, TabletSnapshotMetadataInput,
};
use ragnordb_txn::TimestampAllocator;

use wal::{io::directory::FsSegmentDirectory, wal::WalHandle};

use crate::{
    bootstrap::{METADATA_RAFT_GROUP_ID, metadata_seed_descriptors, resolve_metadata_bootstrap},
    config::NodeConfig,
    data_directory_lock::DataDirectoryLock,
    database::SharedLocalDatabase,
    drain_jobs::{DrainJobRegistry, DrainReplicaJobRecord, DrainReplicaJobStage},
    node_lifecycle::eligible_replacement_nodes,
    replica_join::{
        JoiningMembershipWitness, JoiningReplicaLifecycle, JoiningReplicaRecord,
        JoiningReplicaRegistry,
    },
    replica_registry::{
        DurableFrontier, InitialReplicaConfiguration, LocalReplicaKey, LocalReplicaRecord,
        LocalReplicaRegistry, ReplicaLifecycle,
    },
    replicated_tablet::{
        FixedReactorSet, INITIAL_TABLET_EPOCH, ReplicatedTabletHandle, ReplicatedTabletRuntime,
        TABLET_RAFT_GROUP_ID, run_fence_floor_worker,
    },
    rpc::{
        MetadataRpcClient, ReplicaJoinAdmission, ReplicaJoinAdmissionResult, ReplicaJoinRpcClient,
        RpcState, SharedTabletHandleRegistry, TabletRpcClient, spawn_dispatcher,
    },
    snapshot_transport::{GroupSnapshotEndpoint, NodeSnapshotEndpoint, NodeSnapshotTransport},
};

type LocalWal = WalHandle<FsSegmentDirectory, ()>;

const REPLACEMENT_ID_STRIDE: u64 = 1024;
const METADATA_ATTEMPT_TIMEOUT: Duration = Duration::from_millis(500);
const PROPOSAL_RETRY_INTERVAL: Duration = Duration::from_millis(100);
const TICK_INTERVAL: Duration = Duration::from_millis(100);

const HOST_GROUP_BUDGET: usize = 64;

const HOST_MESSAGE_BUDGET: usize = 256;

const METADATA_ELECTION_TIMEOUT_TICKS: u64 = 10;

const METADATA_HEARTBEAT_INTERVAL_TICKS: u64 = 3;

/// The host gives a transfer enough logical ticks for the target to receive
/// the final frontier and start its election, while keeping proposal fencing
/// bounded during placement reconciliation.
const LEADERSHIP_TRANSFER_TIMEOUT_TICKS: u64 = 20;

/// Shutdown is allowed to hand leadership to already-eligible voters, but it
/// must not hold process teardown open indefinitely when a peer is unavailable.
const SHUTDOWN_LEADERSHIP_TRANSFER_DEADLINE: Duration = Duration::from_secs(2);

const METADATA_BOOTSTRAP_RETRY_INTERVAL: Duration = Duration::from_millis(250);

const METADATA_STARTUP_TIMEOUT: Duration = Duration::from_secs(30);

const METADATA_REQUEST_CHANNEL_CAPACITY: usize = 1024;

const METADATA_REQUEST_BUDGET: usize = 64;

const REPLICA_JOIN_REQUEST_CHANNEL_CAPACITY: usize = 128;

pub(crate) enum MetadataHostRequest {
    AllocateTimestamps(TimestampWaiter),
    Command {
        envelope: Box<MetadataCommandEnvelope>,
        reply: mpsc::Sender<Result<MetadataApplyOutcome>>,
        deadline: Instant,
    },
    ConfChange {
        expected_conf_state_version: u64,
        replica_id: ReplicaId,
        reply: mpsc::Sender<Result<()>>,
    },
}

impl TabletLifecycleManager {}

struct MetadataSnapshotCourier {
    endpoint: GroupSnapshotEndpoint,
    cluster_id: String,
    replica_to_node: BTreeMap<ReplicaId, NodeId>,
}

impl MetadataSnapshotCourier {
    fn try_send(&self, target: ReplicaId, snapshot: &Snapshot<Vec<u8>>) -> Result<()> {
        let failed = |reason: String| Error::TabletUnavailable { reason };
        let node = *self
            .replica_to_node
            .get(&target)
            .ok_or_else(|| failed(format!("metadata replica {} has no node", target.0)))?;
        let ids = |replicas: &BTreeSet<raft::types::NodeId>| {
            replicas
                .iter()
                .map(|replica| ReplicaId(replica.get()))
                .collect::<Vec<_>>()
        };
        let conf_state = TabletSnapshotConfState::new(
            snapshot.conf_state.version,
            ids(&snapshot.conf_state.voters),
            ids(&snapshot.conf_state.learners),
            ids(&snapshot.conf_state.outgoing_voters),
        )
        .map_err(|error| failed(error.to_string()))?;
        let metadata = TabletSnapshotMetadata::for_payload(
            TabletSnapshotMetadataInput {
                cluster_id: self.cluster_id.clone(),
                raft_group_id: METADATA_RAFT_GROUP_ID,
                replica_id: target,
                tablet_id: TabletId(u64::MAX),
                tablet_epoch: 1,
                snapshot_id: snapshot.snapshot_id,
                applied_frontier: AppliedTabletFrontier::new(
                    snapshot.last_included_index,
                    snapshot.last_included_term,
                ),
                conf_state,
            },
            &snapshot.data,
        )
        .map_err(|error| failed(error.to_string()))?;
        let image = TabletSnapshotImage::new(metadata, snapshot.data.clone())
            .map_err(|error| failed(error.to_string()))?;
        self.endpoint
            .send(node, target, image)
            .map_err(|error| failed(error.to_string()))
    }
}

impl SnapshotCourier for MetadataSnapshotCourier {
    fn send(&self, target: raft::types::NodeId, snapshot: &Snapshot<Vec<u8>>) {
        if let Err(error) = self.try_send(ReplicaId(target.get()), snapshot) {
            tracing::warn!(%error, "metadata snapshot could not be sent");
        }
    }

    fn receive(&mut self) -> Option<Snapshot<Vec<u8>>> {
        let received = self.endpoint.inbound.try_recv().ok()?;
        if received.metadata.cluster_id != self.cluster_id {
            return None;
        }
        received
            .session
            .finish()
            .and_then(TabletSnapshotTransfer::from_image)
            .map(TabletSnapshotTransfer::into_core_snapshot)
            .map_err(|error| tracing::warn!(%error, "metadata snapshot was rejected"))
            .ok()
    }
}

pub struct MultiRaftRuntime {
    tablet_runtime: Option<ReplicatedTabletRuntime>,

    /// Fixed ownership reactors outlive every tablet runtime registered on
    /// them and are dropped only after the host has stopped issuing work.
    _reactors: Arc<FixedReactorSet>,

    metadata: MetadataRuntimeHandle,

    metadata_creator: SharedMetadataTableCreator,

    metadata_control: MetadataProposalClient,
    splitter: TabletSplitter,

    host_status: SharedMultiRaftHostStatus,

    /// Explicitly retain ownership of the one physical snapshot transport for
    /// the complete node runtime lifetime.
    _snapshot_transport: NodeSnapshotTransport,

    /// Node-level tablet gateway client. The dispatcher owns the receive lane
    /// and correlates remote responses by RequestId.
    tablet_rpc: TabletRpcClient,

    rpc_worker: Option<thread::JoinHandle<()>>,

    shutdown: Arc<AtomicBool>,

    worker: Option<thread::JoinHandle<()>>,
}

impl MultiRaftRuntime {
    /// Build initial ConfState authorities for every durable local group before
    /// the one shared-WAL recovery scan.
    ///
    /// A changed static seed list is never substituted for an existing durable
    /// bootstrap.
    pub fn recovery_configurations(
        config: &NodeConfig,
        data_directory_lock: &DataDirectoryLock,
    ) -> Result<BTreeMap<RaftReplicaIdentity, raft::types::ConfState>> {
        if data_directory_lock.data_dir() != config.data_dir.as_path() {
            return Err(Error::Configuration(format!(
                "MultiRaft recovery lock protects {}, \
                         configured data directory is {}",
                data_directory_lock.data_dir().display(),
                config.data_dir.display(),
            )));
        }

        let store =
            FileBootstrapStore::open(config.data_dir.join("raft-bootstrap")).map_err(|source| {
                Error::RecoveryFailed {
                    reason: source.to_string(),
                }
            })?;

        // Load the node-local lifecycle authority before deriving any Raft
        // recovery configuration. A corrupt registry or a registry belonging
        // to another cluster must fail startup closed rather than allowing
        // WAL recovery to proceed from an incomplete local view.
        let registry = config
            .cluster_id
            .as_deref()
            .map(|cluster_id| {
                LocalReplicaRegistry::open(
                    config.data_dir.join("replica-registry.json"),
                    cluster_id,
                )
            })
            .transpose()?;

        let bootstraps =
            store
                .load_all_durable_bootstraps()
                .map_err(|source| Error::RecoveryFailed {
                    reason: source.to_string(),
                })?;

        let mut configurations = BTreeMap::new();

        for bootstrap in bootstraps.values() {
            if let Some(config_cluster_id) = config.cluster_id.as_ref()
                && &bootstrap.cluster_id != config_cluster_id
            {
                return Err(Error::RecoveryFailed {
                    reason: format!(
                        "durable Raft group {} belongs to cluster {}, configured cluster is {}",
                        bootstrap.raft_group_id.0, bootstrap.cluster_id, config_cluster_id,
                    ),
                });
            }

            let Some(replica_id) = bootstrap.replica_on_node(config.node_id) else {
                continue;
            };

            let identity = RaftReplicaIdentity::new(bootstrap.raft_group_id, replica_id).map_err(
                |source| Error::RecoveryFailed {
                    reason: source.to_string(),
                },
            )?;

            let conf_state =
                bootstrap
                    .to_core_conf_state()
                    .map_err(|source| Error::RecoveryFailed {
                        reason: source.to_string(),
                    })?;

            configurations.insert(identity, conf_state);
        }

        // A tombstoned group may have already removed its bootstrap file. In
        // that case the registry's immutable initial-membership witness is the
        // only safe source for replaying retained configuration entries.
        if let Some(registry) = registry {
            for record in registry.records()? {
                let Some(initial) = record.initial_configuration else {
                    continue;
                };
                let identity = RaftReplicaIdentity::new(record.raft_group_id, record.replica_id)
                    .map_err(|source| Error::RecoveryFailed {
                        reason: source.to_string(),
                    })?;
                let conf_state = initial.to_core()?;
                if let Some(existing) = configurations.get(&identity)
                    && existing != &conf_state
                {
                    return Err(Error::RecoveryFailed {
                        reason: format!(
                            "registry initial configuration for {:?} conflicts with durable bootstrap",
                            identity
                        ),
                    });
                }
                configurations.insert(identity, conf_state);
            }
        }

        // Dynamic joiners do not have an immutable bootstrap file on the
        // target node. Their durable membership witness is the only safe
        // initial configuration for reconstructing any WAL written before a
        // crash during catch-up.
        if let Some(cluster_id) = config.cluster_id.as_deref() {
            let joins = JoiningReplicaRegistry::open(
                config.data_dir.join("replica-join-registry.json"),
                cluster_id,
            )?;
            for record in joins.records()? {
                let identity = RaftReplicaIdentity::new(record.raft_group_id, record.replica_id)
                    .map_err(|source| Error::RecoveryFailed {
                        reason: source.to_string(),
                    })?;
                let conf_state = record.committed_membership_witness.to_core()?;
                if let Some(existing) = configurations.get(&identity)
                    && existing != &conf_state
                {
                    return Err(Error::RecoveryFailed {
                        reason: format!(
                            "joining membership witness for {:?} conflicts with another recovery authority",
                            identity
                        ),
                    });
                }
                configurations.insert(identity, conf_state);
            }
        }

        Ok(configurations)
    }

    pub fn start_from_shared_recovery(
        config: &NodeConfig,
        wal: LocalWal,
        database: SharedLocalDatabase,
        recovered: RecoveredRaftStorage,
    ) -> Result<Self> {
        let cluster_id = config.cluster_id.clone().ok_or_else(|| {
            Error::Configuration("replicated MultiRaft runtime requires cluster_id".to_string())
        })?;
        let memtable_budget = ragnordb_storage::lsm::NodeMemtableBudget::new(
            ragnordb_common::memory::node_memory().memtable_bytes(),
        )?;
        let disk = NodeDisk::open(&config.data_dir, config.disk_reserve_bytes)?;
        memtable_budget.attach_table_store(ragnordb_storage::lsm::TableStore::open_on_disk(
            config.data_dir.join("tablet-tables"),
            disk.clone(),
        )?)?;
        let split_tables = memtable_budget.table_store().cloned();

        let registry =
            LocalReplicaRegistry::open(config.data_dir.join("replica-registry.json"), &cluster_id)?;
        let joins = JoiningReplicaRegistry::open(
            config.data_dir.join("replica-join-registry.json"),
            &cluster_id,
        )?;
        for identity in recovered.incomplete_replicas() {
            let record = registry.record(LocalReplicaKey {
                raft_group_id: identity.raft_group_id,
                replica_id: identity.replica_id,
            })?;
            if !record.is_some_and(|record| record.lifecycle == ReplicaLifecycle::Tombstoned) {
                return Err(Error::RecoveryFailed {
                    reason: format!("the retained WAL cannot reconstruct replica {identity:?}"),
                });
            }
        }
        registry.validate_recovered_lifetimes(recovered.replicas().map(|(identity, _)| {
            LocalReplicaKey {
                raft_group_id: identity.raft_group_id,
                replica_id: identity.replica_id,
            }
        }))?;

        let local_seed = config
            .seed_nodes
            .iter()
            .find(|seed| seed.id == config.node_id)
            .ok_or_else(|| {
                Error::Configuration("local node is missing from seed_nodes".to_string())
            })?;

        // Resolve/install metadata bootstrap BEFORE creating its Raft core.
        //
        // On restart this returns the already durable initial membership and
        // does not reconcile it against today's seed voter list.
        let resolved_metadata = resolve_metadata_bootstrap(config, &recovered)?;

        let metadata_bootstrap = resolved_metadata.bootstrap.clone();

        let metadata_nodes = metadata_seed_descriptors(config, &metadata_bootstrap)?;

        let metadata_replica_id = resolved_metadata.local_replica_id;

        let metadata_identity =
            RaftReplicaIdentity::new(METADATA_RAFT_GROUP_ID, metadata_replica_id)
                .map_err(|source| Error::Configuration(source.to_string()))?;

        let node_addresses = config
            .seed_nodes
            .iter()
            .filter(|seed| seed.id != config.node_id)
            .map(|seed| (seed.id, seed.raft_addr))
            .collect::<BTreeMap<NodeId, _>>();

        let snapshot_addresses = config
            .seed_nodes
            .iter()
            .filter(|seed| seed.id != config.node_id)
            .map(|seed| (seed.id, seed.snapshot_addr))
            .collect::<BTreeMap<NodeId, _>>();

        let NodeRaftEndpoint {
            transport,
            inbound,
            rpc_inbound,
            local_addr,
        } = NodeRaftTransport::bind_with_config(
            config.node_id,
            local_seed.raft_addr,
            node_addresses,
            NodeRaftTransportConfig::default().with_cluster_id(cluster_id.clone()),
        )
        .map_err(|source| Error::Configuration(format!("bind MultiRaft endpoint: {source}")))?;

        let snapshot_store = Arc::new(
            FileTabletSnapshotStore::new(
                config.data_dir.join("tablet-snapshots"),
                config.max_snapshot_file_bytes,
            )
            .map_err(|source| Error::RecoveryFailed {
                reason: source.to_string(),
            })?,
        );

        let snapshot_work = SnapshotWorkController::default();

        let NodeSnapshotEndpoint {
            transport: snapshot_transport,
            local_addr: snapshot_addr,
        } = NodeSnapshotTransport::bind(
            local_seed.snapshot_addr,
            snapshot_addresses,
            snapshot_work.clone(),
            disk,
            config.snapshot_chunk_bytes,
        )
        .map_err(|source| Error::Configuration(format!("bind node snapshot endpoint: {source}")))?;

        let durability_gate = database
            .try_lock()
            .map_err(|_| {
                Error::Configuration("database is busy during MultiRaft WAL setup".to_string())
            })?
            .durability_gate();

        let node_wal = NodeRaftWal::with_durability_gate(wal.clone(), durability_gate);

        let reactors = FixedReactorSet::new(config.reactor_count)?;

        let mut host = MultiRaftHost::from_recovered_with_config(
            config.node_id,
            node_wal,
            &recovered,
            MultiRaftHostConfig::default(),
        )
        .map_err(host_error)?;

        // --------------------------------------------------------------
        // Metadata group.
        // --------------------------------------------------------------

        let metadata_group_wal = host
            .issue_group_writer(metadata_identity)
            .map_err(host_error)?;

        transport
            .register_group(&metadata_bootstrap)
            .map_err(|source| {
                Error::Configuration(format!("register metadata Raft transport: {source}"))
            })?;

        let metadata_snapshot_root = config.data_dir.join("metadata-raft-snapshots");

        let metadata_courier = Box::new(MetadataSnapshotCourier {
            endpoint: snapshot_transport
                .register_group(
                    METADATA_RAFT_GROUP_ID,
                    metadata_replica_id,
                    snapshot_store.clone(),
                )
                .map_err(|source| {
                    Error::Configuration(format!("register metadata snapshot route: {source}"))
                })?,
            cluster_id: cluster_id.clone(),
            replica_to_node: metadata_bootstrap.replica_to_node.clone(),
        });

        let (metadata_group, metadata_handle) = match recovered.replica(metadata_identity) {
            Some(recovered_replica) => recover_metadata_group(
                &metadata_bootstrap,
                metadata_replica_id,
                metadata_group_wal,
                wal.durable_lsn(),
                recovered_replica,
                metadata_snapshot_root,
                METADATA_ELECTION_TIMEOUT_TICKS,
                METADATA_HEARTBEAT_INTERVAL_TICKS,
                Some(metadata_courier),
            )
            .map_err(|source| Error::RecoveryFailed {
                reason: format!("recover metadata Raft group: {source}"),
            })?,

            None => bootstrap_metadata_group(
                &metadata_bootstrap,
                metadata_replica_id,
                metadata_group_wal,
                metadata_snapshot_root,
                METADATA_ELECTION_TIMEOUT_TICKS,
                METADATA_HEARTBEAT_INTERVAL_TICKS,
                Some(metadata_courier),
            )
            .map_err(|source| Error::RecoveryFailed {
                reason: format!("bootstrap metadata Raft group: {source}"),
            })?,
        };
        let fence_floor_requests = reactors.enable_fence_floors();

        if recovered.replica(metadata_identity).is_some() {
            host.register_recovered_group(metadata_group)
                .map_err(host_error)?;
        } else {
            host.register_new_group(metadata_group)
                .map_err(host_error)?;
        }

        // --------------------------------------------------------------
        // Existing legacy tablet group.
        // --------------------------------------------------------------

        let bootstrap = ReplicatedTabletRuntime::resolve_tablet_bootstrap(config, &recovered)?;

        let local_replica_id = bootstrap.replica_on_node(config.node_id).ok_or_else(|| {
            Error::Configuration(format!(
                "node {} has no replica in Raft group {}",
                config.node_id.0, bootstrap.raft_group_id.0,
            ))
        })?;

        let identity = RaftReplicaIdentity::new(bootstrap.raft_group_id, local_replica_id)
            .map_err(|source| Error::Configuration(source.to_string()))?;

        let group_wal = host.issue_group_writer(identity).map_err(host_error)?;

        let group_transport = transport.register_group(&bootstrap).map_err(|source| {
            Error::Configuration(format!("register Raft group transport: {source}"))
        })?;

        let group_snapshot_endpoint = snapshot_transport
            .register_group(
                bootstrap.raft_group_id,
                local_replica_id,
                snapshot_store.clone(),
            )
            .map_err(|source| {
                Error::Configuration(format!(
                    "register snapshot route for Raft group {}: {source}",
                    bootstrap.raft_group_id.0,
                ))
            })?;

        let start_gate = Arc::new(AtomicBool::new(false));

        let tablet_runtime = ReplicatedTabletRuntime::start_hosted_from_shared_recovery(
            config,
            wal.clone(),
            database.clone(),
            bootstrap,
            group_wal,
            group_transport,
            snapshot_store.clone(),
            snapshot_work.clone(),
            group_snapshot_endpoint,
            &recovered,
            Arc::clone(&start_gate),
            reactors.clone(),
            memtable_budget.clone(),
        )?;

        let hosted_group = Box::new(tablet_runtime.hosted_group());

        if recovered.replica(identity).is_some() {
            host.register_recovered_group(hosted_group)
                .map_err(host_error)?;
        } else {
            host.register_new_group(hosted_group).map_err(host_error)?;
        }

        let tablet_handles = Arc::new(RwLock::new(BTreeMap::new()));
        tablet_handles
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(identity.raft_group_id, tablet_runtime.handle());

        let mut tablet_lifecycle = TabletLifecycleManager::new(
            config.clone(),
            wal,
            database.clone(),
            transport.clone(),
            snapshot_store.clone(),
            snapshot_work,
            snapshot_transport.clone(),
            registry,
            joins,
            recovered,
            Arc::clone(&start_gate),
            reactors.clone(),
            memtable_budget.clone(),
            tablet_handles.clone(),
        )?;
        tablet_lifecycle.reconcile(&mut host, &metadata_handle, false)?;
        tablet_lifecycle.register_unmaterialized_recovered(
            &mut host,
            &metadata_handle,
            metadata_identity,
            identity,
        )?;
        tablet_lifecycle.register_local_tombstones(&mut host, &metadata_handle)?;

        // --------------------------------------------------------------
        // One physical activation boundary.
        // --------------------------------------------------------------

        host.activate().map_err(host_error)?;

        let host_status = Arc::new(RwLock::new(host.status()));

        database
            .try_lock()
            .map_err(|_| {
                Error::Configuration(
                    "database is busy while installing node-wide Raft WAL".to_string(),
                )
            })?
            .install_node_wal(host.node_wal())?;

        // Tablet reactors may now release any Ready-dependent messages.
        start_gate.store(true, Ordering::Release);
        reactors.wake_all();

        let shutdown = Arc::new(AtomicBool::new(false));
        let host_wake = HostWake::new();

        let (metadata_request_tx, metadata_request_rx) =
            mpsc::sync_channel(METADATA_REQUEST_CHANNEL_CAPACITY);
        let rpc_state = RpcState::new();
        let metadata_rpc = MetadataRpcClient::new(transport.clone(), rpc_state.clone());
        let metadata_proposal = MetadataProposalClient::new(
            metadata_request_tx.clone(),
            metadata_handle.clone(),
            metadata_rpc,
            metadata_nodes.iter().map(|node| node.node_id).collect(),
            config.node_id,
            host_wake.clone(),
        );
        tablet_lifecycle.install_metadata_control(metadata_proposal.clone());
        let splitter = TabletSplitter {
            metadata: metadata_handle.clone(),
            control: metadata_proposal.clone(),
            handles: tablet_handles.clone(),
            tables: split_tables,
            node_id: config.node_id,
            split_bytes: config.tablet_split_bytes,
            merge_bytes: config.tablet_merge_bytes,
            rebalance: config.tablet_rebalance,
            metadata_group: metadata_identity.raft_group_id,
            host_status: host_status.clone(),
            snapshots: snapshot_store,
            progress: Arc::default(),
        };
        let fence_floor_allocator = metadata_proposal.clone();
        thread::Builder::new()
            .name("ragnordb-fence-floor".to_string())
            .spawn(move || {
                run_fence_floor_worker(fence_floor_requests, || {
                    fence_floor_allocator.allocate_timestamps(
                        Timestamp(0),
                        1,
                        TIMESTAMP_ATTEMPT_TIMEOUT,
                    )
                })
            })
            .map_err(|source| {
                Error::Configuration(format!("spawn fence floor worker: {source}"))
            })?;
        let metadata_creator: SharedMetadataTableCreator = Arc::new(metadata_proposal.clone());

        let worker_shutdown = Arc::clone(&shutdown);

        let (join_request_tx, join_request_rx) =
            mpsc::sync_channel(REPLICA_JOIN_REQUEST_CHANNEL_CAPACITY);
        let replica_join_rpc = ReplicaJoinRpcClient::new(transport.clone(), rpc_state.clone());

        let (tablet_rpc, rpc_worker) = spawn_dispatcher(
            rpc_inbound,
            transport.clone(),
            rpc_state,
            tablet_handles,
            metadata_handle.clone(),
            metadata_request_tx,
            join_request_tx,
            host_wake.clone(),
            shutdown.clone(),
        );

        let worker_metadata = metadata_handle.clone();
        let worker_host_status = Arc::clone(&host_status);

        let (metadata_ready_tx, metadata_ready_rx) = mpsc::sync_channel(1);

        let worker = thread::Builder::new()
            .name("ragnordb-multiraft-host".to_string())
            .spawn(move || {
                run_host(
                    host,
                    transport,
                    inbound,
                    metadata_request_rx,
                    worker_shutdown,
                    worker_metadata,
                    worker_host_status,
                    cluster_id,
                    metadata_nodes,
                    metadata_bootstrap.replica_to_node.clone(),
                    metadata_ready_tx,
                    tablet_lifecycle,
                    join_request_rx,
                    replica_join_rpc,
                    host_wake,
                )
            })
            .map_err(|source| Error::Configuration(format!("spawn MultiRaft host: {source}")))?;

        // Client-facing SQL/admin listeners are bound only after this function
        // returns. Therefore a replicated node never advertises successful
        // startup before ClusterInitialized and the initial physical-node
        // directory have actually committed and applied.
        let metadata_start = metadata_ready_rx.recv_timeout(METADATA_STARTUP_TIMEOUT);

        match metadata_start {
            Ok(Ok(())) => {}

            Ok(Err(reason)) => {
                shutdown.store(true, Ordering::Release);

                let _ = worker.join();

                return Err(Error::RecoveryFailed {
                    reason: format!("metadata initialization failed: {reason}"),
                });
            }

            Err(error) => {
                shutdown.store(true, Ordering::Release);

                let _ = worker.join();

                return Err(Error::RecoveryFailed {
                    reason: format!(
                        "metadata initialization did not complete before startup deadline: {error}"
                    ),
                });
            }
        }

        // Bootstrap proposal completions are startup-local. Phase 5.2 begins
        // with a clean queue for externally submitted metadata operations.
        let _ = metadata_handle.take_applied_results();

        tracing::info!(
            node_id = config.node_id.0,
            raft = %local_addr,
            snapshot = %snapshot_addr,
            metadata_group_id =
                METADATA_RAFT_GROUP_ID.0,
            metadata_replica_id =
                metadata_replica_id.0,
            metadata_bootstrap_installed =
                resolved_metadata
                    .installed_now,
            "MultiRaft host started with metadata group",
        );

        Ok(Self {
            tablet_runtime: Some(tablet_runtime),

            _reactors: reactors,

            metadata: metadata_handle,

            metadata_creator,

            metadata_control: metadata_proposal,

            splitter,

            host_status,

            _snapshot_transport: snapshot_transport,

            tablet_rpc,

            rpc_worker: Some(rpc_worker),

            shutdown,

            worker: Some(worker),
        })
    }

    pub fn handle(&self) -> Arc<ReplicatedTabletHandle> {
        self.tablet_runtime
            .as_ref()
            .expect("tablet runtime exists while MultiRaft runtime is active")
            .handle()
    }

    /// Return the local/remote tablet gateway client used by SQL routing.
    pub fn tablet_rpc_client(&self) -> TabletRpcClient {
        self.tablet_rpc.clone()
    }

    /// Read-only committed metadata publication.
    ///
    /// SQL schema analysis uses the publication to refresh its local cache;
    /// proposal completion remains correlated through the metadata host's
    /// request channel.
    pub fn metadata_handle(&self) -> MetadataRuntimeHandle {
        self.metadata.clone()
    }

    /// Return the metadata-owned CREATE TABLE boundary for the SQL executor.
    pub fn metadata_table_creator(&self) -> SharedMetadataTableCreator {
        self.metadata_creator.clone()
    }

    /// Return the metadata proposal boundary used by administrative lifecycle
    /// controls. The returned client shares only channels and read-only
    /// publications; the host thread remains the sole Raft owner.
    pub fn metadata_control(&self) -> MetadataProposalClient {
        self.metadata_control.clone()
    }

    pub fn tablet_splitter(&self) -> TabletSplitter {
        self.splitter.clone()
    }

    /// Return the last published point-in-time status for every local Raft
    /// group. Each tablet reactor remains the sole owner of its mutable state.
    pub fn host_status(&self) -> MultiRaftHostStatus {
        self.host_status
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    pub fn host_status_handle(&self) -> SharedMultiRaftHostStatus {
        Arc::clone(&self.host_status)
    }
}

impl Drop for MultiRaftRuntime {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::Release);

        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }

        if let Some(worker) = self.rpc_worker.take() {
            let _ = worker.join();
        }

        drop(self.tablet_runtime.take());
    }
}

#[cfg(test)]
mod tests;
