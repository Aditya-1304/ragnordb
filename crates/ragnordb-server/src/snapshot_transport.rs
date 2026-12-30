//! Node-level bounded transport for tablet snapshot images.
//!
//! A physical RagnorDB node owns exactly one snapshot listener. Incoming
//! snapshots are demultiplexed by the `(raft_group_id, replica_id)` already
//! carried by `TabletSnapshotMetadata`.
//!
//! Raft consensus traffic remains on the independent MultiRaft transport so a
//! large snapshot cannot head-of-line block elections or heartbeats.

use std::{
    collections::{BTreeMap, BTreeSet},
    fs::File,
    io::{self, Read, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    sync::{
        Arc, Mutex, RwLock,
        atomic::{AtomicBool, Ordering},
        mpsc::{self, Receiver, SyncSender},
    },
    thread,
    time::{Duration, Instant},
};

use ragnordb_common::{
    Error,
    disk::NodeDisk,
    ids::{NodeId, RaftGroupId, ReplicaId},
};
use ragnordb_multiraft::snapshot::{
    SnapshotWorkController, SnapshotWorkError, SnapshotWorkKind, TabletSnapshotIntegrationError,
    TabletSnapshotReceiveSession, TabletSnapshotTransfer,
};
use ragnordb_storage::lsm::{TableFile, table_path};
use ragnordb_tablet::snapshot::{
    FileTabletSnapshotStore, TabletSnapshotImage, TabletSnapshotMetadata,
};

const MAX_METADATA_BYTES: usize = 64 * 1024;
const SNAPSHOT_INBOUND_CAPACITY: usize = 8;
const ADMISSION_TIMEOUT: Duration = Duration::from_secs(20);
const ADMISSION_RETRY: Duration = Duration::from_millis(20);
const TABLE_SYNC_BYTES: u64 = 4 << 20;
const MAX_TABLE_HEADER_BYTES: usize = 1024 * 1024;

fn table_header(tables: &[TableFile]) -> Vec<u8> {
    tables
        .iter()
        .flat_map(|table| [table.id.to_be_bytes(), table.bytes.to_be_bytes()].concat())
        .collect()
}

/// Fully received snapshot whose temporary file remains owned by the verified
/// receive session until the corresponding Raft Ready owner installs it.
pub(crate) struct ReceivedTabletSnapshot {
    pub metadata: TabletSnapshotMetadata,
    pub session: TabletSnapshotReceiveSession,
}

#[derive(Clone)]
struct SnapshotRoute {
    local_replica_id: ReplicaId,
    store: Arc<FileTabletSnapshotStore>,
    inbound: SyncSender<ReceivedTabletSnapshot>,
}

/// Lifecycle shared by every clone of the physical snapshot transport.
///
/// The listener does not own this Arc itself. Therefore the final transport
/// clone dropping means no runtime can send or receive snapshots and it is safe
/// to terminate and join the listener.
struct SnapshotListenerLifecycle {
    shutdown: Arc<AtomicBool>,
    worker: Mutex<Option<thread::JoinHandle<()>>>,
}

impl Drop for SnapshotListenerLifecycle {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::Release);

        let worker = self
            .worker
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take();

        if let Some(worker) = worker {
            let _ = worker.join();
        }
    }
}

/// One physical snapshot transport per RagnorDB node.
///
/// Network destinations are indexed by physical `NodeId`. Local delivery is
/// indexed independently by logical `RaftGroupId` and validated against the
/// expected local `ReplicaId`.
#[derive(Clone)]
pub(crate) struct NodeSnapshotTransport {
    peers: Arc<BTreeMap<NodeId, SocketAddr>>,
    routes: Arc<RwLock<BTreeMap<RaftGroupId, SnapshotRoute>>>,
    work: SnapshotWorkController,
    max_chunk_bytes: u64,
    sending: SendingSnapshots,
    _lifecycle: Arc<SnapshotListenerLifecycle>,
}

type SendingSnapshots = Arc<Mutex<BTreeSet<(RaftGroupId, ReplicaId)>>>;

struct SendingGuard(SendingSnapshots, (RaftGroupId, ReplicaId));

impl Drop for SendingGuard {
    fn drop(&mut self) {
        self.0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(&self.1);
    }
}

/// Result of binding the one physical snapshot listener.
pub(crate) struct NodeSnapshotEndpoint {
    pub transport: NodeSnapshotTransport,
    pub local_addr: SocketAddr,
}

/// Group-scoped view of the physical snapshot transport.
///
/// The Ready owner never chooses a snapshot listener. It receives only the
/// snapshots for its logical group and uses this handle for outbound images.
pub(crate) struct GroupSnapshotEndpoint {
    raft_group_id: RaftGroupId,
    transport: NodeSnapshotTransport,
    pub inbound: Receiver<ReceivedTabletSnapshot>,
}

impl NodeSnapshotTransport {
    pub fn bind(
        local_addr: SocketAddr,
        peers: BTreeMap<NodeId, SocketAddr>,
        work: SnapshotWorkController,
        disk: Arc<NodeDisk>,
        max_chunk_bytes: u64,
    ) -> io::Result<NodeSnapshotEndpoint> {
        if max_chunk_bytes == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "snapshot chunk size must be non-zero",
            ));
        }

        let listener = TcpListener::bind(local_addr)?;
        listener.set_nonblocking(true)?;

        let local_addr = listener.local_addr()?;
        let routes = Arc::new(RwLock::new(BTreeMap::new()));
        let shutdown = Arc::new(AtomicBool::new(false));

        let worker = spawn_listener(
            listener,
            Arc::clone(&routes),
            work.clone(),
            disk,
            max_chunk_bytes,
            Arc::clone(&shutdown),
        )?;

        let lifecycle = Arc::new(SnapshotListenerLifecycle {
            shutdown,
            worker: Mutex::new(Some(worker)),
        });

        Ok(NodeSnapshotEndpoint {
            transport: Self {
                peers: Arc::new(peers),
                routes,
                work,
                max_chunk_bytes,
                sending: Arc::default(),
                _lifecycle: lifecycle,
            },
            local_addr,
        })
    }

    /// Register one local Raft group's snapshot installation boundary.
    ///
    /// A group may be registered exactly once at a time. Slice 3 can remove a
    /// tombstoned route, after which an explicitly authorized new lifetime may
    /// register a fresh route for the same logical group.
    pub fn register_group(
        &self,
        raft_group_id: RaftGroupId,
        local_replica_id: ReplicaId,
        store: Arc<FileTabletSnapshotStore>,
    ) -> io::Result<GroupSnapshotEndpoint> {
        if raft_group_id.0 == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "snapshot route cannot use Raft group ID 0",
            ));
        }

        if local_replica_id.0 == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "snapshot route cannot use replica ID 0",
            ));
        }

        let (inbound_tx, inbound_rx) = mpsc::sync_channel(SNAPSHOT_INBOUND_CAPACITY);

        let mut routes = self
            .routes
            .write()
            .map_err(|_| io::Error::other("snapshot route registry lock is poisoned"))?;

        if routes.contains_key(&raft_group_id) {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                format!(
                    "snapshot route already exists for Raft group {}",
                    raft_group_id.0
                ),
            ));
        }

        routes.insert(
            raft_group_id,
            SnapshotRoute {
                local_replica_id,
                store,
                inbound: inbound_tx,
            },
        );

        Ok(GroupSnapshotEndpoint {
            raft_group_id,
            transport: self.clone(),
            inbound: inbound_rx,
        })
    }

    /// Register a dynamically joined local replica. Snapshot routing is
    /// group-qualified and the local replica identity is checked on every
    /// receive, so a new lifetime cannot inherit another group's route.
    pub fn register_dynamic_group(
        &self,
        raft_group_id: RaftGroupId,
        local_replica_id: ReplicaId,
        store: Arc<FileTabletSnapshotStore>,
    ) -> io::Result<GroupSnapshotEndpoint> {
        self.register_group(raft_group_id, local_replica_id, store)
    }

    /// Remove the local receive route for one exact replica lifetime.
    ///
    /// Route removal closes the admission path for new snapshot transfers;
    /// already received sessions still own only temporary files and cannot
    /// publish through a dropped group receiver.
    pub fn unregister_group(
        &self,
        raft_group_id: RaftGroupId,
        local_replica_id: ReplicaId,
    ) -> io::Result<()> {
        let mut routes = self
            .routes
            .write()
            .map_err(|_| io::Error::other("snapshot route registry lock is poisoned"))?;
        let Some(route) = routes.get(&raft_group_id) else {
            return Ok(());
        };
        if route.local_replica_id != local_replica_id {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "snapshot route for Raft group {} belongs to replica {}, not {}",
                    raft_group_id.0, route.local_replica_id.0, local_replica_id.0
                ),
            ));
        }
        routes.remove(&raft_group_id);
        Ok(())
    }

    fn send(
        &self,
        raft_group_id: RaftGroupId,
        target_node_id: NodeId,
        target_replica_id: ReplicaId,
        source: TabletSnapshotImage,
    ) -> io::Result<()> {
        if source.metadata.raft_group_id != raft_group_id {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "snapshot image belongs to Raft group {}, transport is scoped to group {}",
                    source.metadata.raft_group_id.0, raft_group_id.0,
                ),
            ));
        }

        let address = self.peers.get(&target_node_id).copied().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::NotFound,
                format!(
                    "snapshot target physical node {} has no configured address",
                    target_node_id.0
                ),
            )
        })?;

        let transfer = (raft_group_id, target_replica_id);
        if !self
            .sending
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(transfer)
        {
            return Ok(());
        }
        let sending = SendingGuard(self.sending.clone(), transfer);
        let store = self
            .routes
            .read()
            .map_err(|_| io::Error::other("snapshot route registry lock is poisoned"))?
            .get(&raft_group_id)
            .map(|route| route.store.clone())
            .ok_or_else(|| {
                io::Error::new(io::ErrorKind::NotFound, "snapshot group has no route")
            })?;
        let work = self.work.clone();
        let max_chunk_bytes = self.max_chunk_bytes;

        thread::Builder::new()
            .name(format!(
                "ragnordb-snapshot-send-{}-{}",
                raft_group_id.0, target_replica_id.0
            ))
            .spawn(move || {
                let _sending = sending;
                if let Err(error) = send_snapshot(
                    address,
                    &store,
                    raft_group_id,
                    target_replica_id,
                    source,
                    &work,
                    max_chunk_bytes,
                ) {
                    tracing::warn!(
                        raft_group_id = raft_group_id.0,
                        target_node_id = target_node_id.0,
                        target_replica_id = target_replica_id.0,
                        error = %error,
                        "tablet snapshot transfer failed",
                    );
                }
            })?;

        Ok(())
    }
}

impl GroupSnapshotEndpoint {
    #[allow(dead_code)]
    pub fn raft_group_id(&self) -> RaftGroupId {
        self.raft_group_id
    }

    pub fn is_sending(&self) -> bool {
        self.transport
            .sending
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .iter()
            .any(|(group, _)| *group == self.raft_group_id)
    }

    /// Send one group-owned snapshot to a physical node while preserving the
    /// target Raft replica identity independently.
    pub fn send(
        &self,
        target_node_id: NodeId,
        target_replica_id: ReplicaId,
        source: TabletSnapshotImage,
    ) -> io::Result<()> {
        self.transport.send(
            self.raft_group_id,
            target_node_id,
            target_replica_id,
            source,
        )
    }
}

fn spawn_listener(
    listener: TcpListener,
    routes: Arc<RwLock<BTreeMap<RaftGroupId, SnapshotRoute>>>,
    work: SnapshotWorkController,
    disk: Arc<NodeDisk>,
    max_chunk_bytes: u64,
    shutdown: Arc<AtomicBool>,
) -> io::Result<thread::JoinHandle<()>> {
    thread::Builder::new()
        .name("ragnordb-snapshot-listener".to_string())
        .spawn(move || {
            while !shutdown.load(Ordering::Acquire) {
                match listener.accept() {
                    Ok((stream, _)) => {
                        let routes = Arc::clone(&routes);
                        let work = work.clone();
                        let disk = Arc::clone(&disk);

                        // Snapshot I/O is deliberately separated from the
                        // listener so one slow snapshot cannot prevent the node
                        // from admitting another group's transfer.
                        if let Err(error) = thread::Builder::new()
                            .name("ragnordb-snapshot-receive".to_string())
                            .spawn(move || {
                                if let Err(error) =
                                    receive_snapshot(stream, &routes, &work, &disk, max_chunk_bytes)
                                {
                                    tracing::warn!(
                                        error = %error,
                                        "incoming tablet snapshot was rejected"
                                    );
                                }
                            })
                        {
                            tracing::warn!(
                                error = %error,
                                "snapshot receive worker could not be created"
                            );
                        }
                    }

                    Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(5));
                    }

                    Err(error) => {
                        tracing::warn!(
                            error = %error,
                            "snapshot listener accept failed"
                        );

                        thread::sleep(Duration::from_millis(25));
                    }
                }
            }
        })
}

fn admitted<T>(
    mut begin: impl FnMut() -> Result<T, TabletSnapshotIntegrationError>,
) -> io::Result<T> {
    let deadline = Instant::now() + ADMISSION_TIMEOUT;
    loop {
        match begin() {
            Err(TabletSnapshotIntegrationError::Work(SnapshotWorkError::LimitReached {
                ..
            })) if Instant::now() < deadline => thread::sleep(ADMISSION_RETRY),
            result => return result.map_err(|error| io::Error::other(error.to_string())),
        }
    }
}

fn send_snapshot(
    address: SocketAddr,
    store: &FileTabletSnapshotStore,
    raft_group_id: RaftGroupId,
    target_replica_id: ReplicaId,
    source: TabletSnapshotImage,
    work: &SnapshotWorkController,
    max_chunk_bytes: u64,
) -> io::Result<()> {
    let directory = store.tables_path(&source.metadata);
    let tables = source.tables().map_err(io::Error::other)?;
    let TabletSnapshotImage { mut metadata, data } = source;

    if metadata.raft_group_id != raft_group_id {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "snapshot group changed before transfer",
        ));
    }

    // The network route is selected using NodeId. Only the target replica field
    // changes here; NodeId must never be serialized as a ReplicaId.
    metadata.replica_id = target_replica_id;

    let image = TabletSnapshotImage::new(metadata, data)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error.to_string()))?;

    let permit = admitted(|| Ok(work.acquire(SnapshotWorkKind::Send)?))?;
    let mut sender = TabletSnapshotTransfer::from_image(image)
        .and_then(|transfer| transfer.into_admitted_sender(permit, max_chunk_bytes))
        .map_err(|error| io::Error::other(error.to_string()))?;

    let metadata = sender
        .metadata()
        .encode()
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error.to_string()))?;

    let mut stream = TcpStream::connect_timeout(&address, Duration::from_secs(2))?;
    stream.set_write_timeout(Some(Duration::from_secs(30)))?;

    write_frame(&mut stream, &metadata)?;

    while let Some(chunk) = sender.next_chunk() {
        write_frame(&mut stream, &chunk)?;
    }

    write_frame(&mut stream, &[])?;

    write_frame(&mut stream, &table_header(&tables))?;
    for TableFile { id, bytes, .. } in tables {
        let mut file = File::open(table_path(&directory, id))?.take(bytes);
        if io::copy(&mut file, &mut stream)? != bytes {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
    }
    stream.flush()
}

fn receive_snapshot(
    mut stream: TcpStream,
    routes: &RwLock<BTreeMap<RaftGroupId, SnapshotRoute>>,
    work: &SnapshotWorkController,
    disk: &Arc<NodeDisk>,
    max_chunk_bytes: u64,
) -> io::Result<()> {
    stream.set_read_timeout(Some(Duration::from_secs(30)))?;

    // Metadata comes first and already carries the exact group and target
    // replica identities required for node-level demultiplexing.
    let metadata_bytes = read_frame(&mut stream, MAX_METADATA_BYTES)?;

    let metadata = TabletSnapshotMetadata::decode(&metadata_bytes)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error.to_string()))?;

    let route = {
        let routes = routes
            .read()
            .map_err(|_| io::Error::other("snapshot route registry lock is poisoned"))?;

        routes
            .get(&metadata.raft_group_id)
            .cloned()
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::NotFound,
                    format!(
                        "no local snapshot route for Raft group {}",
                        metadata.raft_group_id.0
                    ),
                )
            })?
    };

    if metadata.replica_id != route.local_replica_id {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "snapshot for Raft group {} targets replica {}, \
                 but this node hosts replica {}",
                metadata.raft_group_id.0, metadata.replica_id.0, route.local_replica_id.0,
            ),
        ));
    }

    let full = |error: Error| io::Error::new(io::ErrorKind::StorageFull, error.to_string());
    let _payload_space = disk.try_reserve(metadata.total_length).map_err(full)?;
    let mut session = admitted(|| {
        TabletSnapshotReceiveSession::begin(
            work,
            route.store.as_ref(),
            metadata.clone(),
            max_chunk_bytes,
        )
    })?;

    let maximum_chunk_bytes = usize::try_from(max_chunk_bytes)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "snapshot chunk size overflow"))?;

    let mut payload = Vec::new();
    loop {
        let chunk = read_frame(&mut stream, maximum_chunk_bytes)?;

        if chunk.is_empty() {
            break;
        }

        session
            .push_chunk(&chunk)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error.to_string()))?;
        if metadata.total_length <= MAX_TABLE_HEADER_BYTES as u64 {
            payload.extend_from_slice(&chunk);
        }
    }
    let invalid = |error: String| io::Error::new(io::ErrorKind::InvalidData, error);
    let tables = if payload.is_empty() {
        Vec::new()
    } else {
        TabletSnapshotImage::new(metadata.clone(), payload)
            .map_err(|error| invalid(error.to_string()))?
            .tables()
            .map_err(|error| invalid(error.to_string()))?
    };

    let header = read_frame(&mut stream, MAX_TABLE_HEADER_BYTES)?;
    if header != table_header(&tables) {
        return Err(invalid("snapshot tables differ from its payload".into()));
    }
    if !tables.is_empty() {
        let table_bytes = tables
            .iter()
            .fold(0u64, |total, table| total.saturating_add(table.bytes));
        let _table_space = disk.try_reserve(table_bytes).map_err(full)?;
        let staged = route.store.stage_tables();
        std::fs::create_dir(staged.path())?;
        for table in tables {
            let mut file = File::create_new(table_path(staged.path(), table.id))?;
            let mut remaining = table.bytes;
            while remaining > 0 {
                let part = remaining.min(TABLE_SYNC_BYTES);
                if io::copy(&mut Read::by_ref(&mut stream).take(part), &mut file)? != part {
                    return Err(io::ErrorKind::UnexpectedEof.into());
                }
                file.sync_data()?;
                remaining -= part;
            }
            file.sync_all()?;
            table
                .verify(staged.path())
                .map_err(|error| invalid(error.to_string()))?;
        }
        route.store.publish_tables(staged, &metadata)?;
    }

    route
        .inbound
        .send(ReceivedTabletSnapshot { metadata, session })
        .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "snapshot group owner stopped"))
}

fn write_frame(stream: &mut TcpStream, bytes: &[u8]) -> io::Result<()> {
    let length = u32::try_from(bytes.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "snapshot frame too large"))?;

    stream.write_all(&length.to_be_bytes())?;
    stream.write_all(bytes)
}

fn read_frame(stream: &mut TcpStream, maximum: usize) -> io::Result<Vec<u8>> {
    let mut length = [0_u8; 4];
    stream.read_exact(&mut length)?;

    let length = u32::from_be_bytes(length) as usize;

    if length > maximum {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "snapshot frame exceeds configured bound",
        ));
    }

    let mut bytes = vec![0; length];
    stream.read_exact(&mut bytes)?;

    Ok(bytes)
}

#[cfg(test)]
mod tests {
    use std::{
        collections::{BTreeMap, BTreeSet},
        net::TcpListener,
        time::Duration,
    };

    use ragnordb_common::ids::{NodeId, RaftGroupId, ReplicaId, TabletId};

    use ragnordb_multiraft::snapshot::{SnapshotWorkController, SnapshotWorkLimits};

    use ragnordb_tablet::snapshot::{
        AppliedTabletFrontier, FileTabletSnapshotStore, TabletSnapshotConfState,
        TabletSnapshotImage, TabletSnapshotMetadata, TabletSnapshotMetadataInput,
    };

    use super::NodeSnapshotTransport;

    fn unused_address() -> std::net::SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();

        listener.local_addr().unwrap()
    }

    fn image(
        group: RaftGroupId,
        source_replica: ReplicaId,
        other_replica: ReplicaId,
        tablet_id: TabletId,
    ) -> TabletSnapshotImage {
        let payload = format!("snapshot-group-{}", group.0).into_bytes();

        let conf_state = TabletSnapshotConfState::new(
            1,
            BTreeSet::from([source_replica, other_replica]),
            BTreeSet::new(),
            BTreeSet::new(),
        )
        .unwrap();

        let metadata = TabletSnapshotMetadata::for_payload(
            TabletSnapshotMetadataInput {
                cluster_id: "snapshot-multiraft-test".to_string(),
                raft_group_id: group,
                replica_id: source_replica,
                tablet_id,
                tablet_epoch: 1,
                snapshot_id: 1,
                applied_frontier: AppliedTabletFrontier::new(1, 1),
                conf_state,
            },
            &payload,
        )
        .unwrap();

        TabletSnapshotImage::new(metadata, payload).unwrap()
    }

    #[test]
    fn one_physical_listener_demultiplexes_two_groups_and_preserves_replica_identity() {
        let node_1_addr = unused_address();
        let node_2_addr = unused_address();

        let node_1_store = tempfile::tempdir().unwrap();

        let node_2_store = tempfile::tempdir().unwrap();

        let store_1 = std::sync::Arc::new(
            FileTabletSnapshotStore::new(node_1_store.path(), 16 * 1024 * 1024).unwrap(),
        );

        let store_2 = std::sync::Arc::new(
            FileTabletSnapshotStore::new(node_2_store.path(), 16 * 1024 * 1024).unwrap(),
        );

        let limits = SnapshotWorkLimits {
            max_generations: 4,
            max_sends: 4,
            max_receives: 4,
            max_installs: 4,
        };
        let node_1 = NodeSnapshotTransport::bind(
            node_1_addr,
            BTreeMap::from([(NodeId(2), node_2_addr)]),
            SnapshotWorkController::new(limits).unwrap(),
            ragnordb_common::disk::NodeDisk::unlimited(),
            64 * 1024,
        )
        .unwrap();

        let node_2 = NodeSnapshotTransport::bind(
            node_2_addr,
            BTreeMap::from([(NodeId(1), node_1_addr)]),
            SnapshotWorkController::new(limits).unwrap(),
            ragnordb_common::disk::NodeDisk::unlimited(),
            64 * 1024,
        )
        .unwrap();

        let group_10_sender = node_1
            .transport
            .register_group(RaftGroupId(10), ReplicaId(101), store_1.clone())
            .unwrap();

        let group_20_sender = node_1
            .transport
            .register_group(RaftGroupId(20), ReplicaId(301), store_1)
            .unwrap();

        let group_10_receiver = node_2
            .transport
            .register_group(RaftGroupId(10), ReplicaId(205), store_2.clone())
            .unwrap();

        let group_20_receiver = node_2
            .transport
            .register_group(RaftGroupId(20), ReplicaId(405), store_2)
            .unwrap();

        group_10_sender
            .send(
                NodeId(2),
                ReplicaId(205),
                image(
                    RaftGroupId(10),
                    ReplicaId(101),
                    ReplicaId(205),
                    TabletId(10),
                ),
            )
            .unwrap();

        group_20_sender
            .send(
                NodeId(2),
                ReplicaId(405),
                image(
                    RaftGroupId(20),
                    ReplicaId(301),
                    ReplicaId(405),
                    TabletId(20),
                ),
            )
            .unwrap();

        let received_10 = group_10_receiver
            .inbound
            .recv_timeout(Duration::from_secs(2))
            .unwrap();

        let received_20 = group_20_receiver
            .inbound
            .recv_timeout(Duration::from_secs(2))
            .unwrap();

        assert_eq!(received_10.metadata.raft_group_id, RaftGroupId(10),);

        assert_eq!(
            received_10.metadata.replica_id,
            ReplicaId(205),
            "physical NodeId(2) must never overwrite ReplicaId(205)",
        );

        assert_eq!(received_20.metadata.raft_group_id, RaftGroupId(20),);

        assert_eq!(received_20.metadata.replica_id, ReplicaId(405),);
    }

    /// Realistic bug caught: a tombstoned replica must close its snapshot
    /// receive route so a delayed transfer cannot be queued for a detached
    /// tablet worker.
    #[test]
    fn unregister_group_closes_the_exact_snapshot_route() {
        let node = NodeSnapshotTransport::bind(
            unused_address(),
            BTreeMap::new(),
            SnapshotWorkController::default(),
            ragnordb_common::disk::NodeDisk::unlimited(),
            64 * 1024,
        )
        .unwrap();
        let store_dir = tempfile::tempdir().unwrap();
        let store = std::sync::Arc::new(
            FileTabletSnapshotStore::new(store_dir.path(), 1024 * 1024).unwrap(),
        );

        node.transport
            .register_group(RaftGroupId(40), ReplicaId(401), store.clone())
            .unwrap();
        node.transport
            .unregister_group(RaftGroupId(40), ReplicaId(401))
            .unwrap();

        // The route is gone, so the same identity can only be observed after
        // an explicit new registration by the lifecycle manager.
        node.transport
            .register_group(RaftGroupId(40), ReplicaId(401), store)
            .unwrap();
    }
}
