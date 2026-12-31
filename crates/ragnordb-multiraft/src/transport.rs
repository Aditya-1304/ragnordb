//! physical node Raft transport for multiple independent Raft groups
//!
//! The reusable Raft crate intentionally knows only replica identities.
//! RagnorDB owns the additional `(raft_group_id, replica_id) -> node_id`
//! routing layer required when one process hosts many independent groups.

use std::{
    collections::{BTreeMap, VecDeque},
    io,
    net::{SocketAddr, TcpListener},
    sync::{
        Arc, Mutex, RwLock,
        atomic::{AtomicBool, AtomicU64, Ordering},
        mpsc::{self, Receiver, RecvTimeoutError, SyncSender, TryRecvError, TrySendError},
    },
    thread,
    time::{Duration, Instant},
};

use prost::Message as ProstMessage;
use raft::{
    message::{Envelope, Message},
    runtime::transport_tcp::TcpEnvelopeCodec,
    storage::codec::{CommandCodec, SnapshotCodec},
};
use ragnordb_common::{
    ids::{NodeId, RaftGroupId, ReplicaId},
    memory::{MemoryCharge, MemoryUse, progress_charge},
    proto::raft::RaftTransportEnvelope,
    raft_bootstrap::RaftGroupBootstrap,
    rpc_codec::{MessageType, RpcFrame},
};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener as TokioTcpListener, TcpStream as TokioTcpStream},
    runtime::Builder,
    sync::{Notify, Semaphore, watch},
    time::timeout,
};

use crate::host::{RaftMessageEnvelope, RoutedRaftMessage};

const MULTIRAFT_WIRE_VERSION: u8 = 1;
const MULTIRAFT_RAFT_MESSAGE_TYPE: u8 = 0x01;
const MULTIRAFT_HEARTBEAT_BATCH_TYPE: u8 = 0x0B;
const MULTIRAFT_FRAME_HEADER_BYTES: usize = 14;
const MAX_MULTIRAFT_FRAME_BYTES: usize = 64 * 1024 * 1024;
const MAX_HEARTBEAT_BATCH_ITEMS: usize = 64;
const HEARTBEAT_BATCH_COUNT_BYTES: usize = 4;
const HEARTBEAT_BATCH_ITEM_LENGTH_BYTES: usize = 4;
const CONNECT_TIMEOUT: Duration = Duration::from_millis(250);
const OUTBOUND_BATCH_BYTES: usize = 64 * 1024;
const INBOUND_BUFFER_BYTES: usize = 64 * 1024;
const OUTBOUND_WRITE_TIMEOUT: Duration = Duration::from_secs(2);
const CONNECTION_READ_TIMEOUT: Duration = Duration::from_millis(100);
const HANDSHAKE_MAGIC: &[u8; 8] = b"RAGNOMR1";
const HANDSHAKE_VERSION: u8 = 1;
const HANDSHAKE_FIXED_BYTES: usize = 8 + 1 + 8 + 2;

/// Node-local limits for the physical MultiRaft transport.
///
/// Raft control and bulk traffic retain independent receive budgets. RPC
/// traffic has its own bounded queue and shares the bulk byte/capacity limits
/// so gateway bursts cannot consume the election/control lane. The frame limit
/// is checked before a payload buffer is allocated by the listener.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeRaftTransportConfig {
    pub max_frame_bytes: usize,
    pub control_queue_capacity: usize,
    pub bulk_queue_capacity: usize,
    pub control_queue_bytes: usize,
    pub bulk_queue_bytes: usize,
    pub outbound_queue_capacity: usize,
    pub outbound_queue_bytes: usize,
    pub inbound_connection_capacity: usize,
    /// Retained for configuration compatibility. The evented reactor no
    /// longer allocates one blocking worker per connection; active
    /// connections are bounded by `inbound_connection_capacity`.
    pub inbound_connection_workers: usize,
    pub cluster_id: Option<String>,
}

impl Default for NodeRaftTransportConfig {
    fn default() -> Self {
        Self {
            max_frame_bytes: MAX_MULTIRAFT_FRAME_BYTES,
            control_queue_capacity: 256,
            bulk_queue_capacity: 1_024,
            control_queue_bytes: 256 * 1024,
            bulk_queue_bytes: MAX_MULTIRAFT_FRAME_BYTES + MULTIRAFT_FRAME_HEADER_BYTES,
            outbound_queue_capacity: 1_024,
            outbound_queue_bytes: 64 * 1024 * 1024,
            inbound_connection_capacity: 128,
            inbound_connection_workers: 16,
            cluster_id: None,
        }
    }
}

impl NodeRaftTransportConfig {
    fn validate(&self) -> io::Result<()> {
        if self.max_frame_bytes == 0 || self.max_frame_bytes > u32::MAX as usize {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "MultiRaft frame limit must fit a non-zero u32 length",
            ));
        }

        if self.control_queue_capacity == 0
            || self.bulk_queue_capacity == 0
            || self.control_queue_bytes == 0
            || self.bulk_queue_bytes == 0
            || self.outbound_queue_capacity == 0
            || self.outbound_queue_bytes == 0
            || self.inbound_connection_capacity == 0
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "MultiRaft transport queue limits must be non-zero",
            ));
        }

        if let Some(cluster_id) = self.cluster_id.as_ref() {
            if cluster_id.trim().is_empty() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "MultiRaft cluster identity cannot be empty",
                ));
            }
            if cluster_id.len() > u16::MAX as usize {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "MultiRaft cluster identity must fit the handshake length field",
                ));
            }
        }

        Ok(())
    }

    pub fn with_cluster_id(mut self, cluster_id: impl Into<String>) -> Self {
        self.cluster_id = Some(cluster_id.into());
        self
    }
}

/// Identity codec for already serialized database command/snapshot bytes.
#[derive(Debug, Clone, Copy, Default)]
pub struct BytesCodec;

impl CommandCodec<Vec<u8>> for BytesCodec {
    fn encode(&self, command: &Vec<u8>) -> io::Result<Vec<u8>> {
        Ok(command.clone())
    }

    fn decode(&self, bytes: &[u8]) -> io::Result<Vec<u8>> {
        Ok(bytes.to_vec())
    }
}

impl SnapshotCodec<Vec<u8>> for BytesCodec {
    fn encode(&self, snapshot: &Vec<u8>) -> io::Result<Vec<u8>> {
        Ok(snapshot.clone())
    }

    fn decode(&self, bytes: &[u8]) -> io::Result<Vec<u8>> {
        Ok(bytes.to_vec())
    }
}

type ByteEnvelopeCodec = TcpEnvelopeCodec<Vec<u8>, Vec<u8>, BytesCodec, BytesCodec>;

/// One physical-node endpoint shared by every Raft group on that node.
pub struct NodeRaftEndpoint {
    pub transport: NodeRaftTransport,
    pub inbound: NodeRaftInbound,
    pub rpc_inbound: NodeRpcInbound,
    pub local_addr: SocketAddr,
}

/// An authenticated RPC frame received from another physical node.
///
/// The source node comes from the connection handshake rather than the
/// untrusted protobuf body. Request payloads may still carry a Raft replica
/// identity, but the physical-node identity is always transport-authoritative.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RoutedRpcMessage {
    pub source_node_id: NodeId,
    pub frame: RpcFrame,
}

/// Priority-aware receive side of the physical-node transport.
///
/// Control traffic is always checked before bulk traffic. The receive methods
/// return only the decoded Raft envelope; byte reservations are released at
/// that exact handoff, so queued memory remains bounded until the host owns the
/// message.
pub struct NodeRaftInbound {
    control: InboundQueueReceiver,
    bulk: InboundQueueReceiver,
    wake: Arc<Mutex<Option<thread::Thread>>>,
}

impl NodeRaftInbound {
    /// Register the host thread so authenticated transport delivery wakes the
    /// sparse scheduler immediately instead of waiting for a polling interval.
    pub fn bind_current_thread(&self) {
        *self
            .wake
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(thread::current());
    }
}

/// Bounded receive side for gateway, tablet, and metadata RPC traffic.
///
/// RPC traffic is intentionally isolated from Raft control and bulk lanes so
/// a request burst cannot starve elections or consume the Raft scheduler's
/// queue budget. The byte reservation is released only when the caller takes
/// ownership of the decoded message.
pub struct NodeRpcInbound {
    receiver: InboundRpcQueueReceiver,
    wake: Arc<Mutex<Option<thread::Thread>>>,
}

impl NodeRpcInbound {
    /// Register the dispatcher thread so physical frame arrival can wake it
    /// without requiring a polling sleep or a per-request worker.
    pub fn bind_current_thread(&self) {
        *self
            .wake
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(thread::current());
    }

    pub fn try_recv(&self) -> Result<RoutedRpcMessage, TryRecvError> {
        self.receiver.try_recv()
    }

    pub fn recv_timeout(&self, timeout: Duration) -> Result<RoutedRpcMessage, RecvTimeoutError> {
        self.receiver.recv_timeout(timeout)
    }

    pub fn recv(&self) -> Result<RoutedRpcMessage, mpsc::RecvError> {
        self.receiver.recv()
    }
}

impl NodeRaftInbound {
    pub fn try_recv(&self) -> Result<RoutedRaftMessage, TryRecvError> {
        match self.control.try_recv() {
            Ok(message) => Ok(message),
            Err(TryRecvError::Disconnected) => self.bulk.try_recv(),
            Err(TryRecvError::Empty) => self.bulk.try_recv(),
        }
    }

    pub fn recv_timeout(&self, timeout: Duration) -> Result<RoutedRaftMessage, RecvTimeoutError> {
        let deadline = Instant::now().checked_add(timeout);

        loop {
            match self.try_recv() {
                Ok(message) => return Ok(message),
                Err(TryRecvError::Disconnected) => return Err(RecvTimeoutError::Disconnected),
                Err(TryRecvError::Empty) => {}
            }

            let Some(deadline) = deadline else {
                // Duration::MAX cannot be represented as an Instant deadline
                // on all platforms. Keep this effectively-unbounded receive
                // blocking without turning the overflow case into a hot spin.
                thread::sleep(Duration::from_millis(10));
                continue;
            };

            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(RecvTimeoutError::Timeout);
            }

            thread::sleep(remaining.min(Duration::from_millis(1)));
        }
    }

    pub fn recv(&self) -> Result<RoutedRaftMessage, mpsc::RecvError> {
        loop {
            match self.try_recv() {
                Ok(message) => return Ok(message),
                Err(TryRecvError::Disconnected) => return Err(mpsc::RecvError),
                Err(TryRecvError::Empty) => thread::sleep(Duration::from_millis(1)),
            }
        }
    }
}

struct QueuedInbound {
    message: RoutedRaftMessage,
    wire_bytes: usize,
    enqueued_at: Option<Instant>,
    _memory: MemoryCharge,
}

#[derive(Clone)]
struct InboundQueueSender {
    sender: SyncSender<QueuedInbound>,
    available_bytes: Arc<std::sync::atomic::AtomicUsize>,
    max_bytes: usize,
    wake: Arc<Mutex<Option<thread::Thread>>>,
}

struct InboundQueueReceiver {
    receiver: Receiver<QueuedInbound>,
    available_bytes: Arc<std::sync::atomic::AtomicUsize>,
}

struct QueuedRpcInbound {
    message: RoutedRpcMessage,
    wire_bytes: usize,
    _memory: MemoryCharge,
}

#[derive(Clone)]
struct InboundRpcQueueSender {
    sender: SyncSender<QueuedRpcInbound>,
    available_bytes: Arc<std::sync::atomic::AtomicUsize>,
    max_bytes: usize,
    wake: Arc<Mutex<Option<thread::Thread>>>,
}

struct InboundRpcQueueReceiver {
    receiver: Receiver<QueuedRpcInbound>,
    available_bytes: Arc<std::sync::atomic::AtomicUsize>,
}

#[derive(Clone)]
struct InboundSenders {
    control: InboundQueueSender,
    bulk: InboundQueueSender,
    rpc: InboundRpcQueueSender,
}

impl InboundSenders {
    fn try_send(&self, message: RoutedRaftMessage, wire_bytes: usize) -> io::Result<()> {
        if crate::host::is_control_message(&message.envelope) {
            self.control.try_send(message, wire_bytes)
        } else {
            self.bulk.try_send(message, wire_bytes)
        }
    }

    fn try_send_rpc(&self, message: RoutedRpcMessage, wire_bytes: usize) -> io::Result<()> {
        self.rpc.try_send(message, wire_bytes)
    }
}

impl InboundQueueSender {
    fn try_send(&self, message: RoutedRaftMessage, wire_bytes: usize) -> io::Result<()> {
        if wire_bytes > self.max_bytes {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "MultiRaft transport queue cannot admit this message",
            ));
        }

        self.reserve(wire_bytes)?;

        let raft_group_id = message.raft_group_id;
        let peer_replica_id = ReplicaId::from_raft(message.envelope.from);
        let queued = QueuedInbound {
            message,
            wire_bytes,
            enqueued_at: crate::diagnostics::enabled().then(Instant::now),
            _memory: progress_charge(MemoryUse::Transport, wire_bytes),
        };
        match self.sender.try_send(queued) {
            Ok(()) => {
                record_inbound_queue_admission(raft_group_id, peer_replica_id, wire_bytes);
                wake_thread(&self.wake);
                Ok(())
            }
            Err(TrySendError::Full(_)) => {
                self.release(wire_bytes);
                Err(io::Error::new(
                    io::ErrorKind::WouldBlock,
                    "MultiRaft transport queue is full",
                ))
            }
            Err(TrySendError::Disconnected(_)) => {
                self.release(wire_bytes);
                Err(io::Error::new(
                    io::ErrorKind::BrokenPipe,
                    "MultiRaft inbound receiver has stopped",
                ))
            }
        }
    }

    fn reserve(&self, wire_bytes: usize) -> io::Result<()> {
        let mut available = self.available_bytes.load(Ordering::Acquire);

        loop {
            if available < wire_bytes {
                return Err(io::Error::new(
                    io::ErrorKind::WouldBlock,
                    "MultiRaft transport byte budget is full",
                ));
            }

            match self.available_bytes.compare_exchange(
                available,
                available - wire_bytes,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return Ok(()),
                Err(updated) => available = updated,
            }
        }
    }

    fn release(&self, wire_bytes: usize) {
        self.available_bytes
            .fetch_add(wire_bytes, Ordering::Release);
    }
}

impl InboundQueueReceiver {
    fn try_recv(&self) -> Result<RoutedRaftMessage, TryRecvError> {
        self.receiver.try_recv().map(|queued| {
            self.available_bytes
                .fetch_add(queued.wire_bytes, Ordering::Release);
            record_inbound_queue_completion(&queued.message, queued.wire_bytes, queued.enqueued_at);
            queued.message
        })
    }
}

impl InboundRpcQueueSender {
    fn try_send(&self, message: RoutedRpcMessage, wire_bytes: usize) -> io::Result<()> {
        if wire_bytes > self.max_bytes {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "MultiRaft RPC queue cannot admit this message",
            ));
        }

        reserve_bytes(
            &self.available_bytes,
            wire_bytes,
            "MultiRaft RPC transport byte budget is full",
        )?;

        match self.sender.try_send(QueuedRpcInbound {
            message,
            wire_bytes,
            _memory: progress_charge(MemoryUse::Transport, wire_bytes),
        }) {
            Ok(()) => {
                if let Some(dispatcher) = self
                    .wake
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .as_ref()
                    .cloned()
                {
                    dispatcher.unpark();
                }
                Ok(())
            }
            Err(TrySendError::Full(_)) => {
                release_bytes(&self.available_bytes, wire_bytes);
                Err(io::Error::new(
                    io::ErrorKind::WouldBlock,
                    "MultiRaft RPC queue is full",
                ))
            }
            Err(TrySendError::Disconnected(_)) => {
                release_bytes(&self.available_bytes, wire_bytes);
                Err(io::Error::new(
                    io::ErrorKind::BrokenPipe,
                    "MultiRaft RPC inbound receiver has stopped",
                ))
            }
        }
    }
}

impl InboundRpcQueueReceiver {
    fn try_recv(&self) -> Result<RoutedRpcMessage, TryRecvError> {
        self.receiver.try_recv().map(|queued| {
            release_bytes(&self.available_bytes, queued.wire_bytes);
            queued.message
        })
    }

    fn recv_timeout(&self, timeout: Duration) -> Result<RoutedRpcMessage, RecvTimeoutError> {
        self.receiver.recv_timeout(timeout).map(|queued| {
            release_bytes(&self.available_bytes, queued.wire_bytes);
            queued.message
        })
    }

    fn recv(&self) -> Result<RoutedRpcMessage, mpsc::RecvError> {
        self.receiver.recv().map(|queued| {
            release_bytes(&self.available_bytes, queued.wire_bytes);
            queued.message
        })
    }
}

fn reserve_bytes(
    available_bytes: &std::sync::atomic::AtomicUsize,
    wire_bytes: usize,
    exhausted_message: &str,
) -> io::Result<()> {
    let mut available = available_bytes.load(Ordering::Acquire);

    loop {
        if available < wire_bytes {
            return Err(io::Error::new(io::ErrorKind::WouldBlock, exhausted_message));
        }

        match available_bytes.compare_exchange(
            available,
            available - wire_bytes,
            Ordering::AcqRel,
            Ordering::Acquire,
        ) {
            Ok(_) => return Ok(()),
            Err(updated) => available = updated,
        }
    }
}

fn release_bytes(available_bytes: &std::sync::atomic::AtomicUsize, wire_bytes: usize) {
    available_bytes.fetch_add(wire_bytes, Ordering::Release);
}

fn wake_thread(wake: &Arc<Mutex<Option<thread::Thread>>>) {
    if let Some(thread) = wake
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .as_ref()
        .cloned()
    {
        thread.unpark();
    }
}

fn inbound_queues(
    config: &NodeRaftTransportConfig,
) -> (InboundSenders, NodeRaftInbound, NodeRpcInbound) {
    let (control_sender, control_receiver) = mpsc::sync_channel(config.control_queue_capacity);
    let (bulk_sender, bulk_receiver) = mpsc::sync_channel(config.bulk_queue_capacity);
    let (rpc_sender, rpc_receiver) = mpsc::sync_channel(config.bulk_queue_capacity);

    let control_bytes = Arc::new(std::sync::atomic::AtomicUsize::new(
        config.control_queue_bytes,
    ));
    let bulk_bytes = Arc::new(std::sync::atomic::AtomicUsize::new(config.bulk_queue_bytes));
    let rpc_bytes = Arc::new(std::sync::atomic::AtomicUsize::new(config.bulk_queue_bytes));
    let rpc_wake = Arc::new(Mutex::new(None));
    let raft_wake = Arc::new(Mutex::new(None));

    (
        InboundSenders {
            control: InboundQueueSender {
                sender: control_sender,
                available_bytes: Arc::clone(&control_bytes),
                max_bytes: config.control_queue_bytes,
                wake: raft_wake.clone(),
            },
            bulk: InboundQueueSender {
                sender: bulk_sender,
                available_bytes: Arc::clone(&bulk_bytes),
                max_bytes: config.bulk_queue_bytes,
                wake: raft_wake.clone(),
            },
            rpc: InboundRpcQueueSender {
                sender: rpc_sender,
                available_bytes: Arc::clone(&rpc_bytes),
                max_bytes: config.bulk_queue_bytes,
                wake: rpc_wake.clone(),
            },
        },
        NodeRaftInbound {
            control: InboundQueueReceiver {
                receiver: control_receiver,
                available_bytes: control_bytes,
            },
            bulk: InboundQueueReceiver {
                receiver: bulk_receiver,
                available_bytes: bulk_bytes,
            },
            wake: raft_wake,
        },
        NodeRpcInbound {
            receiver: InboundRpcQueueReceiver {
                receiver: rpc_receiver,
                available_bytes: rpc_bytes,
            },
            wake: rpc_wake,
        },
    )
}

struct QueuedOutbound {
    payload: Vec<u8>,
    wire_bytes: usize,
    raft_group_id: RaftGroupId,
    class: OutboundClass,
    coalescible_heartbeat: bool,
    metric_members: Vec<OutboundMetricMember>,
    delivery: Option<Arc<AtomicU64>>,
    _memory: MemoryCharge,
}

const RPC_QUEUED: u64 = 0;
const RPC_DROPPED: u64 = u64::MAX;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RpcDeliveryStatus {
    Pending,
    Undelivered,
    ConnectionLost,
}

#[derive(Debug)]
pub struct RpcDelivery {
    sent_on: Arc<AtomicU64>,
    connection: Option<Arc<AtomicU64>>,
}

impl RpcDelivery {
    pub fn status(&self) -> RpcDeliveryStatus {
        match (self.sent_on.load(Ordering::Acquire), &self.connection) {
            (RPC_DROPPED, _) => RpcDeliveryStatus::Undelivered,
            (RPC_QUEUED, _) | (_, None) => RpcDeliveryStatus::Pending,
            (sent_on, Some(connection)) if connection.load(Ordering::Acquire) != sent_on => {
                RpcDeliveryStatus::ConnectionLost
            }
            _ => RpcDeliveryStatus::Pending,
        }
    }
}

#[derive(Debug, Clone, Copy)]
enum PipelineMessageKind {
    AppendEntries { entry_count: usize },
    AppendEntriesResponse,
    Other,
}

#[derive(Debug, Clone)]
struct OutboundMetricMember {
    raft_group_id: RaftGroupId,
    follower_replica_id: ReplicaId,
    wire_bytes: usize,
    enqueued_at: Instant,
    kind: PipelineMessageKind,
    persistence_completed_at: Option<Instant>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OutboundClass {
    RaftControl,
    Rpc,
    RaftBulk,
}

#[derive(Default)]
struct OutboundPeerState {
    control: VecDeque<QueuedOutbound>,
    rpc: VecDeque<QueuedOutbound>,
    bulk: VecDeque<QueuedOutbound>,
    queued_bytes: usize,
}

struct OutboundPeer {
    target_node_id: NodeId,
    address: SocketAddr,
    local_node_id: NodeId,
    cluster_id: Option<String>,
    max_queue_capacity: usize,
    max_queue_bytes: usize,
    max_frame_bytes: usize,
    shutdown: Arc<AtomicBool>,
    connection: Arc<AtomicU64>,
    state: Mutex<OutboundPeerState>,
    wake: Arc<Notify>,
}

impl OutboundPeer {
    fn try_send(
        &self,
        payload: Vec<u8>,
        raft_group_id: RaftGroupId,
        class: OutboundClass,
        coalescible_heartbeat: bool,
        metric_member: Option<OutboundMetricMember>,
    ) -> io::Result<()> {
        self.enqueue(
            payload,
            raft_group_id,
            class,
            coalescible_heartbeat,
            metric_member,
            None,
        )
    }

    fn enqueue(
        &self,
        payload: Vec<u8>,
        raft_group_id: RaftGroupId,
        class: OutboundClass,
        coalescible_heartbeat: bool,
        metric_member: Option<OutboundMetricMember>,
        delivery: Option<Arc<AtomicU64>>,
    ) -> io::Result<()> {
        let wire_bytes = payload.len();
        let mut state = self
            .state
            .lock()
            .map_err(|_| io::Error::other("MultiRaft outbound queue lock is poisoned"))?;

        if wire_bytes > self.max_queue_bytes {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "MultiRaft outbound queue cannot admit this message",
            ));
        }

        let full = match class {
            OutboundClass::RaftControl => state.control.len() >= self.max_queue_capacity,
            OutboundClass::Rpc | OutboundClass::RaftBulk => {
                state.rpc.len() + state.bulk.len() >= self.max_queue_capacity
                    || state.queued_bytes.saturating_add(wire_bytes) > self.max_queue_bytes
            }
        };
        if full {
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "MultiRaft outbound queue is full",
            ));
        }

        let metric_members = metric_member
            .map(|mut member| {
                member.enqueued_at = Instant::now();
                member.wire_bytes = wire_bytes;
                member
            })
            .into_iter()
            .collect::<Vec<_>>();
        let metric_member_for_record = metric_members.first().cloned();
        let queued = QueuedOutbound {
            payload,
            wire_bytes,
            raft_group_id,
            class,
            coalescible_heartbeat,
            metric_members,
            delivery,
            _memory: progress_charge(MemoryUse::Transport, wire_bytes),
        };
        match class {
            OutboundClass::RaftControl => state.control.push_back(queued),
            OutboundClass::Rpc => state.rpc.push_back(queued),
            OutboundClass::RaftBulk => state.bulk.push_back(queued),
        }
        state.queued_bytes = state.queued_bytes.saturating_add(wire_bytes);
        drop(state);
        if let Some(member) = metric_member_for_record.as_ref() {
            record_outbound_queue_admission(member);
        }
        self.wake.notify_one();
        Ok(())
    }

    fn pop_next(&self) -> Option<QueuedOutbound> {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());

        if self.shutdown.load(Ordering::Acquire) {
            return None;
        }

        if let Some(message) = state.control.pop_front() {
            if !message.coalescible_heartbeat {
                return Some(message);
            }

            let mut messages = vec![message];
            let mut encoded_bytes = messages[0].payload.len();
            while messages.len() < MAX_HEARTBEAT_BATCH_ITEMS {
                let Some(next) = state.control.front() else {
                    break;
                };
                if !next.coalescible_heartbeat {
                    break;
                }

                let projected_body_bytes = HEARTBEAT_BATCH_COUNT_BYTES
                    .saturating_add(
                        messages
                            .len()
                            .saturating_add(1)
                            .saturating_mul(HEARTBEAT_BATCH_ITEM_LENGTH_BYTES),
                    )
                    .saturating_add(encoded_bytes)
                    .saturating_add(next.payload.len());
                if MULTIRAFT_FRAME_HEADER_BYTES.saturating_add(projected_body_bytes)
                    > self.max_frame_bytes
                {
                    break;
                }

                let next = state
                    .control
                    .pop_front()
                    .expect("control queue front was checked above");
                encoded_bytes = encoded_bytes.saturating_add(next.payload.len());
                messages.push(next);
            }

            if messages.len() == 1 {
                return messages.pop();
            }

            let wire_bytes = messages.iter().map(|message| message.wire_bytes).sum();
            let first = messages
                .first()
                .expect("heartbeat batch contains at least one item");
            let raft_group_id = first.raft_group_id;
            let class = first.class;
            let payloads = messages
                .iter()
                .map(|message| message.payload.as_slice())
                .collect::<Vec<_>>();
            let payload = encode_heartbeat_batch(&payloads, self.max_frame_bytes)
                .expect("admitted heartbeat records must fit the batch frame limit");
            let metric_members = messages
                .into_iter()
                .flat_map(|message| message.metric_members)
                .collect();
            return Some(QueuedOutbound {
                payload,
                wire_bytes,
                raft_group_id,
                class,
                coalescible_heartbeat: false,
                metric_members,
                delivery: None,
                _memory: progress_charge(MemoryUse::Transport, wire_bytes),
            });
        }
        if let Some(message) = state.rpc.pop_front() {
            return Some(message);
        }
        if let Some(message) = state.bulk.pop_front() {
            return Some(message);
        }

        None
    }

    async fn next(&self) -> Option<QueuedOutbound> {
        loop {
            let notified = self.wake.notified();
            if let Some(message) = self.pop_next() {
                return Some(message);
            }
            if self.shutdown.load(Ordering::Acquire) {
                return None;
            }
            notified.await;
        }
    }

    fn finish(&self, message: &QueuedOutbound) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        state.queued_bytes = state.queued_bytes.saturating_sub(message.wire_bytes);
        drop(state);
        for member in &message.metric_members {
            record_outbound_queue_completion(member);
        }
    }
}

fn record_outbound_queue_admission(member: &OutboundMetricMember) {
    if !crate::diagnostics::enabled() {
        return;
    }

    let group_id = member.raft_group_id.0.to_string();
    let follower_id = member.follower_replica_id.0.to_string();
    metrics::gauge!(
        "ragnordb_raft_transport_outbound_queue_count",
        "raft_group_id" => group_id.clone(),
        "follower_replica_id" => follower_id.clone()
    )
    .increment(1.0);
    metrics::gauge!(
        "ragnordb_raft_transport_outbound_queue_bytes",
        "raft_group_id" => group_id.clone(),
        "follower_replica_id" => follower_id.clone()
    )
    .increment(member.wire_bytes as f64);

    match member.kind {
        PipelineMessageKind::AppendEntries { entry_count } => {
            metrics::counter!(
                "ragnordb_raft_pipeline_append_entries_total",
                "raft_group_id" => group_id.clone(),
                "follower_replica_id" => follower_id.clone()
            )
            .increment(1);
            metrics::counter!(
                "ragnordb_raft_pipeline_append_entries_bytes_total",
                "raft_group_id" => group_id.clone(),
                "follower_replica_id" => follower_id.clone()
            )
            .increment(member.wire_bytes as u64);
            metrics::histogram!(
                "ragnordb_raft_pipeline_append_entries_entries",
                "raft_group_id" => group_id.clone(),
                "follower_replica_id" => follower_id.clone()
            )
            .record(entry_count as f64);
            metrics::histogram!(
                "ragnordb_raft_pipeline_append_entries_bytes",
                "raft_group_id" => group_id.clone(),
                "follower_replica_id" => follower_id.clone()
            )
            .record(member.wire_bytes as f64);
            if let Some(persisted_at) = member.persistence_completed_at {
                metrics::histogram!(
                    "ragnordb_raft_pipeline_persisted_to_append_entries_queued_seconds",
                    "raft_group_id" => group_id,
                    "follower_replica_id" => follower_id
                )
                .record(
                    Instant::now()
                        .saturating_duration_since(persisted_at)
                        .as_secs_f64(),
                );
            }
        }
        PipelineMessageKind::AppendEntriesResponse => {
            metrics::counter!(
                "ragnordb_raft_pipeline_append_entries_responses_queued_total",
                "raft_group_id" => group_id.clone(),
                "follower_replica_id" => follower_id.clone()
            )
            .increment(1);
            if let Some(persisted_at) = member.persistence_completed_at {
                metrics::histogram!(
                    "ragnordb_raft_pipeline_follower_persisted_to_response_queued_seconds",
                    "raft_group_id" => group_id,
                    "follower_replica_id" => follower_id
                )
                .record(
                    Instant::now()
                        .saturating_duration_since(persisted_at)
                        .as_secs_f64(),
                );
            }
        }
        PipelineMessageKind::Other => {}
    }
}

fn record_outbound_queue_completion(member: &OutboundMetricMember) {
    if !crate::diagnostics::enabled() {
        return;
    }

    let group_id = member.raft_group_id.0.to_string();
    let follower_id = member.follower_replica_id.0.to_string();
    metrics::gauge!(
        "ragnordb_raft_transport_outbound_queue_count",
        "raft_group_id" => group_id.clone(),
        "follower_replica_id" => follower_id.clone()
    )
    .decrement(1.0);
    metrics::gauge!(
        "ragnordb_raft_transport_outbound_queue_bytes",
        "raft_group_id" => group_id,
        "follower_replica_id" => follower_id
    )
    .decrement(member.wire_bytes as f64);
}

fn record_outbound_queue_wait(member: &OutboundMetricMember) {
    if !crate::diagnostics::enabled() {
        return;
    }

    let (name, group_id, follower_id) = match member.kind {
        PipelineMessageKind::AppendEntries { .. } => (
            "ragnordb_raft_pipeline_append_entries_queue_wait_seconds",
            member.raft_group_id.0.to_string(),
            member.follower_replica_id.0.to_string(),
        ),
        PipelineMessageKind::AppendEntriesResponse => (
            "ragnordb_raft_pipeline_response_queue_wait_seconds",
            member.raft_group_id.0.to_string(),
            member.follower_replica_id.0.to_string(),
        ),
        PipelineMessageKind::Other => return,
    };
    metrics::histogram!(
        name,
        "raft_group_id" => group_id,
        "follower_replica_id" => follower_id
    )
    .record(member.enqueued_at.elapsed().as_secs_f64());
}

fn record_outbound_write_complete(
    member: &OutboundMetricMember,
    write_elapsed: Duration,
    completed_at: Instant,
) {
    if !crate::diagnostics::enabled() {
        return;
    }

    let (queue_to_write_name, group_id, follower_id) = match member.kind {
        PipelineMessageKind::AppendEntries { .. } => (
            "ragnordb_raft_pipeline_append_entries_queued_to_socket_write_complete_seconds",
            member.raft_group_id.0.to_string(),
            member.follower_replica_id.0.to_string(),
        ),
        PipelineMessageKind::AppendEntriesResponse => (
            "ragnordb_raft_pipeline_response_queued_to_socket_write_complete_seconds",
            member.raft_group_id.0.to_string(),
            member.follower_replica_id.0.to_string(),
        ),
        PipelineMessageKind::Other => return,
    };
    metrics::histogram!(
        queue_to_write_name,
        "raft_group_id" => group_id.clone(),
        "follower_replica_id" => follower_id.clone()
    )
    .record(
        completed_at
            .saturating_duration_since(member.enqueued_at)
            .as_secs_f64(),
    );
    metrics::histogram!(
        "ragnordb_raft_pipeline_socket_write_seconds",
        "raft_group_id" => group_id,
        "follower_replica_id" => follower_id
    )
    .record(write_elapsed.as_secs_f64());
}

fn record_inbound_queue_admission(
    raft_group_id: RaftGroupId,
    peer_replica_id: ReplicaId,
    wire_bytes: usize,
) {
    if !crate::diagnostics::enabled() {
        return;
    }

    let group_id = raft_group_id.0.to_string();
    let peer_id = peer_replica_id.0.to_string();
    metrics::gauge!(
        "ragnordb_raft_transport_inbound_queue_count",
        "raft_group_id" => group_id.clone(),
        "peer_replica_id" => peer_id.clone()
    )
    .increment(1.0);
    metrics::gauge!(
        "ragnordb_raft_transport_inbound_queue_bytes",
        "raft_group_id" => group_id,
        "peer_replica_id" => peer_id
    )
    .increment(wire_bytes as f64);
}

fn record_inbound_queue_completion(
    message: &RoutedRaftMessage,
    wire_bytes: usize,
    enqueued_at: Option<Instant>,
) {
    if !crate::diagnostics::enabled() {
        return;
    }

    let group_id = message.raft_group_id.0.to_string();
    let peer_id = ReplicaId::from_raft(message.envelope.from).0.to_string();
    metrics::gauge!(
        "ragnordb_raft_transport_inbound_queue_count",
        "raft_group_id" => group_id.clone(),
        "peer_replica_id" => peer_id.clone()
    )
    .decrement(1.0);
    metrics::gauge!(
        "ragnordb_raft_transport_inbound_queue_bytes",
        "raft_group_id" => group_id.clone(),
        "peer_replica_id" => peer_id.clone()
    )
    .decrement(wire_bytes as f64);
    if let Some(enqueued_at) = enqueued_at {
        metrics::histogram!(
            "ragnordb_raft_transport_inbound_queue_wait_seconds",
            "raft_group_id" => group_id,
            "peer_replica_id" => peer_id
        )
        .record(enqueued_at.elapsed().as_secs_f64());
    }
}

struct NodeRaftListenerLifecycle {
    shutdown: Arc<AtomicBool>,
    shutdown_signal: watch::Sender<bool>,
    reactor_shutdown: Arc<Notify>,
    reactor: Mutex<Option<thread::JoinHandle<()>>>,
    outbound_peers: Vec<Arc<OutboundPeer>>,
}

impl Drop for NodeRaftListenerLifecycle {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::Release);
        // A watch channel retains the shutdown value for receivers that are
        // created or polled during teardown. This avoids the lost-wakeup race
        // inherent in using a one-shot notification for both the reactor and
        // an arbitrary number of active connections.
        let _ = self.shutdown_signal.send(true);
        self.reactor_shutdown.notify_one();
        for peer in &self.outbound_peers {
            // There is exactly one evented writer task per logical peer, so a
            // retained one-shot permit is sufficient and closes the race
            // between its shutdown check and awaiting the queue notification.
            peer.wake.notify_one();
        }

        if let Some(reactor) = self
            .reactor
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take()
        {
            let _ = reactor.join();
        }
    }
}

/// Cloneable physical-node transport.
///
/// `routes` is group-qualified because the same ReplicaId may legitimately
/// occur in different Raft groups.
#[derive(Clone)]
pub struct NodeRaftTransport {
    local_node_id: NodeId,
    node_addresses: Arc<BTreeMap<NodeId, SocketAddr>>,
    routes: Arc<RwLock<BTreeMap<(RaftGroupId, ReplicaId), NodeId>>>,
    codec: ByteEnvelopeCodec,
    max_frame_bytes: usize,
    outbound_peers: Arc<BTreeMap<NodeId, Arc<OutboundPeer>>>,

    // Used for a rare local destination without unnecessarily entering TCP.
    loopback: InboundSenders,

    /// Keeps the one physical listener alive while any node/group transport
    /// handle still exists and joins it when the final handle disappears.
    _lifecycle: Arc<NodeRaftListenerLifecycle>,
}

impl NodeRaftTransport {
    pub fn bind(
        local_node_id: NodeId,
        bind_addr: SocketAddr,
        node_addresses: BTreeMap<NodeId, SocketAddr>,
    ) -> io::Result<NodeRaftEndpoint> {
        Self::bind_with_config(
            local_node_id,
            bind_addr,
            node_addresses,
            NodeRaftTransportConfig::default(),
        )
    }

    pub fn bind_with_config(
        local_node_id: NodeId,
        bind_addr: SocketAddr,
        node_addresses: BTreeMap<NodeId, SocketAddr>,
        config: NodeRaftTransportConfig,
    ) -> io::Result<NodeRaftEndpoint> {
        if local_node_id.0 == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "physical node ID 0 is reserved",
            ));
        }
        config.validate()?;

        let listener = TcpListener::bind(bind_addr)?;
        listener.set_nonblocking(true)?;
        let local_addr = listener.local_addr()?;

        let codec = ByteEnvelopeCodec::new(BytesCodec, BytesCodec);
        let (inbound_tx, inbound_rx, rpc_inbound_rx) = inbound_queues(&config);

        let shutdown = Arc::new(AtomicBool::new(false));
        let (shutdown_signal, _) = watch::channel(false);
        let reactor_shutdown = Arc::new(Notify::new());

        let routes = Arc::new(RwLock::new(BTreeMap::new()));

        let mut outbound_peers = BTreeMap::new();
        for (target_node_id, address) in &node_addresses {
            let peer = Arc::new(OutboundPeer {
                target_node_id: *target_node_id,
                address: *address,
                local_node_id,
                cluster_id: config.cluster_id.clone(),
                max_queue_capacity: config.outbound_queue_capacity,
                max_queue_bytes: config.outbound_queue_bytes,
                max_frame_bytes: config.max_frame_bytes,
                shutdown: Arc::clone(&shutdown),
                connection: Arc::new(AtomicU64::new(1)),
                state: Mutex::new(OutboundPeerState::default()),
                wake: Arc::new(Notify::new()),
            });
            outbound_peers.insert(*target_node_id, peer);
        }

        let reactor = spawn_evented_transport_reactor(
            listener,
            inbound_tx.clone(),
            codec.clone(),
            Arc::clone(&routes),
            node_addresses.clone(),
            config.cluster_id.clone(),
            local_node_id,
            config.max_frame_bytes,
            config.inbound_connection_capacity,
            Arc::clone(&shutdown),
            shutdown_signal.clone(),
            Arc::clone(&reactor_shutdown),
            outbound_peers.values().cloned().collect(),
        )?;

        let lifecycle = Arc::new(NodeRaftListenerLifecycle {
            shutdown,
            shutdown_signal,
            reactor_shutdown,
            reactor: Mutex::new(Some(reactor)),
            outbound_peers: outbound_peers.values().cloned().collect(),
        });

        let transport = Self {
            local_node_id,
            node_addresses: Arc::new(node_addresses),
            routes,
            codec,
            max_frame_bytes: config.max_frame_bytes,
            outbound_peers: Arc::new(outbound_peers),
            loopback: inbound_tx,
            _lifecycle: lifecycle,
        };

        Ok(NodeRaftEndpoint {
            transport,
            inbound: inbound_rx,
            rpc_inbound: rpc_inbound_rx,
            local_addr,
        })
    }

    pub fn local_node_id(&self) -> NodeId {
        self.local_node_id
    }

    /// Register the durable replica-to-node mapping for one Raft group.
    ///
    /// Exact replay is harmless. Conflicting routing authority is rejected;
    /// lifecycle cleanup removes mappings only after the local tombstone is
    /// durable.
    pub fn register_group(&self, bootstrap: &RaftGroupBootstrap) -> io::Result<GroupRaftTransport> {
        bootstrap
            .validate()
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error.to_string()))?;

        for (replica_id, node_id) in &bootstrap.replica_to_node {
            self.register_route(bootstrap.raft_group_id, *replica_id, *node_id, false)?;
        }

        Ok(GroupRaftTransport {
            raft_group_id: bootstrap.raft_group_id,
            transport: self.clone(),
        })
    }

    /// Register only the route for a post-bootstrap replica lifetime and
    /// return its group-scoped transport view. The immutable bootstrap remains
    /// untouched because it is historical recovery authority, not live
    /// placement state.
    pub fn register_dynamic_group(
        &self,
        raft_group_id: RaftGroupId,
        replica_id: ReplicaId,
        node_id: NodeId,
    ) -> io::Result<GroupRaftTransport> {
        self.register_dynamic_route(raft_group_id, replica_id, node_id)?;
        Ok(GroupRaftTransport {
            raft_group_id,
            transport: self.clone(),
        })
    }

    /// Register one post-bootstrap replica route.
    ///
    /// The physical node must already be present in the configured node
    /// directory, which is the Phase 5.10 boundary for physical discovery.
    /// The `(group, replica)` key is the lifetime identity; a conflicting
    /// owner is never silently overwritten.
    pub fn register_dynamic_route(
        &self,
        raft_group_id: RaftGroupId,
        replica_id: ReplicaId,
        node_id: NodeId,
    ) -> io::Result<()> {
        self.register_route(raft_group_id, replica_id, node_id, true)
    }

    fn register_route(
        &self,
        raft_group_id: RaftGroupId,
        replica_id: ReplicaId,
        node_id: NodeId,
        require_configured_node: bool,
    ) -> io::Result<()> {
        if raft_group_id.0 == 0 || replica_id.0 == 0 || node_id.0 == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "dynamic Raft routes require non-zero group, replica, and node IDs",
            ));
        }
        if require_configured_node
            && node_id != self.local_node_id
            && !self.node_addresses.contains_key(&node_id)
        {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                format!(
                    "dynamic Raft route targets physical node {} without a configured address",
                    node_id.0
                ),
            ));
        }

        let mut routes = self
            .routes
            .write()
            .map_err(|_| io::Error::other("MultiRaft route registry lock is poisoned"))?;
        let key = (raft_group_id, replica_id);
        match routes.get(&key) {
            Some(existing) if *existing != node_id => Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                format!(
                    "conflicting route for Raft group {} replica {}: node {} vs node {}",
                    raft_group_id.0, replica_id.0, existing.0, node_id.0
                ),
            )),
            Some(_) => Ok(()),
            None => {
                routes.insert(key, node_id);
                Ok(())
            }
        }
    }

    /// Remove one exact dynamic route after its local lifecycle tombstone is
    /// durable. Repeated removal is safe and does not affect another group
    /// that happens to use the same replica number.
    pub fn unregister_dynamic_route(
        &self,
        raft_group_id: RaftGroupId,
        replica_id: ReplicaId,
        expected_node_id: NodeId,
    ) -> io::Result<()> {
        let mut routes = self
            .routes
            .write()
            .map_err(|_| io::Error::other("MultiRaft route registry lock is poisoned"))?;
        let key = (raft_group_id, replica_id);
        if let Some(existing) = routes.get(&key) {
            if *existing != expected_node_id {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "route for Raft group {} replica {} belongs to node {}, not {}",
                        raft_group_id.0, replica_id.0, existing.0, expected_node_id.0
                    ),
                ));
            }
            routes.remove(&key);
        }
        Ok(())
    }

    /// Remove every route owned by one durable group bootstrap.
    ///
    /// The caller must have durably tombstoned the local replica before
    /// unregistering routes. Keeping this operation exact to the bootstrap's
    /// `(group, replica)` mappings prevents an unrelated group's route from
    /// being removed when group IDs are reused by a future metadata epoch.
    pub fn unregister_group(&self, bootstrap: &RaftGroupBootstrap) -> io::Result<()> {
        bootstrap
            .validate()
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error.to_string()))?;

        let mut routes = self
            .routes
            .write()
            .map_err(|_| io::Error::other("MultiRaft route registry lock is poisoned"))?;
        for replica_id in bootstrap.replica_to_node.keys() {
            routes.remove(&(bootstrap.raft_group_id, *replica_id));
        }
        Ok(())
    }

    pub fn try_send(&self, mut message: RoutedRaftMessage) -> io::Result<()> {
        let target_replica = ReplicaId::from_raft(message.envelope.to);

        let target_node = {
            let routes = self
                .routes
                .read()
                .map_err(|_| io::Error::other("MultiRaft route registry lock is poisoned"))?;

            routes
                .get(&(message.raft_group_id, target_replica))
                .copied()
                .ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::NotFound,
                        format!(
                            "no physical route for Raft group {} replica {}",
                            message.raft_group_id.0, target_replica.0,
                        ),
                    )
                })?
        };

        if crate::diagnostics::enabled() {
            message.diagnostics.transport_enqueued_unix_nanos =
                crate::diagnostics::unix_time_nanos();
        }
        let payload = encode_routed_message(&self.codec, &message)?;

        if payload.len() - MULTIRAFT_FRAME_HEADER_BYTES > self.max_frame_bytes {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "MultiRaft frame exceeds maximum size",
            ));
        }

        if target_node == self.local_node_id {
            return self.loopback.try_send(message, payload.len());
        }

        let address = self
            .node_addresses
            .get(&target_node)
            .copied()
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::NotFound,
                    format!(
                        "no Raft address configured for physical node {}",
                        target_node.0
                    ),
                )
            })?;

        let peer = self.outbound_peers.get(&target_node).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::NotFound,
                format!(
                    "no outbound transport worker for physical node {}",
                    target_node.0
                ),
            )
        })?;

        debug_assert_eq!(peer.address, address);
        let class = if crate::host::is_control_message(&message.envelope) {
            OutboundClass::RaftControl
        } else {
            OutboundClass::RaftBulk
        };
        let coalescible_heartbeat =
            class == OutboundClass::RaftControl && is_coalescible_heartbeat(&message.envelope);
        let metric_member = crate::diagnostics::enabled().then(|| OutboundMetricMember {
            raft_group_id: message.raft_group_id,
            follower_replica_id: pipeline_follower_replica_id(&message),
            wire_bytes: payload.len(),
            enqueued_at: Instant::now(),
            kind: pipeline_message_kind(&message),
            persistence_completed_at: message.diagnostics.persistence_completed_at,
        });
        peer.try_send(
            payload,
            message.raft_group_id,
            class,
            coalescible_heartbeat,
            metric_member,
        )
    }

    /// Send one logical RPC frame to a physical node.
    ///
    /// The destination is explicit because metadata and gateway requests are
    /// addressed to a tablet/metadata service rather than a Raft envelope.
    /// Local delivery still uses the bounded RPC queue, preserving identical
    /// admission and demultiplexing behavior for loopback and TCP paths.
    pub fn try_send_rpc(&self, target_node_id: NodeId, frame: RpcFrame) -> io::Result<RpcDelivery> {
        if target_node_id.0 == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "RPC target node ID 0 is reserved",
            ));
        }
        if frame.raft_group_id.0 == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "RPC Raft group ID 0 is reserved",
            ));
        }
        if frame.msg_type == MessageType::RaftConsensus {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "Raft consensus frames must use the Raft transport API",
            ));
        }

        let payload = encode_rpc_frame(&frame, self.max_frame_bytes)?;
        if target_node_id == self.local_node_id {
            self.loopback.try_send_rpc(
                RoutedRpcMessage {
                    source_node_id: self.local_node_id,
                    frame,
                },
                payload.len(),
            )?;
            return Ok(RpcDelivery {
                sent_on: Arc::default(),
                connection: None,
            });
        }

        let peer = self.outbound_peers.get(&target_node_id).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::NotFound,
                format!(
                    "no outbound transport worker for physical node {}",
                    target_node_id.0
                ),
            )
        })?;
        let sent_on = Arc::<AtomicU64>::default();
        peer.enqueue(
            payload,
            frame.raft_group_id,
            OutboundClass::Rpc,
            false,
            None,
            Some(sent_on.clone()),
        )?;
        Ok(RpcDelivery {
            sent_on,
            connection: Some(peer.connection.clone()),
        })
    }

    pub fn try_send_all(
        &self,
        messages: impl IntoIterator<Item = RoutedRaftMessage>,
    ) -> io::Result<()> {
        let mut first_error = None;

        // Priority is enforced by each bounded per-peer queue. Avoid collecting
        // the iterator here: an outbound Ready burst must not create an
        // unbounded temporary node-wide Vec before admission control runs.
        for message in messages {
            if let Err(error) = self.try_send(message)
                && first_error.is_none()
            {
                first_error = Some(error);
            }
        }

        match first_error {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    pub fn target_node(
        &self,
        raft_group_id: RaftGroupId,
        replica_id: ReplicaId,
    ) -> io::Result<NodeId> {
        self.routes
            .read()
            .map_err(|_| io::Error::other("MultiRaft route registry lock is poisoned"))?
            .get(&(raft_group_id, replica_id))
            .copied()
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::NotFound,
                    format!(
                        "no physical route for Raft group {} replica {}",
                        raft_group_id.0, replica_id.0,
                    ),
                )
            })
    }
}

/// Group-scoped view of the physical transport.
///
/// Group workers never manually attach a group ID to an outbound Raft
/// envelope. The scoped handle does that at the transport boundary.
#[derive(Clone)]
pub struct GroupRaftTransport {
    raft_group_id: RaftGroupId,
    transport: NodeRaftTransport,
}

impl GroupRaftTransport {
    pub fn raft_group_id(&self) -> RaftGroupId {
        self.raft_group_id
    }

    pub fn local_node_id(&self) -> NodeId {
        self.transport.local_node_id()
    }

    pub fn target_node_for_replica(&self, replica_id: ReplicaId) -> io::Result<NodeId> {
        self.transport.target_node(self.raft_group_id, replica_id)
    }

    pub fn try_send(&self, envelope: Envelope<Vec<u8>, Vec<u8>>) -> io::Result<()> {
        self.transport.try_send(RoutedRaftMessage {
            raft_group_id: self.raft_group_id,
            envelope,
            diagnostics: crate::host::RoutedRaftMessageDiagnostics::default(),
        })
    }

    /// Queue output that has crossed the group's exact durable Ready boundary.
    pub fn try_send_after_persistence(
        &self,
        envelope: Envelope<Vec<u8>, Vec<u8>>,
    ) -> io::Result<()> {
        self.transport.try_send(RoutedRaftMessage {
            raft_group_id: self.raft_group_id,
            envelope,
            diagnostics: crate::host::RoutedRaftMessageDiagnostics {
                persistence_completed_at: Some(Instant::now()),
                ..crate::host::RoutedRaftMessageDiagnostics::default()
            },
        })
    }
}

fn encode_routed_message(
    codec: &ByteEnvelopeCodec,
    message: &RoutedRaftMessage,
) -> io::Result<Vec<u8>> {
    if message.raft_group_id.0 == 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Raft group ID 0 is reserved",
        ));
    }

    let raft_message = codec.encode_envelope(&message.envelope)?;
    let from_replica_id = message.envelope.from.get();
    let to_replica_id = message.envelope.to.get();
    let inner = RaftTransportEnvelope {
        from_replica_id,
        to_replica_id,
        raft_message,
        diagnostic_transport_enqueue_unix_nanos: message.diagnostics.transport_enqueued_unix_nanos,
    }
    .encode_to_vec();

    let inner_length = u32::try_from(inner.len()).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "MultiRaft payload length exceeds u32",
        )
    })?;

    let mut payload = Vec::with_capacity(MULTIRAFT_FRAME_HEADER_BYTES + inner.len());
    payload.push(MULTIRAFT_WIRE_VERSION);
    payload.push(MULTIRAFT_RAFT_MESSAGE_TYPE);
    payload.extend_from_slice(&message.raft_group_id.0.to_le_bytes());
    payload.extend_from_slice(&inner_length.to_le_bytes());
    payload.extend_from_slice(&inner);

    Ok(payload)
}

fn is_coalescible_heartbeat(envelope: &RaftMessageEnvelope) -> bool {
    match &envelope.msg {
        Message::AppendEntries(request) => request.entries.is_empty(),
        Message::AppendEntriesResponse(_) => true,
        _ => false,
    }
}

fn pipeline_message_kind(message: &RoutedRaftMessage) -> PipelineMessageKind {
    match &message.envelope.msg {
        Message::AppendEntries(request) => PipelineMessageKind::AppendEntries {
            entry_count: request.entries.len(),
        },
        Message::AppendEntriesResponse(_) => PipelineMessageKind::AppendEntriesResponse,
        _ => PipelineMessageKind::Other,
    }
}

fn pipeline_follower_replica_id(message: &RoutedRaftMessage) -> ReplicaId {
    match &message.envelope.msg {
        Message::AppendEntries(_) => ReplicaId::from_raft(message.envelope.to),
        Message::AppendEntriesResponse(_) => ReplicaId::from_raft(message.envelope.from),
        _ => ReplicaId::from_raft(message.envelope.to),
    }
}

fn encode_heartbeat_batch(items: &[&[u8]], max_frame_bytes: usize) -> io::Result<Vec<u8>> {
    if items.is_empty() || items.len() > MAX_HEARTBEAT_BATCH_ITEMS {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "heartbeat batch item count is outside the configured bound",
        ));
    }

    let body_len = items.iter().try_fold(
        HEARTBEAT_BATCH_COUNT_BYTES,
        |body_len, item| -> io::Result<usize> {
            if item.len() < MULTIRAFT_FRAME_HEADER_BYTES
                || item[0] != MULTIRAFT_WIRE_VERSION
                || item[1] != MULTIRAFT_RAFT_MESSAGE_TYPE
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "heartbeat batch contains a non-Raft item",
                ));
            }
            body_len
                .checked_add(HEARTBEAT_BATCH_ITEM_LENGTH_BYTES)
                .and_then(|length| length.checked_add(item.len()))
                .ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "heartbeat batch length overflowed",
                    )
                })
        },
    )?;
    if MULTIRAFT_FRAME_HEADER_BYTES.saturating_add(body_len) > max_frame_bytes {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "heartbeat batch exceeds the configured frame limit",
        ));
    }

    let item_count = u32::try_from(items.len()).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "heartbeat batch item count exceeds wire capacity",
        )
    })?;
    let body_len_u32 = u32::try_from(body_len).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "heartbeat batch length exceeds wire capacity",
        )
    })?;
    let mut body = Vec::with_capacity(body_len);
    body.extend_from_slice(&item_count.to_le_bytes());
    for item in items {
        let item_len = u32::try_from(item.len()).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "heartbeat batch item length exceeds wire capacity",
            )
        })?;
        body.extend_from_slice(&item_len.to_le_bytes());
        body.extend_from_slice(item);
    }

    let mut payload = Vec::with_capacity(MULTIRAFT_FRAME_HEADER_BYTES + body.len());
    payload.push(MULTIRAFT_WIRE_VERSION);
    payload.push(MULTIRAFT_HEARTBEAT_BATCH_TYPE);
    payload.extend_from_slice(&0_u64.to_le_bytes());
    payload.extend_from_slice(&body_len_u32.to_le_bytes());
    payload.extend_from_slice(&body);
    Ok(payload)
}

#[derive(Debug)]
struct DecodedHeartbeatItem {
    message: RoutedRaftMessage,
    wire_bytes: usize,
}

fn decode_heartbeat_batch(
    codec: &ByteEnvelopeCodec,
    payload: &[u8],
    max_frame_bytes: usize,
) -> io::Result<Vec<DecodedHeartbeatItem>> {
    if payload.len() < MULTIRAFT_FRAME_HEADER_BYTES + HEARTBEAT_BATCH_COUNT_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "heartbeat batch is shorter than its fixed body header",
        ));
    }
    if payload[0] != MULTIRAFT_WIRE_VERSION {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("unsupported MultiRaft wire version {}", payload[0]),
        ));
    }
    if payload[1] != MULTIRAFT_HEARTBEAT_BATCH_TYPE {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "payload is not a heartbeat batch",
        ));
    }
    if u64::from_le_bytes(
        payload[2..10]
            .try_into()
            .expect("fixed-size group ID slice"),
    ) != 0
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "heartbeat batch outer group identity must be zero",
        ));
    }

    let declared_length = u32::from_le_bytes(
        payload[10..14]
            .try_into()
            .expect("fixed-size payload length slice"),
    ) as usize;
    if declared_length != payload.len() - MULTIRAFT_FRAME_HEADER_BYTES
        || payload.len() > max_frame_bytes
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "heartbeat batch payload length does not match its header",
        ));
    }

    let body = &payload[MULTIRAFT_FRAME_HEADER_BYTES..];
    let item_count = u32::from_le_bytes(
        body[..HEARTBEAT_BATCH_COUNT_BYTES]
            .try_into()
            .expect("fixed-size heartbeat count slice"),
    ) as usize;
    if item_count == 0 || item_count > MAX_HEARTBEAT_BATCH_ITEMS {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "heartbeat batch item count is outside the configured bound",
        ));
    }

    let mut offset = HEARTBEAT_BATCH_COUNT_BYTES;
    let mut items = Vec::with_capacity(item_count);
    for _ in 0..item_count {
        let item_header_end = offset
            .checked_add(HEARTBEAT_BATCH_ITEM_LENGTH_BYTES)
            .ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidData, "heartbeat batch overflow")
            })?;
        if item_header_end > body.len() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "heartbeat batch item length is truncated",
            ));
        }
        let item_len = u32::from_le_bytes(
            body[offset..item_header_end]
                .try_into()
                .expect("fixed-size heartbeat item length slice"),
        ) as usize;
        offset = item_header_end;
        let item_end = offset.checked_add(item_len).ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidData, "heartbeat batch overflow")
        })?;
        if item_len < MULTIRAFT_FRAME_HEADER_BYTES || item_end > body.len() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "heartbeat batch item is truncated or empty",
            ));
        }

        let item_payload = &body[offset..item_end];
        let message = decode_routed_message(codec, item_payload)?;
        if !is_coalescible_heartbeat(&message.envelope) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "heartbeat batch contains a non-heartbeat Raft message",
            ));
        }
        items.push(DecodedHeartbeatItem {
            message,
            wire_bytes: item_len,
        });
        offset = item_end;
    }

    if offset != body.len() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "heartbeat batch contains trailing bytes",
        ));
    }
    Ok(items)
}

fn encode_rpc_frame(frame: &RpcFrame, max_frame_bytes: usize) -> io::Result<Vec<u8>> {
    frame
        .validate()
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?;
    if frame.msg_type == MessageType::RaftConsensus {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Raft consensus frames cannot use the RPC encoder",
        ));
    }
    if frame.payload.len() > max_frame_bytes {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "RPC frame exceeds maximum size",
        ));
    }

    let inner_length = u32::try_from(frame.payload.len()).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "RPC payload length exceeds u32",
        )
    })?;
    let mut encoded = Vec::with_capacity(MULTIRAFT_FRAME_HEADER_BYTES + frame.payload.len());
    encoded.push(MULTIRAFT_WIRE_VERSION);
    encoded.push(frame.msg_type.wire_value());
    encoded.extend_from_slice(&frame.raft_group_id.0.to_le_bytes());
    encoded.extend_from_slice(&inner_length.to_le_bytes());
    encoded.extend_from_slice(&frame.payload);
    Ok(encoded)
}

fn decode_rpc_frame(payload: &[u8], max_frame_bytes: usize) -> io::Result<RpcFrame> {
    if payload.len() < MULTIRAFT_FRAME_HEADER_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "RPC frame is shorter than its fixed header",
        ));
    }
    if payload[0] != MULTIRAFT_WIRE_VERSION {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("unsupported RPC wire version {}", payload[0]),
        ));
    }

    let msg_type = MessageType::from_wire_value(payload[1])
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
    if msg_type == MessageType::RaftConsensus {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Raft consensus frame is not an RPC frame",
        ));
    }

    let raft_group_id = RaftGroupId(u64::from_le_bytes(
        payload[2..10]
            .try_into()
            .expect("fixed-size group ID slice"),
    ));
    if raft_group_id.0 == 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "RPC Raft group ID 0 is reserved",
        ));
    }

    let declared_length = u32::from_le_bytes(
        payload[10..14]
            .try_into()
            .expect("fixed-size payload length slice"),
    ) as usize;
    if declared_length == 0 || declared_length > max_frame_bytes {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("invalid RPC frame length {declared_length}"),
        ));
    }
    if declared_length != payload.len() - MULTIRAFT_FRAME_HEADER_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "RPC frame payload length does not match its header",
        ));
    }

    Ok(RpcFrame {
        msg_type,
        raft_group_id,
        payload: payload[MULTIRAFT_FRAME_HEADER_BYTES..].to_vec(),
    })
}

pub(crate) fn routed_message_wire_size(message: &RoutedRaftMessage) -> io::Result<usize> {
    let codec = ByteEnvelopeCodec::new(BytesCodec, BytesCodec);
    encode_routed_message(&codec, message).map(|payload| payload.len())
}

fn decode_routed_message(
    codec: &ByteEnvelopeCodec,
    payload: &[u8],
) -> io::Result<RoutedRaftMessage> {
    if payload.len() < MULTIRAFT_FRAME_HEADER_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "MultiRaft frame is shorter than its fixed header",
        ));
    }

    let version = payload[0];

    if version != MULTIRAFT_WIRE_VERSION {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("unsupported MultiRaft wire version {version}"),
        ));
    }

    if payload[1] != MULTIRAFT_RAFT_MESSAGE_TYPE {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("unsupported MultiRaft message type {}", payload[1]),
        ));
    }

    let raft_group_id = RaftGroupId(u64::from_le_bytes(
        payload[2..10]
            .try_into()
            .expect("fixed-size group ID slice"),
    ));

    if raft_group_id.0 == 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Raft group ID 0 is reserved",
        ));
    }

    let declared_length = u32::from_le_bytes(
        payload[10..14]
            .try_into()
            .expect("fixed-size payload length slice"),
    ) as usize;
    if declared_length != payload.len() - MULTIRAFT_FRAME_HEADER_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "MultiRaft frame payload length does not match its header",
        ));
    }

    let wire = RaftTransportEnvelope::decode(&payload[MULTIRAFT_FRAME_HEADER_BYTES..])
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error.to_string()))?;
    let envelope = codec.decode_envelope(&wire.raft_message)?;

    if wire.from_replica_id != envelope.from.get() || wire.to_replica_id != envelope.to.get() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "MultiRaft protobuf envelope identity does not match its Raft payload",
        ));
    }

    Ok(RoutedRaftMessage {
        raft_group_id,
        envelope,
        diagnostics: crate::host::RoutedRaftMessageDiagnostics {
            transport_enqueued_unix_nanos: wire.diagnostic_transport_enqueue_unix_nanos,
            ..crate::host::RoutedRaftMessageDiagnostics::default()
        },
    })
}

#[allow(clippy::too_many_arguments)]
fn spawn_evented_transport_reactor(
    listener: TcpListener,
    inbound: InboundSenders,
    codec: ByteEnvelopeCodec,
    routes: Arc<RwLock<BTreeMap<(RaftGroupId, ReplicaId), NodeId>>>,
    node_addresses: BTreeMap<NodeId, SocketAddr>,
    cluster_id: Option<String>,
    local_node_id: NodeId,
    max_frame_bytes: usize,
    inbound_connection_capacity: usize,
    shutdown: Arc<AtomicBool>,
    shutdown_signal: watch::Sender<bool>,
    reactor_shutdown: Arc<Notify>,
    outbound_peers: Vec<Arc<OutboundPeer>>,
) -> io::Result<thread::JoinHandle<()>> {
    let runtime = Builder::new_current_thread()
        .enable_io()
        .enable_time()
        .build()?;

    thread::Builder::new()
        .name("ragnordb-multiraft-transport-reactor".to_string())
        .spawn(move || {
            runtime.block_on(evented_transport_reactor(
                listener,
                inbound,
                codec,
                routes,
                node_addresses,
                cluster_id,
                local_node_id,
                max_frame_bytes,
                inbound_connection_capacity,
                shutdown,
                shutdown_signal,
                reactor_shutdown,
                outbound_peers,
            ));
        })
}

#[allow(clippy::too_many_arguments)]
async fn evented_transport_reactor(
    listener: TcpListener,
    inbound: InboundSenders,
    codec: ByteEnvelopeCodec,
    routes: Arc<RwLock<BTreeMap<(RaftGroupId, ReplicaId), NodeId>>>,
    node_addresses: BTreeMap<NodeId, SocketAddr>,
    cluster_id: Option<String>,
    local_node_id: NodeId,
    max_frame_bytes: usize,
    inbound_connection_capacity: usize,
    shutdown: Arc<AtomicBool>,
    shutdown_signal: watch::Sender<bool>,
    reactor_shutdown: Arc<Notify>,
    outbound_peers: Vec<Arc<OutboundPeer>>,
) {
    let listener = match TokioTcpListener::from_std(listener) {
        Ok(listener) => listener,
        Err(error) => {
            tracing::error!(error = %error, "MultiRaft evented listener initialization failed");
            return;
        }
    };
    let connection_slots = Arc::new(Semaphore::new(inbound_connection_capacity));

    for peer in outbound_peers {
        tokio::spawn(outbound_worker(peer));
    }

    loop {
        tokio::select! {
            _ = reactor_shutdown.notified() => break,
            accepted = listener.accept() => {
                let (stream, _) = match accepted {
                    Ok(accepted) => accepted,
                    Err(error) => {
                        tracing::debug!(error = %error, "MultiRaft evented listener accept failed");
                        continue;
                    }
                };

                let Ok(slot) = Arc::clone(&connection_slots).try_acquire_owned() else {
                    tracing::debug!("MultiRaft active connection capacity is full; dropping connection");
                    continue;
                };

                tokio::spawn(handle_connection(
                    stream,
                    slot,
                    inbound.clone(),
                    codec.clone(),
                    Arc::clone(&routes),
                    node_addresses.clone(),
                    cluster_id.clone(),
                    local_node_id,
                    max_frame_bytes,
                    Arc::clone(&shutdown),
                    shutdown_signal.subscribe(),
                ));
            }
        }
    }

    shutdown.store(true, Ordering::Release);
}

#[allow(clippy::too_many_arguments)]
async fn handle_connection(
    mut stream: TokioTcpStream,
    _slot: tokio::sync::OwnedSemaphorePermit,
    inbound: InboundSenders,
    codec: ByteEnvelopeCodec,
    routes: Arc<RwLock<BTreeMap<(RaftGroupId, ReplicaId), NodeId>>>,
    node_addresses: BTreeMap<NodeId, SocketAddr>,
    cluster_id: Option<String>,
    local_node_id: NodeId,
    max_frame_bytes: usize,
    shutdown: Arc<AtomicBool>,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    if let Err(error) = stream.set_nodelay(true) {
        tracing::debug!(error = %error, "MultiRaft evented connection setup failed");
        return;
    }

    let remote_node_id = match tokio::select! {
        _ = shutdown_rx.changed() => return,
        handshake = timeout(
            CONNECTION_READ_TIMEOUT,
            read_handshake(
                &mut stream,
                local_node_id,
                &node_addresses,
                cluster_id.as_deref(),
            ),
        ) => handshake,
    } {
        Ok(Ok(remote_node_id)) => remote_node_id,
        Ok(Err(error)) => {
            tracing::debug!(error = %error, "MultiRaft connection handshake failed");
            return;
        }
        Err(_) => {
            tracing::debug!("MultiRaft connection handshake timed out");
            return;
        }
    };

    // The connection owns this scratch buffer for its entire lifetime. A
    // frame is moved out for decoding and moved back after admission, so the
    // next read can reuse the same allocation without retaining decoded
    // application objects in the transport layer.
    let mut read_buffer = Vec::new();
    let mut stream = BufReader::with_capacity(INBOUND_BUFFER_BYTES, stream);

    loop {
        let payload = tokio::select! {
            _ = shutdown_rx.changed() => return,
            frame = read_frame(&mut stream, max_frame_bytes, &mut read_buffer) => match frame {
                Ok(Some(payload)) => payload,
                Ok(None) => return,
                Err(error) => {
                    tracing::debug!(error = %error, "MultiRaft evented connection read failed");
                    return;
                }
            },
        };

        let result = (|| -> io::Result<()> {
            match payload.get(1).copied() {
                Some(MULTIRAFT_RAFT_MESSAGE_TYPE) => {
                    let mut message = decode_routed_message(&codec, &payload)?;
                    validate_authenticated_raft_message(&routes, remote_node_id, &message)?;
                    if crate::diagnostics::enabled() {
                        message.diagnostics.transport_received_at = Some(Instant::now());
                        record_cross_node_receive(&message);
                    }
                    queue_raft_message(&inbound, message, payload.len())
                }
                Some(MULTIRAFT_HEARTBEAT_BATCH_TYPE) => {
                    // Decode and authenticate every item before admitting any of
                    // them. A malformed later item must not leave an earlier
                    // group partially interpreted as belonging to another route.
                    let messages = decode_heartbeat_batch(&codec, &payload, max_frame_bytes)?;
                    let mut known = Vec::with_capacity(messages.len());
                    for item in messages {
                        match validate_authenticated_raft_message(
                            &routes,
                            remote_node_id,
                            &item.message,
                        ) {
                            Ok(()) => known.push(item),
                            Err(error) => drop_undeliverable(Err(error))?,
                        }
                    }
                    for item in known {
                        let mut message = item.message;
                        if crate::diagnostics::enabled() {
                            message.diagnostics.transport_received_at = Some(Instant::now());
                            record_cross_node_receive(&message);
                        }
                        drop_undeliverable(queue_raft_message(&inbound, message, item.wire_bytes))?;
                    }
                    Ok(())
                }
                Some(_) => {
                    let frame = decode_rpc_frame(&payload, max_frame_bytes)?;
                    inbound.try_send_rpc(
                        RoutedRpcMessage {
                            source_node_id: remote_node_id,
                            frame,
                        },
                        payload.len(),
                    )
                }
                None => Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "MultiRaft frame is missing its message type",
                )),
            }
        })();

        if let Err(error) = drop_undeliverable(result) {
            tracing::debug!(error = %error, "MultiRaft evented connection rejected a frame");
            return;
        }

        if shutdown.load(Ordering::Acquire) {
            return;
        }

        read_buffer = payload;
    }
}

fn drop_undeliverable(result: io::Result<()>) -> io::Result<()> {
    match result {
        Err(error)
            if matches!(
                error.kind(),
                io::ErrorKind::WouldBlock | io::ErrorKind::NotFound
            ) =>
        {
            metrics::counter!("ragnordb_multiraft_inbound_dropped_total").increment(1);
            Ok(())
        }
        result => result,
    }
}

fn validate_authenticated_raft_message(
    routes: &Arc<RwLock<BTreeMap<(RaftGroupId, ReplicaId), NodeId>>>,
    remote_node_id: NodeId,
    message: &RoutedRaftMessage,
) -> io::Result<()> {
    let source_replica_id = ReplicaId::from_raft(message.envelope.from);
    let source_node_id = routes
        .read()
        .map_err(|_| io::Error::other("MultiRaft route registry lock is poisoned"))?
        .get(&(message.raft_group_id, source_replica_id))
        .copied()
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::NotFound,
                format!(
                    "unknown source replica {} for Raft group {}",
                    source_replica_id.0, message.raft_group_id.0
                ),
            )
        })?;
    if source_node_id != remote_node_id {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "Raft source replica is not assigned to the authenticated node",
        ));
    }
    Ok(())
}

fn queue_raft_message(
    inbound: &InboundSenders,
    message: RoutedRaftMessage,
    wire_bytes: usize,
) -> io::Result<()> {
    let control = crate::host::is_control_message(&message.envelope);
    let queue = if control {
        &inbound.control
    } else {
        &inbound.bulk
    };
    queue.try_send(message, wire_bytes)?;
    Ok(())
}

fn record_cross_node_receive(message: &RoutedRaftMessage) {
    let enqueued_at = message.diagnostics.transport_enqueued_unix_nanos;
    if enqueued_at == 0 {
        return;
    }
    let received_at = crate::diagnostics::unix_time_nanos();
    let elapsed_nanos = received_at.saturating_sub(enqueued_at);
    let group_id = message.raft_group_id.0.to_string();
    let (follower_id, metric_name) = match pipeline_message_kind(message) {
        PipelineMessageKind::AppendEntries { .. } => (
            ReplicaId::from_raft(message.envelope.to).0.to_string(),
            "ragnordb_raft_pipeline_append_entries_transport_enqueue_to_follower_receive_seconds",
        ),
        PipelineMessageKind::AppendEntriesResponse => (
            ReplicaId::from_raft(message.envelope.from).0.to_string(),
            "ragnordb_raft_pipeline_append_entries_response_latency_seconds",
        ),
        PipelineMessageKind::Other => return,
    };
    metrics::histogram!(
        metric_name,
        "raft_group_id" => group_id,
        "follower_replica_id" => follower_id
    )
    .record(elapsed_nanos as f64 / 1_000_000_000.0);
}

async fn write_handshake(
    stream: &mut TokioTcpStream,
    local_node_id: NodeId,
    cluster_id: Option<&str>,
) -> io::Result<()> {
    let cluster_id = cluster_id.unwrap_or_default().as_bytes();
    let cluster_length = u16::try_from(cluster_id.len()).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "MultiRaft cluster identity exceeds handshake limit",
        )
    })?;

    let mut handshake = Vec::with_capacity(HANDSHAKE_FIXED_BYTES + cluster_id.len());
    handshake.extend_from_slice(HANDSHAKE_MAGIC);
    handshake.push(HANDSHAKE_VERSION);
    handshake.extend_from_slice(&local_node_id.0.to_le_bytes());
    handshake.extend_from_slice(&cluster_length.to_le_bytes());
    handshake.extend_from_slice(cluster_id);
    stream.write_all(&handshake).await
}

async fn read_handshake(
    stream: &mut TokioTcpStream,
    local_node_id: NodeId,
    node_addresses: &BTreeMap<NodeId, SocketAddr>,
    cluster_id: Option<&str>,
) -> io::Result<NodeId> {
    let mut fixed = [0_u8; HANDSHAKE_FIXED_BYTES];
    stream.read_exact(&mut fixed).await?;

    if &fixed[..HANDSHAKE_MAGIC.len()] != HANDSHAKE_MAGIC {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid MultiRaft connection handshake magic",
        ));
    }
    if fixed[8] != HANDSHAKE_VERSION {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "unsupported MultiRaft connection handshake version",
        ));
    }

    let remote_node_id = NodeId(u64::from_le_bytes(
        fixed[9..17]
            .try_into()
            .expect("fixed-size handshake node ID slice"),
    ));
    if remote_node_id.0 == 0 || remote_node_id == local_node_id {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "invalid or self-referential MultiRaft remote node ID",
        ));
    }
    if !node_addresses.contains_key(&remote_node_id) {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "MultiRaft remote node is not configured",
        ));
    }

    let cluster_length = u16::from_le_bytes(
        fixed[17..19]
            .try_into()
            .expect("fixed-size handshake cluster length slice"),
    ) as usize;
    let mut received_cluster = vec![0_u8; cluster_length];
    stream.read_exact(&mut received_cluster).await?;
    if received_cluster != cluster_id.unwrap_or_default().as_bytes() {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "MultiRaft remote cluster identity does not match",
        ));
    }

    Ok(remote_node_id)
}

async fn outbound_worker(peer: Arc<OutboundPeer>) {
    let mut stream: Option<TokioTcpStream> = None;
    let mut write_buffer = Vec::new();

    loop {
        let next = match stream.as_mut() {
            Some(connected) => tokio::select! {
                biased;
                _ = connected.read_u8() => None,
                message = peer.next() => Some(message),
            },
            None => Some(peer.next().await),
        };
        let Some(message) = next else {
            stream = None;
            peer.connection.fetch_add(1, Ordering::AcqRel);
            continue;
        };
        let Some(message) = message else { break };

        // Queue admission owns the encoded payloads until the messages are
        // released. Copying every queued frame into this worker-local buffer
        // lets one socket write carry all of them.
        write_buffer.clear();
        let mut messages = vec![(message, 0)];
        loop {
            let (message, end) = messages.last_mut().expect("batch is never empty");
            for member in &message.metric_members {
                record_outbound_queue_wait(member);
            }
            write_buffer.extend_from_slice(&message.payload);
            *end = write_buffer.len();
            if write_buffer.len() >= OUTBOUND_BATCH_BYTES {
                break;
            }
            match peer.pop_next() {
                Some(next) => messages.push((next, 0)),
                None => break,
            }
        }
        let mut written = 0;
        let mut socket_write_elapsed = None;
        let result = async {
            if stream.is_none() {
                let mut connected = timeout(CONNECT_TIMEOUT, TokioTcpStream::connect(peer.address))
                    .await
                    .map_err(|_| {
                        io::Error::new(
                            io::ErrorKind::TimedOut,
                            "MultiRaft outbound connection timed out",
                        )
                    })??;
                connected.set_nodelay(true)?;
                #[cfg(target_os = "linux")]
                socket2::SockRef::from(&connected)
                    .set_tcp_user_timeout(Some(OUTBOUND_WRITE_TIMEOUT))?;
                write_handshake(
                    &mut connected,
                    peer.local_node_id,
                    peer.cluster_id.as_deref(),
                )
                .await?;
                stream = Some(connected);
            }

            let connected = stream.as_mut().expect("outbound stream is initialized");
            let write_started_at = Instant::now();
            let write_result = timeout(
                OUTBOUND_WRITE_TIMEOUT,
                write_frames(connected, &write_buffer, &mut written),
            )
            .await
            .map_err(|_| {
                io::Error::new(
                    io::ErrorKind::TimedOut,
                    "MultiRaft outbound write timed out",
                )
            });
            socket_write_elapsed = Some(write_started_at.elapsed());
            write_result??;
            Ok::<(), io::Error>(())
        }
        .await;

        let completed_at = Instant::now();
        for (message, end) in &messages {
            if let Some(write_elapsed) = socket_write_elapsed {
                for member in &message.metric_members {
                    record_outbound_write_complete(member, write_elapsed, completed_at);
                }
            }
            peer.finish(message);
            if let Some(delivery) = &message.delivery {
                let sent_on = if written >= *end {
                    peer.connection.load(Ordering::Acquire)
                } else {
                    RPC_DROPPED
                };
                delivery.store(sent_on, Ordering::Release);
            }
        }

        if let Err(error) = result {
            tracing::debug!(
                target_node_id = peer.target_node_id.0,
                dropped_messages = messages.iter().filter(|(_, end)| written < *end).count(),
                error = %error,
                "MultiRaft outbound connection failed; Raft will retry",
            );
            if stream.take().is_some() {
                peer.connection.fetch_add(1, Ordering::AcqRel);
            }
        }
    }
}

async fn write_frames(
    stream: &mut TokioTcpStream,
    frames: &[u8],
    written: &mut usize,
) -> io::Result<()> {
    while *written < frames.len() {
        match stream.write(&frames[*written..]).await? {
            0 => return Err(io::ErrorKind::WriteZero.into()),
            count => *written += count,
        }
    }
    Ok(())
}

async fn read_frame(
    stream: &mut (impl AsyncRead + Unpin),
    max_frame_bytes: usize,
    buffer: &mut Vec<u8>,
) -> io::Result<Option<Vec<u8>>> {
    let mut header = [0_u8; MULTIRAFT_FRAME_HEADER_BYTES];

    match stream.read_exact(&mut header).await {
        Ok(_) => {}

        Err(error)
            if matches!(
                error.kind(),
                io::ErrorKind::UnexpectedEof | io::ErrorKind::ConnectionReset
            ) =>
        {
            return Ok(None);
        }

        Err(error) => return Err(error),
    }

    let length = u32::from_le_bytes(
        header[10..14]
            .try_into()
            .expect("fixed-size payload length slice"),
    ) as usize;

    if header[0] != MULTIRAFT_WIRE_VERSION {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("unsupported MultiRaft wire version {}", header[0]),
        ));
    }

    // Validate the discriminator while only the fixed header is resident.
    // This prevents an unknown message type from making the listener allocate
    // an attacker-controlled payload buffer.
    if header[1] != MULTIRAFT_HEARTBEAT_BATCH_TYPE {
        MessageType::from_wire_value(header[1])
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
    }

    if length == 0 || length > max_frame_bytes {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("invalid MultiRaft frame length {length}"),
        ));
    }

    buffer.clear();
    buffer.extend_from_slice(&header);
    buffer.resize(MULTIRAFT_FRAME_HEADER_BYTES + length, 0);
    stream
        .read_exact(&mut buffer[MULTIRAFT_FRAME_HEADER_BYTES..])
        .await?;

    Ok(Some(std::mem::take(buffer)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use raft::message::{AppendEntriesRequest, AppendEntriesResponse, Message};

    /// Replication metrics identify the follower on both request and response
    /// paths: the request destination and response source.
    ///
    /// Realistic bug caught: using the response destination for the follower
    /// label merges both follower pipelines into one series and makes the
    /// persisted-to-quorum decomposition attribute timing to the wrong peer.
    #[test]
    fn append_entries_response_metric_identity_uses_responding_follower() {
        let response = RoutedRaftMessage {
            raft_group_id: RaftGroupId(3),
            envelope: Envelope {
                from: raft::types::NodeId::must(3),
                to: raft::types::NodeId::must(2),
                msg: Message::AppendEntriesResponse(AppendEntriesResponse {
                    term: 1,
                    generation: 0,
                    success: true,
                    match_index: Some(1),
                    conflict_term: None,
                    conflict_index: None,
                }),
            },
            diagnostics: crate::host::RoutedRaftMessageDiagnostics::default(),
        };

        assert_eq!(pipeline_follower_replica_id(&response), ReplicaId(3));

        let request = RoutedRaftMessage {
            raft_group_id: RaftGroupId(3),
            envelope: Envelope {
                from: raft::types::NodeId::must(2),
                to: raft::types::NodeId::must(3),
                msg: Message::AppendEntries(AppendEntriesRequest {
                    term: 1,
                    leader_id: raft::types::NodeId::must(2),
                    generation: 0,
                    prev_log_index: 0,
                    prev_log_term: 0,
                    entries: Vec::new(),
                    leader_commit: 0,
                }),
            },
            diagnostics: crate::host::RoutedRaftMessageDiagnostics::default(),
        };

        assert_eq!(pipeline_follower_replica_id(&request), ReplicaId(3));
    }

    #[test]
    fn rpc_decoder_rejects_unknown_message_type() {
        let mut frame = vec![
            MULTIRAFT_WIRE_VERSION,
            0xff,
            2,
            0,
            0,
            0,
            0,
            0,
            0,
            0,
            1,
            0,
            0,
            0,
            9,
        ];
        let error = decode_rpc_frame(&frame, 16).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);

        // Keep this assertion explicit so a future decoder cannot accidentally
        // accept the unknown discriminator after validating only the payload.
        frame[1] = MessageType::MetadataRequest.wire_value();
        assert!(decode_rpc_frame(&frame, 16).is_ok());
    }

    #[test]
    fn rpc_decoder_rejects_declared_lengths_before_payload_copy() {
        let frame = vec![
            MULTIRAFT_WIRE_VERSION,
            MessageType::MetadataRequest.wire_value(),
            2,
            0,
            0,
            0,
            0,
            0,
            0,
            0,
            0xff,
            0xff,
            0xff,
            0x7f,
        ];
        let error = decode_rpc_frame(&frame, 16).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    }

    /// Realistic bug caught: without transport-level coalescing, a node pair
    /// emits one syscall-sized frame per idle Raft group heartbeat even when
    /// those heartbeats are already queued together. The batch discriminator
    /// must be emitted only for eligible heartbeat records.
    #[test]
    fn outbound_peer_coalesces_queued_heartbeat_frames() {
        let codec = ByteEnvelopeCodec::new(BytesCodec, BytesCodec);
        let heartbeat = |group_id: u64, from: u64, to: u64, commit: u64| {
            encode_routed_message(
                &codec,
                &RoutedRaftMessage {
                    raft_group_id: RaftGroupId(group_id),
                    envelope: Envelope {
                        from: raft::types::NodeId::must(from),
                        to: raft::types::NodeId::must(to),
                        msg: Message::AppendEntries(AppendEntriesRequest {
                            term: 4,
                            leader_id: raft::types::NodeId::must(from),
                            generation: 0,
                            prev_log_index: commit,
                            prev_log_term: 4,
                            entries: Vec::new(),
                            leader_commit: commit,
                        }),
                    },
                    diagnostics: crate::host::RoutedRaftMessageDiagnostics::default(),
                },
            )
            .unwrap()
        };

        let peer = OutboundPeer {
            target_node_id: NodeId(2),
            address: "127.0.0.1:1".parse().unwrap(),
            local_node_id: NodeId(1),
            cluster_id: None,
            max_queue_capacity: 8,
            max_queue_bytes: 64 * 1024,
            max_frame_bytes: 64 * 1024,
            shutdown: Arc::new(AtomicBool::new(false)),
            connection: Arc::new(AtomicU64::new(1)),
            state: Mutex::new(OutboundPeerState::default()),
            wake: Arc::new(Notify::new()),
        };

        peer.try_send(
            heartbeat(10, 11, 21, 7),
            RaftGroupId(10),
            OutboundClass::RaftControl,
            true,
            None,
        )
        .unwrap();
        peer.try_send(
            heartbeat(11, 12, 22, 9),
            RaftGroupId(11),
            OutboundClass::RaftControl,
            true,
            None,
        )
        .unwrap();

        let frame = peer.pop_next().expect("queued heartbeat frame");
        assert_eq!(
            frame.payload[1], 0x0B,
            "queued heartbeat records should use the batch wire discriminator"
        );
    }

    #[test]
    /// Realistic bug caught: decoding a physical batch against its outer
    /// placeholder group would deliver a valid heartbeat to the wrong Raft
    /// core. Every embedded route must survive the framing optimization.
    fn heartbeat_batch_roundtrip_preserves_group_identity() {
        let codec = ByteEnvelopeCodec::new(BytesCodec, BytesCodec);
        let heartbeat = |group_id: u64, from: u64, to: u64| {
            encode_routed_message(
                &codec,
                &RoutedRaftMessage {
                    raft_group_id: RaftGroupId(group_id),
                    envelope: Envelope {
                        from: raft::types::NodeId::must(from),
                        to: raft::types::NodeId::must(to),
                        msg: Message::AppendEntries(AppendEntriesRequest {
                            term: 4,
                            leader_id: raft::types::NodeId::must(from),
                            generation: 0,
                            prev_log_index: 3,
                            prev_log_term: 4,
                            entries: Vec::new(),
                            leader_commit: 3,
                        }),
                    },
                    diagnostics: crate::host::RoutedRaftMessageDiagnostics::default(),
                },
            )
            .unwrap()
        };
        let first = heartbeat(10, 11, 21);
        let second = heartbeat(11, 12, 22);
        let batch =
            encode_heartbeat_batch(&[first.as_slice(), second.as_slice()], 64 * 1024).unwrap();

        let decoded = decode_heartbeat_batch(&codec, &batch, 64 * 1024).unwrap();
        assert_eq!(
            decoded
                .iter()
                .map(|item| item.message.raft_group_id)
                .collect::<Vec<_>>(),
            vec![RaftGroupId(10), RaftGroupId(11)]
        );
        assert_eq!(decoded[0].message.envelope.from.get(), 11);
        assert_eq!(decoded[1].message.envelope.to.get(), 22);
    }

    #[test]
    /// Realistic bug caught: accepting a malformed later item after decoding
    /// an earlier one could partially enqueue a batch and lose the sender's
    /// intended group boundary.
    fn heartbeat_batch_rejects_trailing_or_malformed_items() {
        let codec = ByteEnvelopeCodec::new(BytesCodec, BytesCodec);
        let heartbeat = encode_routed_message(
            &codec,
            &RoutedRaftMessage {
                raft_group_id: RaftGroupId(10),
                envelope: Envelope {
                    from: raft::types::NodeId::must(11),
                    to: raft::types::NodeId::must(21),
                    msg: Message::AppendEntries(AppendEntriesRequest {
                        term: 4,
                        leader_id: raft::types::NodeId::must(11),
                        generation: 0,
                        prev_log_index: 3,
                        prev_log_term: 4,
                        entries: Vec::new(),
                        leader_commit: 3,
                    }),
                },
                diagnostics: crate::host::RoutedRaftMessageDiagnostics::default(),
            },
        )
        .unwrap();
        let mut batch = encode_heartbeat_batch(&[heartbeat.as_slice()], 64 * 1024).unwrap();
        batch.extend_from_slice(&[0]);
        let declared_length = (batch.len() - MULTIRAFT_FRAME_HEADER_BYTES) as u32;
        batch[10..14].copy_from_slice(&declared_length.to_le_bytes());

        let error = decode_heartbeat_batch(&codec, &batch, 64 * 1024).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        assert!(error.to_string().contains("trailing"));
    }
}
