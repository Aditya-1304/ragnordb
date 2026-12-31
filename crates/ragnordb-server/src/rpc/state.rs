use super::*;

pub(super) enum PendingResponseMessage {
    Tablet(TabletCommandResponse),
    Metadata(MetadataResponse),
    ReplicaJoin(rpc::ReplicaJoinResponse),
}

pub(super) struct PendingResponse {
    pub(super) target: NodeId,
    pub(super) sender: PendingResponseSender,
}

pub(super) enum PendingResponseSender {
    Channel(mpsc::Sender<PendingResponseMessage>),
    Callback(Box<dyn FnOnce(PendingResponseMessage) + Send>),
}

impl From<mpsc::Sender<PendingResponseMessage>> for PendingResponseSender {
    fn from(sender: mpsc::Sender<PendingResponseMessage>) -> Self {
        Self::Channel(sender)
    }
}

impl PendingResponseSender {
    pub(super) fn send(self, message: PendingResponseMessage) {
        match self {
            Self::Channel(sender) => {
                let _ = sender.send(message);
            }
            Self::Callback(callback) => callback(message),
        }
    }
}

pub(super) struct PendingResponseTicket {
    pub(super) state: RpcState,
    pub(super) attempt_id: u64,
}

impl Drop for PendingResponseTicket {
    fn drop(&mut self) {
        self.state
            .pending
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(&self.attempt_id);
    }
}

const RPC_DELIVERY_POLL_INTERVAL: Duration = Duration::from_millis(25);

pub(super) fn await_response(
    receiver: &mpsc::Receiver<PendingResponseMessage>,
    delivery: &RpcDelivery,
    timeout: Duration,
) -> std::result::Result<PendingResponseMessage, RpcDeliveryStatus> {
    let deadline = Instant::now() + timeout;
    loop {
        let status = delivery.status();
        let remaining = deadline.saturating_duration_since(Instant::now());
        let wait = match status {
            RpcDeliveryStatus::Pending => remaining.min(RPC_DELIVERY_POLL_INTERVAL),
            _ => Duration::ZERO,
        };
        match receiver.recv_timeout(wait) {
            Ok(response) => return Ok(response),
            Err(mpsc::RecvTimeoutError::Timeout)
                if status == RpcDeliveryStatus::Pending && !remaining.is_zero() => {}
            Err(_) => return Err(status),
        }
    }
}

const MAX_PENDING_INBOUND_TABLET_RPCS: usize = 4_096;

pub(super) const INBOUND_TABLET_RPC_POLL_INTERVAL: Duration = Duration::from_millis(1);

pub(super) const RPC_DISPATCH_MESSAGE_BUDGET: usize = 256;

pub(super) struct PendingTabletRpc {
    pub(super) source: NodeId,
    pub(super) group_id: RaftGroupId,
    pub(super) attempt_id: Option<u64>,
    pub(super) request_id: RequestId,
    pub(super) status: Arc<RwLock<ReplicatedTabletStatus>>,
    pub(super) deadline: Instant,
    pub(super) completion: Option<TabletRpcCompletion>,
    pub(super) kind: PendingTabletRpcKind,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum PendingTabletRpcKind {
    Mutation,
    ReadOnly,
}

#[derive(Clone)]
pub(crate) struct RpcState {
    pub(super) pending: Arc<Mutex<BTreeMap<u64, PendingResponse>>>,
    next_attempt: Arc<AtomicU64>,
    pub(super) inbound_tablet: Arc<Mutex<BTreeMap<u64, PendingTabletRpc>>>,
    next_tablet_token: Arc<AtomicU64>,
    pub(super) pending_control: Arc<Mutex<Vec<PendingControlRpc>>>,
    dispatcher_wake: Arc<Mutex<Option<thread::Thread>>>,
}

impl RpcState {
    pub(crate) fn new() -> Self {
        Self {
            pending: Arc::new(Mutex::new(BTreeMap::new())),
            next_attempt: Arc::new(AtomicU64::new(1)),
            inbound_tablet: Arc::new(Mutex::new(BTreeMap::new())),
            next_tablet_token: Arc::new(AtomicU64::new(1)),
            pending_control: Arc::new(Mutex::new(Vec::new())),
            dispatcher_wake: Arc::new(Mutex::new(None)),
        }
    }

    pub(super) fn next_attempt_id(&self) -> Result<u64> {
        let attempt_id = self.next_attempt.fetch_add(1, Ordering::Relaxed);
        if attempt_id == 0 {
            return Err(Error::ProposalUnavailable {
                reason: "RPC attempt identity exhausted".to_string(),
            });
        }
        Ok(attempt_id)
    }

    pub(super) fn bind_dispatcher(&self) {
        *self
            .dispatcher_wake
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(thread::current());
    }

    fn wake_dispatcher(&self) {
        if let Some(dispatcher) = self
            .dispatcher_wake
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .as_ref()
            .cloned()
        {
            dispatcher.unpark();
        }
    }

    pub(super) fn reserve_tablet_rpc(&self, pending: PendingTabletRpc) -> Result<u64> {
        let token = self.next_tablet_token.fetch_add(1, Ordering::Relaxed);
        if token == 0 {
            return Err(Error::ProposalUnavailable {
                reason: "tablet RPC completion token identity exhausted".to_string(),
            });
        }
        let mut pending_requests = self
            .inbound_tablet
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if pending_requests.len() >= MAX_PENDING_INBOUND_TABLET_RPCS {
            return Err(Error::ProposalUnavailable {
                reason: "tablet RPC completion capacity is full".to_string(),
            });
        }
        pending_requests.insert(token, pending);
        Ok(token)
    }

    pub(super) fn cancel_tablet_rpc(&self, token: u64) {
        self.inbound_tablet
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(&token);
    }

    pub(super) fn reserve_control_rpc(&self, pending: PendingControlRpc) -> Result<()> {
        let mut pending_requests = self
            .pending_control
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if pending_requests.len() >= MAX_PENDING_CONTROL_RPCS {
            return Err(Error::ProposalUnavailable {
                reason: "control-plane RPC completion capacity is full".to_string(),
            });
        }
        pending_requests.push(pending);
        Ok(())
    }

    pub(super) fn cancel_control_rpc(&self, attempt_id: u64) {
        self.pending_control
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .retain(|pending| pending.attempt_id() != attempt_id);
    }

    pub(super) fn take_ready_tablet_rpcs(&self, now: Instant) -> Vec<PendingTabletRpc> {
        let mut pending_requests = self
            .inbound_tablet
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let ready_tokens = pending_requests
            .iter()
            .filter(|(_, pending)| pending.completion.is_some() || pending.deadline <= now)
            .map(|(token, _)| *token)
            .take(256)
            .collect::<Vec<_>>();
        ready_tokens
            .into_iter()
            .filter_map(|token| pending_requests.remove(&token))
            .collect()
    }

    pub(super) fn publish_tablet_completion(&self, token: u64, completion: TabletRpcCompletion) {
        let mut pending_requests = self
            .inbound_tablet
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(pending) = pending_requests.get_mut(&token)
            && pending.completion.is_none()
        {
            pending.completion = Some(completion);
            drop(pending_requests);
            self.wake_dispatcher();
        }
    }
}

impl TabletRpcCompletionSink for RpcState {
    fn publish(&self, token: u64, completion: TabletRpcCompletion) {
        self.publish_tablet_completion(token, completion);
    }
}
