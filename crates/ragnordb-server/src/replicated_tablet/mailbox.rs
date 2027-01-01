use super::*;

/// Completion payload published by a tablet reactor for a node-to-node RPC.
///
/// The request token, source node, and transport attempt remain owned by the
/// RPC dispatcher. The reactor publishes only the operation result after the
/// same validation, Raft ordering, and apply boundary used by local callers.
pub(crate) enum TabletRpcCompletion {
    Command(Result<TabletCommandApplyOutcome>),
    Read(Result<Option<Vec<u8>>>),
    TransactionStatus(Result<Option<TxnStatusRecord>>),
    PointInspection(Result<TabletPointReadInspection>),
    Scan(Result<TabletScanBatch>),
    Outcome(Result<Option<CachedTabletCommandOutcome>>),
}

/// Non-blocking completion publication boundary between a tablet reactor and
/// the node RPC dispatcher. Implementations must not wait for network I/O or
/// a caller; the dispatcher owns response emission and transport backpressure.
pub(crate) trait TabletRpcCompletionSink: Send + Sync {
    fn publish(&self, token: u64, completion: TabletRpcCompletion);
}

pub(super) enum HostRequest {
    Commit {
        commit: SingleNodeTxnCommit,
        reply: mpsc::SyncSender<Result<DurableWalExtent>>,
        deadline: Instant,
    },
    Catalog {
        update: CatalogLogRecord,
        reply: mpsc::SyncSender<Result<CatalogLogExtent>>,
        deadline: Instant,
    },
    Barrier {
        reply: ClientReply,
        deadline: Instant,
    },
    Campaign,
    Flush,
    TransferLeader {
        target: raft::types::NodeId,
    },
    Topology {
        command: TabletCommand,
        tablet_epoch: u64,
        reply: mpsc::SyncSender<Result<TabletCommandApplyOutcome>>,
        deadline: Instant,
    },
    Command {
        request: TabletCommandRequest,
        reply: mpsc::SyncSender<Result<TabletCommandApplyOutcome>>,
        deadline: Instant,
    },
    ReadPoint {
        request: TabletReadRequest,
        reply: mpsc::SyncSender<Result<Option<Vec<u8>>>>,
        deadline: Instant,
    },
    TransactionStatus {
        request: TabletTransactionStatusRequest,
        reply: mpsc::SyncSender<Result<Option<TxnStatusRecord>>>,
        deadline: Instant,
    },
    Scan {
        request: TabletScanRequest,
        reply: mpsc::SyncSender<Result<TabletScanBatch>>,
        deadline: Instant,
    },
    OutcomeQuery {
        request: TabletOutcomeQueryRequest,
        reply: mpsc::SyncSender<Result<Option<CachedTabletCommandOutcome>>>,
        deadline: Instant,
    },
    RpcCommand {
        request: TabletCommandRequest,
        completion: Arc<dyn TabletRpcCompletionSink>,
        token: u64,
        deadline: Instant,
    },
    RpcReadPoint {
        request: TabletReadRequest,
        completion: Arc<dyn TabletRpcCompletionSink>,
        token: u64,
        deadline: Instant,
    },
    RpcTransactionStatus {
        request: TabletTransactionStatusRequest,
        completion: Arc<dyn TabletRpcCompletionSink>,
        token: u64,
        deadline: Instant,
    },
    RpcPointInspection {
        request: TabletPointInspectionRequest,
        completion: Arc<dyn TabletRpcCompletionSink>,
        token: u64,
        deadline: Instant,
    },
    RpcScan {
        request: TabletScanRequest,
        completion: Arc<dyn TabletRpcCompletionSink>,
        token: u64,
        deadline: Instant,
    },
    RpcOutcomeQuery {
        request: TabletOutcomeQueryRequest,
        completion: Arc<dyn TabletRpcCompletionSink>,
        token: u64,
        deadline: Instant,
    },
}

/// Node-level MultiRaft control messages.
///
/// Client SQL work continues to use `HostRequest`. Raft transport and ticking
/// enter through this separate host-owned channel.
pub(super) enum RaftHostControlResult {
    Completed,
    Proposed(LogIndex),
    Transferred(LeadershipTransferStatus),
}

/// The bounded channel stores this enum inline to avoid allocating for every
/// inbound Raft message; its fixed larger variant is deliberately accepted.
#[allow(clippy::large_enum_variant)]
pub(super) enum RaftHostControl {
    Tick {
        ticks: u64,
        reply: mpsc::SyncSender<std::result::Result<RaftHostControlResult, HostedGroupError>>,
    },

    Step {
        message: RaftMessageEnvelope,
        transport_received_at: Option<Instant>,
        reply: mpsc::SyncSender<std::result::Result<RaftHostControlResult, HostedGroupError>>,
    },

    Propose {
        command: Vec<u8>,
        encoded_len: usize,
        reply: mpsc::SyncSender<std::result::Result<RaftHostControlResult, HostedGroupError>>,
    },

    ProposeConfChange {
        change: ConfChange,
        reply: mpsc::SyncSender<std::result::Result<RaftHostControlResult, HostedGroupError>>,
    },

    TransferLeadership {
        target: raft::types::NodeId,
        timeout_ticks: u64,
        reply: mpsc::SyncSender<std::result::Result<RaftHostControlResult, HostedGroupError>>,
    },
}

pub(super) const REACTOR_MAILBOX_BYTE_CAPACITY: usize = 64 * 1024 * 1024;

pub(super) const MAILBOX_ITEM_OVERHEAD: usize = 64;

/// A queue item provides the number of bytes reserved before it enters a
/// bounded mailbox. The size is carried by the item itself or derived from
/// already-known encoded lengths; the queue never scans its contents to
/// calculate occupancy.
pub(super) trait MailboxSized {
    fn mailbox_bytes(&self) -> usize;
}

pub(super) struct MailboxBudget {
    pub(super) capacity: usize,
    pub(super) used: AtomicUsize,
}

impl MailboxBudget {
    pub(super) fn new(capacity: usize) -> Self {
        Self {
            capacity,
            used: AtomicUsize::new(0),
        }
    }

    pub(super) fn reserve(&self, bytes: usize) -> bool {
        self.used
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |used| {
                used.checked_add(bytes)
                    .filter(|next| *next <= self.capacity)
            })
            .is_ok()
    }

    fn release(&self, bytes: usize) {
        let _ = self
            .used
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |used| {
                Some(used.saturating_sub(bytes))
            });
    }

    #[cfg(test)]
    pub(super) fn used(&self) -> usize {
        self.used.load(Ordering::Acquire)
    }
}

/// Sender half of a bounded reactor mailbox.
///
/// The underlying synchronous channel bounds item count. `MailboxBudget`
/// independently bounds retained payload bytes, so a small number of large
/// requests cannot bypass the memory limit and a large number of tiny
/// requests cannot grow the queue past its count limit.
pub(super) struct ByteBoundedSender<T: MailboxSized> {
    pub(super) sender: SyncSender<MailboxEntry<T>>,
    pub(super) budget: Arc<MailboxBudget>,
    pub(super) wake: ReactorWake,
    pub(super) identity: Option<RaftReplicaIdentity>,
    pending_items: Arc<AtomicUsize>,
}

pub(super) struct MailboxEntry<T> {
    pub(super) item: T,
    pub(super) bytes: usize,
}

impl<T: MailboxSized> Clone for ByteBoundedSender<T> {
    fn clone(&self) -> Self {
        Self {
            sender: self.sender.clone(),
            budget: self.budget.clone(),
            wake: self.wake.clone(),
            identity: self.identity,
            pending_items: self.pending_items.clone(),
        }
    }
}

impl<T: MailboxSized> ByteBoundedSender<T> {
    pub(super) fn try_send(&self, item: T) -> std::result::Result<(), mpsc::TrySendError<T>> {
        let bytes = item.mailbox_bytes().max(MAILBOX_ITEM_OVERHEAD);
        if !self.budget.reserve(bytes) {
            return Err(mpsc::TrySendError::Full(item));
        }

        self.pending_items.fetch_add(1, Ordering::Release);
        match self.sender.try_send(MailboxEntry { item, bytes }) {
            Ok(()) => {
                if let Some(identity) = self.identity {
                    self.wake.wake_group(identity);
                } else {
                    self.wake.wake();
                }
                Ok(())
            }
            Err(mpsc::TrySendError::Full(entry)) => {
                self.pending_items.fetch_sub(1, Ordering::Release);
                self.budget.release(entry.bytes);
                Err(mpsc::TrySendError::Full(entry.item))
            }
            Err(mpsc::TrySendError::Disconnected(entry)) => {
                self.pending_items.fetch_sub(1, Ordering::Release);
                self.budget.release(entry.bytes);
                Err(mpsc::TrySendError::Disconnected(entry.item))
            }
        }
    }

    pub(super) fn send(&self, item: T) -> std::result::Result<(), mpsc::SendError<T>> {
        let bytes = item.mailbox_bytes().max(MAILBOX_ITEM_OVERHEAD);
        if !self.budget.reserve(bytes) {
            return Err(mpsc::SendError(item));
        }

        self.pending_items.fetch_add(1, Ordering::Release);
        match self.sender.send(MailboxEntry { item, bytes }) {
            Ok(()) => {
                if let Some(identity) = self.identity {
                    self.wake.wake_group(identity);
                } else {
                    self.wake.wake();
                }
                Ok(())
            }
            Err(mpsc::SendError(entry)) => {
                self.pending_items.fetch_sub(1, Ordering::Release);
                self.budget.release(entry.bytes);
                Err(mpsc::SendError(entry.item))
            }
        }
    }
}

pub(super) struct ByteBoundedReceiver<T: MailboxSized> {
    pub(super) receiver: Receiver<MailboxEntry<T>>,
    pub(super) budget: Arc<MailboxBudget>,
    pending_items: Arc<AtomicUsize>,
}

impl<T: MailboxSized> ByteBoundedReceiver<T> {
    pub(super) fn try_recv(&self) -> std::result::Result<T, mpsc::TryRecvError> {
        match self.receiver.try_recv() {
            Ok(entry) => {
                self.pending_items.fetch_sub(1, Ordering::Release);
                self.budget.release(entry.bytes);
                Ok(entry.item)
            }
            Err(error) => Err(error),
        }
    }

    pub(super) fn has_pending(&self) -> bool {
        self.pending_items.load(Ordering::Acquire) != 0
    }

    #[cfg(test)]
    pub(super) fn recv_timeout(
        &self,
        timeout: Duration,
    ) -> std::result::Result<T, mpsc::RecvTimeoutError> {
        match self.receiver.recv_timeout(timeout) {
            Ok(entry) => {
                self.pending_items.fetch_sub(1, Ordering::Release);
                self.budget.release(entry.bytes);
                Ok(entry.item)
            }
            Err(error) => Err(error),
        }
    }
}

impl<T: MailboxSized> Drop for ByteBoundedReceiver<T> {
    fn drop(&mut self) {
        while let Ok(entry) = self.receiver.try_recv() {
            self.pending_items.fetch_sub(1, Ordering::Release);
            self.budget.release(entry.bytes);
        }
    }
}

pub(super) struct ByteBoundedMailbox<T: MailboxSized> {
    _marker: std::marker::PhantomData<T>,
}

impl<T: MailboxSized> ByteBoundedMailbox<T> {
    #[cfg(test)]
    pub(super) fn pair(
        capacity: usize,
        budget: Arc<MailboxBudget>,
        wake: ReactorWake,
    ) -> (ByteBoundedSender<T>, ByteBoundedReceiver<T>) {
        Self::pair_with_identity(capacity, budget, wake, None)
    }

    pub(super) fn pair_for_group(
        capacity: usize,
        budget: Arc<MailboxBudget>,
        wake: ReactorWake,
        identity: RaftReplicaIdentity,
    ) -> (ByteBoundedSender<T>, ByteBoundedReceiver<T>) {
        Self::pair_with_identity(capacity, budget, wake, Some(identity))
    }

    fn pair_with_identity(
        capacity: usize,
        budget: Arc<MailboxBudget>,
        wake: ReactorWake,
        identity: Option<RaftReplicaIdentity>,
    ) -> (ByteBoundedSender<T>, ByteBoundedReceiver<T>) {
        let (sender, receiver) = mpsc::sync_channel(capacity);
        let pending_items = Arc::new(AtomicUsize::new(0));
        (
            ByteBoundedSender {
                sender,
                budget: budget.clone(),
                wake,
                identity,
                pending_items: pending_items.clone(),
            },
            ByteBoundedReceiver {
                receiver,
                budget,
                pending_items,
            },
        )
    }
}

impl MailboxSized for HostRequest {
    fn mailbox_bytes(&self) -> usize {
        let payload_bytes = match self {
            Self::Commit { commit, .. } => commit
                .encode()
                .map(|encoded| encoded.len())
                .unwrap_or_else(|_| std::mem::size_of_val(commit)),
            Self::Catalog { update, .. } => update.command.to_proto().encoded_len(),
            Self::Barrier { .. }
            | Self::Campaign
            | Self::Flush
            | Self::TransferLeader { .. }
            | Self::Topology { .. } => 0,
            Self::Command { request, .. } => request
                .to_proto()
                .map(|encoded| encoded.encoded_len())
                .unwrap_or_else(|_| std::mem::size_of_val(request)),
            Self::ReadPoint { request, .. } => request.to_proto().encoded_len(),
            Self::TransactionStatus { request, .. } => request.to_proto().encoded_len(),
            Self::Scan { request, .. } => request.to_proto().encoded_len(),
            Self::OutcomeQuery { request, .. } => request.to_proto().encoded_len(),
            Self::RpcCommand { request, .. } => request
                .to_proto()
                .map(|encoded| encoded.encoded_len())
                .unwrap_or_else(|_| std::mem::size_of_val(request)),
            Self::RpcReadPoint { request, .. } => request.to_proto().encoded_len(),
            Self::RpcTransactionStatus { request, .. } => request.to_proto().encoded_len(),
            Self::RpcPointInspection { request, .. } => request.to_proto().encoded_len(),
            Self::RpcScan { request, .. } => request.to_proto().encoded_len(),
            Self::RpcOutcomeQuery { request, .. } => request.to_proto().encoded_len(),
        };
        std::mem::size_of_val(self).saturating_add(payload_bytes)
    }
}

fn raft_envelope_mailbox_bytes(message: &RaftMessageEnvelope) -> usize {
    let payload_bytes = match &message.msg {
        Message::AppendEntries(request) => {
            request.entries.iter().map(|entry| entry.encoded_len).sum()
        }
        Message::ReadIndex(request) => request.context.len(),
        Message::ReadIndexResponse(response) => response.context.len(),
        _ => 0,
    };
    std::mem::size_of_val(message).saturating_add(payload_bytes)
}

impl MailboxSized for RaftHostControl {
    fn mailbox_bytes(&self) -> usize {
        let payload_bytes = match self {
            Self::Tick { .. } => 0,
            Self::Step { message, .. } => raft_envelope_mailbox_bytes(message),
            Self::Propose {
                command,
                encoded_len,
                ..
            } => command.len().max(*encoded_len),
            Self::ProposeConfChange { change, .. } => std::mem::size_of_val(change),
            Self::TransferLeadership { .. } => 0,
        };
        std::mem::size_of_val(self).saturating_add(payload_bytes)
    }
}

/// Return a terminal runtime reason only for errors that cross a correctness
/// boundary.
///
/// `Rejected` and `Retryable` are operation outcomes, not replica-lifetime
/// failures. Killing the Ready owner for either one would turn an ordinary
/// rejection into a permanent group quarantine on the next host interaction.
pub(super) fn fatal_host_control_reason<T>(
    result: &std::result::Result<T, HostedGroupError>,
) -> Option<String> {
    match result {
        Err(error @ HostedGroupError::RecoveryRequired) => Some(error.to_string()),
        Err(error @ HostedGroupError::Group(_)) => Some(error.to_string()),
        Ok(_) | Err(HostedGroupError::Retryable(_)) | Err(HostedGroupError::Rejected(_)) => None,
    }
}

/// Reject one host operation without mutating Raft while an exact snapshot
/// durability lifecycle owns the group's outstanding state.
///
/// Leaving the request queued would keep this group's host-control operation
/// outstanding and prevent the scheduler from making progress on that group.
/// Returning `Retryable` preserves both the snapshot ordering invariant and
/// cross-group failure isolation.
fn reply_snapshot_blocked_host_control(control: RaftHostControl, reason: &str) {
    match control {
        RaftHostControl::Tick { reply, .. } | RaftHostControl::Step { reply, .. } => {
            let _ = reply.send(Err(HostedGroupError::Retryable(reason.to_string())));
        }

        RaftHostControl::Propose { reply, .. }
        | RaftHostControl::ProposeConfChange { reply, .. }
        | RaftHostControl::TransferLeadership { reply, .. } => {
            let _ = reply.send(Err(HostedGroupError::Retryable(reason.to_string())));
        }
    }
}

/// Drain host requests which cannot legally mutate this Raft group while a
/// snapshot persistence retry owns its exact Ready/frontier.
///
/// Requests are answered instead of merely left queued so the synchronous
/// node-level host remains free to service unrelated Raft groups.
pub(super) fn reject_snapshot_blocked_host_controls(
    host_control: &ByteBoundedReceiver<RaftHostControl>,
    reason: &str,
) {
    while let Ok(control) = host_control.try_recv() {
        reply_snapshot_blocked_host_control(control, reason);
    }
}

pub(super) fn classify_snapshot_integration_error(
    error: TabletSnapshotIntegrationError,
) -> HostedGroupError {
    match error {
        TabletSnapshotIntegrationError::ReadyLoop(error) => classify_ready_error(error),
        error @ TabletSnapshotIntegrationError::Work(SnapshotWorkError::LimitReached { .. }) => {
            HostedGroupError::Retryable(error.to_string())
        }
        other => HostedGroupError::Group(other.to_string()),
    }
}
