use super::*;

pub(crate) const TIMESTAMP_ATTEMPT_TIMEOUT: Duration = Duration::from_secs(1);

const TIMESTAMP_CONFIRM_RETRY: Duration = Duration::from_millis(200);

const TIMESTAMP_BLOCK: u64 = 65_536;

type TimestampReply = Box<dyn FnOnce(Result<(Timestamp, u64)>) + Send>;

pub(crate) struct TimestampWaiter {
    pub after: Timestamp,
    pub count: u64,
    pub deadline: Instant,
    pub reply: TimestampReply,
}

#[derive(Default)]
pub(super) struct TimestampAuthority {
    term: u64,
    pub(super) next: u64,
    until: u64,
    activated: bool,
    next_context: u64,
    pub(super) waiting: Vec<TimestampWaiter>,
    pub(super) reserving: Option<(u64, Vec<TimestampWaiter>)>,
    pub(super) reserved: Option<MetadataApplyOutcome>,
    confirming: BTreeMap<u64, (Instant, Vec<TimestampWaiter>)>,
}

impl TimestampAuthority {
    pub(super) fn service<W>(
        &mut self,
        host: &mut MultiRaftHost<W>,
        transport: &NodeRaftTransport,
        metadata: &MetadataRuntimeHandle,
        confirmed: Vec<(RaftGroupId, raft::core::read_index::ReadState)>,
    ) where
        W: RaftWal + Send + 'static,
    {
        if self.waiting.is_empty() && self.reserving.is_none() && self.confirming.is_empty() {
            return;
        }
        let Some(status) = host.group_status(METADATA_RAFT_GROUP_ID) else {
            return;
        };
        let leading = status.role == Some(MultiRaftRole::Leader);
        if !leading || status.term != self.term {
            self.waiting
                .extend(self.reserving.take().into_iter().flat_map(|(_, w)| w));
            self.waiting.extend(
                std::mem::take(&mut self.confirming)
                    .into_values()
                    .flat_map(|(_, w)| w),
            );
            (self.term, self.next, self.until, self.reserved) = (status.term, 0, 0, None);
            self.activated = false;
        }
        if !leading {
            for waiter in self.waiting.drain(..) {
                (waiter.reply)(Err(Error::NotLeader { leader_id: None }));
            }
            return;
        }

        let state = metadata.state_snapshot();
        let safe_point = state.gc_safe_point().0;
        let schema_generation = state.index_generation();
        if let Some(outcome) = self.reserved.take()
            && let Some((_, waiters)) = self.reserving.take()
        {
            if let MetadataApplyOutcome::TimestampsReserved {
                reserved_from,
                reserved_until,
            } = outcome
            {
                (self.next, self.until) = (reserved_from.0, reserved_until.0);
            }
            self.grant(waiters, safe_point, schema_generation);
        }
        for (raft_group_id, read) in confirmed {
            if raft_group_id == METADATA_RAFT_GROUP_ID
                && read.term == self.term
                && let Ok(context) = read.request_ctx.try_into()
                && let Some((_, waiters)) = self.confirming.remove(&u64::from_be_bytes(context))
            {
                self.grant(waiters, safe_point, schema_generation);
            }
        }

        let now = Instant::now();
        while let Some(entry) = self.confirming.first_entry()
            && now.duration_since(entry.get().0) >= TIMESTAMP_CONFIRM_RETRY
        {
            self.waiting.extend(entry.remove().1);
        }
        self.waiting.retain(|waiter| {
            waiter.deadline > now
                && (1..=TIMESTAMP_BLOCK).contains(&waiter.count)
                && waiter.after.0 < u64::MAX / 2
        });
        if self.waiting.is_empty() || state.cluster_id().is_none() {
            return;
        }

        let after = self.waiting.iter().map(|w| w.after.0).max().unwrap_or(0);
        let wanted = self.waiting.iter().map(|w| w.count).sum::<u64>();
        if self.next.max(after + 1).max(safe_point + 1) + wanted <= self.until + 1 {
            if !self.activated {
                self.activated = host
                    .activate_read_index(METADATA_RAFT_GROUP_ID, self.term)
                    .is_ok();
            }
            self.next_context += 1;
            match host.read_index(
                METADATA_RAFT_GROUP_ID,
                self.next_context.to_be_bytes().to_vec(),
            ) {
                Ok(()) => {
                    self.confirming
                        .insert(self.next_context, (now, std::mem::take(&mut self.waiting)));
                    return;
                }
                Err(MultiRaftHostError::GroupRetryable { .. }) => return,
                Err(_) => {}
            }
        }
        if self.reserving.is_none() {
            let reserved_until =
                Timestamp(state.timestamp_reserved_until().0.max(after) + TIMESTAMP_BLOCK);
            if let Ok(encoded) = (MetadataCommand::ReserveTimestamps { reserved_until }).encode() {
                let encoded_len = encoded.len();
                if let Ok(proposal) = host.propose(METADATA_RAFT_GROUP_ID, encoded, encoded_len) {
                    self.reserving = Some((proposal.index, std::mem::take(&mut self.waiting)));
                    send_outbound(transport, proposal.outbound);
                }
            }
        }
    }

    fn grant(&mut self, waiters: Vec<TimestampWaiter>, safe_point: u64, schema_generation: u64) {
        for waiter in waiters {
            let first = self.next.max(waiter.after.0 + 1).max(safe_point + 1);
            if first + waiter.count <= self.until + 1 {
                self.next = first + waiter.count;
                (waiter.reply)(Ok((Timestamp(first), schema_generation)));
            } else {
                self.waiting.push(waiter);
            }
        }
    }
}

/// Synchronous adapter used by the SQL transaction manager. The manager holds
/// its own mutex while reserving a range, so this call must not depend on a
/// callback from SQL or on the database mutex that owns the manager.
#[derive(Clone)]
pub struct MetadataTimestampClient {
    pub(super) metadata: MetadataProposalClient,
    pub(super) timeout: Duration,
}

impl MetadataTimestampClient {
    pub fn new(metadata: MetadataProposalClient, timeout: Duration) -> Self {
        Self { metadata, timeout }
    }
}

impl TimestampAllocator for MetadataTimestampClient {
    fn allocate_timestamps(&self, after: Timestamp, count: u64) -> Result<Timestamp> {
        self.metadata
            .allocate_timestamps(after, count, self.timeout)
    }

    fn schema_generation(&self) -> u64 {
        self.metadata.schema_generation.load(Ordering::Acquire)
    }
}
