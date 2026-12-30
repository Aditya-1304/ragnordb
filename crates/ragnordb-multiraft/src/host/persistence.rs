use super::*;

/// Bounded persistence pressure reported by the node-local A-WAL service.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MultiRaftPersistenceStatus {
    pub pending_groups: usize,
    pub pending_records: usize,
    pub pending_bytes: usize,
}

/// One group's encoded Ready records awaiting the node-wide WAL boundary.
///
/// Payloads are converted to owned boxed slices at the service boundary. The
/// service never re-encodes or mutates these buffers; the corresponding group
/// keeps its prevalidated logical successor until the exact returned extent
/// range is committed.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct HostedPersistenceBatch {
    pub(super) records: Box<[HostedPersistenceRecord]>,
    pub(super) encoded_bytes: usize,
    ready_created_at: Instant,
}

#[derive(Debug, PartialEq, Eq)]
pub(super) struct HostedPersistenceRecord {
    pub(super) record_type: RecordType,
    pub(super) payload: Box<[u8]>,
}

impl HostedPersistenceBatch {
    pub(super) fn new(records: Vec<(RecordType, Vec<u8>)>) -> Self {
        let encoded_bytes = records.iter().fold(0_usize, |total, (_, payload)| {
            total.saturating_add(payload.len())
        });
        let records = records
            .into_iter()
            .map(|(record_type, payload)| HostedPersistenceRecord {
                record_type,
                payload: payload.into_boxed_slice(),
            })
            .collect::<Vec<_>>()
            .into_boxed_slice();

        Self {
            records,
            encoded_bytes,
            ready_created_at: Instant::now(),
        }
    }

    pub(super) fn record_count(&self) -> usize {
        self.records.len()
    }

    pub(super) fn encoded_bytes(&self) -> usize {
        self.encoded_bytes
    }
}

#[derive(Debug)]
pub(super) struct PendingPersistenceGroup {
    pub(super) raft_group_id: RaftGroupId,
    pub(super) replica_id: u64,
    pub(super) timer_due: bool,
    pub(super) batch: HostedPersistenceBatch,
    /// Monotonic admission time used to measure bounded-queue residence.
    pub(super) admitted_at: Instant,
    /// Outbound envelopes are held until the group's Ready persistence has
    /// completed. This keeps custom group adapters subject to the same
    /// persistence-before-message invariant as the built-in adapter.
    pub(super) outbound: Vec<RaftMessageEnvelope>,
    /// Read states are held with the Ready batch so a custom adapter cannot
    /// publish a read result before the batch's persistence/apply boundary.
    pub(super) read_states: Vec<ReadState>,
}

/// Admission failure from the node-local persistence service.
#[derive(Debug)]
pub(super) enum PersistenceAdmissionError {
    /// The request is valid but cannot fit in the bounded staging window yet.
    Capacity(Box<PendingPersistenceGroup>),
    /// A single request exceeds the configured service limit and cannot make
    /// progress without an operator-selected configuration change.
    RequestTooLarge {
        pending: Box<PendingPersistenceGroup>,
        record_count: usize,
        encoded_bytes: usize,
    },
}

/// The single host-owned service which stages prepared Ready generations and
/// submits their immutable records to the node-wide A-WAL in FIFO order.
///
/// This is intentionally one dedicated worker rather than one thread per
/// request. The current Ready contract does not allow a group to expose its
/// next generation until the previous one is acknowledged, so the useful
/// overlap is preparation by other groups while this service performs one
/// ordered append-and-sync operation outside the host scheduler thread.
pub(super) struct PersistenceWork {
    pub(super) groups: Vec<PendingPersistenceGroup>,
}

pub(super) struct PersistenceCompletion {
    pub(super) groups: Vec<PendingPersistenceGroup>,
    pub(super) outcome: Result<BatchAppendResult, BatchAppendFailure>,
}

pub(super) struct PersistenceService<W>
where
    W: RaftWal + Send + 'static,
{
    pub(super) node_wal: NodeRaftWal<W>,
    max_pending_groups: usize,
    pub(super) max_pending_records: usize,
    pub(super) max_pending_bytes: usize,
    pub(super) pending: VecDeque<PendingPersistenceGroup>,
    pending_group_ids: BTreeSet<RaftGroupId>,
    pub(super) pending_records: usize,
    pub(super) pending_bytes: usize,
    pub(super) in_flight: bool,
    in_flight_groups: usize,
    in_flight_records: usize,
    in_flight_bytes: usize,
    work_tx: Option<mpsc::SyncSender<PersistenceWork>>,
    completion_rx: mpsc::Receiver<PersistenceCompletion>,
    host_thread: Arc<Mutex<Option<thread::Thread>>>,
    worker: Option<thread::JoinHandle<()>>,
}

impl<W> PersistenceService<W>
where
    W: RaftWal + Send + 'static,
{
    pub(super) fn new(node_wal: NodeRaftWal<W>, config: MultiRaftHostConfig) -> Self {
        let (work_tx, work_rx) = mpsc::sync_channel::<PersistenceWork>(1);
        let (completion_tx, completion_rx) = mpsc::channel();
        let host_thread = Arc::new(Mutex::new(None::<thread::Thread>));
        let worker_host_thread = Arc::clone(&host_thread);
        let worker_wal = node_wal.clone();
        let worker = thread::Builder::new()
            .name("ragnordb-raft-persistence".to_string())
            .spawn(move || {
                while let Ok(work) = work_rx.recv() {
                    let groups = work.groups;
                    let outcome = append_prepared_batch(&worker_wal, &groups);
                    if completion_tx
                        .send(PersistenceCompletion { groups, outcome })
                        .is_err()
                    {
                        break;
                    }
                    if let Some(host) = worker_host_thread
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner())
                        .as_ref()
                        .cloned()
                    {
                        host.unpark();
                    }
                }
            })
            .expect("Raft persistence worker thread creation must succeed");

        Self {
            node_wal,
            max_pending_groups: config.max_pending_persistence_groups,
            max_pending_records: config.max_pending_persistence_records,
            max_pending_bytes: config.max_pending_persistence_bytes,
            pending: VecDeque::new(),
            pending_group_ids: BTreeSet::new(),
            pending_records: 0,
            pending_bytes: 0,
            in_flight: false,
            in_flight_groups: 0,
            in_flight_records: 0,
            in_flight_bytes: 0,
            work_tx: Some(work_tx),
            completion_rx,
            host_thread,
            worker: Some(worker),
        }
    }

    pub(super) fn status(&self) -> MultiRaftPersistenceStatus {
        MultiRaftPersistenceStatus {
            pending_groups: self.pending.len() + self.in_flight_groups,
            pending_records: self.pending_records + self.in_flight_records,
            pending_bytes: self.pending_bytes + self.in_flight_bytes,
        }
    }

    pub(super) fn try_submit(
        &mut self,
        mut pending: PendingPersistenceGroup,
    ) -> Result<(), PersistenceAdmissionError> {
        if self.pending_group_ids.contains(&pending.raft_group_id) {
            return Err(PersistenceAdmissionError::Capacity(Box::new(pending)));
        }

        let record_count = pending.batch.record_count();
        let encoded_bytes = pending.batch.encoded_bytes();
        if record_count > self.max_pending_records || encoded_bytes > self.max_pending_bytes {
            return Err(PersistenceAdmissionError::RequestTooLarge {
                pending: Box::new(pending),
                record_count,
                encoded_bytes,
            });
        }

        if self.pending.len() + self.in_flight_groups >= self.max_pending_groups
            || self
                .pending_records
                .saturating_add(self.in_flight_records)
                .saturating_add(record_count)
                > self.max_pending_records
            || self
                .pending_bytes
                .saturating_add(self.in_flight_bytes)
                .saturating_add(encoded_bytes)
                > self.max_pending_bytes
        {
            return Err(PersistenceAdmissionError::Capacity(Box::new(pending)));
        }

        self.pending_records = self.pending_records.saturating_add(record_count);
        self.pending_bytes = self.pending_bytes.saturating_add(encoded_bytes);
        self.pending_group_ids.insert(pending.raft_group_id);
        pending.admitted_at = Instant::now();
        self.pending.push_back(pending);
        metrics::counter!("ragnordb_persistence_queue_admissions_total").increment(1);
        Ok(())
    }

    pub(super) fn contains_group(&self, raft_group_id: RaftGroupId) -> bool {
        self.pending_group_ids.contains(&raft_group_id)
    }

    pub(super) fn bind_host_thread(&self) {
        *self
            .host_thread
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(thread::current());
    }

    pub(super) fn dispatch_if_idle(&mut self) {
        if self.in_flight || self.pending.is_empty() {
            return;
        }

        let groups = self.pending.drain(..).collect::<Vec<_>>();
        let record_count = groups
            .iter()
            .map(PendingPersistenceGroup::record_count)
            .sum::<usize>();
        let encoded_bytes = groups
            .iter()
            .map(PendingPersistenceGroup::encoded_bytes)
            .sum::<usize>();
        self.pending_records = 0;
        self.pending_bytes = 0;

        let work = PersistenceWork { groups };
        let group_count = work.groups.len();
        let queue_wait_seconds = work
            .groups
            .first()
            .map(|group| group.admitted_at.elapsed().as_secs_f64())
            .unwrap_or_default();
        match self
            .work_tx
            .as_ref()
            .expect("Raft persistence worker sender must remain available")
            .try_send(work)
        {
            Ok(()) => {
                self.in_flight = true;
                self.in_flight_groups = group_count;
                self.in_flight_records = record_count;
                self.in_flight_bytes = encoded_bytes;
                metrics::histogram!("ragnordb_persistence_queue_wait_seconds")
                    .record(queue_wait_seconds);
            }
            Err(mpsc::TrySendError::Full(work)) => {
                for group in work.groups.into_iter().rev() {
                    self.pending.push_front(group);
                }
                self.pending_records = record_count;
                self.pending_bytes = encoded_bytes;
            }
            Err(mpsc::TrySendError::Disconnected(work)) => {
                for group in work.groups.into_iter().rev() {
                    self.pending.push_front(group);
                }
                self.pending_records = record_count;
                self.pending_bytes = encoded_bytes;
                self.node_wal
                    .require_recovery("Raft persistence worker disconnected");
            }
        }
    }

    pub(super) fn try_take_completion(&mut self) -> Option<PersistenceCompletion> {
        match self.completion_rx.try_recv() {
            Ok(completion) => {
                for pending in &completion.groups {
                    self.pending_group_ids.remove(&pending.raft_group_id);
                }
                self.in_flight = false;
                self.in_flight_groups = 0;
                self.in_flight_records = 0;
                self.in_flight_bytes = 0;
                Some(completion)
            }
            Err(mpsc::TryRecvError::Empty) => None,
            Err(mpsc::TryRecvError::Disconnected) => {
                if self.in_flight {
                    self.node_wal
                        .require_recovery("Raft persistence worker stopped unexpectedly");
                    self.in_flight = false;
                    self.in_flight_groups = 0;
                    self.in_flight_records = 0;
                    self.in_flight_bytes = 0;
                }
                None
            }
        }
    }
}

impl<W> Drop for PersistenceService<W>
where
    W: RaftWal + Send + 'static,
{
    fn drop(&mut self) {
        self.work_tx.take();
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

impl PendingPersistenceGroup {
    pub(super) fn record_count(&self) -> usize {
        self.batch.record_count()
    }

    pub(super) fn encoded_bytes(&self) -> usize {
        self.batch.encoded_bytes()
    }
}

fn append_prepared_batch<W: RaftWal>(
    node_wal: &NodeRaftWal<W>,
    groups: &[PendingPersistenceGroup],
) -> Result<BatchAppendResult, BatchAppendFailure> {
    let total_records = groups.iter().fold(0_usize, |total, pending| {
        total.saturating_add(pending.batch.record_count())
    });
    let records: Vec<_> = groups
        .iter()
        .flat_map(|pending| pending.batch.records.iter())
        // A-WAL remains the checksum and LSN authority. Passing these exact
        // borrowed payloads avoids a second encoding or checksum
        // interpretation between preparation and the durable boundary.
        .map(|record| (record.record_type, record.payload.as_ref()))
        .collect();
    let total_bytes = groups.iter().fold(0_usize, |total, pending| {
        total.saturating_add(pending.batch.encoded_bytes())
    });

    let mut outcome = if records.is_empty() {
        Ok(BatchAppendResult {
            record_extents: Vec::new(),
            final_end_lsn: wal::lsn::Lsn::ZERO,
        })
    } else {
        let sync_started_at = Instant::now();
        if crate::diagnostics::enabled() {
            for pending in groups {
                if pending.record_count() == 0 {
                    continue;
                }
                let group_id = pending.raft_group_id.0.to_string();
                let replica_id = pending.replica_id.to_string();
                metrics::counter!(
                    "ragnordb_raft_pipeline_wal_syncs_total",
                    "raft_group_id" => group_id.clone(),
                    "replica_id" => replica_id.clone()
                )
                .increment(1);
                metrics::histogram!(
                    "ragnordb_raft_pipeline_ready_to_wal_sync_start_seconds",
                    "raft_group_id" => group_id,
                    "replica_id" => replica_id
                )
                .record(
                    sync_started_at
                        .saturating_duration_since(pending.batch.ready_created_at)
                        .as_secs_f64(),
                );
            }
        }
        metrics::counter!("ragnordb_awal_sync_calls_total").increment(1);
        metrics::counter!("ragnordb_awal_sync_records_total").increment(total_records as u64);
        metrics::counter!("ragnordb_awal_sync_bytes_total").increment(total_bytes as u64);
        metrics::counter!("ragnordb_awal_sync_groups_total").increment(groups.len() as u64);
        metrics::histogram!("ragnordb_awal_records_per_sync").record(total_records as f64);
        metrics::histogram!("ragnordb_awal_bytes_per_sync").record(total_bytes as f64);
        metrics::histogram!("ragnordb_awal_groups_per_sync").record(groups.len() as f64);
        let result = node_wal.append_batch_and_sync(&records);
        let sync_elapsed = sync_started_at.elapsed();
        metrics::histogram!("ragnordb_awal_sync_latency_seconds")
            .record(sync_elapsed.as_secs_f64());
        if crate::diagnostics::enabled() {
            for pending in groups {
                if pending.record_count() == 0 {
                    continue;
                }
                metrics::histogram!(
                    "ragnordb_raft_pipeline_wal_sync_seconds",
                    "raft_group_id" => pending.raft_group_id.0.to_string(),
                    "replica_id" => pending.replica_id.to_string()
                )
                .record(sync_elapsed.as_secs_f64());
            }
        }
        result
    };

    if let Ok(batch_result) = &outcome
        && (batch_result.record_extents.len() != total_records
            || (total_records > 0
                && batch_result
                    .record_extents
                    .last()
                    .is_none_or(|extent| extent.end_lsn != batch_result.final_end_lsn)))
    {
        node_wal.require_recovery("shared A-WAL returned an invalid cross-group batch frontier");
        outcome = Err(BatchAppendFailure::OutcomeUnknown {
            result: batch_result.clone(),
            source: wal::error::WalError::BrokenDurabilityContract,
        });
    }

    outcome
}
