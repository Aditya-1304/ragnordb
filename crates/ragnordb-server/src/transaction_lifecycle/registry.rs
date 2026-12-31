use super::*;

/// Safe SQL/admin projection of one durable pending transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TransactionDiagnostic {
    pub transaction_id: u64,
    pub status: &'static str,
    pub age_ms: u64,
    pub participant_tablets: usize,
    pub write_keys: usize,
    pub write_bytes: usize,
    pub read_spans: usize,
    pub intent_accounting_bytes: usize,
    pub participant_command_bytes: usize,
    pub last_heartbeat_timestamp: Option<u64>,
    pub lease_deadline_ms: Option<u64>,
    pub lease_remaining_ms: Option<u64>,
    pub last_heartbeat_age_ms: Option<u64>,
}

/// Bounded transaction-status result shared by SQL and admin surfaces.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TransactionStatusSnapshot {
    pub active_count: usize,
    pub truncated: bool,
    pub transactions: Vec<TransactionDiagnostic>,
}

impl TransactionStatusSnapshot {
    /// Convert this value-only diagnostic snapshot into the stable SQL result
    /// shape used by `SHOW TRANSACTIONS`.
    pub fn into_result_set(self) -> ResultSet {
        let rows = self
            .transactions
            .into_iter()
            .map(|transaction| Row {
                values: vec![
                    Value::Int(saturating_sql_integer(transaction.transaction_id)),
                    Value::Text(transaction.status.to_string()),
                    Value::Int(saturating_sql_integer(transaction.age_ms)),
                    Value::Int(saturating_sql_integer(transaction.participant_tablets)),
                    Value::Int(saturating_sql_integer(transaction.write_keys)),
                    Value::Int(saturating_sql_integer(transaction.write_bytes)),
                    Value::Int(saturating_sql_integer(transaction.read_spans)),
                    Value::Int(saturating_sql_integer(transaction.intent_accounting_bytes)),
                    Value::Int(saturating_sql_integer(
                        transaction.participant_command_bytes,
                    )),
                    optional_sql_integer(transaction.lease_deadline_ms),
                    optional_sql_integer(transaction.lease_remaining_ms),
                    optional_sql_integer(transaction.last_heartbeat_timestamp),
                    optional_sql_integer(transaction.last_heartbeat_age_ms),
                ],
            })
            .collect();
        ResultSet {
            columns: ragnordb_exec::transaction_diagnostic_columns(),
            rows,
        }
    }
}

fn saturating_sql_integer(value: impl TryInto<u64>) -> i64 {
    value.try_into().unwrap_or(u64::MAX).min(i64::MAX as u64) as i64
}

fn optional_sql_integer(value: Option<u64>) -> Value {
    value.map_or(Value::Null, |value| {
        Value::Int(saturating_sql_integer(value))
    })
}

#[derive(Debug)]
pub(super) struct TrackedTransaction {
    /// Original status identity fences retries that establish the same
    /// transaction after a route refresh or an uncertain RPC outcome.
    pub(super) initial_status: TxnStatusRecord,
    current_status: TxnStatusRecord,
    started_at: Instant,
    last_heartbeat_at: Instant,
    pub(super) write_keys: usize,
    pub(super) write_bytes: usize,
    pub(super) intent_accounting_bytes: usize,
    pub(super) read_spans: usize,
    participants: BTreeSet<u64>,
    pub(super) participant_command_bytes: usize,
    abandoned: bool,
}

#[derive(Debug, Default)]
pub(super) struct RegistryState {
    pending_registrations: BTreeMap<TxnId, TxnStatusRecord>,
    pending_footprints: BTreeMap<TxnId, TransactionFootprint>,
    pub(super) active: BTreeMap<TxnId, TrackedTransaction>,
    heartbeat_cursor: Option<TxnId>,
}

/// Per-process registry for transactions that have durably entered prewrite.
/// Capacity reservation happens immediately before the first primary proposal;
/// the public active count changes only once apply is confirmed or uncertain.
#[derive(Debug, Clone)]
pub struct TransactionLifecycleRegistry {
    pub(super) state: Arc<Mutex<RegistryState>>,
    max_active: usize,
    lease_duration_ms: u64,
    pub(super) lock_ttl_ms: u64,
}

impl TransactionLifecycleRegistry {
    pub fn new(max_active: usize, lease_duration_ms: u64, lock_ttl_ms: u64) -> Result<Self> {
        if max_active == 0 || lease_duration_ms == 0 || lock_ttl_ms == 0 {
            return Err(Error::InvalidArgument(
                "transaction lifecycle bounds and lease timings must be non-zero".to_string(),
            ));
        }
        Ok(Self {
            state: Arc::new(Mutex::new(RegistryState::default())),
            max_active,
            lease_duration_ms,
            lock_ttl_ms,
        })
    }

    fn admission_state(&self) -> Result<MutexGuard<'_, RegistryState>> {
        self.state.lock().map_err(|_| Error::RecoveryRequired {
            reason: "a thread panicked while changing the transaction registry; restart to recover"
                .to_string(),
        })
    }

    pub(super) fn prepare_primary_status(
        &self,
        status: &TxnStatusRecord,
        now_ms: u64,
    ) -> Result<TxnStatusRecord> {
        let mut state = self.admission_state()?;
        if let Some(existing) = state
            .active
            .get(&status.txn_id)
            .map(|tracked| &tracked.initial_status)
            .or_else(|| state.pending_registrations.get(&status.txn_id))
        {
            if !same_transaction_identity(existing, status) {
                return Err(Error::CorruptData(
                    "primary prewrite retry changed transaction status identity".to_string(),
                ));
            }
            return Ok(existing.clone());
        }

        if !state.active.contains_key(&status.txn_id)
            && !state.pending_registrations.contains_key(&status.txn_id)
            && !state.pending_footprints.contains_key(&status.txn_id)
            && lifecycle_reservation_count(&state) >= self.max_active
        {
            return Err(Error::ProposalUnavailable {
                reason: "active transaction lifecycle registry is at capacity".to_string(),
            });
        }

        let mut prepared = status.clone();
        if prepared.lease_deadline_ms.is_none() {
            prepared.lease_deadline_ms =
                Some(now_ms.checked_add(self.lease_duration_ms).ok_or_else(|| {
                    Error::InvalidArgument("transaction lease deadline overflowed".to_string())
                })?);
        }
        if prepared.last_heartbeat_timestamp.is_none() {
            prepared.last_heartbeat_timestamp = Some(prepared.start_timestamp);
        }
        prepared
            .validate()
            .map_err(|reason| Error::InvalidArgument(reason.to_string()))?;
        state
            .pending_registrations
            .insert(status.txn_id, prepared.clone());
        Ok(prepared)
    }

    pub(super) fn activate(&self, status: TxnStatusRecord, started_at: Instant) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let initial_status = state
            .pending_registrations
            .remove(&status.txn_id)
            .unwrap_or_else(|| status.clone());
        let footprint = state.pending_footprints.remove(&status.txn_id);
        let started_at = footprint
            .and_then(|footprint| started_at.checked_sub(Duration::from_millis(footprint.age_ms)))
            .unwrap_or(started_at);
        state
            .active
            .entry(status.txn_id)
            .or_insert_with(|| TrackedTransaction {
                initial_status,
                current_status: status,
                started_at,
                last_heartbeat_at: Instant::now(),
                write_keys: footprint.map_or(0, |footprint| footprint.write_keys),
                write_bytes: footprint.map_or(0, |footprint| footprint.write_bytes),
                intent_accounting_bytes: footprint
                    .map_or(0, |footprint| footprint.intent_accounting_bytes),
                read_spans: footprint.map_or(0, |footprint| footprint.read_spans),
                participants: BTreeSet::new(),
                participant_command_bytes: 0,
                abandoned: false,
            });
        set_active_gauge(&state);
    }

    pub(super) fn release_reservation(&self, txn_id: TxnId) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        state.pending_registrations.remove(&txn_id);
        state.pending_footprints.remove(&txn_id);
        set_active_gauge(&state);
    }

    /// Record the SQL transaction's bounded logical footprint before commit
    /// planning can admit any participant proposal. The staged value is
    /// consumed only if the durable primary status activates this transaction.
    pub fn record_transaction_footprint(
        &self,
        txn_id: TxnId,
        footprint: TransactionFootprint,
    ) -> Result<()> {
        let mut state = self.admission_state()?;
        if let Some(tracked) = state.active.get_mut(&txn_id) {
            tracked.write_keys = footprint.write_keys;
            tracked.write_bytes = footprint.write_bytes;
            tracked.intent_accounting_bytes = footprint.intent_accounting_bytes;
            tracked.read_spans = footprint.read_spans;
            return Ok(());
        }
        if !state.pending_footprints.contains_key(&txn_id)
            && lifecycle_reservation_count(&state) >= self.max_active
        {
            return Err(Error::ProposalUnavailable {
                reason: "active transaction lifecycle registry is at capacity".to_string(),
            });
        }
        state.pending_footprints.insert(txn_id, footprint);
        Ok(())
    }

    pub(super) fn record_prewrite(
        &self,
        txn_id: TxnId,
        route: &TabletRoute,
        command: &PrewriteCommand,
        encoded_command_bytes: usize,
        count_bytes: bool,
    ) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let Some(tracked) = state.active.get_mut(&txn_id) else {
            return;
        };
        tracked.participants.insert(route.tablet_id.0);
        if count_bytes {
            tracked.participant_command_bytes = tracked
                .participant_command_bytes
                .saturating_add(encoded_command_bytes);
        }
        if let Some(status) = &command.pending_status {
            tracked.current_status = status.clone();
        }
    }

    pub(super) fn update_status(&self, status: TxnStatusRecord) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(tracked) = state.active.get_mut(&status.txn_id) {
            tracked.current_status = status;
            tracked.last_heartbeat_at = Instant::now();
        }
    }

    /// The coordinator returned without a known outcome and will send no
    /// further commands, so recovery may abort the transaction.
    pub(crate) fn abandon(&self, txn_id: TxnId) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(tracked) = state.active.get_mut(&txn_id) {
            tracked.abandoned = true;
        }
    }

    pub fn unregister(&self, txn_id: TxnId) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        state.pending_registrations.remove(&txn_id);
        state.pending_footprints.remove(&txn_id);
        state.active.remove(&txn_id);
        set_active_gauge(&state);
    }

    pub fn is_active(&self, txn_id: TxnId) -> bool {
        // Unknown ownership must keep the transaction's history pin.
        self.state
            .lock()
            .map_or(true, |state| state.active.contains_key(&txn_id))
    }

    pub(super) fn heartbeat_candidates(
        &self,
        limit: usize,
    ) -> Vec<(TxnId, TxnStatusRecord, Duration, bool)> {
        use std::ops::Bound::{Excluded, Unbounded};

        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let mut candidates = Vec::with_capacity(limit.min(state.active.len()));
        if let Some(cursor) = state.heartbeat_cursor {
            candidates.extend(
                state
                    .active
                    .range((Excluded(cursor), Unbounded))
                    .take(limit)
                    .map(|(txn_id, tracked)| {
                        (
                            *txn_id,
                            tracked.current_status.clone(),
                            tracked.started_at.elapsed(),
                            tracked.abandoned,
                        )
                    }),
            );
        } else {
            candidates.extend(state.active.iter().take(limit).map(|(txn_id, tracked)| {
                (
                    *txn_id,
                    tracked.current_status.clone(),
                    tracked.started_at.elapsed(),
                    tracked.abandoned,
                )
            }));
        }
        if candidates.len() < limit {
            let remaining = limit - candidates.len();
            candidates.extend(
                state
                    .active
                    .iter()
                    .take(remaining)
                    .map(|(txn_id, tracked)| {
                        (
                            *txn_id,
                            tracked.current_status.clone(),
                            tracked.started_at.elapsed(),
                            tracked.abandoned,
                        )
                    }),
            );
        }
        if let Some((last, ..)) = candidates.last() {
            state.heartbeat_cursor = Some(*last);
        }
        candidates
    }

    /// Return a bounded value-only snapshot. Keys and mutation payloads never
    /// cross this diagnostics boundary.
    pub fn status_snapshot(&self, limit: usize) -> TransactionStatusSnapshot {
        let now_ms = unix_time_millis();
        let state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let active_count = state.active.len();
        let transactions = state
            .active
            .iter()
            .take(limit)
            .map(|(txn_id, tracked)| {
                let last_heartbeat = tracked.current_status.last_heartbeat_timestamp;
                let last_heartbeat_age_ms = last_heartbeat.map(|_| {
                    tracked
                        .last_heartbeat_at
                        .elapsed()
                        .as_millis()
                        .min(u64::MAX as u128) as u64
                });
                let lease_deadline_ms = tracked.current_status.lease_deadline_ms;
                let participant_tablets = tracked
                    .participants
                    .len()
                    .max(tracked.current_status.participant_tablet_ids.len());
                TransactionDiagnostic {
                    transaction_id: txn_id.0,
                    status: match tracked.current_status.status {
                        TxnStatus::Pending => "pending",
                        TxnStatus::Committed => "committed",
                        TxnStatus::Aborted => "aborted",
                    },
                    age_ms: tracked
                        .started_at
                        .elapsed()
                        .as_millis()
                        .min(u64::MAX as u128) as u64,
                    participant_tablets,
                    write_keys: tracked.write_keys,
                    write_bytes: tracked.write_bytes,
                    read_spans: tracked.read_spans,
                    intent_accounting_bytes: tracked
                        .intent_accounting_bytes
                        .saturating_add(64)
                        .saturating_add(tracked.initial_status.primary_key.len())
                        .saturating_add(
                            participant_tablets.saturating_mul(std::mem::size_of::<u64>()),
                        ),
                    participant_command_bytes: tracked.participant_command_bytes,
                    last_heartbeat_timestamp: last_heartbeat.map(|timestamp| timestamp.0),
                    lease_deadline_ms,
                    lease_remaining_ms: lease_deadline_ms
                        .map(|deadline| deadline.saturating_sub(now_ms)),
                    last_heartbeat_age_ms,
                }
            })
            .collect();
        TransactionStatusSnapshot {
            active_count,
            truncated: active_count > limit,
            transactions,
        }
    }
}

fn set_active_gauge(state: &RegistryState) {
    metrics::set_active_transactions(state.active.len());
}

fn lifecycle_reservation_count(state: &RegistryState) -> usize {
    state
        .active
        .keys()
        .chain(state.pending_registrations.keys())
        .chain(state.pending_footprints.keys())
        .copied()
        .collect::<BTreeSet<_>>()
        .len()
}

fn same_transaction_identity(left: &TxnStatusRecord, right: &TxnStatusRecord) -> bool {
    left.txn_id == right.txn_id
        && left.start_timestamp == right.start_timestamp
        && left.primary_key == right.primary_key
        && left.participant_tablet_ids == right.participant_tablet_ids
}
