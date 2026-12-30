use super::*;

pub(super) const AGGREGATE_GC_PROTECTION_ID: u128 = u128::MAX - 2;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum GcProtectionPublication {
    Register { floor: Timestamp, deadline_ms: u64 },
    Update { floor: Timestamp, deadline_ms: u64 },
    Renew { deadline_ms: u64 },
    Release,
}

/// Process-local membership for ordinary transaction history pins. The
/// metadata state machine stores one durable floor for this owner; this tracker
/// keeps the transaction-to-floor relationship local and publishes only the
/// transitions that can change the aggregate protection.
#[derive(Debug, Clone)]
pub(super) struct GcProtectionTracker {
    pub(super) state: Arc<Mutex<GcProtectionTrackerState>>,
    /// Serializes transaction admission with safe-point advancement. A newly
    /// allocated transaction must publish its protection before a sweep can
    /// advance past that transaction's read timestamp.
    pub(super) admission: Arc<RwLock<()>>,
    /// Shared with foreground request contexts so unsafe lease transitions
    /// fence work that is already in flight, not only later admissions.
    pub(super) lease_healthy: Arc<Mutex<Arc<AtomicBool>>>,
    /// Latest locally-known durable deadline for the process aggregate. Zero
    /// means there is no published aggregate lease.
    published_deadline_ms: Arc<AtomicU64>,
}

impl Default for GcProtectionTracker {
    fn default() -> Self {
        Self {
            state: Arc::new(Mutex::new(GcProtectionTrackerState::default())),
            admission: Arc::new(RwLock::new(())),
            lease_healthy: Arc::new(Mutex::new(Arc::new(AtomicBool::new(true)))),
            published_deadline_ms: Arc::new(AtomicU64::new(0)),
        }
    }
}

#[derive(Debug, Default)]
pub(super) struct GcProtectionTrackerState {
    pub(super) active: BTreeMap<TxnId, Timestamp>,
    published_floor: Option<Timestamp>,
    published_deadline_ms: Option<u64>,
    idle_since: Option<Instant>,
}

impl GcProtectionTracker {
    pub(super) fn admission_guard(&self) -> std::sync::RwLockWriteGuard<'_, ()> {
        self.admission
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// A panic while changing the tracker leaves the published floor unknown.
    /// Fence every protected reader and refuse further transitions.
    fn lock_state(&self) -> Result<MutexGuard<'_, GcProtectionTrackerState>> {
        self.state.lock().map_err(|_| {
            self.lease_health().store(false, Ordering::Release);
            Error::RecoveryRequired {
                reason: "a thread panicked while changing GC protection; restart to recover"
                    .to_string(),
            }
        })
    }

    #[cfg(test)]
    pub(super) fn register(&self, txn_id: TxnId, read_ts: Timestamp, deadline_ms: u64) -> bool {
        self.register_with_publish(txn_id, read_ts, deadline_ms, 0, deadline_ms / 2, |_| Ok(()))
            .expect("in-memory GC protection publication cannot fail")
            .is_some()
    }

    pub(super) fn register_with_publish<F>(
        &self,
        txn_id: TxnId,
        read_ts: Timestamp,
        deadline_ms: u64,
        now_ms: u64,
        renew_before_ms: u64,
        publish: F,
    ) -> Result<Option<GcProtectionPublication>>
    where
        F: FnOnce(GcProtectionPublication) -> Result<()>,
    {
        let mut state = self.lock_state()?;

        // A duplicate attempt belongs to the existing admission and must not
        // replace that transaction's snapshot timestamp.
        if state.active.contains_key(&txn_id) {
            return Ok(None);
        }

        self.evict_expired(&mut state, now_ms);

        let previous_idle_since = state.idle_since;
        state.active.insert(txn_id, read_ts);
        state.idle_since = None;

        let floor = state
            .active
            .values()
            .min()
            .copied()
            .expect("newly registered transaction must establish an active floor");

        let publication = match state.published_floor {
            None => GcProtectionPublication::Register { floor, deadline_ms },
            Some(previous_floor) => {
                let previous_deadline_ms = state
                    .published_deadline_ms
                    .expect("published GC floor must have a lease deadline");
                if floor < previous_floor {
                    GcProtectionPublication::Update {
                        floor,
                        deadline_ms: deadline_ms.max(previous_deadline_ms),
                    }
                } else if !self.lease_health().load(Ordering::Acquire)
                    || previous_deadline_ms <= renew_before_ms
                {
                    GcProtectionPublication::Renew {
                        deadline_ms: deadline_ms.max(previous_deadline_ms),
                    }
                } else {
                    // The current durable floor protects this read timestamp
                    // and retains enough lease lifetime for the new transaction.
                    return Ok(None);
                }
            }
        };

        if let Err(error) = publish(publication) {
            state.active.remove(&txn_id);
            state.idle_since = previous_idle_since;
            if matches!(
                publication,
                GcProtectionPublication::Update { .. } | GcProtectionPublication::Renew { .. }
            ) && !state.active.is_empty()
            {
                self.lease_health().store(false, Ordering::Release);
            }
            return Err(error);
        }

        match publication {
            GcProtectionPublication::Register { floor, deadline_ms }
            | GcProtectionPublication::Update { floor, deadline_ms } => {
                state.published_floor = Some(floor);
                state.published_deadline_ms = Some(deadline_ms);
                self.published_deadline_ms
                    .store(deadline_ms, Ordering::Release);
            }
            GcProtectionPublication::Renew { deadline_ms } => {
                state.published_deadline_ms = Some(deadline_ms);
                self.published_deadline_ms
                    .store(deadline_ms, Ordering::Release);
            }
            GcProtectionPublication::Release => {
                state.active.remove(&txn_id);
                state.idle_since = previous_idle_since;
                return Err(Error::CorruptData(
                    "transaction registration cannot release aggregate GC protection".to_string(),
                ));
            }
        }
        self.lease_health().store(true, Ordering::Release);

        Ok(Some(publication))
    }

    #[cfg(test)]
    pub(super) fn release(&self, txn_id: TxnId) -> bool {
        self.release_local(txn_id)
    }

    /// Remove one transaction from the process-local active set without
    /// synchronously mutating Metadata Raft. The previously published floor
    /// remains conservative until the background reconciler raises or releases
    /// it after the configured idle grace period.
    pub(super) fn release_local(&self, txn_id: TxnId) -> bool {
        let Ok(mut state) = self.lock_state() else {
            return false;
        };
        if state.active.remove(&txn_id).is_none() {
            return false;
        }
        if state.active.is_empty() {
            state.idle_since = Some(Instant::now());
        }
        true
    }

    /// Reconcile only conservative durable-floor movement. A lower floor is
    /// always published synchronously by `register_with_publish` before a new
    /// reader is admitted; this background path may therefore only renew or
    /// raise the floor, or release it after the process has remained idle.
    pub(super) fn reconcile_with_publish<F>(
        &self,
        now: Instant,
        idle_grace: Duration,
        next_deadline_ms: u64,
        renew_before_ms: u64,
        publish: F,
    ) -> Result<Option<GcProtectionPublication>>
    where
        F: FnOnce(GcProtectionPublication) -> Result<()>,
    {
        let mut state = self.lock_state()?;
        let publication = match state.active.values().min().copied() {
            Some(floor) => {
                state.idle_since = None;
                let Some(previous_floor) = state.published_floor else {
                    return Ok(None);
                };
                let previous_deadline_ms = state
                    .published_deadline_ms
                    .expect("published floor must have a lease deadline");
                if floor > previous_floor || !self.lease_health().load(Ordering::Acquire) {
                    GcProtectionPublication::Update {
                        floor: floor.max(previous_floor),
                        deadline_ms: next_deadline_ms.max(previous_deadline_ms),
                    }
                } else if previous_deadline_ms <= renew_before_ms {
                    GcProtectionPublication::Renew {
                        deadline_ms: next_deadline_ms,
                    }
                } else {
                    return Ok(None);
                }
            }
            None => {
                let Some(idle_since) = state.idle_since else {
                    return Ok(None);
                };
                if state.published_floor.is_none() {
                    state.idle_since = None;
                    return Ok(None);
                }
                if now.saturating_duration_since(idle_since) >= idle_grace
                    || !self.lease_health().load(Ordering::Acquire)
                {
                    GcProtectionPublication::Release
                } else {
                    let previous_deadline_ms = state
                        .published_deadline_ms
                        .expect("published floor must have a lease deadline");
                    if previous_deadline_ms <= renew_before_ms {
                        GcProtectionPublication::Renew {
                            deadline_ms: next_deadline_ms,
                        }
                    } else {
                        return Ok(None);
                    }
                }
            }
        };

        if let Err(error) = publish(publication) {
            self.lease_health().store(false, Ordering::Release);
            return Err(error);
        }

        match publication {
            GcProtectionPublication::Release => {
                state.published_floor = None;
                state.published_deadline_ms = None;
                state.idle_since = None;
                self.published_deadline_ms.store(0, Ordering::Release);
            }
            GcProtectionPublication::Update { floor, deadline_ms } => {
                state.published_floor = Some(floor);
                state.published_deadline_ms = Some(deadline_ms);
                self.published_deadline_ms
                    .store(deadline_ms, Ordering::Release);
            }
            GcProtectionPublication::Renew { deadline_ms } => {
                state.published_deadline_ms = Some(deadline_ms);
                self.published_deadline_ms
                    .store(deadline_ms, Ordering::Release);
            }
            GcProtectionPublication::Register { .. } => {
                return Err(Error::CorruptData(
                    "GC reconciliation cannot register a new aggregate protection".to_string(),
                ));
            }
        }
        self.lease_health().store(true, Ordering::Release);
        Ok(Some(publication))
    }

    pub(super) fn lease_health(&self) -> Arc<AtomicBool> {
        Arc::clone(
            &self
                .lease_healthy
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner()),
        )
    }

    fn evict_expired(&self, state: &mut GcProtectionTrackerState, now_ms: u64) {
        if state
            .published_deadline_ms
            .is_none_or(|deadline_ms| deadline_ms > now_ms)
        {
            return;
        }
        metrics::counter_add(
            "ragnordb_txn_gc_protection_evicted_total",
            state.active.len() as u64,
        );
        let mut healthy = self
            .lease_healthy
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        healthy.store(false, Ordering::Release);
        *healthy = Arc::new(AtomicBool::new(false));
        *state = GcProtectionTrackerState::default();
        self.published_deadline_ms.store(0, Ordering::Release);
    }

    pub(super) fn evict_if_expired(&self, now_ms: u64) -> Result<()> {
        self.evict_expired(&mut *self.lock_state()?, now_ms);
        Ok(())
    }

    pub(super) fn ensure_protected(&self, txn_id: TxnId) -> Result<()> {
        if self.lock_state()?.active.contains_key(&txn_id) {
            return Ok(());
        }
        Err(Error::WriteConflict(format!(
            "transaction {} lost its history protection lease; roll back and retry",
            txn_id.0
        )))
    }

    pub(super) fn lease_deadline(&self) -> Arc<AtomicU64> {
        Arc::clone(&self.published_deadline_ms)
    }

    pub(super) fn renew<F>(&self, deadline_ms: u64, renew: F) -> Result<bool>
    where
        F: FnOnce() -> Result<()>,
    {
        let mut state = self.lock_state()?;
        let Some(previous_deadline_ms) = state.published_deadline_ms else {
            return Ok(false);
        };
        if state.active.is_empty() || deadline_ms <= previous_deadline_ms {
            return Ok(false);
        }

        if let Err(error) = renew() {
            self.lease_health().store(false, Ordering::Release);
            return Err(error);
        }
        state.published_deadline_ms = Some(deadline_ms);
        self.published_deadline_ms
            .store(deadline_ms, Ordering::Release);
        self.lease_health().store(true, Ordering::Release);
        Ok(true)
    }

    #[cfg(test)]
    pub(super) fn active_count(&self) -> usize {
        self.state
            .lock()
            .expect("GC protection tracker poisoned")
            .active
            .len()
    }
}

/// Owns one autocommit or connection-scoped history pin until its SQL owner
/// finishes. If durable transaction recovery has activated, the lifecycle
/// registry becomes the owner and dropping this scope must retain the pin.
#[derive(Debug)]
pub(crate) struct GcProtectionOwnership {
    pub(super) tracker: GcProtectionTracker,
    pub(super) lifecycle: TransactionLifecycleRegistry,
    pub(super) txn_id: TxnId,
}

impl Drop for GcProtectionOwnership {
    fn drop(&mut self) {
        if self.lifecycle.is_active(self.txn_id) {
            return;
        }

        let started = Instant::now();
        self.tracker.release_local(self.txn_id);
        metrics::histogram_record(
            "ragnordb_txn_gc_protection_release_seconds",
            started.elapsed().as_secs_f64(),
        );
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GcProtectionSnapshot {
    pub safe_point: Timestamp,
    pub active_protections: usize,
    pub minimum_protected_timestamp: Option<Timestamp>,
    pub earliest_lease_deadline_ms: Option<u64>,
}

/// Allocate an opaque identity for this process incarnation's GC protections.
///
/// The identity is durable metadata capability state: a restarted process must
/// not inherit the previous process's owner key, even when the node ID, PID,
/// and wall clock happen to repeat.
pub(super) fn new_gc_protection_owner_id() -> Result<u128> {
    let mut bytes = [0_u8; 16];
    getrandom::fill(&mut bytes).map_err(|error| {
        Error::Configuration(format!(
            "failed to generate GC protection owner identity: {error}"
        ))
    })?;

    let owner_id = u128::from_le_bytes(bytes);
    if owner_id == 0 {
        return Err(Error::Configuration(
            "generated GC protection owner identity is reserved zero".to_string(),
        ));
    }

    Ok(owner_id)
}

/// Skip safe-point proposals until the durable timestamp authority has a
/// nonzero frontier; zero is reserved and cannot advance MVCC history.
pub(super) fn advance_gc_safe_point_if_reserved<F>(
    candidate: Timestamp,
    current: Timestamp,
    advance: F,
) -> Result<Timestamp>
where
    F: FnOnce(Timestamp) -> Result<Timestamp>,
{
    if candidate.0 == 0 {
        return Ok(current);
    }
    advance(candidate)
}
