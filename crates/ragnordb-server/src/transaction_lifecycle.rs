//! Bounded transaction lifecycle tracking and replicated status heartbeats.
//!
//! The gateway activates an entry only after the primary prewrite command has
//! crossed its Raft apply boundary. Buffered SQL transactions therefore consume
//! no heartbeat work and cannot acquire a lease before an intent exists.

mod cleaner;
mod config;
mod gateway;
mod gc_protection;
mod heartbeat;
mod registry;
mod status_pruner;

pub use cleaner::*;
pub use config::*;
pub use gateway::*;
pub use gc_protection::*;
pub use heartbeat::*;
pub use registry::*;
pub use status_pruner::*;

use std::{
    collections::{BTreeMap, BTreeSet},
    env,
    sync::{
        Arc, Mutex, MutexGuard, RwLock,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use ragnordb_catalog::{MetadataApplyOutcome, MetadataRejection};
use ragnordb_common::{
    Error, Result,
    codec::{Row, TxnStatus, TxnStatusRecord, Value},
    command_codec::{
        CachedTabletCommandOutcome, ExpirePendingTransactionStatus, HeartbeatTransactionStatus,
        PrewriteCommand, PublishAbortedTransactionStatus, TabletCommand, TabletCommandEnvelope,
    },
    ids::{
        ClientRequestId, CommandKind, LogicalCommandId, NodeId, RequestId, RowKey, TableId,
        Timestamp, TxnId, request_id_for_logical_command,
    },
    rpc_codec::{TabletPointReadInspection, TabletRoute, TabletScanBatch},
};
use ragnordb_exec::{ResultSet, TabletGateway, TabletScanRoute};
use ragnordb_tablet::command::TabletCommandApplyOutcome;
use ragnordb_tablet::{IntentCleanupReport, ScanSpan};
use ragnordb_txn::{
    IntentResolutionDecision, TransactionFootprint, TransactionFootprintPolicy,
    plan_intent_resolution,
};
use tokio::{sync::Semaphore, task::JoinSet};
use tokio_util::sync::CancellationToken;

use crate::{metrics, multiraft_runtime::MetadataProposalClient, rpc::TabletRpcClient};
use ragnordb_multiraft::meta::MetadataRuntimeHandle;

const MAX_LIFECYCLE_ENTRIES: usize = 4_096;
const MAX_CLEANER_CLIENT_ID: u128 = u128::MAX - 1;
const HEARTBEAT_RPC_TIMEOUT_MS: u64 = 1_000;

/// Shared transaction control plane used by SQL, background maintenance, and
/// status endpoints. Metadata mutations always pass through its Raft proposal
/// client; the runtime handle is read-only and supplies published safe points.
#[derive(Clone)]
pub struct TransactionRuntime {
    pub lifecycle: TransactionLifecycleRegistry,
    pub config: TransactionRuntimeConfig,
    metadata: MetadataRuntimeHandle,
    metadata_control: MetadataProposalClient,
    owner_id: u128,
    gc_protection_tracker: GcProtectionTracker,
}

impl TransactionRuntime {
    pub fn new(
        _node_id: NodeId,
        config: TransactionRuntimeConfig,
        metadata: MetadataRuntimeHandle,
        metadata_control: MetadataProposalClient,
    ) -> Result<Self> {
        let lifecycle = TransactionLifecycleRegistry::new(
            config.max_active_transactions,
            config.status_lease_ms,
            config.status_lease_ms,
        )?;
        let owner_id = new_gc_protection_owner_id()?;

        Ok(Self {
            lifecycle,
            config,
            metadata,
            metadata_control,
            owner_id,
            gc_protection_tracker: GcProtectionTracker::default(),
        })
    }

    pub fn gc_safe_point(&self) -> Timestamp {
        self.metadata.state_snapshot().gc_safe_point()
    }

    /// Transfer autocommit or connection-owned protection to a scoped owner.
    /// Dropping the scope releases the local membership unless transaction
    /// recovery has already become authoritative for this transaction.
    pub(crate) fn gc_protection_ownership(&self, txn_id: TxnId) -> GcProtectionOwnership {
        GcProtectionOwnership {
            tracker: self.gc_protection_tracker.clone(),
            lifecycle: self.lifecycle.clone(),
            txn_id,
        }
    }

    pub(crate) fn gc_protection_lease_state(&self) -> (Arc<AtomicBool>, Arc<AtomicU64>, u64) {
        (
            self.gc_protection_tracker.lease_health(),
            self.gc_protection_tracker.lease_deadline(),
            self.config.max_clock_skew_ms,
        )
    }

    /// Hold the admission barrier across transaction timestamp allocation and
    /// GC-protection publication. The background safe-point worker acquires
    /// the same barrier before advancing the durable MVCC history floor.
    pub(crate) fn gc_protection_admission(&self) -> std::sync::RwLockReadGuard<'_, ()> {
        self.gc_protection_tracker
            .admission
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub fn gc_protection_snapshot(&self) -> GcProtectionSnapshot {
        let now_ms =
            conservative_gc_expiration_time_ms(unix_time_millis(), self.config.max_clock_skew_ms);
        let state = self.metadata.state_snapshot();
        let mut active_protections = 0usize;
        let mut minimum_protected_timestamp = None;
        let mut earliest_lease_deadline_ms = None;
        for protection in state.gc_protections() {
            if protection.lease_deadline_ms <= now_ms {
                continue;
            }
            active_protections = active_protections.saturating_add(1);
            minimum_protected_timestamp = Some(
                minimum_protected_timestamp
                    .map_or(protection.protected_timestamp, |current: Timestamp| {
                        current.min(protection.protected_timestamp)
                    }),
            );
            earliest_lease_deadline_ms = Some(
                earliest_lease_deadline_ms.map_or(protection.lease_deadline_ms, |current: u64| {
                    current.min(protection.lease_deadline_ms)
                }),
            );
        }
        GcProtectionSnapshot {
            safe_point: state.gc_safe_point(),
            active_protections,
            minimum_protected_timestamp,
            earliest_lease_deadline_ms,
        }
    }

    /// Publish one aggregate history protection for all ordinary transactions
    /// owned by this process. Floor changes use one metadata apply, so there is
    /// no interval in which the GC safe point can pass an active reader.
    pub fn register_gc_protection(&self, txn_id: TxnId, read_ts: Timestamp) -> Result<()> {
        let now_ms = unix_time_millis();
        let conservative_now_ms = now_ms.saturating_add(self.config.max_clock_skew_ms);
        let deadline_ms = now_ms
            .checked_add(self.config.gc_protection_lease_ms)
            .ok_or_else(|| Error::InvalidArgument("GC protection deadline overflowed".into()))?;
        let renew_before_ms = now_ms
            .checked_add(self.config.gc_protection_lease_ms / 2)
            .and_then(|boundary| boundary.checked_add(self.config.max_clock_skew_ms))
            .ok_or_else(|| {
                Error::InvalidArgument("GC protection renewal boundary overflowed".into())
            })?;
        let tracker = self.gc_protection_tracker.clone();
        let started = Instant::now();
        let publication = tracker.register_with_publish(
            txn_id,
            read_ts,
            deadline_ms,
            conservative_now_ms,
            renew_before_ms,
            |publication| {
                self.publish_gc_protection(publication, now_ms, self.config.metadata_timeout)
            },
        );
        metrics::histogram_record(
            "ragnordb_txn_gc_protection_register_seconds",
            started.elapsed().as_secs_f64(),
        );
        let publication = publication?;
        metrics::counter_inc("ragnordb_txn_gc_protection_register_total");
        match publication {
            Some(GcProtectionPublication::Register { .. }) => {
                metrics::counter_inc("ragnordb_txn_gc_protection_aggregate_register_total");
            }
            Some(GcProtectionPublication::Update { .. }) => {
                metrics::counter_inc("ragnordb_txn_gc_protection_aggregate_update_total");
            }
            Some(GcProtectionPublication::Renew { .. })
            | Some(GcProtectionPublication::Release)
            | None => {}
        }
        Ok(())
    }

    fn publish_gc_protection(
        &self,
        publication: GcProtectionPublication,
        now_ms: u64,
        timeout: Duration,
    ) -> Result<()> {
        let register = |floor, deadline_ms| {
            self.metadata_control.register_gc_protection(
                self.owner_id,
                AGGREGATE_GC_PROTECTION_ID,
                floor,
                deadline_ms,
                now_ms,
                timeout,
            )
        };
        let update = |floor, deadline_ms| {
            self.metadata_control.update_gc_protection(
                self.owner_id,
                AGGREGATE_GC_PROTECTION_ID,
                floor,
                deadline_ms,
                now_ms,
                timeout,
            )
        };
        let outcome = match publication {
            GcProtectionPublication::Register { floor, deadline_ms } => {
                match register(floor, deadline_ms) {
                    Ok(MetadataApplyOutcome::Rejected(
                        MetadataRejection::GcProtectionRegistrationConflict { .. }
                        | MetadataRejection::GcProtectionIdentityConflict { .. },
                    ))
                    | Err(Error::ConstraintViolation(_)) => {
                        self.metadata_control.release_gc_protection(
                            self.owner_id,
                            AGGREGATE_GC_PROTECTION_ID,
                            timeout,
                        )?;
                        register(floor, deadline_ms)?
                    }
                    outcome => outcome?,
                }
            }
            GcProtectionPublication::Update { floor, deadline_ms } => {
                match update(floor, deadline_ms)? {
                    MetadataApplyOutcome::Rejected(MetadataRejection::UnknownGcProtection {
                        ..
                    }) => register(floor, deadline_ms)?,
                    outcome => outcome,
                }
            }
            GcProtectionPublication::Renew { deadline_ms } => {
                self.metadata_control.renew_gc_protection(
                    self.owner_id,
                    AGGREGATE_GC_PROTECTION_ID,
                    deadline_ms,
                    now_ms,
                    timeout,
                )?
            }
            GcProtectionPublication::Release => self.metadata_control.release_gc_protection(
                self.owner_id,
                AGGREGATE_GC_PROTECTION_ID,
                timeout,
            )?,
        };

        match outcome {
            MetadataApplyOutcome::Applied | MetadataApplyOutcome::AlreadyApplied => Ok(()),
            MetadataApplyOutcome::Rejected(MetadataRejection::UnknownGcProtection { .. })
                if publication == GcProtectionPublication::Release =>
            {
                // Release is idempotent: expiry or a previously committed
                // timed-out release may already have removed the aggregate.
                Ok(())
            }
            MetadataApplyOutcome::Rejected(MetadataRejection::GcProtectionBelowSafePoint {
                protected,
                safe_point,
            }) => Err(Error::WriteConflict(format!(
                "transaction snapshot {} is below the MVCC GC safe point {}",
                protected.0, safe_point.0
            ))),
            MetadataApplyOutcome::Rejected(rejection) => Err(Error::InvalidArgument(format!(
                "metadata rejected transaction GC protection transition: {rejection}"
            ))),
            other => Err(Error::CorruptData(format!(
                "metadata returned unexpected GC protection result {other:?}"
            ))),
        }
    }

    /// Extend the aggregate history lease only after the caller has confirmed
    /// that the authoritative transaction status is still pending and live.
    fn renew_gc_protection(&self, deadline_ms: u64, now_ms: u64, timeout: Duration) -> Result<()> {
        let tracker = self.gc_protection_tracker.clone();
        tracker.renew(deadline_ms, || {
            let outcome = self.metadata_control.renew_gc_protection(
                self.owner_id,
                AGGREGATE_GC_PROTECTION_ID,
                deadline_ms,
                now_ms,
                timeout,
            )?;
            match outcome {
                MetadataApplyOutcome::Applied | MetadataApplyOutcome::AlreadyApplied => Ok(()),
                MetadataApplyOutcome::Rejected(rejection) => Err(Error::WriteConflict(format!(
                    "metadata refused transaction GC lease renewal: {rejection}"
                ))),
                other => Err(Error::CorruptData(format!(
                    "metadata returned unexpected GC renewal result {other:?}"
                ))),
            }
        })?;
        Ok(())
    }

    pub(crate) fn ensure_gc_protected(&self, txn_id: TxnId) -> Result<()> {
        self.gc_protection_tracker.ensure_protected(txn_id)
    }

    pub fn release_gc_protection(&self, txn_id: TxnId) -> Result<()> {
        let started = Instant::now();
        self.gc_protection_tracker.release_local(txn_id);
        metrics::histogram_record(
            "ragnordb_txn_gc_protection_release_seconds",
            started.elapsed().as_secs_f64(),
        );
        Ok(())
    }

    /// Move the durable aggregate floor only from the background maintenance
    /// path. Foreground completion remains local, while registration still
    /// synchronously lowers the floor before a transaction can issue reads.
    pub fn reconcile_gc_protection_once(&self) -> Result<()> {
        let _admission = self.gc_protection_tracker.admission_guard();
        let now = Instant::now();
        let now_ms = unix_time_millis();
        let conservative_now_ms = now_ms.saturating_add(self.config.max_clock_skew_ms);
        let next_deadline_ms = now_ms
            .checked_add(self.config.gc_protection_lease_ms)
            .ok_or_else(|| Error::InvalidArgument("GC protection deadline overflowed".into()))?;
        let renew_before_ms = now_ms
            .checked_add(self.config.gc_protection_lease_ms / 2)
            .and_then(|boundary| boundary.checked_add(self.config.max_clock_skew_ms))
            .ok_or_else(|| Error::InvalidArgument("GC renewal boundary overflowed".into()))?;
        let tracker = self.gc_protection_tracker.clone();
        let publication = tracker.reconcile_with_publish(
            now,
            self.config.gc_protection_idle_grace,
            next_deadline_ms,
            renew_before_ms.max(conservative_now_ms),
            |publication| {
                self.publish_gc_protection(publication, now_ms, self.config.metadata_timeout)
            },
        );
        if publication.is_err() {
            tracker.evict_if_expired(conservative_now_ms)?;
        }
        match publication? {
            Some(GcProtectionPublication::Release) => {
                metrics::counter_inc("ragnordb_txn_gc_protection_aggregate_release_total");
            }
            Some(GcProtectionPublication::Update { .. }) => {
                metrics::counter_inc("ragnordb_txn_gc_protection_aggregate_update_total");
            }
            Some(GcProtectionPublication::Renew { .. })
            | Some(GcProtectionPublication::Register { .. })
            | None => {}
        }
        Ok(())
    }

    pub fn advance_gc_safe_point_once(&self) -> Result<Timestamp> {
        let _admission = self.gc_protection_tracker.admission_guard();
        let state = self.metadata.state_snapshot();
        let candidate = state.timestamp_reserved_until();
        let now_ms =
            conservative_gc_expiration_time_ms(unix_time_millis(), self.config.max_clock_skew_ms);
        let published =
            advance_gc_safe_point_if_reserved(candidate, state.gc_safe_point(), |candidate| {
                let outcome = self.metadata_control.advance_gc_safe_point(
                    candidate,
                    now_ms,
                    self.config.metadata_timeout,
                )?;
                match outcome {
                    MetadataApplyOutcome::Applied | MetadataApplyOutcome::AlreadyApplied => {
                        Ok(self.metadata.state_snapshot().gc_safe_point())
                    }
                    MetadataApplyOutcome::Rejected(rejection) => Err(Error::WriteConflict(
                        format!("metadata rejected MVCC GC safe-point advancement: {rejection}"),
                    )),
                    other => Err(Error::CorruptData(format!(
                        "metadata returned unexpected GC safe-point result {other:?}"
                    ))),
                }
            })?;
        metrics::gauge_set("ragnordb_txn_gc_safe_point", published.0 as f64);
        if candidate.0 != 0 {
            metrics::gauge_set(
                "ragnordb_txn_gc_protections_active",
                self.metadata
                    .state_snapshot()
                    .gc_protections()
                    .filter(|protection| protection.lease_deadline_ms > now_ms)
                    .count() as f64,
            );
        }
        Ok(published)
    }
}

/// Advance the global MVCC safe point only through metadata Raft apply. The
/// operation is serialized per node and never writes through A-WAL retention.
pub async fn run_gc_safe_point_loop(
    runtime: Arc<TransactionRuntime>,
    shutdown: CancellationToken,
) -> Result<()> {
    let mut ticker = tokio::time::interval(runtime.config.gc_sweep_interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            biased;
            _ = shutdown.cancelled() => return Ok(()),
            _ = ticker.tick() => {
                let worker = runtime.clone();
                match tokio::task::spawn_blocking(move || {
                    worker.reconcile_gc_protection_once()?;
                    worker.advance_gc_safe_point_once()
                }).await {
                    Ok(Ok(_)) => {}
                    Ok(Err(error)) => tracing::warn!(
                        error = %error,
                        "MVCC GC protection reconciliation or safe-point advance failed"
                    ),
                    Err(error) => tracing::warn!(error = %error, "MVCC GC safe-point task failed"),
                }
            }
        }
    }
}

fn maintenance_identity(txn_id: TxnId, sequence: u64, kind: CommandKind) -> LogicalCommandId {
    LogicalCommandId::for_transaction(txn_id, 1, sequence, kind)
}

fn status_read_request(txn_id: TxnId, group_id: ragnordb_common::ids::RaftGroupId) -> RequestId {
    RequestId {
        client_id: MAX_CLEANER_CLIENT_ID - u128::from(txn_id.0),
        sequence: 1,
        raft_group_id: group_id,
    }
}

pub fn unix_time_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis().min(u64::MAX as u128) as u64)
        .unwrap_or(0)
}

/// Delay replicated lease expiry by the maximum permitted pairwise clock
/// skew. A fast safe-point proposer must not expire a lease while its owner can
/// still consider that lease live.
fn conservative_gc_expiration_time_ms(now_ms: u64, max_clock_skew_ms: u64) -> u64 {
    now_ms.saturating_sub(max_clock_skew_ms)
}

#[cfg(test)]
mod tests;
