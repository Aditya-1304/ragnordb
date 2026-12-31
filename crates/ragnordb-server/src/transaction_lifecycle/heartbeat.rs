use super::*;

/// Run one bounded heartbeat pass. A round rotates through at most the
/// configured batch size, and a fixed semaphore bounds concurrent RPC work.
/// Each status transition still uses the tablet's replicated compare-and-set.
pub async fn heartbeat_once_bounded(
    runtime: Arc<TransactionRuntime>,
    gateway: TabletRpcClient,
) -> Result<usize> {
    let config = runtime.config;
    let candidates = runtime
        .lifecycle
        .heartbeat_candidates(config.heartbeat_batch_size);
    let permits = Arc::new(Semaphore::new(config.heartbeat_concurrency));
    let mut tasks = JoinSet::new();

    for (txn_id, cached_status, age, abandoned) in candidates {
        let permit = permits
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| Error::Configuration("heartbeat admission is closed".into()))?;
        let worker_runtime = runtime.clone();
        let worker_gateway = gateway.clone();
        let timeout = Duration::from_millis(HEARTBEAT_RPC_TIMEOUT_MS);
        tasks.spawn(async move {
            tokio::task::spawn_blocking(move || {
                let _permit = permit;
                heartbeat_one(
                    &worker_gateway,
                    &worker_runtime,
                    txn_id,
                    cached_status,
                    age,
                    abandoned,
                    timeout,
                )
            })
            .await
            .map_err(|error| Error::Configuration(format!("heartbeat worker failed: {error}")))?
        });
    }

    let mut renewed = 0usize;
    let mut first_error = None;
    while let Some(result) = tasks.join_next().await {
        match result {
            Ok(Ok(did_renew)) => renewed = renewed.saturating_add(usize::from(did_renew)),
            Ok(Err(error)) => {
                if first_error.is_none() {
                    first_error = Some(error);
                }
            }
            Err(error) => {
                if first_error.is_none() {
                    first_error = Some(Error::Configuration(format!(
                        "heartbeat task failed: {error}"
                    )));
                }
            }
        }
    }
    match first_error {
        Some(error) => Err(error),
        None => Ok(renewed),
    }
}

/// Run durable heartbeat scheduling until shutdown. The loop has at most one
/// bounded batch in flight and uses delay semantics when a pass takes longer
/// than its cadence.
pub async fn run_transaction_heartbeat_loop(
    runtime: Arc<TransactionRuntime>,
    gateway: TabletRpcClient,
    shutdown: CancellationToken,
) -> Result<()> {
    let mut ticker = tokio::time::interval(runtime.config.heartbeat_interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            biased;
            _ = shutdown.cancelled() => return Ok(()),
            _ = ticker.tick() => {
                if let Err(error) = heartbeat_once_bounded(runtime.clone(), gateway.clone()).await {
                    tracing::warn!(error = %error, "bounded transaction heartbeat pass failed");
                }
            }
        }
    }
}

/// Retire recovery ownership only after a terminal status is authoritative.
/// The aggregate durable floor remains conservative until background
/// reconciliation raises or releases it after the configured idle grace.
pub(super) fn release_recovered_transaction_ownership(
    lifecycle: &TransactionLifecycleRegistry,
    tracker: &GcProtectionTracker,
    txn_id: TxnId,
) {
    lifecycle.unregister(txn_id);
    let started = Instant::now();
    tracker.release_local(txn_id);
    metrics::histogram_record(
        "ragnordb_txn_gc_protection_release_seconds",
        started.elapsed().as_secs_f64(),
    );
}

fn heartbeat_one(
    gateway: &TabletRpcClient,
    runtime: &TransactionRuntime,
    txn_id: TxnId,
    cached_status: TxnStatusRecord,
    age: Duration,
    abandoned: bool,
    timeout: Duration,
) -> Result<bool> {
    metrics::record_heartbeat_attempt();
    let primary = ragnordb_storage::key::decode_row_key(&cached_status.primary_key)
        .map_err(|error| Error::CorruptData(error.to_string()))?;
    let route = gateway.lookup_tablet_route(primary.table_id, &primary.primary_key_bytes)?;
    let request_id = status_read_request(txn_id, route.raft_group_id);
    let Some(current) = gateway.transaction_status(&route, request_id, txn_id, timeout)? else {
        metrics::record_heartbeat_failure();
        if cached_status
            .lease_deadline_ms
            .is_some_and(|deadline_ms| deadline_ms <= unix_time_millis())
        {
            release_recovered_transaction_ownership(
                &runtime.lifecycle,
                &runtime.gc_protection_tracker,
                txn_id,
            );
            return Ok(false);
        }
        return Err(Error::TabletUnavailable {
            reason: format!(
                "transaction status for recovery-owned transaction {} is unavailable",
                txn_id.0
            ),
        });
    };
    if current.status != TxnStatus::Pending {
        release_recovered_transaction_ownership(
            &runtime.lifecycle,
            &runtime.gc_protection_tracker,
            txn_id,
        );
        return Ok(false);
    }
    let Some(existing_deadline) = current.lease_deadline_ms else {
        metrics::record_heartbeat_failure();
        return Err(Error::CorruptData(format!(
            "pending transaction {} has no status lease deadline; retaining recovery ownership",
            txn_id.0
        )));
    };
    if abandoned {
        let identity = maintenance_identity(txn_id, existing_deadline, CommandKind::Rollback);
        let request_id = request_id_for_logical_command(identity, route.raft_group_id)
            .map_err(|error| Error::InvalidArgument(error.to_string()))?;
        gateway.submit_command_with_identity_and_ack(
            &route,
            request_id,
            Some(identity),
            None,
            TabletCommand::PublishAbortedTransactionStatus(PublishAbortedTransactionStatus {
                status_record: TxnStatusRecord {
                    status: TxnStatus::Aborted,
                    ..current
                },
            }),
            timeout,
        )?;
        metrics::counter_inc("ragnordb_txn_aborts_total");
        release_recovered_transaction_ownership(
            &runtime.lifecycle,
            &runtime.gc_protection_tracker,
            txn_id,
        );
        return Ok(false);
    }
    let now_ms = unix_time_millis();
    if now_ms >= existing_deadline {
        // Expiry belongs to the cleaner's replicated CAS, never a local
        // heartbeat decision.
        metrics::record_heartbeat_failure();
        return Ok(false);
    }
    if age.as_millis() >= runtime.config.footprint.max_age_ms as u128 {
        // Maximum transaction age is a hard cap. We still read authoritative
        // status above so terminal work is unregistered, but do not renew an
        // over-age pending transaction.
        metrics::record_heartbeat_failure();
        return Ok(false);
    }
    let next_deadline = now_ms
        .checked_add(runtime.config.status_lease_ms)
        .ok_or_else(|| Error::InvalidArgument("heartbeat lease deadline overflowed".into()))?
        .max(existing_deadline);
    if next_deadline == existing_deadline {
        return Ok(false);
    }

    // Renew the independent metadata history pin before extending the status
    // lease. If that authority is unavailable, this transaction is not given a
    // longer lifetime than its safe MVCC history protection.
    if let Err(error) =
        runtime.renew_gc_protection(next_deadline, now_ms, runtime.config.metadata_timeout)
    {
        metrics::record_heartbeat_failure();
        return if matches!(error, Error::WriteConflict(_)) {
            Ok(false)
        } else {
            Err(error)
        };
    }

    let previous_heartbeat = current
        .last_heartbeat_timestamp
        .unwrap_or(current.start_timestamp);
    let next_heartbeat = Timestamp(previous_heartbeat.0.checked_add(1).ok_or_else(|| {
        Error::Configuration("transaction heartbeat timestamp space is exhausted".into())
    })?);
    let mut next = current.clone();
    next.lease_deadline_ms = Some(next_deadline);
    next.last_heartbeat_timestamp = Some(next_heartbeat.max(current.start_timestamp));
    let command = HeartbeatTransactionStatus {
        expected_status: current.clone(),
        next_status: next.clone(),
        now_ms,
    };
    let identity = maintenance_identity(txn_id, existing_deadline, CommandKind::Noop);
    let request_id = request_id_for_logical_command(identity, route.raft_group_id)
        .map_err(|error| Error::InvalidArgument(error.to_string()))?;
    match gateway.submit_command_with_identity_and_ack(
        &route,
        request_id,
        Some(identity),
        None,
        TabletCommand::HeartbeatTransactionStatus(command),
        timeout,
    ) {
        Ok(_) => {
            runtime.lifecycle.update_status(next);
            Ok(true)
        }
        Err(error) => {
            metrics::record_heartbeat_failure();
            if matches!(error, Error::WriteConflict(_)) {
                Ok(false)
            } else {
                Err(error)
            }
        }
    }
}
