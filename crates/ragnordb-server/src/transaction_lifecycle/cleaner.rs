use super::*;

const MAX_CLEANER_PAGES_PER_TABLET: usize = 64;

const MAX_CLEANER_TABLETS_PER_PASS: usize = 256;

const MAX_CLEANER_BYTES_PER_PAGE: u32 = 8 * 1024 * 1024;

/// Per-node bounded work limits for one cleaner scheduling round.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IntentCleanerPolicy {
    pub page_size: u32,
    pub max_pages_per_tablet: usize,
    pub max_tablets_per_pass: usize,
    pub max_bytes_per_page: u32,
    pub timeout: Duration,
    pub heartbeat_silence: Duration,
    pub observation_retention: Duration,
}

impl IntentCleanerPolicy {
    pub fn validate(self) -> Result<Self> {
        if self.page_size == 0
            || self.page_size > 64
            || self.max_pages_per_tablet == 0
            || self.max_pages_per_tablet > MAX_CLEANER_PAGES_PER_TABLET
            || self.max_tablets_per_pass == 0
            || self.max_tablets_per_pass > MAX_CLEANER_TABLETS_PER_PASS
            || self.max_bytes_per_page == 0
            || self.max_bytes_per_page > MAX_CLEANER_BYTES_PER_PAGE
            || self.timeout.is_zero()
            || self.heartbeat_silence.is_zero()
            || self.observation_retention.is_zero()
        {
            return Err(Error::InvalidArgument(
                "intent cleaner page, tablet, byte, and time limits must be bounded and non-zero"
                    .to_string(),
            ));
        }
        Ok(self)
    }
}

#[derive(Debug, Default)]
pub struct IntentCleanerProgress {
    next_route_after: Option<(TableId, ragnordb_common::ids::TabletId)>,
    pub(super) resume_after: BTreeMap<ragnordb_common::ids::TabletId, (u64, Vec<u8>)>,
    pending: BTreeMap<TxnId, PendingObservation>,
}

#[derive(Debug)]
struct PendingObservation {
    lease_deadline_ms: u64,
    unchanged_since: Instant,
    last_seen: Instant,
}

impl IntentCleanerProgress {
    pub(super) fn observe_silence(
        &mut self,
        txn_id: TxnId,
        lease_deadline_ms: u64,
        now: Instant,
    ) -> Duration {
        let seen = self.pending.entry(txn_id).or_insert(PendingObservation {
            lease_deadline_ms,
            unchanged_since: now,
            last_seen: now,
        });
        if seen.lease_deadline_ms != lease_deadline_ms {
            seen.lease_deadline_ms = lease_deadline_ms;
            seen.unchanged_since = now;
        }
        seen.last_seen = now;
        now.saturating_duration_since(seen.unchanged_since)
    }
}

/// Perform one bounded round-robin sweep over current metadata routes.
/// Foreground SQL resolution uses the gateway directly and is never queued
/// behind this single background worker.
pub fn clean_intents_once(
    gateway: &TabletRpcClient,
    progress: &mut IntentCleanerProgress,
    policy: IntentCleanerPolicy,
    shutdown: &CancellationToken,
) -> Result<IntentCleanupReport> {
    let policy = policy.validate()?;
    progress
        .pending
        .retain(|_, seen| seen.last_seen.elapsed() < policy.observation_retention);
    let (_, mut routes, mut route_page_has_more) = gateway.tablet_route_page_with_generation(
        progress.next_route_after,
        policy.max_tablets_per_pass,
    )?;
    if routes.is_empty() && progress.next_route_after.take().is_some() {
        (_, routes, route_page_has_more) =
            gateway.tablet_route_page_with_generation(None, policy.max_tablets_per_pass)?;
    }
    if routes.is_empty() || shutdown.is_cancelled() {
        return Ok(IntentCleanupReport::default());
    }

    let mut report = IntentCleanupReport::default();
    let mut expired_transactions = BTreeSet::new();
    let mut first_error = None;
    for (table_id, route) in &routes {
        if shutdown.is_cancelled() {
            report.truncated = true;
            break;
        }
        let mut cursor = progress
            .resume_after
            .get(&route.tablet_id)
            .filter(|(epoch, _)| *epoch == route.tablet_epoch)
            .map(|(_, key)| key.clone());
        let mut exhausted = false;

        for _ in 0..policy.max_pages_per_tablet {
            if shutdown.is_cancelled() {
                report.truncated = true;
                break;
            }
            let request_id = RequestId {
                client_id: MAX_CLEANER_CLIENT_ID,
                sequence: 1,
                raft_group_id: route.raft_group_id,
            };
            let batch = match gateway.scan_intents_page(
                route,
                request_id,
                &ScanSpan::unbounded(),
                cursor.as_deref(),
                policy.page_size,
                policy.max_bytes_per_page,
                policy.timeout,
            ) {
                Ok(batch) => batch,
                Err(Error::StaleTabletEpoch { .. }) => {
                    progress.resume_after.remove(&route.tablet_id);
                    report.truncated = true;
                    break;
                }
                Err(error) => {
                    first_error.get_or_insert(error);
                    break;
                }
            };
            report.pages_scanned = report.pages_scanned.saturating_add(1);
            for intent in &batch.intents {
                if shutdown.is_cancelled() {
                    report.truncated = true;
                    break;
                }
                report.intents_scanned = report.intents_scanned.saturating_add(1);
                if let Err(error) = clean_one_intent(
                    gateway,
                    *table_id,
                    intent,
                    policy,
                    progress,
                    &mut report,
                    &mut expired_transactions,
                ) {
                    first_error.get_or_insert(error);
                }
            }
            if shutdown.is_cancelled() {
                break;
            }
            cursor = batch.next_resume_after;
            if batch.exhausted {
                exhausted = true;
                progress.resume_after.remove(&route.tablet_id);
                break;
            }
            if let Some(cursor_key) = cursor.clone() {
                progress
                    .resume_after
                    .insert(route.tablet_id, (route.tablet_epoch, cursor_key));
            } else {
                return Err(Error::CorruptData(
                    "intent cleaner received a non-exhausted page without a cursor".to_string(),
                ));
            }
        }
        if !exhausted {
            report.truncated = true;
        }
    }
    let (last_table_id, last_route) = routes.last().expect("non-empty route page passed above");
    progress.next_route_after = if route_page_has_more {
        Some((*last_table_id, last_route.tablet_id))
    } else {
        None
    };
    if route_page_has_more {
        report.truncated = true;
    }
    first_error.map_or(Ok(report), Err)
}

fn clean_one_intent(
    gateway: &TabletRpcClient,
    table_id: TableId,
    intent: &ragnordb_common::rpc_codec::TabletScanIntent,
    policy: IntentCleanerPolicy,
    progress: &mut IntentCleanerProgress,
    report: &mut IntentCleanupReport,
    expired_transactions: &mut BTreeSet<TxnId>,
) -> Result<()> {
    let timeout = policy.timeout;
    let primary = ragnordb_storage::key::decode_row_key(&intent.lock.primary_key)
        .map_err(|error| Error::CorruptData(error.to_string()))?;
    let status_route = gateway.lookup_tablet_route(primary.table_id, &primary.primary_key_bytes)?;
    let Some(mut status) = gateway.transaction_status(
        &status_route,
        status_read_request(intent.lock.txn_id, status_route.raft_group_id),
        intent.lock.txn_id,
        timeout,
    )?
    else {
        report.uncertain_intents = report.uncertain_intents.saturating_add(1);
        return Ok(());
    };
    if status
        .primary_tablet_id()
        .map_err(|reason| Error::CorruptData(reason.to_string()))?
        != status_route.tablet_id
    {
        return Err(Error::CorruptData(
            "cleaner status response came from a non-authoritative tablet".to_string(),
        ));
    }

    match status.status {
        TxnStatus::Pending => {
            let Some(deadline_ms) = status.lease_deadline_ms else {
                report.uncertain_intents = report.uncertain_intents.saturating_add(1);
                return Ok(());
            };
            let now_ms = unix_time_millis();
            let expired = now_ms >= deadline_ms;
            let silence = progress.observe_silence(intent.lock.txn_id, deadline_ms, Instant::now());
            if !expired && silence < policy.heartbeat_silence {
                report.pending_intents = report.pending_intents.saturating_add(1);
                return Ok(());
            }
            let aborted = TxnStatusRecord {
                status: TxnStatus::Aborted,
                commit_timestamp: None,
                ..status.clone()
            };
            let (kind, command) = if expired {
                (
                    CommandKind::Catalog,
                    TabletCommand::ExpirePendingTransactionStatus(ExpirePendingTransactionStatus {
                        expected_status: status.clone(),
                        now_ms,
                    }),
                )
            } else {
                (
                    CommandKind::Rollback,
                    TabletCommand::PublishAbortedTransactionStatus(
                        PublishAbortedTransactionStatus {
                            status_record: aborted.clone(),
                        },
                    ),
                )
            };
            let identity = maintenance_identity(intent.lock.txn_id, deadline_ms, kind);
            let request_id = request_id_for_logical_command(identity, status_route.raft_group_id)
                .map_err(|error| Error::InvalidArgument(error.to_string()))?;
            match gateway.submit_command_with_identity_and_ack(
                &status_route,
                request_id,
                Some(identity),
                None,
                command,
                timeout,
            ) {
                Ok(outcome)
                    if outcome.result
                        == ragnordb_tablet::command::TabletCommandApplyResult::PublishAbortedTransactionStatus =>
                {
                    status = aborted;
                    progress.pending.remove(&intent.lock.txn_id);
                    if expired_transactions.insert(intent.lock.txn_id) {
                        report.expired_transactions = report.expired_transactions.saturating_add(1);
                    }
                }
                Ok(_) => {
                    return Err(Error::CorruptData(
                        "expiry command returned an unexpected apply result".to_string(),
                    ));
                }
                Err(Error::WriteConflict(_)) => {
                    report.uncertain_intents = report.uncertain_intents.saturating_add(1);
                    return Ok(());
                }
                Err(error) => return Err(error),
            }
        }
        TxnStatus::Committed | TxnStatus::Aborted => {}
    }

    let encoded_key = ragnordb_storage::key::encode_row_key(&RowKey {
        table_id,
        primary_key_bytes: intent.key.clone(),
    })?;
    let IntentResolutionDecision::Resolve(plan) =
        plan_intent_resolution(&encoded_key, &intent.lock, &status)?
    else {
        report.pending_intents = report.pending_intents.saturating_add(1);
        return Ok(());
    };
    let participant_route = gateway.lookup_tablet_route(table_id, &intent.key)?;
    let request_id =
        request_id_for_logical_command(plan.logical_command_id, participant_route.raft_group_id)
            .map_err(|error| Error::InvalidArgument(error.to_string()))?;
    let outcome = gateway.submit_command_with_identity_and_ack(
        &participant_route,
        request_id,
        Some(plan.logical_command_id),
        None,
        TabletCommand::ResolveIntent(plan.command),
        timeout,
    )?;
    if outcome.result != ragnordb_tablet::command::TabletCommandApplyResult::ResolveIntent {
        return Err(Error::CorruptData(
            "cleaner received a non-resolution apply result".to_string(),
        ));
    }
    report.resolved_intents = report.resolved_intents.saturating_add(1);
    Ok(())
}
