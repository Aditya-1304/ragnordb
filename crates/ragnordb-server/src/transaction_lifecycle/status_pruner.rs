use super::*;
use ragnordb_common::{
    command_codec::{PruneTransactionStatuses, STATUS_PRUNER_CLIENT_ID},
    ids::RaftGroupId,
    metadata_codec::{MetadataCommand, RESERVED_METADATA_RAFT_GROUP_ID},
};
use ragnordb_multiraft::host::{MultiRaftRole, SharedMultiRaftHostStatus};
use ragnordb_tablet::command::TabletCommandApplyResult;

const MAX_PRUNE_BATCHES_PER_TABLET: usize = 64;
const PRUNER_SESSION_EPOCH: u64 = 2;

#[derive(Debug, Default)]
struct StatusPrunerProgress {
    floor: Timestamp,
    prune_below: Timestamp,
    resolved_tablet_ids: Vec<u64>,
    settled: bool,
    resolved_below: Timestamp,
    dropped: BTreeMap<TableId, Timestamp>,
    sequence: u64,
}

fn prune_statuses_once(
    gateway: &TabletRpcClient,
    progress: &mut StatusPrunerProgress,
    floor: Timestamp,
    policy: IntentCleanerPolicy,
    shutdown: &CancellationToken,
) -> Result<()> {
    if floor.0 == 0 || floor < progress.floor || (floor == progress.floor && progress.settled) {
        return Ok(());
    }
    let mut prune_below = floor;
    let mut resolved_tablet_ids = gateway.merged_away_tablets();
    let mut complete = true;
    let mut first_error = None;
    let mut after = None;
    loop {
        let (_, routes, has_more) =
            gateway.tablet_route_page_with_generation(after, policy.max_tablets_per_pass)?;
        for (_, route) in &routes {
            if shutdown.is_cancelled() {
                return Ok(());
            }
            let oldest = submit_prune(gateway, progress, route, floor, policy.timeout)
                .and_then(|()| oldest_intent_below(gateway, route, floor, policy));
            match oldest {
                Ok(Some(oldest)) => {
                    prune_below = prune_below.min(oldest);
                    resolved_tablet_ids.push(route.tablet_id.0);
                }
                Ok(None) => complete = false,
                Err(error) => {
                    complete = false;
                    first_error.get_or_insert(error);
                }
            }
        }
        after = routes
            .last()
            .map(|(table_id, route)| (*table_id, route.tablet_id));
        if !has_more {
            break;
        }
    }
    if complete && prune_below == floor {
        progress.resolved_below = floor;
    }
    progress.settled = complete
        && progress.prune_below == floor
        && prune_below == floor
        && progress.resolved_tablet_ids == resolved_tablet_ids;
    progress.floor = floor;
    progress.prune_below = prune_below;
    progress.resolved_tablet_ids = resolved_tablet_ids;
    first_error.map_or(Ok(()), Err)
}

fn submit_prune(
    gateway: &TabletRpcClient,
    progress: &mut StatusPrunerProgress,
    route: &TabletRoute,
    floor: Timestamp,
    timeout: Duration,
) -> Result<()> {
    for _ in 0..MAX_PRUNE_BATCHES_PER_TABLET {
        progress.sequence = unix_time_millis().max(progress.sequence + 1);
        let identity = LogicalCommandId {
            client_request_id: ClientRequestId {
                client_id: STATUS_PRUNER_CLIENT_ID,
                session_epoch: PRUNER_SESSION_EPOCH,
                request_sequence: progress.sequence,
            },
            command_ordinal: 1,
            kind: CommandKind::Catalog,
        };
        let outcome = gateway.submit_command_with_identity_and_ack(
            route,
            request_id_for_logical_command(identity, route.raft_group_id)
                .map_err(|error| Error::InvalidArgument(error.to_string()))?,
            Some(identity),
            Some(progress.sequence - 1),
            TabletCommand::PruneTransactionStatuses(PruneTransactionStatuses {
                floor,
                prune_below: progress.prune_below,
                resolved_tablet_ids: progress.resolved_tablet_ids.clone(),
            }),
            timeout,
        )?;
        if outcome.result != TabletCommandApplyResult::PruneTransactionStatuses {
            break;
        }
    }
    Ok(())
}

fn oldest_intent_below(
    gateway: &TabletRpcClient,
    route: &TabletRoute,
    floor: Timestamp,
    policy: IntentCleanerPolicy,
) -> Result<Option<Timestamp>> {
    let mut oldest = floor;
    let mut cursor = None;
    for _ in 0..policy.max_pages_per_tablet {
        let batch = gateway.scan_intents_page(
            route,
            RequestId {
                client_id: STATUS_PRUNER_CLIENT_ID,
                sequence: 1,
                raft_group_id: route.raft_group_id,
            },
            &ScanSpan::unbounded(),
            cursor.as_deref(),
            policy.page_size,
            policy.max_bytes_per_page,
            policy.timeout,
        )?;
        for intent in &batch.intents {
            oldest = oldest.min(intent.lock.start_timestamp);
        }
        if batch.exhausted {
            return Ok(Some(oldest));
        }
        cursor = batch.next_resume_after;
    }
    Ok(None)
}

fn remove_dropped_tables(
    runtime: &TransactionRuntime,
    progress: &mut StatusPrunerProgress,
) -> Result<()> {
    let timeout = runtime.config.metadata_timeout;
    let dropped = runtime.metadata.state_snapshot().dropped_tables();
    progress
        .dropped
        .retain(|table_id, _| dropped.contains(table_id));
    for table_id in dropped {
        let Some(dropped_at) = progress.dropped.get(&table_id) else {
            let now = runtime
                .metadata_control
                .allocate_timestamps(Timestamp(0), 1, timeout)?;
            progress.dropped.insert(table_id, now);
            continue;
        };
        if progress.resolved_below < *dropped_at {
            continue;
        }
        match runtime
            .metadata_control
            .propose_admin_command(MetadataCommand::RemoveDroppedTable { table_id }, timeout)?
        {
            MetadataApplyOutcome::Rejected(rejection) => {
                tracing::debug!(%rejection, table_id = table_id.0, "dropped table is still changing");
            }
            _ => tracing::info!(table_id = table_id.0, "dropped table removed"),
        }
    }
    Ok(())
}

fn leads_group(status: &SharedMultiRaftHostStatus, group_id: RaftGroupId) -> bool {
    status
        .read()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .groups
        .iter()
        .any(|group| {
            group.identity.raft_group_id == group_id && group.role == Some(MultiRaftRole::Leader)
        })
}

pub async fn run_status_pruner_loop(
    runtime: Arc<TransactionRuntime>,
    gateway: TabletRpcClient,
    status: SharedMultiRaftHostStatus,
    shutdown: CancellationToken,
) {
    let mut ticker = tokio::time::interval(runtime.config.gc_sweep_interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut progress = StatusPrunerProgress::default();
    loop {
        tokio::select! {
            biased;
            _ = shutdown.cancelled() => return,
            _ = ticker.tick() => {}
        }
        if !leads_group(&status, RESERVED_METADATA_RAFT_GROUP_ID) {
            progress = StatusPrunerProgress::default();
            continue;
        }
        let (runtime, gateway, shutdown) = (runtime.clone(), gateway.clone(), shutdown.clone());
        let mut current = std::mem::take(&mut progress);
        match tokio::task::spawn_blocking(move || {
            let result = prune_statuses_once(
                &gateway,
                &mut current,
                runtime.gc_safe_point(),
                runtime.config.cleaner_policy,
                &shutdown,
            )
            .and(remove_dropped_tables(&runtime, &mut current));
            (current, result)
        })
        .await
        {
            Ok((next, result)) => {
                progress = next;
                if let Err(error) = result {
                    tracing::warn!(error = %error, "transaction status prune pass failed");
                }
            }
            Err(error) => tracing::warn!(error = %error, "transaction status prune task failed"),
        }
    }
}
