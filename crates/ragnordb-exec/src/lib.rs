//! Local SQL plan execution.
//!
//! it consumes parser-independent logical plans and executes them through
//! the catalog, transaction, and tablet APIs implemented in earlier phases.
//!
//! The local executor owns:
//!
//! - the mutable `MemoryCatalog`,
//! - one in-memory tablet for every locally materialized table,
//! - physical access-path selection between point lookup and table scan,
//! - the optional server-provided gateway for remote metadata-routed points.
//!
//! The `session` module owns implicit and explicit SQL transaction lifecycles.
//! `SqlSession` contains transaction policy, active transaction state, and the
//! request identity context needed to make remote tablet calls deterministic.
//! Transport ownership remains in the server crate.
//!
//! The executor never depends directly on `sqlparser`. Unsupported SQL clauses
//! remain the analyzer's responsibility and cannot reach this layer as a Plan.

mod expression;
mod result;
mod session;

use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    sync::{
        Arc, Mutex, RwLock,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use expression::evaluate;
use ragnordb_catalog::{
    Catalog, CatalogCreateOutcome, CatalogLogExtent, CatalogLogRecord, ColumnSchema,
    DurableCatalog, DurableCatalogLog, MemoryCatalog, TableSchema,
};
use ragnordb_common::{
    Error, Result,
    catalog_codec::DataType,
    catalog_codec::TableDefinition,
    codec::{LockRecord, Row, TxnStatusRecord, Value, WriteKind},
    command_codec::{
        CachedTabletCommandOutcome, CachedTabletCommandRejectionKind, CachedTabletCommandResult,
        CommitCommand, PrewriteCommand, PublishAbortedTransactionStatus, RollbackCommand,
        SingleShardCommitCommand, TabletCommand, WriteEntry,
    },
    encoding::{decode_row, encode_row},
    ids::{
        ClientRequestId, ColumnId, CommandKind, LogicalCommandId, ParticipantCommandPhase,
        RaftGroupId, RequestId, RowKey, TableId, TabletId, Timestamp, TxnId,
        participant_logical_command_id, request_id_for_logical_command,
    },
    memory::{MemoryCharge, MemoryUse, node_memory},
    metadata_codec::{CreateTableRequest, MetadataCommandCodecError, TabletDescriptor},
    proto::snapshot as snapshot_proto,
    rpc_codec::{TabletPointReadInspection, TabletRoute, TabletScanBatch},
};
use ragnordb_sql::{
    BoundBinaryOperator, BoundColumnRef, BoundExpr, BoundExprKind, BoundTableRef, CreateTablePlan,
    DeletePlan, ExpressionType, InsertPlan, Plan, SelectPlan, UpdateAssignmentPlan, UpdatePlan,
};

use ragnordb_storage::{
    checkpoint::CapturedMvccState,
    key::{decode_row_key, make_row_key},
    mvcc::{InMemoryMvcc, Mutation},
    wal::{DurableCommitLog, DurableWalExtent, SingleNodeTxnCommit},
};

use ragnordb_tablet::command::TabletCommandApplyOutcome;
use ragnordb_tablet::{RowMutation, ScanProgress, ScanSpan, Tablet, TabletRouter};
use ragnordb_txn::{
    CommitPhaseDispatcher, CommitTimestampAllocator, DistributedTransactionCoordinator,
    IntentResolutionDecision, ParticipantCommandPlan, ParticipantDispatchError, ParticipantRoute,
    ParticipantRouteRefresher, PrewriteBatchDispatcher, RollbackPhaseDispatcher,
    SingleNodeCommitCoordinator, SingleNodeCommitOutcome, Transaction, TransactionManager,
    TransactionReadSpan,
};

pub use result::{
    DmlOperation, ExecutionResult, QueryResultSink, QueryStreamSummary, ResultColumn, ResultSet,
};
pub use session::SqlSession;

/// Columns shared by the local empty result and the server's bounded
/// transaction-lifecycle snapshot. The projection contains operational
/// metadata only and never includes keys or row values.
pub fn transaction_diagnostic_columns() -> Vec<ResultColumn> {
    [
        ("transaction_id", DataType::Int, false),
        ("status", DataType::Text, false),
        ("age_ms", DataType::Int, false),
        ("participant_tablets", DataType::Int, false),
        ("write_keys", DataType::Int, false),
        ("write_bytes", DataType::Int, false),
        ("read_spans", DataType::Int, false),
        ("intent_accounting_bytes", DataType::Int, false),
        ("participant_command_bytes", DataType::Int, false),
        ("lease_deadline_ms", DataType::Int, true),
        ("lease_remaining_ms", DataType::Int, true),
        ("last_heartbeat_timestamp", DataType::Int, true),
        ("last_heartbeat_age_ms", DataType::Int, true),
    ]
    .into_iter()
    .map(|(name, data_type, nullable)| ResultColumn {
        name: name.to_string(),
        data_type,
        nullable,
    })
    .collect()
}

/// Process-wide semantic commit boundary used by every local tablet.
///
/// The trait object lets server startup replace the initial A-WAL sink with the
/// replicated tablet proposal sink after Raft recovery is complete.
pub type SharedCommitLog = Arc<dyn DurableCommitLog + Send + Sync>;

type LocalTablet = SingleNodeCommitCoordinator<Tablet, SharedCommitLog>;

const PREWRITE_CLEANUP_TIMEOUT: Duration = Duration::from_secs(2);

/// Routing refresher and phase dispatcher backed by the server-owned tablet
/// gateway. It carries no transaction authority; durable decisions remain in
/// the participant state machines and the coordinator only advances after the
/// exact logical command outcome is known.
struct GatewayTransactionDispatcher {
    gateway: SharedTabletGateway,
    request_context: TabletRequestContext,
    primary_prewrite_applied: bool,
    primary_commit_applied: bool,
    owner_change_after_pending: AtomicBool,
    read_floor: Timestamp,
}

struct GatewayParticipantRouteRefresher {
    gateway: SharedTabletGateway,
    deadline: Instant,
    cancelled: Arc<AtomicBool>,
    configured_timeout_ms: u64,
}

impl GatewayParticipantRouteRefresher {
    fn new(gateway: SharedTabletGateway, request_context: &TabletRequestContext) -> Self {
        Self {
            gateway,
            deadline: request_context.deadline,
            cancelled: Arc::clone(&request_context.cancelled),
            configured_timeout_ms: request_context.configured_timeout_ms,
        }
    }

    fn check_active(&self) -> Result<()> {
        remaining_statement_budget(
            self.deadline,
            self.cancelled.as_ref(),
            self.configured_timeout_ms,
        )
        .map(|_| ())
    }
}

impl ParticipantRouteRefresher for GatewayParticipantRouteRefresher {
    fn refresh_participant_route(
        &mut self,
        logical_mutation_id: &ragnordb_txn::LogicalMutationId,
        previous_route: ParticipantRoute,
    ) -> Result<ParticipantRoute> {
        let row_key = decode_row_key(logical_mutation_id.as_key())?;
        let deadline = Instant::now() + UNCHANGED_ROUTE_WAIT;
        loop {
            self.check_active()?;
            let route = self
                .gateway
                .lookup_tablet_route(row_key.table_id, &row_key.primary_key_bytes)?;
            self.check_active()?;
            route
                .validate()
                .map_err(|error| Error::CorruptData(error.to_string()))?;
            let refreshed = participant_route(&route)?;
            if refreshed != previous_route || Instant::now() >= deadline {
                return Ok(refreshed);
            }
            std::thread::sleep(UNCHANGED_ROUTE_RETRY);
        }
    }
}

const UNCHANGED_ROUTE_WAIT: Duration = Duration::from_millis(200);
const UNCHANGED_ROUTE_RETRY: Duration = Duration::from_millis(10);

impl GatewayTransactionDispatcher {
    fn new(
        gateway: SharedTabletGateway,
        request_context: &TabletRequestContext,
        primary_prewrite_applied: bool,
    ) -> Self {
        Self {
            gateway,
            request_context: request_context.clone(),
            primary_prewrite_applied,
            primary_commit_applied: false,
            owner_change_after_pending: AtomicBool::new(false),
            read_floor: Timestamp(0),
        }
    }

    fn remaining_timeout(&self) -> Result<Duration> {
        self.request_context.remaining_timeout()
    }

    fn check_active(&self) -> Result<()> {
        self.remaining_timeout().map(|_| ())
    }

    fn tablet_route_for_plan(
        &self,
        plan: &ParticipantCommandPlan,
    ) -> std::result::Result<TabletRoute, ParticipantDispatchError> {
        self.check_active().map_err(dispatch_error)?;
        let row_key =
            decode_row_key(plan.command_id.logical_mutation_id().as_key()).map_err(|error| {
                ParticipantDispatchError::Rejected {
                    reason: format!("participant logical key is invalid: {error}"),
                }
            })?;
        let route = self
            .gateway
            .lookup_tablet_route(row_key.table_id, &row_key.primary_key_bytes)
            .map_err(dispatch_error)?;
        route
            .validate()
            .map_err(|error| ParticipantDispatchError::Rejected {
                reason: format!("gateway returned an invalid tablet route: {error}"),
            })?;
        if !route_matches_participant(&route, plan.route) {
            if self.primary_prewrite_applied
                && (route.tablet_id != plan.route.tablet_id
                    || route.raft_group_id != plan.route.raft_group_id)
            {
                self.owner_change_after_pending
                    .store(true, Ordering::Release);
                return Err(ParticipantDispatchError::Unavailable {
                    reason: format!(
                        "transaction {} participant ownership moved from tablet {} group {} to tablet {} group {} after Pending was durable; participant migration is required before continuing",
                        plan.command_id.txn_id().0,
                        plan.route.tablet_id.0,
                        plan.route.raft_group_id.0,
                        route.tablet_id.0,
                        route.raft_group_id.0,
                    ),
                });
            }
            return Err(ParticipantDispatchError::RouteRefreshRequired {
                reason: format!(
                    "participant route changed from tablet {} epoch {} group {}",
                    plan.route.tablet_id.0, plan.route.tablet_epoch, plan.route.raft_group_id.0
                ),
            });
        }
        Ok(route)
    }

    fn dispatch_one(
        &self,
        route: &TabletRoute,
        request_id: RequestId,
        logical_command_id: LogicalCommandId,
        command: TabletCommand,
    ) -> std::result::Result<TabletCommandApplyOutcome, ParticipantDispatchError> {
        submit_with_outcome_recovery(
            self.gateway.as_ref(),
            route,
            request_id,
            logical_command_id,
            command,
            &self.request_context,
        )
    }

    fn dispatch_participant_key(
        &self,
        plan: &ParticipantCommandPlan,
        command: TabletCommand,
    ) -> std::result::Result<TabletCommandApplyOutcome, ParticipantDispatchError> {
        let route = self.tablet_route_for_plan(plan)?;
        self.dispatch_one(
            &route,
            plan.request_id.clone(),
            plan.logical_command_id,
            command,
        )
    }

    fn dispatch_rollback_batch(
        &self,
        plan: &ragnordb_txn::RollbackBatchPlan,
    ) -> std::result::Result<Vec<TabletCommandApplyOutcome>, ParticipantDispatchError> {
        if plan.command.keys.len() != plan.participant_plans.len() {
            return Err(ParticipantDispatchError::Rejected {
                reason: "rollback command lost its per-key logical identities".to_string(),
            });
        }

        let mut keys = plan
            .command
            .keys
            .iter()
            .zip(&plan.participant_plans)
            .collect::<Vec<_>>();
        keys.sort_by_key(|(key, _)| key.as_slice() != plan.command.keys[0].as_slice());

        keys.into_iter()
            .map(|(key, participant)| {
                let command = TabletCommand::Rollback(RollbackCommand {
                    txn_id: plan.command.txn_id,
                    start_timestamp: plan.command.start_timestamp,
                    keys: vec![key.clone()],
                });
                self.dispatch_participant_key(participant, command)
            })
            .collect()
    }
}

fn dispatch_prewrite_batch(
    dispatcher: &mut GatewayTransactionDispatcher,
    plan: &ragnordb_txn::PrewriteBatchPlan,
) -> std::result::Result<Vec<TabletCommandApplyOutcome>, ParticipantDispatchError> {
    if plan.command.writes.len() != plan.participant_plans.len() {
        return Err(ParticipantDispatchError::Rejected {
            reason: "prewrite command lost its per-key logical identities".to_string(),
        });
    }

    let mut writes = plan
        .command
        .writes
        .iter()
        .zip(&plan.participant_plans)
        .collect::<Vec<_>>();
    writes.sort_by_key(|(write, _)| write.key.as_slice() != plan.command.primary_key.as_slice());

    let mut outcomes = Vec::with_capacity(writes.len());
    for (write, participant) in writes {
        let is_primary = write.key == plan.command.primary_key;
        let command = TabletCommand::Prewrite(PrewriteCommand {
            txn_id: plan.command.txn_id,
            start_timestamp: plan.command.start_timestamp,
            writes: vec![write.clone()],
            primary_key: plan.command.primary_key.clone(),
            ttl_ms: plan.command.ttl_ms,
            pending_status: if is_primary {
                plan.command.pending_status.clone()
            } else {
                None
            },
        });
        let outcome = dispatcher.dispatch_participant_key(participant, command)?;
        dispatcher.primary_prewrite_applied |= is_primary && plan.command.pending_status.is_some();
        dispatcher.read_floor = dispatcher.read_floor.max(outcome.read_floor);
        outcomes.push(outcome);
    }
    Ok(outcomes)
}

impl PrewriteBatchDispatcher for GatewayTransactionDispatcher {
    type Output = Vec<TabletCommandApplyOutcome>;

    fn dispatch_prewrite(
        &mut self,
        plan: &ragnordb_txn::PrewriteBatchPlan,
    ) -> std::result::Result<Self::Output, ParticipantDispatchError> {
        dispatch_prewrite_batch(self, plan)
    }
}

impl CommitPhaseDispatcher for GatewayTransactionDispatcher {
    type PrimaryOutput = Vec<TabletCommandApplyOutcome>;
    type SecondaryOutput = Vec<TabletCommandApplyOutcome>;

    fn dispatch_primary(
        &mut self,
        plan: &ragnordb_txn::CommitPhasePlan,
    ) -> std::result::Result<Self::PrimaryOutput, ParticipantDispatchError> {
        self.dispatch_commit_batch(&plan.primary, Some(&plan.status_record), true)
    }

    fn dispatch_secondary(
        &mut self,
        plan: &ragnordb_txn::CommitBatchPlan,
    ) -> std::result::Result<Self::SecondaryOutput, ParticipantDispatchError> {
        self.dispatch_commit_batch(plan, None, false)
    }
}

impl GatewayTransactionDispatcher {
    fn dispatch_commit_batch(
        &mut self,
        plan: &ragnordb_txn::CommitBatchPlan,
        committed_status: Option<&TxnStatusRecord>,
        is_primary_batch: bool,
    ) -> std::result::Result<Vec<TabletCommandApplyOutcome>, ParticipantDispatchError> {
        if plan.command.keys.len() != plan.participant_plans.len() {
            return Err(ParticipantDispatchError::Rejected {
                reason: "commit command lost its per-key logical identities".to_string(),
            });
        }
        let primary_key = committed_status.map(|status| status.primary_key.as_slice());
        let mut keys = plan
            .command
            .keys
            .iter()
            .zip(&plan.participant_plans)
            .collect::<Vec<_>>();
        if let Some(primary_key) = primary_key {
            keys.sort_by_key(|(key, _)| key.as_slice() != primary_key);
        }

        let mut outcomes = Vec::with_capacity(keys.len());
        for (key, participant) in keys {
            let is_primary_key = primary_key.is_some_and(|primary| key.as_slice() == primary);
            let command = TabletCommand::Commit(CommitCommand {
                txn_id: plan.command.txn_id,
                start_timestamp: plan.command.start_timestamp,
                commit_timestamp: plan.command.commit_timestamp,
                keys: vec![key.clone()],
                committed_status: is_primary_key.then(|| {
                    committed_status
                        .expect("primary key status is present")
                        .clone()
                }),
            });
            let outcome = self.dispatch_participant_key(participant, command)?;
            if is_primary_batch && is_primary_key {
                self.primary_commit_applied = true;
            }
            outcomes.push(outcome);
        }
        Ok(outcomes)
    }
}

impl RollbackPhaseDispatcher for GatewayTransactionDispatcher {
    type PrimaryOutput = Vec<TabletCommandApplyOutcome>;
    type SecondaryOutput = Vec<TabletCommandApplyOutcome>;
    type StatusOutput = TabletCommandApplyOutcome;

    fn dispatch_primary_rollback(
        &mut self,
        plan: &ragnordb_txn::RollbackBatchPlan,
    ) -> std::result::Result<Self::PrimaryOutput, ParticipantDispatchError> {
        self.dispatch_rollback_batch(plan)
    }

    fn dispatch_secondary_rollback(
        &mut self,
        plan: &ragnordb_txn::RollbackBatchPlan,
    ) -> std::result::Result<Self::SecondaryOutput, ParticipantDispatchError> {
        self.dispatch_rollback_batch(plan)
    }

    fn dispatch_status_abort(
        &mut self,
        plan: &ragnordb_txn::RollbackPhasePlan,
    ) -> std::result::Result<Self::StatusOutput, ParticipantDispatchError> {
        self.check_active().map_err(dispatch_error)?;
        let primary_key = plan.status_record.primary_key.as_slice();
        let row_key =
            decode_row_key(primary_key).map_err(|error| ParticipantDispatchError::Rejected {
                reason: format!("transaction status primary key is invalid: {error}"),
            })?;
        let route = self
            .gateway
            .lookup_tablet_route(row_key.table_id, &row_key.primary_key_bytes)
            .map_err(dispatch_error)?;
        if !route_matches_participant(&route, plan.status_route) {
            if self.primary_prewrite_applied
                && (route.tablet_id != plan.status_route.tablet_id
                    || route.raft_group_id != plan.status_route.raft_group_id)
            {
                self.owner_change_after_pending
                    .store(true, Ordering::Release);
                return Err(ParticipantDispatchError::Unavailable {
                    reason: format!(
                        "transaction {} status authority moved from tablet {} group {} to tablet {} group {} after Pending was durable",
                        plan.status_record.txn_id.0,
                        plan.status_route.tablet_id.0,
                        plan.status_route.raft_group_id.0,
                        route.tablet_id.0,
                        route.raft_group_id.0,
                    ),
                });
            }
            return Err(ParticipantDispatchError::RouteRefreshRequired {
                reason: "transaction status route changed before abort publication".to_string(),
            });
        }

        // Status publication is a separate logical command from rolling back
        // the primary row. Its domain-separated mutation identity prevents the
        // two different payloads from sharing one deduplication entry.
        let mut identity_key = b"ragnordb/transaction-status-abort/v1".to_vec();
        identity_key.extend_from_slice(plan.status_key.as_bytes());
        let logical_command_id = participant_logical_command_id(
            plan.status_record.txn_id,
            ParticipantCommandPhase::Rollback,
            &identity_key,
        )
        .map_err(|error| ParticipantDispatchError::Rejected {
            reason: error.to_string(),
        })?;
        let request_id = request_id_for_logical_command(logical_command_id, route.raft_group_id)
            .map_err(|error| ParticipantDispatchError::Rejected {
                reason: error.to_string(),
            })?;
        self.dispatch_one(
            &route,
            request_id,
            logical_command_id,
            TabletCommand::PublishAbortedTransactionStatus(PublishAbortedTransactionStatus {
                status_record: plan.status_record.clone(),
            }),
        )
    }
}

fn participant_route(route: &TabletRoute) -> Result<ParticipantRoute> {
    ParticipantRoute::new(
        route.tablet_id,
        route.tablet_epoch,
        route.raft_group_id,
        route.leader_replica_id,
    )
}

fn route_matches_participant(route: &TabletRoute, participant: ParticipantRoute) -> bool {
    route.tablet_id == participant.tablet_id
        && route.tablet_epoch == participant.tablet_epoch
        && route.raft_group_id == participant.raft_group_id
        && route.leader_replica_id == participant.leader_replica_id
}

fn dispatch_error(error: Error) -> ParticipantDispatchError {
    match error {
        Error::StaleTabletEpoch {
            expected_epoch,
            current_epoch,
        } => ParticipantDispatchError::RouteRefreshRequired {
            reason: format!("tablet epoch changed from {expected_epoch} to {current_epoch}"),
        },
        Error::NotLeader { leader_id } => ParticipantDispatchError::RouteRefreshRequired {
            reason: format!("participant leader changed to {leader_id:?}"),
        },
        Error::WriteConflict(reason) => ParticipantDispatchError::WriteConflict { reason },
        Error::RequestOutcomeUnknown { identity } => {
            ParticipantDispatchError::OutcomeUnknown { reason: identity }
        }
        Error::StatementTimeout { timeout_ms } => ParticipantDispatchError::Unavailable {
            reason: format!("statement deadline elapsed after {timeout_ms} ms"),
        },
        Error::ProposalUnavailable { reason }
        | Error::TabletUnavailable { reason }
        | Error::ResourceExhausted { reason } => ParticipantDispatchError::Unavailable { reason },
        Error::LeaderUnknown => ParticipantDispatchError::Unavailable {
            reason: "participant leader is unknown".to_string(),
        },
        other => ParticipantDispatchError::Rejected {
            reason: other.to_string(),
        },
    }
}

fn remaining_statement_budget(
    deadline: Instant,
    cancelled: &AtomicBool,
    configured_timeout_ms: u64,
) -> Result<Duration> {
    if cancelled.load(Ordering::Acquire) {
        return Err(Error::ProposalUnavailable {
            reason: "foreground SQL statement was cancelled".to_string(),
        });
    }

    let remaining = deadline.saturating_duration_since(Instant::now());

    if remaining.is_zero() {
        return Err(Error::StatementTimeout {
            timeout_ms: configured_timeout_ms,
        });
    }

    Ok(remaining)
}

/// Read the local Unix clock for lease checks. A clock before the Unix epoch
/// is treated as unsafe so it cannot make an expired history pin appear live.
fn wall_clock_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis().min(u64::MAX as u128) as u64)
        .unwrap_or(u64::MAX)
}

fn submit_with_outcome_recovery(
    gateway: &dyn TabletGateway,
    route: &TabletRoute,
    request_id: RequestId,
    logical_command_id: LogicalCommandId,
    command: TabletCommand,
    request_context: &TabletRequestContext,
) -> std::result::Result<TabletCommandApplyOutcome, ParticipantDispatchError> {
    let submit_timeout = request_context
        .remaining_timeout()
        .map_err(dispatch_error)?;

    match gateway.submit_command_with_identity_and_ack(
        route,
        request_id.clone(),
        logical_command_id,
        request_context.acknowledged_through(),
        command.clone(),
        submit_timeout,
    ) {
        Ok(outcome) => Ok(outcome),
        Err(error @ (Error::RequestOutcomeUnknown { .. } | Error::ProposalUnavailable { .. })) => {
            let original_error = error.to_string();
            let query_timeout = match request_context.remaining_timeout() {
                Ok(timeout) => timeout,
                Err(budget_error) => {
                    return Err(ParticipantDispatchError::OutcomeUnknown {
                        reason: format!(
                            "{original_error}; outcome lookup could not run because the root statement budget ended: {budget_error}"
                        ),
                    });
                }
            };

            match gateway.query_original_outcome(
                route,
                request_id.clone(),
                logical_command_id,
                query_timeout,
            ) {
                Ok(Some(CachedTabletCommandOutcome::Applied(
                    CachedTabletCommandResult::Prewrite,
                ))) => request_context
                    .remaining_timeout()
                    .and_then(|timeout| {
                        gateway.submit_command_with_identity_and_ack(
                            route,
                            request_id,
                            logical_command_id,
                            request_context.acknowledged_through(),
                            command,
                            timeout,
                        )
                    })
                    .map_err(|error| ParticipantDispatchError::OutcomeUnknown {
                        reason: format!("{original_error}; read floor lookup failed: {error}"),
                    }),
                Ok(Some(CachedTabletCommandOutcome::Applied(result))) => {
                    Ok(TabletCommandApplyOutcome {
                        result: result.into(),
                        deduplicated: true,
                        read_floor: ragnordb_common::ids::Timestamp(0),
                    })
                }
                Ok(Some(CachedTabletCommandOutcome::Rejected(rejection))) => {
                    Err(match rejection.kind {
                        CachedTabletCommandRejectionKind::WriteConflict => {
                            ParticipantDispatchError::WriteConflict {
                                reason: rejection.reason,
                            }
                        }
                        CachedTabletCommandRejectionKind::InvalidCommand
                        | CachedTabletCommandRejectionKind::UnsupportedCommand => {
                            ParticipantDispatchError::Rejected {
                                reason: rejection.reason,
                            }
                        }
                    })
                }
                Ok(None) => Err(ParticipantDispatchError::OutcomeUnknown {
                    reason: original_error,
                }),
                Err(query_error) => Err(ParticipantDispatchError::OutcomeUnknown {
                    reason: format!("{original_error}; outcome lookup failed: {query_error}"),
                }),
            }
        }
        Err(error) => Err(dispatch_error(error)),
    }
}

/// Resolve one terminal intent only after consulting its authoritative primary
/// status record. Pending or unavailable status never authorizes a local guess.
fn resolve_foreground_intent(
    gateway: &dyn TabletGateway,
    row_key: &RowKey,
    encoded_key: &[u8],
    lock: &LockRecord,
    request_context: &mut TabletRequestContext,
) -> Result<()> {
    request_context.check_active()?;
    let status_primary_key = decode_row_key(&lock.primary_key).map_err(|error| {
        Error::CorruptData(format!(
            "transaction {} intent has an invalid primary key: {error}",
            lock.txn_id.0
        ))
    })?;
    let status_route = gateway.lookup_tablet_route(
        status_primary_key.table_id,
        &status_primary_key.primary_key_bytes,
    )?;
    status_route
        .validate()
        .map_err(|error| Error::CorruptData(error.to_string()))?;
    let status_request_id = request_context.next_read_request_id(status_route.raft_group_id)?;
    let status = gateway.transaction_status(
        &status_route,
        status_request_id,
        lock.txn_id,
        request_context.remaining_timeout()?,
    )?;
    request_context.check_active()?;
    let status = status.ok_or_else(|| Error::TabletUnavailable {
        reason: format!(
            "transaction status for intent owner {} is not currently visible",
            lock.txn_id.0
        ),
    })?;
    if status.primary_tablet_id().map_err(|reason| {
        Error::CorruptData(format!(
            "transaction status has invalid authority: {reason}"
        ))
    })? != status_route.tablet_id
    {
        return Err(Error::CorruptData(format!(
            "transaction status authority route for transaction {} does not match its participant list",
            lock.txn_id.0
        )));
    }

    match ragnordb_txn::plan_intent_resolution(encoded_key, lock, &status)? {
        IntentResolutionDecision::Pending { .. } => {
            let retry_after_ms = ragnordb_txn::pending_intent_retry_after_ms(lock)?;
            Err(Error::WriteConflict(format!(
                "transaction {} has a pending intent on this row; retry after at most {retry_after_ms} ms",
                lock.txn_id.0
            )))
        }
        IntentResolutionDecision::Resolve(plan) => {
            let participant_route =
                gateway.lookup_tablet_route(row_key.table_id, &row_key.primary_key_bytes)?;
            participant_route
                .validate()
                .map_err(|error| Error::CorruptData(error.to_string()))?;
            let request_id = request_id_for_logical_command(
                plan.logical_command_id,
                participant_route.raft_group_id,
            )
            .map_err(|error| Error::InvalidArgument(error.to_string()))?;
            let outcome = submit_with_outcome_recovery(
                gateway,
                &participant_route,
                request_id,
                plan.logical_command_id,
                TabletCommand::ResolveIntent(plan.command),
                request_context,
            )
            .map_err(participant_dispatch_error_to_error)?;
            if !matches!(
                outcome.result,
                ragnordb_tablet::command::TabletCommandApplyResult::ResolveIntent
            ) {
                return Err(Error::CorruptData(
                    "tablet returned a non-resolution outcome for an intent-resolution command"
                        .to_string(),
                ));
            }
            Ok(())
        }
    }
}

/// Process-wide catalog publication boundary.
pub type SharedCatalogLog = Arc<dyn DurableCatalogLog + Send + Sync>;

/// Metadata-owned CREATE TABLE authority used by replicated SQL execution.
///
/// The executor supplies only schema semantics and a request identity. The
/// implementation must submit those semantics to metadata Raft and return the
/// fully assigned definition only after the corresponding entry has applied.
pub trait MetadataTableCreator: Send + Sync {
    /// Return the committed metadata publication generation when the creator
    /// has one. A generation lets the executor retain precompiled routing
    /// boundaries across requests instead of reconstructing them merely to
    /// discover that metadata is unchanged.
    fn metadata_generation(&self) -> Option<u64> {
        None
    }

    fn create_table(
        &self,
        request: CreateTableRequest,
        request_id: ragnordb_common::ids::RequestId,
        timeout: Duration,
    ) -> Result<ragnordb_common::catalog_codec::TableDefinition>;

    /// Register one durable retry session in metadata control state. The
    /// request identity is separate from SQL table allocation so reconnects
    /// cannot silently invent an executable old session epoch.
    fn register_client(
        &self,
        _request_id: ragnordb_common::ids::RequestId,
        _client_id: u128,
        _requested_session_epoch: u64,
        _timeout: Duration,
    ) -> Result<u64> {
        Err(Error::NotImplemented(
            "metadata-backed client registration is unavailable",
        ))
    }

    /// Renew a registered retry session and advance its durable acknowledgement
    /// floor without allowing that floor to regress.
    fn renew_client(
        &self,
        _request_id: ragnordb_common::ids::RequestId,
        _client_id: u128,
        _session_epoch: u64,
        _acknowledged_through: u64,
        _timeout: Duration,
    ) -> Result<()> {
        Err(Error::NotImplemented(
            "metadata-backed client renewal is unavailable",
        ))
    }

    /// Read the committed session epoch used to fence stale connections. A
    /// missing session is distinct from an expired epoch so a caller can
    /// choose registration or fail closed explicitly.
    fn active_client_session_epoch(&self, _client_id: u128) -> Result<Option<u64>> {
        Ok(None)
    }

    /// Return the committed tablet descriptors for one metadata-owned table.
    ///
    /// A schema definition without its complete partition map is not a usable
    /// routing view. Implementations that can create tables should override
    /// this method, while the default keeps older test doubles fail-closed.
    fn table_descriptors(&self, _table_id: TableId) -> Result<Vec<TabletDescriptor>> {
        Err(Error::NotImplemented(
            "metadata tablet topology lookup is unavailable",
        ))
    }

    /// Return the schema and the topology observed for one CREATE TABLE.
    ///
    /// The default composes the legacy schema method with the topology lookup
    /// so existing metadata clients can adopt the stronger contract
    /// incrementally. The server implementation overrides this at the
    /// proposal/apply boundary to return both values from one committed view.
    fn create_table_topology(
        &self,
        request: CreateTableRequest,
        request_id: ragnordb_common::ids::RequestId,
        timeout: Duration,
    ) -> Result<MetadataTableTopology> {
        let definition = self.create_table(request, request_id, timeout)?;
        let table_id = TableId(definition.table_id);
        let tablets = self.table_descriptors(table_id)?;

        Ok(MetadataTableTopology {
            definition,
            tablets,
        })
    }

    /// Identity-aware CREATE TABLE boundary. The legacy method remains the
    /// compatibility entry point for embedded callers; replicated V2 sessions
    /// override this method so metadata deduplication includes the session
    /// epoch and root request sequence.
    fn create_table_topology_with_identity(
        &self,
        request: CreateTableRequest,
        request_id: ragnordb_common::ids::RequestId,
        logical_request_id: Option<ClientRequestId>,
        timeout: Duration,
    ) -> Result<MetadataTableTopology> {
        let _ = logical_request_id;
        self.create_table_topology(request, request_id, timeout)
    }

    /// Return the latest committed metadata definitions for local catalog
    /// cache refresh. Definitions are authoritative but remain read-only here.
    fn list_tables(&self) -> Vec<ragnordb_common::catalog_codec::TableDefinition>;
}

/// Shared metadata CREATE TABLE client installed by the server runtime.
pub type SharedMetadataTableCreator = Arc<dyn MetadataTableCreator>;

/// Gateway operations required by SQL execution for a metadata-routed tablet.
///
/// The executor owns SQL semantics but must not depend on the server crate. The
/// server therefore supplies this narrow object-safe boundary, backed by the
/// Slice 2 local/remote tablet RPC client. Implementations must preserve the
/// supplied request identity when forwarding commands so a retry cannot become
/// a second logical mutation at the tablet.
pub trait TabletGateway: Send + Sync {
    fn lookup_tablet_route(&self, table_id: TableId, key: &[u8]) -> Result<TabletRoute>;

    /// Inspect the visible MVCC value and any read-conflicting intent from one
    /// participant apply frontier. Production implementations execute this
    /// after a Raft read barrier so the row and lock cannot come from different
    /// owner-thread states.
    fn inspect_point(
        &self,
        route: &TabletRoute,
        request_id: RequestId,
        row_key: RowKey,
        read_timestamp: Timestamp,
        timeout: Duration,
    ) -> Result<TabletPointReadInspection> {
        Ok(TabletPointReadInspection {
            visible_row: self.read_point(route, request_id, row_key, read_timestamp, timeout)?,
            intent: None,
        })
    }

    /// Read the durable status record from the tablet that owns the
    /// transaction's primary key. Implementations must cross the same current
    /// term/read barrier as a point read; absence is returned as `None` and
    /// must never be interpreted as Aborted.
    fn transaction_status(
        &self,
        _route: &TabletRoute,
        _request_id: RequestId,
        _txn_id: TxnId,
        _timeout: Duration,
    ) -> Result<Option<TxnStatusRecord>> {
        Err(Error::NotImplemented(
            "authoritative transaction status reads are unavailable",
        ))
    }

    fn read_point(
        &self,
        route: &TabletRoute,
        request_id: RequestId,
        row_key: RowKey,
        read_timestamp: Timestamp,
        timeout: Duration,
    ) -> Result<Option<Vec<u8>>>;

    /// Resolve the current owners of one logical scan span.
    ///
    /// Implementations must return a complete ordered range cover. The
    /// executor intentionally asks again after a stale epoch instead of
    /// retaining tablet IDs as scan progress.
    fn lookup_scan_routes(
        &self,
        _table_id: TableId,
        _span: &ScanSpan,
    ) -> Result<Vec<TabletScanRoute>> {
        Err(Error::NotImplemented(
            "distributed tablet scan routing is unavailable",
        ))
    }

    /// Read one bounded page from a previously resolved tablet fragment.
    #[allow(clippy::too_many_arguments)]
    fn scan_page(
        &self,
        _route: &TabletRoute,
        _request_id: RequestId,
        _span: &ScanSpan,
        _resume_after: Option<&[u8]>,
        _read_timestamp: Timestamp,
        _max_rows: u32,
        _max_bytes: u32,
        _timeout: Duration,
    ) -> Result<TabletScanBatch> {
        Err(Error::NotImplemented(
            "distributed tablet scan execution is unavailable",
        ))
    }

    fn submit_command(
        &self,
        route: &TabletRoute,
        request_id: RequestId,
        command: TabletCommand,
        timeout: Duration,
    ) -> Result<TabletCommandApplyOutcome>;

    /// Submit a command with its topology-independent V2 identity. The
    /// default keeps compatibility gateways source-compatible while ensuring
    /// new gateways can carry the identity through every retry hop.
    fn submit_command_with_identity(
        &self,
        route: &TabletRoute,
        request_id: RequestId,
        logical_command_id: LogicalCommandId,
        command: TabletCommand,
        timeout: Duration,
    ) -> Result<TabletCommandApplyOutcome> {
        let _ = logical_command_id;
        self.submit_command(route, request_id, command, timeout)
    }

    /// Submit a V2 command together with the durable acknowledgement floor
    /// observed by the client. Compatibility gateways may ignore the optional
    /// watermark, but the production gateway persists it with the command.
    fn submit_command_with_identity_and_ack(
        &self,
        route: &TabletRoute,
        request_id: RequestId,
        logical_command_id: LogicalCommandId,
        acknowledged_through: Option<u64>,
        command: TabletCommand,
        timeout: Duration,
    ) -> Result<TabletCommandApplyOutcome> {
        let _ = acknowledged_through;
        self.submit_command_with_identity(route, request_id, logical_command_id, command, timeout)
    }

    /// Resolve an indeterminate mutation by its stable logical identity. A
    /// missing outcome must remain unknown; implementations must not convert
    /// that result into permission to execute a fresh command.
    fn query_original_outcome(
        &self,
        _route: &TabletRoute,
        _request_id: RequestId,
        _logical_command_id: LogicalCommandId,
        _timeout: Duration,
    ) -> Result<Option<CachedTabletCommandOutcome>> {
        Err(Error::NotImplemented(
            "tablet logical outcome lookup is unavailable",
        ))
    }
}

/// One current physical route for a logical scan fragment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TabletScanRoute {
    pub route: TabletRoute,
    pub span: ScanSpan,
}

/// Shared server-provided gateway used by metadata-backed SQL tables.
pub type SharedTabletGateway = Arc<dyn TabletGateway>;

/// Per-connection request identity used for tablet RPCs.
///
/// Request sequences are scoped to one client identity and carried into the
/// destination Raft group. Reads and commands use independent sequence
/// counters because only commands populate the tablet's contiguous
/// deduplication state; consuming a command sequence for a read would make the
/// first subsequent commit look like a gap to the Raft state machine.
#[derive(Debug, Clone)]
pub struct TabletRequestContext {
    client_id: u128,
    session_epoch: u64,
    next_read_sequence: u64,
    next_command_sequence: u64,
    root_request_sequence: u64,
    next_command_ordinal: u32,
    acknowledged_through: Option<u64>,

    /// Process-local monotonic deadline for the current SQL statement.
    ///
    /// This value never crosses the network. Remote RPCs receive only a
    /// conservative remaining-duration budget.
    deadline: Instant,

    /// Shared with the streaming transport owner. A failed socket/frame write
    /// sets this flag so execution stops before requesting another page or
    /// participant operation.
    cancelled: Arc<AtomicBool>,

    /// Runtime-wide validity of the durable MVCC history lease. Only
    /// statements that can depend on protected row history consult this flag.
    gc_protection_lease_healthy: Option<Arc<AtomicBool>>,
    /// Shared replicated lease deadline, checked on every foreground
    /// operation so process suspension cannot leave an old `true` health bit
    /// authorizing reads after passive expiry.
    gc_protection_lease_deadline_ms: Option<Arc<AtomicU64>>,
    gc_protection_clock_skew_guard_ms: u64,
    gc_protection_required: bool,

    /// Original configured timeout, retained for stable timeout diagnostics.
    configured_timeout_ms: u64,
    memory: Arc<MemoryCharge>,
}

fn charge_row(memory: Option<&Arc<MemoryCharge>>, key: &RowKey, row: &Row) -> Result<()> {
    let Some(memory) = memory else {
        return Ok(());
    };
    let values = row.values.iter().map(|value| match value {
        Value::Text(text) => text.len() + size_of::<Value>(),
        _ => size_of::<Value>(),
    });
    let bytes = key.primary_key_bytes.len() + size_of::<KeyedRow>() + values.sum::<usize>();
    memory.try_grow(bytes * MATERIALIZED_ROW_COPIES)
}

impl TabletRequestContext {
    pub fn release_memory(&self) {
        self.memory.release();
    }

    pub fn new(client_id: u128) -> Result<Self> {
        Self::new_with_session_epoch(client_id, 1)
    }

    pub fn new_with_session_epoch(client_id: u128, session_epoch: u64) -> Result<Self> {
        if client_id == 0 {
            return Err(Error::InvalidArgument(
                "tablet request client ID 0 is reserved".to_string(),
            ));
        }
        if session_epoch == 0 {
            return Err(Error::InvalidArgument(
                "tablet request session epoch 0 is reserved".to_string(),
            ));
        }

        let default_timeout = Duration::from_secs(30);
        let deadline = Instant::now().checked_add(default_timeout).ok_or_else(|| {
            Error::Configuration("default tablet request deadline overflowed".to_string())
        })?;

        Ok(Self {
            client_id,
            session_epoch,
            next_read_sequence: 1,
            next_command_sequence: 1,
            root_request_sequence: 1,
            next_command_ordinal: 1,
            acknowledged_through: None,
            deadline,
            cancelled: Arc::new(AtomicBool::new(false)),
            gc_protection_lease_healthy: None,
            gc_protection_lease_deadline_ms: None,
            gc_protection_clock_skew_guard_ms: 0,
            gc_protection_required: false,
            configured_timeout_ms: 30_000,
            memory: Arc::new(node_memory().charge(MemoryUse::Query)),
        })
    }

    pub fn client_id(&self) -> u128 {
        self.client_id
    }

    pub fn session_epoch(&self) -> u64 {
        self.session_epoch
    }

    /// Return the client request identity that owns logical participant
    /// commands emitted for the current SQL root request.
    pub fn root_request_id(&self) -> ClientRequestId {
        ClientRequestId {
            client_id: self.client_id,
            session_epoch: self.session_epoch,
            request_sequence: self.root_request_sequence,
        }
    }

    pub fn acknowledged_through(&self) -> Option<u64> {
        self.acknowledged_through
    }

    pub fn reset_for_root_request(
        &mut self,
        client_id: u128,
        session_epoch: u64,
        request_sequence: u64,
    ) -> Result<()> {
        self.reset_for_root_request_with_ack(client_id, session_epoch, request_sequence, None)
    }

    pub fn reset_for_root_request_with_ack(
        &mut self,
        client_id: u128,
        session_epoch: u64,
        request_sequence: u64,
        acknowledged_through: Option<u64>,
    ) -> Result<()> {
        if client_id == 0 {
            return Err(Error::InvalidArgument(
                "tablet request client ID 0 is reserved".to_string(),
            ));
        }

        if session_epoch == 0 {
            return Err(Error::InvalidArgument(
                "tablet request session epoch 0 is reserved".to_string(),
            ));
        }

        if request_sequence == 0 {
            return Err(Error::InvalidArgument(
                "tablet root request sequence 0 is reserved".to_string(),
            ));
        }

        self.client_id = client_id;
        self.session_epoch = session_epoch;
        self.next_read_sequence = request_sequence;
        self.next_command_sequence = request_sequence;
        self.root_request_sequence = request_sequence;
        self.next_command_ordinal = 1;
        self.acknowledged_through = acknowledged_through;

        // Request identity changes must never restart the statement budget.
        Ok(())
    }

    fn next_logical_command_id(&mut self, kind: CommandKind) -> Result<LogicalCommandId> {
        let command_ordinal = self.next_command_ordinal;
        self.next_command_ordinal = command_ordinal.checked_add(1).ok_or_else(|| {
            Error::Configuration("logical command ordinal space is exhausted".to_string())
        })?;

        Ok(LogicalCommandId {
            client_request_id: ClientRequestId {
                client_id: self.client_id,
                session_epoch: self.session_epoch,
                request_sequence: self.root_request_sequence,
            },
            command_ordinal,
            kind,
        })
    }

    pub fn set_timeout(&mut self, timeout: Duration) {
        if timeout.is_zero() {
            return;
        }

        let now = Instant::now();
        self.deadline = now.checked_add(timeout).unwrap_or(now);
        self.cancelled = Arc::new(AtomicBool::new(false));
        self.configured_timeout_ms = u64::try_from(timeout.as_millis()).unwrap_or(u64::MAX);
    }

    /// Install the one authoritative process-local deadline for this statement.
    pub fn set_statement_deadline(
        &mut self,
        deadline: Instant,
        cancelled: Arc<AtomicBool>,
        configured_timeout_ms: u64,
    ) -> Result<()> {
        if configured_timeout_ms == 0 {
            return Err(Error::InvalidArgument(
                "statement timeout must be non-zero".to_string(),
            ));
        }

        self.deadline = deadline;
        self.cancelled = cancelled;
        self.configured_timeout_ms = configured_timeout_ms;
        self.gc_protection_required = false;

        self.check_active()
    }

    /// Bind protected foreground work to the owning runtime's aggregate GC
    /// lease. Control statements can leave `required` false so rollback stays
    /// available after a lease has been fenced.
    pub fn set_gc_protection_lease_health(
        &mut self,
        healthy: Option<Arc<AtomicBool>>,
        deadline_ms: Option<Arc<AtomicU64>>,
        clock_skew_guard_ms: u64,
        required: bool,
    ) {
        self.gc_protection_lease_healthy = healthy;
        self.gc_protection_lease_deadline_ms = deadline_ms;
        self.gc_protection_clock_skew_guard_ms = clock_skew_guard_ms;
        self.gc_protection_required = required;
    }

    pub fn remaining_timeout(&self) -> Result<Duration> {
        let mut remaining = remaining_statement_budget(
            self.deadline,
            self.cancelled.as_ref(),
            self.configured_timeout_ms,
        )?;

        if self.gc_protection_required
            && let Some(healthy) = self.gc_protection_lease_healthy.as_ref()
        {
            if !healthy.load(Ordering::Acquire) {
                return Err(Error::ProposalUnavailable {
                    reason: "MVCC history protection lease is not safely renewed".to_string(),
                });
            }

            let deadline_ms = self
                .gc_protection_lease_deadline_ms
                .as_ref()
                .map_or(0, |deadline| deadline.load(Ordering::Acquire));
            let conservative_now_ms =
                wall_clock_millis().saturating_add(self.gc_protection_clock_skew_guard_ms);
            if deadline_ms == 0 || conservative_now_ms >= deadline_ms {
                return Err(Error::ProposalUnavailable {
                    reason: "MVCC history protection lease is expired or too close to expiry"
                        .to_string(),
                });
            }

            // Bound the operation itself so it cannot outlive the locally
            // conservative lease-validity horizon.
            remaining = remaining.min(Duration::from_millis(deadline_ms - conservative_now_ms));
        }

        Ok(remaining)
    }

    pub fn check_active(&self) -> Result<()> {
        self.remaining_timeout().map(|_| ())
    }

    fn next_request_id(
        &mut self,
        raft_group_id: RaftGroupId,
        sequence: &mut u64,
    ) -> Result<RequestId> {
        if raft_group_id.0 == 0 {
            return Err(Error::InvalidArgument(
                "tablet request Raft group ID 0 is reserved".to_string(),
            ));
        }

        let current_sequence = *sequence;
        *sequence = current_sequence.checked_add(1).ok_or_else(|| {
            Error::Configuration("tablet request sequence space is exhausted".to_string())
        })?;

        Ok(RequestId {
            client_id: self.client_id,
            sequence: current_sequence,
            raft_group_id,
        })
    }

    fn next_read_request_id(&mut self, raft_group_id: RaftGroupId) -> Result<RequestId> {
        let mut sequence = self.next_read_sequence;
        let request_id = self.next_request_id(raft_group_id, &mut sequence)?;
        self.next_read_sequence = sequence;
        Ok(request_id)
    }

    fn next_command_request_id(&mut self, raft_group_id: RaftGroupId) -> Result<RequestId> {
        let mut sequence = self.next_command_sequence;
        let request_id = self.next_request_id(raft_group_id, &mut sequence)?;
        self.next_command_sequence = sequence;
        Ok(request_id)
    }
}

impl Default for TabletRequestContext {
    fn default() -> Self {
        Self::new(1).expect("default tablet request identity is non-zero")
    }
}

/// Authoritative schema and complete tablet partition map returned by metadata
/// after a committed CREATE TABLE apply.
#[derive(Debug, Clone, PartialEq)]
pub struct MetadataTableTopology {
    pub definition: TableDefinition,
    pub tablets: Vec<TabletDescriptor>,
}

type LocalCatalog = DurableCatalog<SharedCatalogLog>;

/// Immutable SQL schema view published after a complete catalog mutation.
///
/// The view owns a clone of the catalog indexes while retaining the catalog's
/// immutable table-schema Arcs. Readers can therefore hold this value across
/// planning and remote waits without holding the executor's mutation lock.
#[derive(Debug, Clone)]
pub struct SchemaSnapshot {
    generation: u64,
    catalog: Arc<MemoryCatalog>,
}

impl SchemaSnapshot {
    pub fn generation(&self) -> u64 {
        self.generation
    }
}

impl Catalog for SchemaSnapshot {
    fn table_by_name(&self, name: &str) -> Option<Arc<TableSchema>> {
        self.catalog.table_by_name(name)
    }

    fn table_by_id(&self, id: TableId) -> Option<Arc<TableSchema>> {
        self.catalog.table_by_id(id)
    }

    fn list_tables(&self) -> Vec<Arc<TableSchema>> {
        self.catalog.list_tables()
    }
}

/// Immutable, precompiled tablet routing view for the local executor.
#[derive(Debug, Clone)]
pub struct RoutingSnapshot {
    generation: u64,
    routers: Arc<BTreeMap<TableId, Arc<TabletRouter>>>,
}

impl RoutingSnapshot {
    pub fn generation(&self) -> u64 {
        self.generation
    }

    pub fn router(&self, table_id: TableId) -> Option<Arc<TabletRouter>> {
        self.routers.get(&table_id).cloned()
    }
}

/// The schema and routing views are published as one Arc so a reader cannot
/// combine a new schema with an old tablet map during a metadata refresh.
#[derive(Debug, Clone)]
pub struct ExecutorView {
    generation: u64,
    schema: Arc<SchemaSnapshot>,
    routing: Arc<RoutingSnapshot>,
}

impl ExecutorView {
    pub fn generation(&self) -> u64 {
        self.generation
    }

    pub fn schema(&self) -> Arc<SchemaSnapshot> {
        self.schema.clone()
    }

    pub fn routing(&self) -> Arc<RoutingSnapshot> {
        self.routing.clone()
    }
}

/// Temporary materialized-result boundary until the client protocol streams.
pub const MAX_MATERIALIZED_RESULT_ROWS: usize = 100_000;
const TABLET_SCAN_PAGE_ROWS: u32 = 1_024;
const MATERIALIZED_ROW_COPIES: usize = 3;
const TABLET_SCAN_PAGE_BYTES: u32 = 256 * 1_024;
const MAX_SCAN_TOPOLOGY_REFRESHES: u32 = 3;

#[derive(Debug, Clone)]
struct PendingScanFragment {
    route: TabletScanRoute,
    resume_after: Option<Vec<u8>>,
    topology_refreshes: u32,
}

#[derive(Default)]
struct InMemoryCatalogLog {
    next_lsn: Mutex<u64>,
}

impl DurableCatalogLog for InMemoryCatalogLog {
    fn append_catalog_update(&self, _update: &CatalogLogRecord) -> Result<CatalogLogExtent> {
        let mut next_lsn = self
            .next_lsn
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());

        let start_lsn = *next_lsn;
        let end_lsn = start_lsn.checked_add(1).ok_or_else(|| {
            Error::Configuration("in-memory catalog-log LSN space is exhausted".to_string())
        })?;

        *next_lsn = end_lsn;

        Ok(CatalogLogExtent { start_lsn, end_lsn })
    }
}

/// In-memory semantic commit log used by executor unit tests
///
/// production node construction should inject `RagnorDbWalAdapter`. This
/// implementation exists so parser, planner, and executor tests remain
/// independent from filesystem setup while still exercising the exact same
/// coordinator path
#[derive(Default)]
struct InMemoryCommitLog {
    next_lsn: Mutex<u64>,
}

impl DurableCommitLog for InMemoryCommitLog {
    fn append_single_node_commit(&self, commit: &SingleNodeTxnCommit) -> Result<DurableWalExtent> {
        commit.encode()?;

        let mut next_lsn = self
            .next_lsn
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());

        let start_lsn = *next_lsn;
        let end_lsn = start_lsn.checked_add(1).ok_or_else(|| {
            Error::Configuration("in-memory commit-log LSN space is exhausted".to_string())
        })?;

        *next_lsn = end_lsn;

        Ok(DurableWalExtent::from_raw(start_lsn, end_lsn))
    }
}

/// Local single-node executor
///
/// Every locally created table receives one dedicated compatibility tablet.
/// Metadata-backed routes are stored separately and are consulted by every
/// point lookup and scan; physical multi-tablet ownership remains a later
/// lifecycle concern and is never guessed from the table ID.
pub struct LocalExecutor {
    catalog: LocalCatalog,
    tablets: BTreeMap<TableId, LocalTablet>,
    tablet_routers: BTreeMap<TableId, TabletRouter>,
    published_view: Arc<RwLock<Arc<ExecutorView>>>,
    metadata_table_creator: Option<SharedMetadataTableCreator>,
    metadata_generation: Option<u64>,
    tablet_gateway: Option<SharedTabletGateway>,
    metadata_table_ids: BTreeSet<TableId>,
    commit_log: SharedCommitLog,
    next_local_catalog_timestamp: u64,
    replay_from_end_lsn: u64,
}

impl std::fmt::Debug for LocalExecutor {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("LocalExecutor")
            .field(
                "catalog_table_count",
                &self.catalog.catalog().list_tables().len(),
            )
            .field("tablet_count", &self.tablets.len())
            .finish_non_exhaustive()
    }
}

impl Default for LocalExecutor {
    fn default() -> Self {
        Self::new()
    }
}

impl LocalExecutor {
    /// an in-memory executor for unit and local semantic tests
    pub fn new() -> Self {
        Self::with_logs(
            Arc::new(InMemoryCommitLog::default()),
            Arc::new(InMemoryCatalogLog::default()),
        )
    }

    /// an executor using the supplied durable commit log
    ///
    /// A running database node supplies one shared `RagnorDbWalAdapter`, while
    /// tests may inject deterministic success and failure implementations
    pub fn with_commit_log(commit_log: SharedCommitLog) -> Self {
        Self::with_logs(commit_log, Arc::new(InMemoryCatalogLog::default()))
    }

    pub fn with_logs(commit_log: SharedCommitLog, catalog_log: SharedCatalogLog) -> Self {
        let mut executor = Self {
            catalog: DurableCatalog::new(catalog_log),
            tablets: BTreeMap::new(),
            tablet_routers: BTreeMap::new(),
            published_view: Arc::new(RwLock::new(Arc::new(ExecutorView {
                generation: 0,
                schema: Arc::new(SchemaSnapshot {
                    generation: 0,
                    catalog: Arc::new(MemoryCatalog::new()),
                }),
                routing: Arc::new(RoutingSnapshot {
                    generation: 0,
                    routers: Arc::new(BTreeMap::new()),
                }),
            }))),
            metadata_table_creator: None,
            metadata_generation: None,
            tablet_gateway: None,
            metadata_table_ids: BTreeSet::new(),
            commit_log,
            next_local_catalog_timestamp: 0,
            replay_from_end_lsn: 0,
        };
        executor.publish_view();
        executor
    }

    fn publish_view(&mut self) {
        let current_generation = self
            .published_view
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .generation;
        let generation = current_generation.saturating_add(1);
        let schema = Arc::new(SchemaSnapshot {
            generation,
            catalog: Arc::new(self.catalog.catalog().clone()),
        });
        let routers = self
            .tablet_routers
            .iter()
            .map(|(table_id, router)| (*table_id, Arc::new(router.clone())))
            .collect();
        let routing = Arc::new(RoutingSnapshot {
            generation,
            routers: Arc::new(routers),
        });
        let view = Arc::new(ExecutorView {
            generation,
            schema,
            routing,
        });
        *self
            .published_view
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = view;
    }

    /// Load the latest complete schema/routing publication. The lock is held
    /// only long enough to clone the immutable Arc, never across SQL work.
    pub fn published_view(&self) -> Arc<ExecutorView> {
        self.published_view
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    /// Build an immutable executor view for metadata-routed work.
    ///
    /// The returned executor owns no local tablet coordinators and must only be
    /// used for operations whose table is already known to be remote. Its
    /// schema, routing map, metadata creator, and tablet gateway are cloned
    /// from one published generation, so RPC waits cannot retain the server's
    /// executor mutation lock. Local-table commits continue to use the live
    /// executor because their coordinator requires exclusive ownership.
    pub fn detached_remote_execution_view(&self) -> Self {
        let published_view = self.published_view();

        Self {
            catalog: DurableCatalog::from_recovered(
                MemoryCatalog::new(),
                Arc::new(InMemoryCatalogLog::default()),
            ),
            tablets: BTreeMap::new(),
            tablet_routers: BTreeMap::new(),
            published_view: Arc::new(RwLock::new(published_view)),
            metadata_table_creator: self.metadata_table_creator.clone(),
            metadata_generation: self.metadata_generation,
            tablet_gateway: self.tablet_gateway.clone(),
            metadata_table_ids: self.metadata_table_ids.clone(),
            commit_log: self.commit_log.clone(),
            next_local_catalog_timestamp: 0,
            replay_from_end_lsn: 0,
        }
    }

    pub fn schema_snapshot(&self) -> Arc<SchemaSnapshot> {
        self.published_view().schema()
    }

    pub fn routing_snapshot(&self) -> Arc<RoutingSnapshot> {
        self.published_view().routing()
    }

    /// Route every future table commit through a new semantic durability sink.
    ///
    /// Existing coordinators must be updated together with the template stored
    /// for later `CREATE TABLE` operations. Updating only one side would allow
    /// tables created before startup wiring to bypass replication.
    pub fn replace_commit_log(&mut self, commit_log: SharedCommitLog) {
        for tablet in self.tablets.values_mut() {
            tablet.replace_commit_log(commit_log.clone());
        }
        self.commit_log = commit_log;
    }

    /// Route future catalog publications through the replicated host.
    pub fn replace_catalog_log(&mut self, catalog_log: SharedCatalogLog) {
        self.catalog.replace_durable_log(catalog_log);
    }

    /// Install the metadata Raft client used for replicated CREATE TABLE.
    pub fn replace_metadata_table_creator(&mut self, creator: SharedMetadataTableCreator) {
        self.metadata_table_creator = Some(creator);
        self.metadata_generation = None;
    }

    /// Install the server-owned gateway used for metadata-routed tablet
    /// operations. Local compatibility tablets continue to use their direct
    /// coordinator path; only tables without a local materialized tablet cross
    /// this boundary.
    pub fn replace_tablet_gateway(&mut self, gateway: SharedTabletGateway) {
        self.tablet_gateway = Some(gateway);
    }

    pub(crate) fn metadata_table_creator_installed(&self) -> bool {
        self.metadata_table_creator.is_some()
    }

    /// Return whether a table is owned by the metadata-routed distributed
    /// path. Replicated apply uses this read-only predicate to avoid taking a
    /// catalog write lock for a command whose authoritative state lives in the
    /// remote tablet.
    pub fn is_metadata_table(&self, table_id: TableId) -> bool {
        self.metadata_table_ids.contains(&table_id)
    }

    /// Refresh the local SQL catalog cache from committed metadata state.
    ///
    /// Metadata-owned tables do not receive a local MVCC mirror. They remain
    /// visible to SQL schema analysis and `SHOW TABLES`, while point DML is
    /// routed to the assigned tablet through the installed gateway.
    pub fn refresh_metadata_catalog(&mut self) -> Result<()> {
        self.refresh_metadata_catalog_changed().map(|_| ())
    }

    /// Refresh metadata and report whether the published schema/routing view
    /// changed. The caller can use the change bit to advance its immutable view
    /// generation without rebuilding routing structures on every statement.
    pub fn refresh_metadata_catalog_changed(&mut self) -> Result<bool> {
        let Some(creator) = self.metadata_table_creator.clone() else {
            return Ok(false);
        };
        let creator_generation = creator.metadata_generation();
        if creator_generation.is_some() && creator_generation == self.metadata_generation {
            return Ok(false);
        }

        let mut changed = false;
        for definition in creator.list_tables() {
            let table_id = TableId(definition.table_id);
            let descriptors = creator.table_descriptors(table_id)?;
            let router = self.build_metadata_router(&definition, &descriptors)?;

            let schema = self.catalog.catalog().table_by_id(table_id);

            if let Some(existing) = schema {
                if existing.to_definition() != definition {
                    return Err(Error::CorruptData(format!(
                        "metadata catalog definition for table {} conflicts with the local SQL cache",
                        definition.table_id,
                    )));
                }
            } else {
                self.catalog
                    .install_replicated_definition(definition.clone())?;
                changed = true;
            }

            // The router is built from one complete, validated metadata
            // snapshot before replacing the cached view. Readers therefore
            // observe either the previous topology or the new gap-free cover;
            // they never observe a partially installed split or merge.
            if self.tablet_routers.get(&table_id) != Some(&router) {
                self.tablet_routers.insert(table_id, router);
                changed = true;
            }
            if self.metadata_table_ids.insert(table_id) {
                changed = true;
            }
        }

        if changed {
            self.publish_view();
        }
        self.metadata_generation = creator_generation;
        Ok(changed)
    }

    /// Execute a data plan against an already-owned transaction without taking
    /// mutable ownership of the executor.
    ///
    /// Distributed SQL uses this boundary after the catalog and routing view
    /// has been published. The executor may therefore be shared by unrelated
    /// sessions while tablet RPCs run; the transaction remains session-local
    /// and the tablet gateway owns the remote mutable state.
    pub fn execute_data_plan_with_request_context(
        &self,
        plan: Plan,
        transaction: &mut Transaction,
        request_context: &mut TabletRequestContext,
    ) -> Result<ExecutionResult> {
        match plan {
            Plan::Insert(plan) => self.execute_insert(plan, transaction, Some(request_context)),
            Plan::Select(plan) => self.execute_select(plan, transaction, Some(request_context)),
            Plan::Update(plan) => self.execute_update(plan, transaction, Some(request_context)),
            Plan::Delete(plan) => self.execute_delete(plan, transaction, Some(request_context)),
            _ => Err(Error::InvalidArgument(
                "shared executor data path received a non-data plan".to_string(),
            )),
        }
    }

    /// Execute the catalog-only SHOW TABLES operation through the immutable
    /// published view. This is intentionally separate from the compatibility
    /// `execute` method, whose mutable receiver is retained for single-node
    /// callers and DDL installation.
    pub fn execute_show_tables_read_only(&self) -> Result<ExecutionResult> {
        self.execute_show_tables()
    }

    /// Install a Raft-authoritative catalog command and its local SQL tablet.
    pub fn apply_replicated_catalog(
        &mut self,
        command: &ragnordb_common::command_codec::CatalogCommand,
    ) -> Result<()> {
        let ragnordb_common::command_codec::CatalogOperation::CreateTable(operation) =
            &command.operation;
        if operation.table_def.tablet_count != 1 {
            return Err(Error::CorruptData(format!(
                "replicated catalog table {} declares {} tablets without a metadata routing map",
                operation.table_def.table_id, operation.table_def.tablet_count
            )));
        }

        let table_id = TableId(operation.table_def.table_id);
        let router = TabletRouter::for_single_tablet(table_id, TabletId(table_id.0))?;
        if let Some(existing) = self.tablet_routers.get(&table_id)
            && existing != &router
        {
            return Err(Error::CorruptData(format!(
                "replicated catalog route conflicts with metadata routing for table {}",
                table_id.0
            )));
        }

        let schema = self
            .catalog
            .install_replicated_definition(operation.table_def.clone())?;

        if !self.tablets.contains_key(&schema.id) {
            let tablet = Tablet::new(TabletId(schema.id.0), schema.id)?;
            let coordinator =
                SingleNodeCommitCoordinator::with_participant(tablet, self.commit_log.clone())?;
            self.tablets.insert(schema.id, coordinator);
        }

        self.tablet_routers.entry(table_id).or_insert(router);
        self.publish_view();
        Ok(())
    }

    /// Execute a metadata-owned CREATE TABLE.
    ///
    /// No local table-ID allocator, timestamp allocator, or
    /// `DurableCatalogLog` is consulted. The returned definition is already
    /// authoritative in metadata Raft and is installed only as a local SQL
    /// cache entry.
    pub fn execute_create_table_with_metadata(
        &mut self,
        plan: CreateTablePlan,
        request_id: ragnordb_common::ids::RequestId,
        timeout: Duration,
    ) -> Result<ExecutionResult> {
        self.execute_create_table_with_metadata_and_identity(plan, request_id, None, timeout)
    }

    pub fn execute_create_table_with_metadata_and_identity(
        &mut self,
        plan: CreateTablePlan,
        request_id: ragnordb_common::ids::RequestId,
        logical_request_id: Option<ClientRequestId>,
        timeout: Duration,
    ) -> Result<ExecutionResult> {
        let topology = self.prepare_create_table_with_metadata_and_identity(
            plan,
            request_id,
            logical_request_id,
            timeout,
        )?;
        self.install_metadata_table_topology(topology)
    }

    /// Submit metadata CREATE TABLE without holding mutable executor ownership
    /// across the Raft/RPC wait. The returned topology is complete and
    /// authoritative; callers publish it under a short catalog write section.
    pub fn prepare_create_table_with_metadata_and_identity(
        &self,
        plan: CreateTablePlan,
        request_id: ragnordb_common::ids::RequestId,
        logical_request_id: Option<ClientRequestId>,
        timeout: Duration,
    ) -> Result<MetadataTableTopology> {
        let creator = self
            .metadata_table_creator
            .clone()
            .ok_or(Error::NotImplemented(
                "metadata-backed CREATE TABLE is unavailable",
            ))?;

        let CreateTablePlan {
            table_name,
            columns,
            primary_key_column_ids,
        } = plan;

        let request = CreateTableRequest {
            table_name,
            columns: columns
                .into_iter()
                .map(|column| ragnordb_common::catalog_codec::ColumnDefinition {
                    column_id: column.id,
                    name: column.name,
                    ty: column.ty,
                    nullable: column.nullable,
                })
                .collect(),
            primary_key_column_ids,
        };

        request
            .validate()
            .map_err(|error: MetadataCommandCodecError| {
                Error::ConstraintViolation(error.to_string())
            })?;

        let expected_request = request.clone();
        let topology = creator.create_table_topology_with_identity(
            request,
            request_id,
            logical_request_id,
            timeout,
        )?;
        let definition = &topology.definition;

        if definition.table_id <= 1 {
            return Err(Error::CorruptData(format!(
                "metadata CREATE TABLE returned reserved table ID {}",
                definition.table_id,
            )));
        }

        if definition.name != expected_request.table_name
            || definition.columns != expected_request.columns
            || definition.primary_key_column_ids != expected_request.primary_key_column_ids
            || definition.schema_version != 1
        {
            return Err(Error::CorruptData(
                "metadata CREATE TABLE returned a definition different from the requested schema"
                    .to_string(),
            ));
        }

        self.build_metadata_router(definition, &topology.tablets)?;

        Ok(topology)
    }

    /// Publish a previously-authoritative metadata topology under the executor
    /// write boundary. No network, Raft, or filesystem operation is performed
    /// by this method.
    pub fn install_metadata_table_topology(
        &mut self,
        topology: MetadataTableTopology,
    ) -> Result<ExecutionResult> {
        let table_id = TableId(topology.definition.table_id);
        let router = self.build_metadata_router(&topology.definition, &topology.tablets)?;

        self.catalog
            .install_replicated_definition(topology.definition)?;
        self.tablet_routers.insert(table_id, router);
        self.metadata_table_ids.insert(table_id);
        self.publish_view();

        Ok(ExecutionResult::CreatedTable { table_id })
    }

    /// Return whether a transaction targets a locally materialized compatibility
    /// tablet. Distributed sessions use this only to select the deliberately
    /// serialized compatibility commit path; metadata-owned transactions use
    /// the remote method below.
    pub fn transaction_targets_local_table(&self, transaction: &Transaction) -> Result<bool> {
        let mut targets_local_table = false;
        let mut targets_metadata_table = false;

        for encoded_key in transaction.write_set().keys() {
            let row_key = decode_row_key(encoded_key)?;
            let tablet_id = self.route_row_key(&row_key)?;
            if self.is_local_compatibility_route(row_key.table_id, tablet_id) {
                targets_local_table = true;
            } else if self.metadata_table_ids.contains(&row_key.table_id) {
                targets_metadata_table = true;
            } else if self.tablets.contains_key(&row_key.table_id) {
                targets_local_table = true;
            }
        }
        if targets_local_table && targets_metadata_table {
            return Err(Error::UnsupportedSql(
                "a transaction cannot mix compatibility-local and metadata-owned tables"
                    .to_string(),
            ));
        }

        Ok(targets_local_table)
    }

    /// Return whether one metadata-owned SQL write set spans more than one
    /// tablet. This is a routing decision only; the full route set is rebuilt
    /// again when the coordinator is created so it cannot authorize a stale
    /// write destination.
    pub fn transaction_requires_distributed_coordination(
        &self,
        transaction: &Transaction,
    ) -> Result<bool> {
        if transaction.is_empty() {
            return Ok(false);
        }

        let mut tablets = BTreeSet::new();
        for encoded_key in transaction.write_set().keys() {
            let row_key = decode_row_key(encoded_key)?;
            let tablet_id = self.route_row_key(&row_key)?;
            if self.metadata_table_ids.contains(&row_key.table_id)
                && !self.is_local_compatibility_route(row_key.table_id, tablet_id)
            {
                tablets.insert(tablet_id);
            }
        }
        Ok(tablets.len() > 1)
    }

    /// Install every current logical write-key route and durably prewrite a
    /// metadata-owned transaction. The primary prewrite publishes Pending in
    /// the same Raft apply as its first intent, then every later error either
    /// leaves an explicitly unknown outcome for recovery or rolls all known
    /// intents back before publishing Aborted.
    pub fn prepare_distributed_transaction(
        &self,
        transaction: Transaction,
        request_context: &TabletRequestContext,
    ) -> Result<DistributedTransactionCoordinator> {
        if transaction.is_empty() {
            return Err(Error::InvalidArgument(
                "distributed commit requires at least one write".to_string(),
            ));
        }

        let gateway = self.tablet_gateway.clone().ok_or_else(|| {
            Error::UnsupportedSql("metadata tablet gateway is not installed".to_string())
        })?;
        let primary_key = transaction
            .write_set()
            .keys()
            .next()
            .expect("non-empty transaction has a first key")
            .clone();
        let mut coordinator = DistributedTransactionCoordinator::new(
            transaction,
            request_context.root_request_id(),
            primary_key.clone(),
        )?;

        let keys = coordinator.write_set().keys().cloned().collect::<Vec<_>>();
        for encoded_key in keys {
            let row_key = decode_row_key(&encoded_key)?;
            if !self.metadata_table_ids.contains(&row_key.table_id) {
                return Err(Error::UnsupportedSql(
                    "distributed transactions may write only metadata-owned tables".to_string(),
                ));
            }
            if self
                .schema_snapshot()
                .table_by_id(row_key.table_id)
                .is_none()
            {
                return Err(Error::SchemaMismatch(format!(
                    "transaction references unknown table ID {}",
                    row_key.table_id.0
                )));
            }

            let route =
                gateway.lookup_tablet_route(row_key.table_id, &row_key.primary_key_bytes)?;
            route
                .validate()
                .map_err(|error| Error::CorruptData(error.to_string()))?;
            if route.tablet_id != self.route_row_key(&row_key)? {
                return Err(Error::CorruptData(format!(
                    "gateway route selected tablet {}, but SQL plan selected tablet {}",
                    route.tablet_id.0,
                    self.route_row_key(&row_key)?.0
                )));
            }
            coordinator.set_participant_route(encoded_key.clone(), participant_route(&route)?)?;
            if encoded_key == primary_key {
                coordinator.set_status_route(participant_route(&route)?)?;
            }
        }

        let mut dispatcher =
            GatewayTransactionDispatcher::new(Arc::clone(&gateway), request_context, false);
        let mut refresher =
            GatewayParticipantRouteRefresher::new(Arc::clone(&gateway), request_context);
        if let Err(prewrite_error) = coordinator.execute_prewrite_with_retry_and_ack(
            30_000,
            request_context.acknowledged_through(),
            &mut refresher,
            &mut dispatcher,
            3,
        ) {
            if dispatcher
                .owner_change_after_pending
                .load(Ordering::Acquire)
            {
                return Err(Error::RecoveryRequired {
                    reason: format!(
                        "transaction {} cannot be safely rolled back after participant ownership changed following Pending: {prewrite_error}",
                        coordinator.transaction_id().0
                    ),
                });
            }
            let outcome_unknown = matches!(prewrite_error, Error::RequestOutcomeUnknown { .. });
            if dispatcher.primary_prewrite_applied || outcome_unknown {
                let mut cleanup_context = request_context.clone();
                cleanup_context.set_timeout(
                    request_context
                        .remaining_timeout()
                        .unwrap_or_default()
                        .max(PREWRITE_CLEANUP_TIMEOUT),
                );
                let mut dispatcher =
                    GatewayTransactionDispatcher::new(Arc::clone(&gateway), &cleanup_context, true);
                let mut refresher =
                    GatewayParticipantRouteRefresher::new(gateway, &cleanup_context);
                match coordinator.execute_rollback_with_retry(&mut refresher, &mut dispatcher, 3) {
                    Ok(_) if outcome_unknown => {
                        return Err(Error::WriteConflict(format!(
                            "transaction was rolled back: {prewrite_error}"
                        )));
                    }
                    Ok(_) => {}
                    Err(_) => metrics::counter!("ragnordb_txn_prewrite_cleanup_failures_total")
                        .increment(1),
                }
            }
            return Err(prewrite_error);
        }

        coordinator.raise_commit_floor(dispatcher.read_floor);
        Ok(coordinator)
    }

    /// Publish a previously prepared distributed transaction. The timestamp
    /// is allocated by the caller only after all prewrites have applied. Once
    /// the primary commit/status transition applies, secondary failures cannot
    /// change the committed decision; their intents remain resolvable by SQL
    /// reads from that authoritative status record.
    pub fn commit_prepared_distributed_transaction(
        &self,
        mut coordinator: DistributedTransactionCoordinator,
        commit_timestamp: Timestamp,
        request_context: &TabletRequestContext,
    ) -> Result<SingleNodeCommitOutcome> {
        if let Err(error) = coordinator.transaction().validate_age() {
            self.rollback_prepared_distributed_transaction(coordinator, request_context)?;
            return Err(error);
        }
        let transaction_id = coordinator.transaction_id();
        let committed_writes = coordinator.transaction().len();
        let mut timestamp_allocator = commit_timestamp;
        let gateway = self.tablet_gateway.clone().ok_or_else(|| {
            Error::UnsupportedSql("metadata tablet gateway is not installed".to_string())
        })?;
        let mut dispatcher =
            GatewayTransactionDispatcher::new(Arc::clone(&gateway), request_context, true);
        let mut refresher = GatewayParticipantRouteRefresher::new(gateway, request_context);
        let result = coordinator.execute_commit_with_retry(
            &mut timestamp_allocator,
            &mut refresher,
            &mut dispatcher,
            3,
        );

        match result {
            Ok(outcome) => Ok(SingleNodeCommitOutcome {
                transaction_id,
                commit_timestamp: Some(outcome.commit_timestamp),
                committed_writes,
                wal_extent: None,
            }),
            Err(_error) if dispatcher.primary_commit_applied => Ok(SingleNodeCommitOutcome {
                transaction_id,
                commit_timestamp: Some(commit_timestamp),
                committed_writes,
                wal_extent: None,
            }),
            Err(error)
                if dispatcher
                    .owner_change_after_pending
                    .load(Ordering::Acquire) =>
            {
                Err(Error::RecoveryRequired {
                    reason: format!(
                        "transaction {} cannot continue because a participant moved after Pending became durable: {error}",
                        transaction_id.0
                    ),
                })
            }
            Err(error) if matches!(error, Error::RequestOutcomeUnknown { .. }) => Err(error),
            Err(commit_error) => {
                coordinator.execute_rollback_with_retry(&mut refresher, &mut dispatcher, 3)?;
                Err(commit_error)
            }
        }
    }

    /// Abort a transaction whose participants are prepared but which has not
    /// crossed the primary commit/status point. This is used when timestamp
    /// allocation fails after prewrite; the abort status is published only
    /// after every participant rollback has reached exact apply.
    pub fn rollback_prepared_distributed_transaction(
        &self,
        mut coordinator: DistributedTransactionCoordinator,
        request_context: &TabletRequestContext,
    ) -> Result<()> {
        let gateway = self.tablet_gateway.clone().ok_or_else(|| {
            Error::UnsupportedSql("metadata tablet gateway is not installed".to_string())
        })?;
        let mut dispatcher =
            GatewayTransactionDispatcher::new(Arc::clone(&gateway), request_context, true);
        let mut refresher = GatewayParticipantRouteRefresher::new(gateway, request_context);
        match coordinator.execute_rollback_with_retry(&mut refresher, &mut dispatcher, 3) {
            Ok(_) => Ok(()),
            Err(error)
                if dispatcher
                    .owner_change_after_pending
                    .load(Ordering::Acquire) =>
            {
                Err(Error::RecoveryRequired {
                    reason: format!(
                        "transaction {} cannot be rolled back because a participant moved after Pending became durable: {error}",
                        coordinator.transaction_id().0
                    ),
                })
            }
            Err(error) => Err(error),
        }
    }

    /// Commit a SQL transaction through the local one-tablet path or the
    /// metadata-backed distributed coordinator. Distributed timestamps are
    /// allocated strictly after every participant has durably prewritten.
    pub fn commit_sql_transaction_outcome_with_request_context<M: TransactionManager + ?Sized>(
        &mut self,
        transaction: Transaction,
        transaction_manager: &mut M,
        request_context: &mut TabletRequestContext,
    ) -> Result<SingleNodeCommitOutcome> {
        if transaction.is_empty() {
            return self.commit_transaction_outcome_with_request_context(
                transaction,
                transaction_manager,
                request_context,
            );
        }

        if self.transaction_targets_local_table(&transaction)?
            || !self.transaction_requires_distributed_coordination(&transaction)?
        {
            return self.commit_transaction_outcome_with_request_context(
                transaction,
                transaction_manager,
                request_context,
            );
        }

        let coordinator = self.prepare_distributed_transaction(transaction, request_context)?;
        let commit_timestamp =
            match transaction_manager.allocate_commit_timestamp(coordinator.commit_floor()) {
                Ok(timestamp) => timestamp,
                Err(error) => {
                    self.rollback_prepared_distributed_transaction(coordinator, request_context)?;
                    return Err(error);
                }
            };
        self.commit_prepared_distributed_transaction(coordinator, commit_timestamp, request_context)
    }

    fn is_local_compatibility_table(&self, table_id: TableId) -> bool {
        !self.metadata_table_ids.contains(&table_id) && self.tablets.contains_key(&table_id)
    }

    fn is_local_compatibility_route(&self, table_id: TableId, tablet_id: TabletId) -> bool {
        self.tablets.contains_key(&table_id) && tablet_id == TabletId(table_id.0)
    }

    /// Commit a transaction whose destination is metadata-owned without taking
    /// mutable ownership of the executor. All mutable tablet state remains at
    /// the gateway/replicated tablet owner; this method only prepares and
    /// submits the typed command using the session's stable request identity.
    pub fn commit_remote_transaction_outcome_with_timestamp(
        &self,
        transaction: &Transaction,
        commit_timestamp: Timestamp,
        request_context: &mut TabletRequestContext,
    ) -> Result<SingleNodeCommitOutcome> {
        if transaction.is_empty() {
            return Ok(SingleNodeCommitOutcome {
                transaction_id: transaction.id(),
                commit_timestamp: None,
                committed_writes: 0,
                wal_extent: None,
            });
        }

        transaction.validate_age()?;

        let mut table_ids = BTreeSet::new();
        let mut tablet_ids = BTreeSet::new();
        for encoded_key in transaction.write_set().keys() {
            let row_key = decode_row_key(encoded_key)?;
            if self
                .schema_snapshot()
                .table_by_id(row_key.table_id)
                .is_none()
            {
                return Err(Error::SchemaMismatch(format!(
                    "transaction references unknown table ID {}",
                    row_key.table_id.0
                )));
            }
            table_ids.insert(row_key.table_id);
            tablet_ids.insert(self.route_row_key(&row_key)?);
        }

        if table_ids.len() != 1 || tablet_ids.len() != 1 {
            return Err(Error::UnsupportedSql(
                "a distributed local transaction may write only one routed tablet".to_string(),
            ));
        }

        let table_id = *table_ids
            .first()
            .expect("non-empty table-ID set was checked above");
        let tablet_id = *tablet_ids
            .first()
            .expect("non-empty tablet-ID set was checked above");
        if self.is_local_compatibility_route(table_id, tablet_id) {
            return Err(Error::UnsupportedSql(
                "compatibility tablet commits require the serialized local path".to_string(),
            ));
        }

        let gateway = self.tablet_gateway.clone().ok_or_else(|| {
            Error::UnsupportedSql(format!(
                "tablet {} for table {} is not installed on this SQL gateway",
                tablet_id.0, table_id.0
            ))
        })?;
        let first_key = transaction
            .write_set()
            .keys()
            .next()
            .expect("non-empty transaction has a first write key");
        let first_row_key = decode_row_key(first_key)?;
        let route = gateway
            .lookup_tablet_route(first_row_key.table_id, &first_row_key.primary_key_bytes)?;
        route
            .validate()
            .map_err(|error| Error::CorruptData(error.to_string()))?;
        if route.tablet_id != tablet_id {
            return Err(Error::CorruptData(format!(
                "gateway route selected tablet {}, but SQL plan selected tablet {}",
                route.tablet_id.0, tablet_id.0
            )));
        }

        let command_construction_started = Instant::now();
        let mut writes = Vec::with_capacity(transaction.write_set().len());
        for (encoded_key, mutation) in transaction.write_set() {
            let row_key = decode_row_key(encoded_key)?;
            if row_key.table_id != table_id || self.route_row_key(&row_key)? != tablet_id {
                return Err(Error::UnsupportedSql(
                    "a remote single-tablet commit contains a foreign routed key".to_string(),
                ));
            }
            let (op, row) = match mutation {
                Mutation::Put(encoded_row) => (WriteKind::Put, Some(decode_row(encoded_row)?)),
                Mutation::Delete => (WriteKind::Delete, None),
            };
            writes.push(WriteEntry {
                key: encoded_key.clone(),
                row,
                op,
            });
        }

        let command = TabletCommand::SingleShardCommit(SingleShardCommitCommand {
            txn_id: transaction.id(),
            start_timestamp: transaction.start_ts(),
            commit_timestamp,
            writes,
        });
        metrics::histogram!("ragnordb_single_shard_command_construction_seconds")
            .record(command_construction_started.elapsed().as_secs_f64());
        let request_id = request_context.next_command_request_id(route.raft_group_id)?;
        let logical_command_id =
            request_context.next_logical_command_id(CommandKind::SingleShardCommit)?;
        let submit_timeout = request_context.remaining_timeout()?;
        let outcome = match gateway.submit_command_with_identity_and_ack(
            &route,
            request_id.clone(),
            logical_command_id,
            request_context.acknowledged_through(),
            command,
            submit_timeout,
        ) {
            Ok(outcome) => outcome,
            Err(Error::RequestOutcomeUnknown { identity }) => {
                let query_timeout = match request_context.remaining_timeout() {
                    Ok(timeout) => timeout,
                    Err(_) => return Err(Error::RequestOutcomeUnknown { identity }),
                };

                match gateway.query_original_outcome(
                    &route,
                    request_id,
                    logical_command_id,
                    query_timeout,
                ) {
                    Ok(Some(CachedTabletCommandOutcome::Applied(result))) => {
                        TabletCommandApplyOutcome {
                            result: result.into(),
                            deduplicated: true,
                            read_floor: ragnordb_common::ids::Timestamp(0),
                        }
                    }
                    Ok(Some(CachedTabletCommandOutcome::Rejected(rejection))) => {
                        return Err(match rejection.kind {
                            CachedTabletCommandRejectionKind::WriteConflict => {
                                Error::WriteConflict(rejection.reason)
                            }
                            CachedTabletCommandRejectionKind::InvalidCommand
                            | CachedTabletCommandRejectionKind::UnsupportedCommand => {
                                Error::InvalidArgument(rejection.reason)
                            }
                        });
                    }
                    Ok(None) => return Err(Error::RequestOutcomeUnknown { identity }),
                    Err(query_error) => {
                        return Err(Error::RequestOutcomeUnknown {
                            identity: format!("{identity}; outcome lookup failed: {query_error}"),
                        });
                    }
                }
            }
            Err(error) => return Err(error),
        };
        if !matches!(
            outcome.result,
            ragnordb_tablet::command::TabletCommandApplyResult::SingleShardCommit
        ) {
            return Err(Error::CorruptData(
                "remote tablet returned a non-commit outcome for a commit command".to_string(),
            ));
        }

        Ok(SingleNodeCommitOutcome {
            transaction_id: transaction.id(),
            commit_timestamp: Some(commit_timestamp),
            committed_writes: transaction.len(),
            wal_extent: None,
        })
    }

    /// Apply a Raft-authoritative single-tablet commit to the SQL read mirror.
    ///
    /// Metadata-owned tablets are read through the tablet gateway and therefore
    /// intentionally have no local SQL mirror. Their follower-side publication
    /// is a successful no-op; legacy replicated tables still require their
    /// local coordinator so a missing mirror remains fail-closed.
    pub fn apply_replicated_commit(&mut self, command: &SingleShardCommitCommand) -> Result<usize> {
        let first_key = command.writes.first().ok_or_else(|| {
            Error::InvalidArgument("replicated commit contains no writes".to_string())
        })?;
        let first_row_key = decode_row_key(&first_key.key)?;
        let table_id = first_row_key.table_id;
        if self.metadata_table_ids.contains(&table_id) {
            return Ok(0);
        }

        let tablet_id = self.route_row_key(&first_row_key)?;
        let mut transaction = Transaction::new(command.txn_id, command.start_timestamp)?;

        for write in &command.writes {
            let write_row_key = decode_row_key(&write.key)?;
            let write_table_id = write_row_key.table_id;
            if write_table_id != table_id {
                return Err(Error::InvalidArgument(
                    "replicated single-shard commit spans multiple tables".to_string(),
                ));
            }

            if self.route_row_key(&write_row_key)? != tablet_id {
                return Err(Error::InvalidArgument(
                    "replicated single-shard commit spans multiple routed tablets".to_string(),
                ));
            }

            match (write.op, write.row.as_ref()) {
                (WriteKind::Put, Some(row)) => {
                    transaction.buffer_put(write.key.clone(), encode_row(row)?)?;
                }
                (WriteKind::Delete, None) => {
                    transaction.buffer_delete(write.key.clone())?;
                }
                _ => {
                    return Err(Error::InvalidArgument(
                        "replicated commit contains an invalid row mutation".to_string(),
                    ));
                }
            }
        }

        if self.local_tablet_id(table_id)? != tablet_id {
            return Err(Error::UnsupportedSql(format!(
                "replicated commit targets tablet {}, but the local SQL mirror owns tablet {}",
                tablet_id.0,
                self.local_tablet_id(table_id)?.0
            )));
        }

        self.tablets
            .get_mut(&table_id)
            .ok_or_else(|| Error::CorruptData(format!(
                "replicated commit targets table {}, but the local catalog has no matching tablet",
                table_id.0
            )))?
            .apply_replicated_commit(&transaction, command.commit_timestamp)
    }

    /// Replace the SQL mirror for the Milestone 4 tablet with Raft-recovered
    /// state. Returns `false` when its catalog table has not been created yet.
    pub fn install_replicated_storage(
        &mut self,
        table_id: TableId,
        storage: InMemoryMvcc,
    ) -> Result<bool> {
        let Some(schema) = self.catalog.catalog().table_by_id(table_id) else {
            return Ok(false);
        };

        if !self.tablet_routers.contains_key(&table_id) && schema.tablet_count != 1 {
            return Err(Error::CorruptData(format!(
                "table {} declares {} tablets but has no authoritative routing map",
                table_id.0, schema.tablet_count
            )));
        }

        let tablet = Tablet::with_storage(TabletId(table_id.0), table_id, storage)?;
        let coordinator =
            SingleNodeCommitCoordinator::with_participant(tablet, self.commit_log.clone())?;
        self.tablets.insert(table_id, coordinator);

        if !self.tablet_routers.contains_key(&table_id) {
            self.install_single_tablet_router(table_id)?;
        }

        Ok(true)
    }

    /// constructs the live executor from completely recovered database state
    ///
    /// every recovered catalog table must have exactly one corresponding MVCC
    /// store. The method creates all tablets and durable coordinators before
    /// returning, so the caller cannot publish a partially initialized
    /// executor
    pub fn from_recovered(
        catalog: MemoryCatalog,
        mvcc_by_table: BTreeMap<TableId, InMemoryMvcc>,
        commit_log: SharedCommitLog,
        catalog_log: SharedCatalogLog,
        catalog_timestamp_high_water: Timestamp,
        replay_from_end_lsn: u64,
    ) -> Result<Self> {
        let catalog_table_ids = catalog
            .list_tables()
            .into_iter()
            .map(|schema| {
                if schema.tablet_count != 1 {
                    return Err(Error::CorruptData(format!(
                        "recovered local table {} declares {} tablets; \
                         single-node recovery requires exactly one",
                        schema.id.0, schema.tablet_count
                    )));
                }

                Ok(schema.id)
            })
            .collect::<Result<BTreeSet<_>>>()?;

        let storage_table_ids = mvcc_by_table.keys().copied().collect::<BTreeSet<_>>();

        if catalog_table_ids != storage_table_ids {
            return Err(Error::CorruptData(format!(
                "recovered catalog table set {:?} does not match recovered \
                 MVCC table set {:?}",
                catalog_table_ids, storage_table_ids
            )));
        }

        let mut tablets = BTreeMap::new();
        let mut tablet_routers = BTreeMap::new();

        for (table_id, storage) in mvcc_by_table {
            let tablet = Tablet::with_storage(TabletId(table_id.0), table_id, storage).map_err(
                |source| {
                    Error::CorruptData(format!(
                        "failed to construct recovered tablet for table {}: {}",
                        table_id.0, source
                    ))
                },
            )?;

            let coordinator =
                SingleNodeCommitCoordinator::with_participant(tablet, commit_log.clone()).map_err(
                    |source| {
                        Error::CorruptData(format!(
                            "failed to construct recovered commit coordinator \
                         for table {}: {}",
                            table_id.0, source
                        ))
                    },
                )?;

            tablets.insert(table_id, coordinator);
            tablet_routers.insert(
                table_id,
                TabletRouter::for_single_tablet(table_id, TabletId(table_id.0)).map_err(
                    |source| {
                        Error::CorruptData(format!(
                            "failed to construct recovered tablet router for table {}: {}",
                            table_id.0, source
                        ))
                    },
                )?,
            );
        }

        let mut executor = Self {
            catalog: DurableCatalog::from_recovered(catalog, catalog_log),
            tablets,
            tablet_routers,
            published_view: Arc::new(RwLock::new(Arc::new(ExecutorView {
                generation: 0,
                schema: Arc::new(SchemaSnapshot {
                    generation: 0,
                    catalog: Arc::new(MemoryCatalog::new()),
                }),
                routing: Arc::new(RoutingSnapshot {
                    generation: 0,
                    routers: Arc::new(BTreeMap::new()),
                }),
            }))),
            metadata_table_creator: None,
            metadata_generation: None,
            tablet_gateway: None,
            metadata_table_ids: BTreeSet::new(),
            commit_log,
            next_local_catalog_timestamp: catalog_timestamp_high_water.0,
            replay_from_end_lsn,
        };
        executor.publish_view();
        Ok(executor)
    }

    /// Return the catalog snapshot used by SQL analysis.
    ///
    /// The mutable catalog remains private so table creation cannot bypass
    /// corresponding tablet creation.
    pub fn catalog(&self) -> &MemoryCatalog {
        self.catalog.catalog()
    }

    /// Freeze catalog and MVCC state into detached per-table snapshot messages.
    ///
    /// `LocalDatabase` invokes this while it exclusively owns the complete
    /// runtime, which is the same serialized boundary used by commits and
    /// catalog publication.
    pub fn capture_snapshot_tables(&self) -> Result<Vec<snapshot_proto::SnapshotTable>> {
        self.catalog
            .catalog()
            .list_tables()
            .into_iter()
            .filter_map(|schema| {
                if self.metadata_table_ids.contains(&schema.id) {
                    return None;
                }

                Some(schema)
            })
            .map(|schema| {
                let coordinator = self.tablets.get(&schema.id).ok_or_else(|| {
                    Error::CorruptData(format!(
                        "catalog table {} has no local commit coordinator",
                        schema.id.0
                    ))
                })?;

                let mvcc: CapturedMvccState = coordinator
                    .participant()
                    .storage()
                    .capture_snapshot_state()?;

                Ok(mvcc.into_snapshot_table(schema.to_definition()))
            })
            .collect()
    }

    /// Return the first WAL position not represented by the current state.
    pub fn replay_from_end_lsn(&self) -> u64 {
        self.replay_from_end_lsn
    }

    /// Execute one logical plan.
    ///
    /// SELECT and DML plans require a transaction supplied by the caller. CREATE
    /// TABLE is autocommit-only and therefore rejects an attached transaction.
    /// Session transitions for BEGIN, COMMIT, and ROLLBACK are introduced in
    /// Phase 2.8 and are deliberately not simulated here.
    pub fn execute(
        &mut self,
        plan: Plan,
        transaction: Option<&mut Transaction>,
    ) -> Result<ExecutionResult> {
        self.execute_inner(plan, transaction, None)
    }

    /// Execute one logical plan with the connection identity needed for
    /// metadata-routed tablet reads and single-tablet commits.
    pub fn execute_with_request_context(
        &mut self,
        plan: Plan,
        transaction: Option<&mut Transaction>,
        request_context: &mut TabletRequestContext,
    ) -> Result<ExecutionResult> {
        self.execute_inner(plan, transaction, Some(request_context))
    }

    /// Execute a SELECT through bounded row batches.
    ///
    /// The sink is called only after a row has passed SQL filtering and
    /// projection. A sink supplied by the server is responsible for bounded
    /// transport backpressure; when it reports cancellation this method stops
    /// requesting further tablet pages and returns without publishing a
    /// successful end marker.
    pub fn execute_select_streaming(
        &self,
        plan: Plan,
        transaction: &mut Transaction,
        request_context: &mut TabletRequestContext,
        sink: &mut dyn QueryResultSink,
        max_rows: usize,
        max_bytes: usize,
    ) -> Result<QueryStreamSummary> {
        let Plan::Select(plan) = plan else {
            return Err(Error::UnsupportedSql(
                "streaming result mode currently supports SELECT only".to_string(),
            ));
        };
        if max_rows == 0 || max_bytes == 0 {
            return Err(Error::InvalidArgument(
                "streaming result batch limits must be greater than zero".to_string(),
            ));
        }

        let SelectPlan {
            table,
            projection,
            filter,
        } = plan;
        let schema = self.resolve_table(&table)?;
        if projection.is_empty() {
            return Err(Error::SchemaMismatch(
                "SELECT plan contains an empty projection".to_string(),
            ));
        }
        for column in &projection {
            validate_bound_column(schema.as_ref(), column)?;
        }
        if let Some(filter) = &filter {
            validate_filter(schema.as_ref(), filter)?;
        }
        let columns = projection
            .iter()
            .map(|column| ResultColumn {
                name: column.name.clone(),
                data_type: column.data_type,
                nullable: column.nullable,
            })
            .collect();
        sink.start(columns, transaction.start_ts())?;

        let mut batch = Vec::new();
        let mut batch_bytes = 0_usize;
        let mut rows_read = 0_u64;
        let mut emit = |matched: KeyedRow| -> Result<()> {
            if sink.cancelled() {
                return Err(Error::StatementTimeout { timeout_ms: 0 });
            }
            let projected = project_row(&matched.row, &projection)?;
            let encoded_size = encode_row(&projected)?.len();
            if encoded_size > max_bytes {
                return Err(Error::InvalidArgument(
                    "one projected row exceeds the streaming byte budget".to_string(),
                ));
            }
            if !batch.is_empty()
                && (batch.len() >= max_rows || batch_bytes + encoded_size > max_bytes)
            {
                let rows = std::mem::take(&mut batch);
                sink.push_batch(rows)?;
                batch_bytes = 0;
            }
            batch_bytes += encoded_size;
            batch.push(projected);
            rows_read = rows_read.saturating_add(1);
            Ok(())
        };

        self.for_each_match(
            transaction,
            schema.as_ref(),
            filter.as_ref(),
            Some(request_context),
            &mut emit,
        )?;
        if !batch.is_empty() {
            sink.push_batch(batch)?;
        }
        Ok(QueryStreamSummary {
            read_ts: transaction.start_ts(),
            rows_read,
        })
    }

    fn execute_inner(
        &mut self,
        plan: Plan,
        transaction: Option<&mut Transaction>,
        request_context: Option<&mut TabletRequestContext>,
    ) -> Result<ExecutionResult> {
        match plan {
            Plan::CreateTable(plan) => {
                if transaction.is_some() {
                    return Err(Error::InvalidArgument(
                        "CREATE TABLE is autocommit-only and must not \
                         receive a transaction context"
                            .to_string(),
                    ));
                }

                self.execute_create_table(plan)
            }

            Plan::Insert(plan) => self.execute_insert(
                plan,
                require_transaction(transaction, "INSERT")?,
                request_context,
            ),

            Plan::Select(plan) => self.execute_select(
                plan,
                require_transaction(transaction, "SELECT")?,
                request_context,
            ),

            Plan::Update(plan) => self.execute_update(
                plan,
                require_transaction(transaction, "UPDATE")?,
                request_context,
            ),

            Plan::Delete(plan) => self.execute_delete(
                plan,
                require_transaction(transaction, "DELETE")?,
                request_context,
            ),

            Plan::ShowTables => self.execute_show_tables(),

            // The distributed server replaces this with its bounded registry
            // snapshot. The local compatibility executor has no durable
            // transaction lifecycle entries, so its accurate result is empty.
            Plan::ShowTransactions => Ok(ExecutionResult::Query(ResultSet {
                columns: transaction_diagnostic_columns(),
                rows: Vec::new(),
            })),

            Plan::Begin | Plan::Commit | Plan::Rollback => Err(Error::NotImplemented(
                "transaction-control plans are handled by the \
                     Phase 2.8 session layer",
            )),
        }
    }

    /// commit a transaction through its table's durable coordinator
    ///
    /// this compatibility method returns only the affected-row count. Session
    /// integration uses `commit_transaction_outcome` to publish the coordinator's
    /// timestamp and WAL diagnostics
    pub fn commit_transaction<A>(
        &mut self,
        transaction: Transaction,
        timestamp_allocator: A,
    ) -> Result<usize>
    where
        A: CommitTimestampAllocator,
    {
        self.commit_transaction_outcome(transaction, timestamp_allocator)
            .map(|outcome| outcome.committed_writes)
    }

    /// commit a transaction and return its complete published outcome
    pub fn commit_transaction_outcome<A>(
        &mut self,
        transaction: Transaction,
        timestamp_allocator: A,
    ) -> Result<SingleNodeCommitOutcome>
    where
        A: CommitTimestampAllocator,
    {
        let mut request_context = TabletRequestContext::default();
        self.commit_transaction_outcome_with_request_context(
            transaction,
            timestamp_allocator,
            &mut request_context,
        )
    }

    /// Commit a transaction through either the local coordinator or the
    /// metadata-routed tablet gateway.
    pub fn commit_transaction_outcome_with_request_context<A>(
        &mut self,
        transaction: Transaction,
        timestamp_allocator: A,
        request_context: &mut TabletRequestContext,
    ) -> Result<SingleNodeCommitOutcome>
    where
        A: CommitTimestampAllocator,
    {
        self.commit_transaction_outcome_inner(transaction, timestamp_allocator, request_context)
    }

    fn commit_transaction_outcome_inner<A>(
        &mut self,
        transaction: Transaction,
        mut timestamp_allocator: A,
        request_context: &mut TabletRequestContext,
    ) -> Result<SingleNodeCommitOutcome>
    where
        A: CommitTimestampAllocator,
    {
        if transaction.is_empty() {
            return Ok(SingleNodeCommitOutcome {
                transaction_id: transaction.id(),
                commit_timestamp: None,
                committed_writes: 0,
                wal_extent: None,
            });
        }

        transaction.validate_age()?;

        let mut table_ids = BTreeSet::new();
        let mut tablet_ids = BTreeSet::new();

        for encoded_key in transaction.write_set().keys() {
            let row_key = decode_row_key(encoded_key)?;

            if self
                .catalog
                .catalog()
                .table_by_id(row_key.table_id)
                .is_none()
            {
                return Err(Error::SchemaMismatch(format!(
                    "transaction references unknown table ID {}",
                    row_key.table_id.0
                )));
            }

            table_ids.insert(row_key.table_id);
            tablet_ids.insert(self.route_row_key(&row_key)?);
        }

        if table_ids.len() != 1 || tablet_ids.len() != 1 {
            return Err(Error::UnsupportedSql(
                "a local transaction may write only one routed tablet; \
                 cross-table or cross-tablet transactions require distributed coordination"
                    .to_string(),
            ));
        }

        let table_id = *table_ids
            .first()
            .expect("non-empty table-ID set was checked above");

        let tablet_id = *tablet_ids
            .first()
            .expect("non-empty tablet-ID set was checked above");

        if self.is_local_compatibility_route(table_id, tablet_id)
            && let Some(coordinator) = self.tablets.get_mut(&table_id)
        {
            if tablet_id != TabletId(table_id.0) {
                return Err(Error::UnsupportedSql(format!(
                    "tablet {} is not installed in the local single-tablet commit path",
                    tablet_id.0
                )));
            }

            let outcome = coordinator.commit(transaction, timestamp_allocator)?;

            if let Some(extent) = outcome.wal_extent {
                self.replay_from_end_lsn = self.replay_from_end_lsn.max(extent.end_lsn.as_u64());
            }

            return Ok(outcome);
        }

        let mut floor = transaction.start_ts();
        loop {
            let commit_timestamp = timestamp_allocator.finalize_commit_timestamp(floor)?;
            match self.commit_remote_transaction_outcome_with_timestamp(
                &transaction,
                commit_timestamp,
                request_context,
            ) {
                Err(Error::CommitTimestampTooOld { floor: required }) if floor < required => {
                    floor = required;
                }
                result => return result,
            }
        }
    }

    /// Abort an uncommitted transaction by discarding its buffered mutations.
    pub fn rollback_transaction(&self, transaction: Transaction) -> usize {
        transaction.len()
    }

    fn execute_create_table(&mut self, plan: CreateTablePlan) -> Result<ExecutionResult> {
        let CreateTablePlan {
            table_name,
            columns,
            primary_key_column_ids,
        } = plan;

        let outcome = {
            let catalog = &mut self.catalog;
            let timestamp = &mut self.next_local_catalog_timestamp;

            catalog.create_table(table_name, columns, primary_key_column_ids, || {
                let next = timestamp.checked_add(1).ok_or_else(|| {
                    Error::Configuration("local catalog timestamp space is exhausted".to_string())
                })?;

                *timestamp = next;
                Ok(Timestamp(next))
            })?
        };

        self.install_catalog_table(outcome)
    }

    /// Execute CREATE TABLE using the shared database timestamp authority.
    pub fn execute_create_table_durable<M>(
        &mut self,
        plan: CreateTablePlan,
        transaction_manager: &mut M,
    ) -> Result<ExecutionResult>
    where
        M: TransactionManager + ?Sized,
    {
        let CreateTablePlan {
            table_name,
            columns,
            primary_key_column_ids,
        } = plan;

        let outcome =
            self.catalog
                .create_table(table_name, columns, primary_key_column_ids, || {
                    transaction_manager.allocate_commit_timestamp(Timestamp(0))
                })?;

        self.install_catalog_table(outcome)
    }

    fn install_catalog_table(&mut self, outcome: CatalogCreateOutcome) -> Result<ExecutionResult> {
        let table_id = outcome.schema.id;
        let replay_from_end_lsn = outcome.wal_extent.end_lsn;

        if self.tablets.contains_key(&table_id) {
            let error = self.catalog.stop_for_recovery(format!(
                "durable catalog table {} already has a local tablet",
                table_id.0
            ));

            return Err(error);
        }

        let tablet = Tablet::new(TabletId(table_id.0), table_id).map_err(|source| {
            self.catalog.stop_for_recovery(format!(
                "durable catalog table {} could not create its \
                         local tablet: {}",
                table_id.0, source
            ))
        })?;

        let coordinator =
            SingleNodeCommitCoordinator::with_participant(tablet, self.commit_log.clone())
                .map_err(|source| {
                    self.catalog.stop_for_recovery(format!(
                        "durable catalog table {} could not create its \
                     commit coordinator: {}",
                        table_id.0, source
                    ))
                })?;

        self.tablets.insert(table_id, coordinator);
        self.install_single_tablet_router(table_id)?;

        self.replay_from_end_lsn = self.replay_from_end_lsn.max(replay_from_end_lsn);

        Ok(ExecutionResult::CreatedTable { table_id })
    }

    fn execute_show_tables(&self) -> Result<ExecutionResult> {
        let rows = self
            .schema_snapshot()
            .list_tables()
            .into_iter()
            .take(MAX_MATERIALIZED_RESULT_ROWS + 1)
            .map(|table| Row {
                values: vec![Value::Text(table.name.clone())],
            })
            .collect::<Vec<_>>();

        ensure_result_row_limit(rows.len())?;

        Ok(ExecutionResult::Query(ResultSet {
            columns: vec![ResultColumn {
                name: "table_name".to_string(),
                data_type: DataType::Text,
                nullable: false,
            }],
            rows,
        }))
    }

    fn execute_insert(
        &self,
        plan: InsertPlan,
        transaction: &mut Transaction,
        mut request_context: Option<&mut TabletRequestContext>,
    ) -> Result<ExecutionResult> {
        let InsertPlan {
            table,
            target_columns,
            rows,
        } = plan;

        let schema = self.resolve_table(&table)?;

        for column in &target_columns {
            validate_bound_column(schema.as_ref(), column)?;
        }

        let mut prepared = Vec::with_capacity(rows.len());
        let mut statement_keys = BTreeSet::new();

        // Construct every row and key before touching the transaction buffer.
        // This gives a multi-row INSERT statement an all-or-nothing preparation
        // boundary for malformed rows and duplicate input keys.
        for values in rows {
            let row = materialize_insert_row(schema.as_ref(), &target_columns, values)?;

            let key = row_key_for_constructed_row(schema.as_ref(), &row)?;

            if !statement_keys.insert(key.clone()) {
                return Err(Error::ConstraintViolation(
                    "INSERT statement contains duplicate primary keys".to_string(),
                ));
            }

            prepared.push((key, row));
        }

        // Establish the complete routing destination before performing any
        // duplicate checks. A statement spanning tablets must fail at this
        // boundary even when one of its keys already exists locally.
        let tablet_id = self.single_destination(schema.id, prepared.iter().map(|(key, _)| key))?;

        // Check every destination before buffering any mutation. Since this
        // executor holds exclusive access during the call, a later apply pass
        // cannot observe a different local storage state.
        for (key, _) in &prepared {
            if self
                .point_row(transaction, key, &mut request_context)?
                .is_some()
            {
                return Err(Error::ConstraintViolation(format!(
                    "cannot insert duplicate primary key into table {}",
                    schema.name
                )));
            }
        }

        let affected_rows = prepared.len();

        if self.is_local_compatibility_route(schema.id, tablet_id) {
            let tablet = self.local_tablet_for_route(schema.id, tablet_id)?;
            record_write_set_buffer(
                Instant::now(),
                affected_rows,
                tablet.buffer_batch(
                    transaction,
                    prepared
                        .into_iter()
                        .map(|(key, row)| RowMutation::Put { key, row }),
                ),
            )?;
        } else {
            let mut writes = BTreeMap::new();
            for (key, row) in prepared {
                writes.insert(
                    ragnordb_storage::key::encode_row_key(&key)?,
                    Mutation::Put(encode_row(&row)?),
                );
            }
            record_write_set_buffer(
                Instant::now(),
                affected_rows,
                transaction.buffer_batch(writes),
            )?;
        }

        Ok(ExecutionResult::Mutation {
            operation: DmlOperation::Insert,
            affected_rows,
        })
    }

    fn execute_select(
        &self,
        plan: SelectPlan,
        transaction: &mut Transaction,
        request_context: Option<&mut TabletRequestContext>,
    ) -> Result<ExecutionResult> {
        let SelectPlan {
            table,
            projection,
            filter,
        } = plan;

        let schema = self.resolve_table(&table)?;

        if projection.is_empty() {
            return Err(Error::SchemaMismatch(
                "SELECT plan contains an empty projection".to_string(),
            ));
        }

        for column in &projection {
            validate_bound_column(schema.as_ref(), column)?;
        }

        if let Some(filter) = &filter {
            validate_filter(schema.as_ref(), filter)?;
        }

        let memory = request_context
            .as_deref()
            .map(|context| context.memory.clone());
        let mut rows = Vec::new();
        self.for_each_match(
            transaction,
            schema.as_ref(),
            filter.as_ref(),
            request_context,
            &mut |matched: KeyedRow| {
                ensure_result_row_limit(rows.len() + 1)?;
                let row = project_row(&matched.row, &projection)?;
                charge_row(memory.as_ref(), &matched.key, &row)?;
                rows.push(row);
                Ok(())
            },
        )?;

        let columns = projection
            .into_iter()
            .map(|column| ResultColumn {
                name: column.name,
                data_type: column.data_type,
                nullable: column.nullable,
            })
            .collect();

        Ok(ExecutionResult::Query(ResultSet { columns, rows }))
    }

    fn execute_update(
        &self,
        plan: UpdatePlan,
        transaction: &mut Transaction,
        request_context: Option<&mut TabletRequestContext>,
    ) -> Result<ExecutionResult> {
        let UpdatePlan {
            table,
            assignments,
            filter,
        } = plan;

        let schema = self.resolve_table(&table)?;

        if assignments.is_empty() {
            return Err(Error::InvalidArgument(
                "UPDATE plan contains no assignments".to_string(),
            ));
        }

        validate_filter(schema.as_ref(), &filter)?;

        for assignment in &assignments {
            validate_update_assignment(schema.as_ref(), assignment)?;
        }

        let update_read_started = Instant::now();
        let matching_result =
            self.matching_rows(transaction, schema.as_ref(), Some(&filter), request_context);
        metrics::histogram!("ragnordb_txn_update_read_seconds")
            .record(update_read_started.elapsed().as_secs_f64());
        let matching = matching_result?;

        let mut prepared = Vec::with_capacity(matching.len());

        // Evaluate all assignments for all rows before buffering anything. All
        // right-hand expressions observe the row as it existed before this
        // UPDATE statement, matching SQL simultaneous-assignment semantics.
        for keyed_row in matching {
            let original = keyed_row.row;
            let mut updated = original.clone();

            let evaluated = assignments
                .iter()
                .map(|assignment| evaluate(&assignment.value, &original))
                .collect::<Result<Vec<_>>>()?;

            for (assignment, value) in assignments.iter().zip(evaluated) {
                let column = validate_bound_column(schema.as_ref(), &assignment.column)?;

                validate_constructed_value(column, &value)?;

                updated.values[assignment.column.ordinal] = value;
            }

            validate_constructed_row(schema.as_ref(), &updated)?;

            prepared.push((keyed_row.key, updated));
        }

        let affected_rows = prepared.len();
        if !prepared.is_empty() {
            let tablet_id =
                self.single_destination(schema.id, prepared.iter().map(|(key, _)| key))?;
            let mutations = prepared
                .into_iter()
                .map(|(key, row)| RowMutation::Put { key, row });
            if self.is_local_compatibility_route(schema.id, tablet_id) {
                let tablet = self.local_tablet_for_route(schema.id, tablet_id)?;
                record_write_set_buffer(
                    Instant::now(),
                    affected_rows,
                    tablet.buffer_batch(transaction, mutations),
                )?;
            } else {
                let mut writes = BTreeMap::new();
                for mutation in mutations {
                    let RowMutation::Put { key, row } = mutation else {
                        unreachable!("UPDATE only constructs put mutations")
                    };
                    writes.insert(
                        ragnordb_storage::key::encode_row_key(&key)?,
                        Mutation::Put(encode_row(&row)?),
                    );
                }
                record_write_set_buffer(
                    Instant::now(),
                    affected_rows,
                    transaction.buffer_batch(writes),
                )?;
            }
        }

        Ok(ExecutionResult::Mutation {
            operation: DmlOperation::Update,
            affected_rows,
        })
    }

    fn execute_delete(
        &self,
        plan: DeletePlan,
        transaction: &mut Transaction,
        request_context: Option<&mut TabletRequestContext>,
    ) -> Result<ExecutionResult> {
        let DeletePlan { table, filter } = plan;

        let schema = self.resolve_table(&table)?;

        validate_filter(schema.as_ref(), &filter)?;

        let matching =
            self.matching_rows(transaction, schema.as_ref(), Some(&filter), request_context)?;

        // Matching completes before the atomic buffer operation, so neither a
        // filter error nor a mutation-encoding error can partially apply this
        // statement to the transaction.
        let affected_rows = matching.len();
        if !matching.is_empty() {
            let tablet_id =
                self.single_destination(schema.id, matching.iter().map(|row| &row.key))?;
            let mutations = matching
                .into_iter()
                .map(|keyed_row| RowMutation::Delete { key: keyed_row.key });
            if self.is_local_compatibility_route(schema.id, tablet_id) {
                let tablet = self.local_tablet_for_route(schema.id, tablet_id)?;
                record_write_set_buffer(
                    Instant::now(),
                    affected_rows,
                    tablet.buffer_batch(transaction, mutations),
                )?;
            } else {
                let mut writes = BTreeMap::new();
                for mutation in mutations {
                    let RowMutation::Delete { key } = mutation else {
                        unreachable!("DELETE only constructs delete mutations")
                    };
                    writes.insert(
                        ragnordb_storage::key::encode_row_key(&key)?,
                        Mutation::Delete,
                    );
                }
                record_write_set_buffer(
                    Instant::now(),
                    affected_rows,
                    transaction.buffer_batch(writes),
                )?;
            }
        }

        Ok(ExecutionResult::Mutation {
            operation: DmlOperation::Delete,
            affected_rows,
        })
    }

    fn resolve_table(&self, table: &BoundTableRef) -> Result<Arc<TableSchema>> {
        let schema = self
            .schema_snapshot()
            .table_by_id(table.table_id)
            .ok_or_else(|| {
                Error::SchemaMismatch(format!(
                    "plan references unknown table ID {}",
                    table.table_id.0
                ))
            })?;

        if schema.name != table.name {
            return Err(Error::SchemaMismatch(format!(
                "table ID {} is named {}, but plan expects {}",
                table.table_id.0, schema.name, table.name
            )));
        }

        if schema.schema_version != table.schema_version {
            return Err(Error::SchemaMismatch(format!(
                "table {} is at schema version {}, but plan was \
                 bound against version {}",
                schema.name, schema.schema_version, table.schema_version
            )));
        }

        Ok(schema)
    }

    fn build_metadata_router(
        &self,
        definition: &TableDefinition,
        descriptors: &[TabletDescriptor],
    ) -> Result<TabletRouter> {
        let table_id = TableId(definition.table_id);
        if definition.tablet_count == 0 {
            return Err(Error::CorruptData(format!(
                "metadata table {} declares zero tablets",
                definition.table_id
            )));
        }

        if descriptors.is_empty() {
            return Err(Error::CorruptData(format!(
                "metadata table {} returned no tablet descriptors",
                definition.table_id,
            )));
        }

        let router = TabletRouter::new(table_id, descriptors).map_err(|error| {
            Error::CorruptData(format!(
                "metadata table {} returned an invalid tablet routing map: {}",
                definition.table_id, error
            ))
        })?;

        Ok(router)
    }

    fn install_single_tablet_router(&mut self, table_id: TableId) -> Result<()> {
        let router = TabletRouter::for_single_tablet(table_id, TabletId(table_id.0))?;

        if let Some(existing) = self.tablet_routers.get(&table_id) {
            if existing != &router {
                return Err(Error::CorruptData(format!(
                    "single-tablet compatibility route conflicts with table {} metadata",
                    table_id.0
                )));
            }

            return Ok(());
        }

        self.tablet_routers.insert(table_id, router);
        self.publish_view();
        Ok(())
    }

    fn router_for(&self, table_id: TableId) -> Result<Arc<TabletRouter>> {
        self.routing_snapshot().router(table_id).ok_or_else(|| {
            Error::CorruptData(format!(
                "catalog table {} has no authoritative tablet routing map",
                table_id.0
            ))
        })
    }

    fn route_row_key(&self, row_key: &RowKey) -> Result<TabletId> {
        self.router_for(row_key.table_id)?
            .route_point(&row_key.primary_key_bytes)
    }

    fn local_tablet_id(&self, table_id: TableId) -> Result<TabletId> {
        self.tablets
            .get(&table_id)
            .map(|_| TabletId(table_id.0))
            .ok_or_else(|| {
                Error::CorruptData(format!(
                    "catalog table {} has no local commit coordinator",
                    table_id.0
                ))
            })
    }

    fn local_tablet_for_route(&self, table_id: TableId, tablet_id: TabletId) -> Result<&Tablet> {
        let local_tablet_id = self.local_tablet_id(table_id)?;
        if tablet_id != local_tablet_id {
            return Err(Error::UnsupportedSql(format!(
                "tablet {} for table {} is not installed on this local executor",
                tablet_id.0, table_id.0
            )));
        }

        self.tablets
            .get(&table_id)
            .map(SingleNodeCommitCoordinator::participant)
            .ok_or_else(|| {
                Error::CorruptData(format!(
                    "catalog table {} has no local commit coordinator",
                    table_id.0
                ))
            })
    }

    fn single_destination<'a, I>(&self, table_id: TableId, keys: I) -> Result<TabletId>
    where
        I: IntoIterator<Item = &'a RowKey>,
    {
        let mut destinations = BTreeSet::new();
        for key in keys {
            if key.table_id != table_id {
                return Err(Error::CorruptData(format!(
                    "row key belongs to table {}, expected table {}",
                    key.table_id.0, table_id.0
                )));
            }

            destinations.insert(self.route_row_key(key)?);
        }

        match destinations.len() {
            0 => self.local_tablet_id(table_id),
            1 => Ok(*destinations
                .first()
                .expect("single destination set contains one tablet")),
            _ => Err(Error::UnsupportedSql(
                "one local statement may buffer mutations for only one routed tablet; \
                 distributed transaction coordination is required for a multi-tablet mutation"
                    .to_string(),
            )),
        }
    }

    fn matching_rows(
        &self,
        transaction: &mut Transaction,
        schema: &TableSchema,
        filter: Option<&BoundExpr>,
        request_context: Option<&mut TabletRequestContext>,
    ) -> Result<Vec<KeyedRow>> {
        let memory = request_context
            .as_deref()
            .map(|context| context.memory.clone());
        let mut rows = Vec::new();
        self.for_each_match(
            transaction,
            schema,
            filter,
            request_context,
            &mut |matched: KeyedRow| {
                ensure_result_row_limit(rows.len() + 1)?;
                charge_row(memory.as_ref(), &matched.key, &matched.row)?;
                rows.push(matched);
                Ok(())
            },
        )?;
        Ok(rows)
    }

    fn for_each_match(
        &self,
        transaction: &mut Transaction,
        schema: &TableSchema,
        filter: Option<&BoundExpr>,
        mut request_context: Option<&mut TabletRequestContext>,
        visit: &mut dyn FnMut(KeyedRow) -> Result<()>,
    ) -> Result<()> {
        let mut emit = |key: RowKey, row: Row| -> Result<()> {
            let row = KeyedRow { key, row };
            validate_stored_keyed_row(schema, &row)?;
            if let Some(filter) = filter
                && !expression::evaluate_filter(filter, &row.row)?
            {
                return Ok(());
            }
            visit(row)
        };

        match choose_access_path(schema, filter)? {
            AccessPath::Empty => Ok(()),
            AccessPath::Point(key) => {
                let Some(row) = self.point_row(transaction, &key, &mut request_context)? else {
                    return Ok(());
                };
                if let Some(context) = request_context.as_deref() {
                    context.check_active()?;
                }
                emit(key, row)
            }
            AccessPath::Scan(span) => {
                transaction.record_read_span(transaction_read_span(schema.id, &span)?)?;
                if self.is_local_compatibility_table(schema.id) {
                    self.local_scan_each_row(
                        transaction,
                        schema.id,
                        &span,
                        request_context.as_deref(),
                        &mut emit,
                    )
                } else {
                    self.distributed_scan_each_row(
                        transaction,
                        schema.id,
                        &span,
                        request_context,
                        &mut emit,
                    )
                }
            }
        }
    }

    fn local_scan_each_row(
        &self,
        transaction: &Transaction,
        table_id: TableId,
        span: &ScanSpan,
        request_context: Option<&TabletRequestContext>,
        emit: &mut dyn FnMut(RowKey, Row) -> Result<()>,
    ) -> Result<()> {
        let check_active = || request_context.map_or(Ok(()), TabletRequestContext::check_active);
        let bound = |key: &Option<Vec<u8>>| {
            key.clone().map(|primary_key_bytes| RowKey {
                table_id,
                primary_key_bytes,
            })
        };
        let (start, end) = (bound(&span.start_key), bound(&span.end_key));
        for tablet_id in self.router_for(table_id)?.route_scan() {
            check_active()?;
            let tablet = self.local_tablet_for_route(table_id, tablet_id)?;
            let mut resume_after = None;
            loop {
                check_active()?;
                let page = tablet.scan_page(
                    transaction,
                    start.as_ref(),
                    end.as_ref(),
                    resume_after.as_ref(),
                    TABLET_SCAN_PAGE_ROWS as usize,
                    TABLET_SCAN_PAGE_BYTES as usize,
                )?;
                check_active()?;
                if page.rows.is_empty() && page.has_more {
                    return Err(Error::CorruptData(format!(
                        "tablet {} returned a non-progressing scan page",
                        tablet_id.0
                    )));
                }
                for (key, row) in page.rows {
                    check_active()?;
                    if self.route_row_key(&key)? != tablet_id {
                        return Err(Error::CorruptData(format!(
                            "tablet {} returned row key routed to another tablet for table {}",
                            tablet_id.0, table_id.0
                        )));
                    }
                    resume_after = Some(key.clone());
                    emit(key, row)?;
                }
                if !page.has_more {
                    break;
                }
            }
        }
        Ok(())
    }

    fn local_scan_batch(
        &self,
        transaction: &Transaction,
        table_id: TableId,
        span: &ScanSpan,
        resume_after: Option<&[u8]>,
        max_rows: u32,
        max_bytes: u32,
    ) -> Result<TabletScanBatch> {
        let tablet_id = TabletId(table_id.0);
        let tablet = self.local_tablet_for_route(table_id, tablet_id)?;
        let start = span.start_key.as_ref().map(|key| RowKey {
            table_id,
            primary_key_bytes: key.clone(),
        });
        let end = span.end_key.as_ref().map(|key| RowKey {
            table_id,
            primary_key_bytes: key.clone(),
        });
        let resume = resume_after.map(|key| RowKey {
            table_id,
            primary_key_bytes: key.to_vec(),
        });
        let page = tablet.scan_page(
            transaction,
            start.as_ref(),
            end.as_ref(),
            resume.as_ref(),
            max_rows as usize,
            max_bytes as usize,
        )?;
        let rows = page
            .rows
            .into_iter()
            .map(|(key, row)| {
                Ok(ragnordb_common::rpc_codec::TabletScanRow {
                    key: key.primary_key_bytes,
                    row: encode_row(&row)?,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let next_resume_after = page
            .has_more
            .then(|| rows.last().map(|row| row.key.clone()))
            .flatten();
        Ok(TabletScanBatch {
            rows,
            intents: Vec::new(),
            next_resume_after,
            exhausted: !page.has_more,
        })
    }

    fn distributed_scan_rows(
        &self,
        transaction: &Transaction,
        table_id: TableId,
        logical_span: &ScanSpan,
        context: &mut TabletRequestContext,
    ) -> Result<Vec<(RowKey, Row)>> {
        let gateway = self.tablet_gateway.clone().ok_or_else(|| {
            Error::UnsupportedSql(format!(
                "metadata table {} has no installed tablet gateway",
                table_id.0
            ))
        })?;
        context.check_active()?;
        let initial_routes = gateway.lookup_scan_routes(table_id, logical_span)?;
        context.check_active()?;
        validate_scan_route_cover(logical_span, &initial_routes)?;
        let identical_hash_spans = initial_routes.len() > 1
            && initial_routes
                .iter()
                .all(|route| route.span == *logical_span);
        let mut work = initial_routes
            .into_iter()
            .map(|route| PendingScanFragment {
                route,
                resume_after: None,
                topology_refreshes: 0,
            })
            .collect::<VecDeque<_>>();
        let mut progress = ScanProgress::new(transaction.start_ts(), logical_span.clone());
        let mut committed_rows = BTreeMap::<Vec<u8>, Row>::new();
        let mut resolved_intents = 0usize;

        while let Some(mut pending) = work.pop_front() {
            context.check_active()?;
            let request_id = context.next_read_request_id(pending.route.route.raft_group_id)?;
            let response =
                if self.is_local_compatibility_route(table_id, pending.route.route.tablet_id) {
                    self.local_scan_batch(
                        transaction,
                        table_id,
                        &pending.route.span,
                        pending.resume_after.as_deref(),
                        TABLET_SCAN_PAGE_ROWS,
                        TABLET_SCAN_PAGE_BYTES,
                    )
                } else {
                    gateway.scan_page(
                        &pending.route.route,
                        request_id.clone(),
                        &pending.route.span,
                        pending.resume_after.as_deref(),
                        progress.read_ts,
                        TABLET_SCAN_PAGE_ROWS,
                        TABLET_SCAN_PAGE_BYTES,
                        context.remaining_timeout()?,
                    )
                };

            let batch = match response {
                Ok(batch) => batch,
                Err(Error::StaleTabletEpoch { .. })
                    if pending.topology_refreshes < MAX_SCAN_TOPOLOGY_REFRESHES =>
                {
                    context.check_active()?;
                    let refreshed = gateway
                        .lookup_scan_routes(table_id, &pending.route.span)
                        .map_err(|error| scan_failure(pending.route.route.tablet_id, error))?;
                    context.check_active()?;
                    validate_scan_route_cover(&pending.route.span, &refreshed)
                        .map_err(|error| scan_failure(pending.route.route.tablet_id, error))?;
                    let refreshed = resume_scan_routes(
                        refreshed,
                        pending.resume_after.as_deref(),
                        pending.topology_refreshes + 1,
                    );
                    for route in refreshed.into_iter().rev() {
                        work.push_front(route);
                    }
                    continue;
                }
                Err(error) => {
                    return Err(scan_failure(pending.route.route.tablet_id, error));
                }
            };

            context.check_active()?;
            let validation_request = ragnordb_common::rpc_codec::TabletScanRequest {
                request_id,
                tablet_id: pending.route.route.tablet_id,
                tablet_epoch: pending.route.route.tablet_epoch,
                start_key: pending.route.span.start_key.clone(),
                end_key: pending.route.span.end_key.clone(),
                resume_after: pending.resume_after.clone(),
                read_timestamp: progress.read_ts,
                max_rows: TABLET_SCAN_PAGE_ROWS,
                max_bytes: TABLET_SCAN_PAGE_BYTES,
                intent_only: false,
                rpc_attempt_id: None,
                deadline_remaining_ms: None,
            };
            batch.validate_for(&validation_request).map_err(|error| {
                scan_failure(
                    pending.route.route.tablet_id,
                    Error::CorruptData(error.to_string()),
                )
            })?;
            if !batch.intents.is_empty() {
                resolved_intents = resolved_intents.saturating_add(batch.intents.len());
                if resolved_intents > MAX_FOREGROUND_SCAN_INTENT_RESOLUTIONS {
                    return Err(scan_failure(
                        pending.route.route.tablet_id,
                        Error::TabletUnavailable {
                            reason: "foreground scan exceeded its bounded intent-resolution budget"
                                .to_string(),
                        },
                    ));
                }
                for intent in &batch.intents {
                    let row_key = RowKey {
                        table_id,
                        primary_key_bytes: intent.key.clone(),
                    };
                    let encoded_key = ragnordb_storage::key::encode_row_key(&row_key)?;
                    resolve_foreground_intent(
                        gateway.as_ref(),
                        &row_key,
                        &encoded_key,
                        &intent.lock,
                        context,
                    )
                    .map_err(|error| scan_failure(pending.route.route.tablet_id, error))?;
                }
                // Intent-only responses deliberately carry no cursor. Re-read
                // the same fragment after replicated resolution so newly
                // committed rows cannot be skipped by advancing past a lock.
                work.push_front(pending);
                continue;
            }
            if batch.rows.is_empty() && !batch.exhausted {
                return Err(scan_failure(
                    pending.route.route.tablet_id,
                    Error::CorruptData(
                        "tablet returned a non-progressing distributed scan page".to_string(),
                    ),
                ));
            }

            for scan_row in batch.rows {
                let row_key = RowKey {
                    table_id,
                    primary_key_bytes: scan_row.key,
                };
                let encoded_key = ragnordb_storage::key::encode_row_key(&row_key)?;
                let row = decode_row(&scan_row.row)?;
                charge_row(Some(&context.memory), &row_key, &row)?;
                if committed_rows.insert(encoded_key, row).is_some() {
                    return Err(scan_failure(
                        pending.route.route.tablet_id,
                        Error::CorruptData(
                            "distributed scan returned the same logical row more than once"
                                .to_string(),
                        ),
                    ));
                }
            }

            if batch.exhausted && !identical_hash_spans {
                progress.mark_completed(pending.route.span)?;
            } else {
                if !batch.exhausted {
                    pending.resume_after = batch.next_resume_after;
                    work.push_front(pending);
                }
            }
        }

        if identical_hash_spans {
            progress.mark_completed(logical_span.clone())?;
        }

        if !progress.remaining.is_empty() {
            return Err(Error::CorruptData(
                "distributed scan exhausted its route work with logical spans remaining"
                    .to_string(),
            ));
        }

        // Remote tablet reads contain committed state only. Overlay the
        // transaction's deterministic write set after every required span has
        // succeeded so V1 still publishes an all-or-nothing result while
        // preserving read-your-writes for inserts, updates, and deletes.
        for (encoded_key, mutation) in transaction.write_set() {
            let row_key = decode_row_key(encoded_key)?;
            if row_key.table_id != table_id
                || !span_contains(logical_span, &row_key.primary_key_bytes)
            {
                continue;
            }
            match mutation {
                Mutation::Put(encoded_row) => {
                    committed_rows.insert(encoded_key.clone(), decode_row(encoded_row)?);
                }
                Mutation::Delete => {
                    committed_rows.remove(encoded_key);
                }
            }
        }

        committed_rows
            .into_iter()
            .map(|(encoded_key, row)| decode_row_key(&encoded_key).map(|key| (key, row)))
            .collect()
    }

    fn distributed_scan_each_row(
        &self,
        transaction: &Transaction,
        table_id: TableId,
        logical_span: &ScanSpan,
        request_context: Option<&mut TabletRequestContext>,
        emit: &mut dyn FnMut(RowKey, Row) -> Result<()>,
    ) -> Result<()> {
        let gateway = self.tablet_gateway.clone().ok_or_else(|| {
            Error::UnsupportedSql(format!(
                "metadata table {} has no installed tablet gateway",
                table_id.0
            ))
        })?;
        let request_context = request_context.ok_or_else(|| {
            Error::InvalidArgument("distributed scans require a tablet request context".to_string())
        })?;
        request_context.check_active()?;
        let initial_routes = gateway.lookup_scan_routes(table_id, logical_span)?;
        request_context.check_active()?;
        validate_scan_route_cover(logical_span, &initial_routes)?;
        if initial_routes.len() > 1
            && initial_routes
                .iter()
                .all(|route| route.span == *logical_span)
        {
            for (key, row) in
                self.distributed_scan_rows(transaction, table_id, logical_span, request_context)?
            {
                request_context.check_active()?;
                emit(key, row)?;
            }
            return Ok(());
        }
        let mut overlay = Vec::new();
        for (encoded_key, mutation) in transaction.write_set() {
            let key = decode_row_key(encoded_key)?;
            if key.table_id == table_id && span_contains(logical_span, &key.primary_key_bytes) {
                overlay.push((key, mutation));
            }
        }
        let mut overlay = overlay.into_iter().peekable();
        let mut work = initial_routes
            .into_iter()
            .map(|route| PendingScanFragment {
                route,
                resume_after: None,
                topology_refreshes: 0,
            })
            .collect::<VecDeque<_>>();
        let mut progress = ScanProgress::new(transaction.start_ts(), logical_span.clone());
        let mut last_key = None::<Vec<u8>>;
        let mut resolved_intents = 0usize;

        while let Some(mut pending) = work.pop_front() {
            request_context.check_active()?;
            let request_id =
                request_context.next_read_request_id(pending.route.route.raft_group_id)?;
            let response =
                if self.is_local_compatibility_route(table_id, pending.route.route.tablet_id) {
                    self.local_scan_batch(
                        transaction,
                        table_id,
                        &pending.route.span,
                        pending.resume_after.as_deref(),
                        TABLET_SCAN_PAGE_ROWS,
                        TABLET_SCAN_PAGE_BYTES,
                    )
                } else {
                    gateway.scan_page(
                        &pending.route.route,
                        request_id.clone(),
                        &pending.route.span,
                        pending.resume_after.as_deref(),
                        progress.read_ts,
                        TABLET_SCAN_PAGE_ROWS,
                        TABLET_SCAN_PAGE_BYTES,
                        request_context.remaining_timeout()?,
                    )
                };
            let batch = match response {
                Ok(batch) => batch,
                Err(Error::StaleTabletEpoch { .. })
                    if pending.topology_refreshes < MAX_SCAN_TOPOLOGY_REFRESHES =>
                {
                    request_context.check_active()?;
                    let refreshed = gateway
                        .lookup_scan_routes(table_id, &pending.route.span)
                        .map_err(|error| scan_failure(pending.route.route.tablet_id, error))?;
                    request_context.check_active()?;
                    validate_scan_route_cover(&pending.route.span, &refreshed)
                        .map_err(|error| scan_failure(pending.route.route.tablet_id, error))?;
                    for route in resume_scan_routes(
                        refreshed,
                        pending.resume_after.as_deref(),
                        pending.topology_refreshes + 1,
                    )
                    .into_iter()
                    .rev()
                    {
                        work.push_front(route);
                    }
                    continue;
                }
                Err(error) => return Err(scan_failure(pending.route.route.tablet_id, error)),
            };
            request_context.check_active()?;
            let validation_request = ragnordb_common::rpc_codec::TabletScanRequest {
                request_id,
                tablet_id: pending.route.route.tablet_id,
                tablet_epoch: pending.route.route.tablet_epoch,
                start_key: pending.route.span.start_key.clone(),
                end_key: pending.route.span.end_key.clone(),
                resume_after: pending.resume_after.clone(),
                read_timestamp: progress.read_ts,
                max_rows: TABLET_SCAN_PAGE_ROWS,
                max_bytes: TABLET_SCAN_PAGE_BYTES,
                intent_only: false,
                rpc_attempt_id: None,
                deadline_remaining_ms: None,
            };
            batch.validate_for(&validation_request).map_err(|error| {
                scan_failure(
                    pending.route.route.tablet_id,
                    Error::CorruptData(error.to_string()),
                )
            })?;
            if !batch.intents.is_empty() {
                resolved_intents = resolved_intents.saturating_add(batch.intents.len());
                if resolved_intents > MAX_FOREGROUND_SCAN_INTENT_RESOLUTIONS {
                    return Err(scan_failure(
                        pending.route.route.tablet_id,
                        Error::TabletUnavailable {
                            reason: "foreground scan exceeded its bounded intent-resolution budget"
                                .to_string(),
                        },
                    ));
                }
                for intent in &batch.intents {
                    let row_key = RowKey {
                        table_id,
                        primary_key_bytes: intent.key.clone(),
                    };
                    let encoded_key = ragnordb_storage::key::encode_row_key(&row_key)?;
                    resolve_foreground_intent(
                        gateway.as_ref(),
                        &row_key,
                        &encoded_key,
                        &intent.lock,
                        request_context,
                    )
                    .map_err(|error| scan_failure(pending.route.route.tablet_id, error))?;
                }
                work.push_front(pending);
                continue;
            }
            if batch.rows.is_empty() && !batch.exhausted {
                return Err(scan_failure(
                    pending.route.route.tablet_id,
                    Error::CorruptData(
                        "tablet returned a non-progressing distributed scan page".to_string(),
                    ),
                ));
            }
            for scan_row in &batch.rows {
                request_context.check_active()?;
                if last_key
                    .as_deref()
                    .is_some_and(|last_key| scan_row.key.as_slice() <= last_key)
                {
                    return Err(scan_failure(
                        pending.route.route.tablet_id,
                        Error::CorruptData(
                            "ordered distributed scan returned a duplicate or regressing key"
                                .to_string(),
                        ),
                    ));
                }
                last_key = Some(scan_row.key.clone());
                while let Some((key, mutation)) =
                    overlay.next_if(|(key, _)| key.primary_key_bytes < scan_row.key)
                {
                    emit_pending(key, mutation, emit)?;
                }
                if let Some((key, mutation)) =
                    overlay.next_if(|(key, _)| key.primary_key_bytes == scan_row.key)
                {
                    emit_pending(key, mutation, emit)?;
                    continue;
                }
                let row_key = RowKey {
                    table_id,
                    primary_key_bytes: scan_row.key.clone(),
                };
                emit(row_key, decode_row(&scan_row.row)?)?;
            }
            if batch.exhausted {
                progress.mark_completed(pending.route.span)?;
            } else {
                pending.resume_after = batch.next_resume_after;
                work.push_front(pending);
            }
        }
        if !progress.remaining.is_empty() {
            return Err(Error::CorruptData(
                "streaming distributed scan left logical spans unfinished".to_string(),
            ));
        }
        for (key, mutation) in overlay {
            request_context.check_active()?;
            emit_pending(key, mutation, emit)?;
        }
        Ok(())
    }

    /// Read one row from the local compatibility tablet or the server gateway,
    /// overlaying a transaction's own pending mutation before consulting
    /// committed remote state.
    fn point_row(
        &self,
        transaction: &mut Transaction,
        row_key: &RowKey,
        request_context: &mut Option<&mut TabletRequestContext>,
    ) -> Result<Option<Row>> {
        if let Some(context) = request_context.as_deref_mut() {
            context.check_active()?;
        }
        let encoded_key = ragnordb_storage::key::encode_row_key(row_key)?;
        transaction.record_read(encoded_key.clone())?;
        if let Some(mutation) = transaction.pending_write(&encoded_key) {
            return match mutation {
                Mutation::Put(encoded_row) => decode_row(encoded_row).map(Some),
                Mutation::Delete => Ok(None),
            };
        }

        let tablet_id = self.route_row_key(row_key)?;
        if self.is_local_compatibility_route(row_key.table_id, tablet_id) {
            let row = self
                .local_tablet_for_route(row_key.table_id, tablet_id)?
                .get(transaction, row_key);
            if let Some(context) = request_context.as_deref_mut() {
                context.check_active()?;
            }
            return row;
        }

        let gateway = self.tablet_gateway.clone().ok_or_else(|| {
            Error::UnsupportedSql(format!(
                "tablet {} for table {} is not installed on this SQL gateway",
                tablet_id.0, row_key.table_id.0
            ))
        })?;
        let route = gateway.lookup_tablet_route(row_key.table_id, &row_key.primary_key_bytes)?;
        route
            .validate()
            .map_err(|error| Error::CorruptData(error.to_string()))?;
        if route.tablet_id != tablet_id {
            return Err(Error::CorruptData(format!(
                "gateway route selected tablet {}, but SQL plan selected tablet {}",
                route.tablet_id.0, tablet_id.0
            )));
        }

        let request_context = match request_context {
            Some(context) => &mut **context,
            None => {
                return Err(Error::InvalidArgument(
                    "metadata-routed tablet access requires a request identity".to_string(),
                ));
            }
        };
        let encoded_key = ragnordb_storage::key::encode_row_key(row_key)?;
        for resolution_attempt in 0..=MAX_FOREGROUND_INTENT_RESOLUTIONS {
            let route =
                gateway.lookup_tablet_route(row_key.table_id, &row_key.primary_key_bytes)?;
            route
                .validate()
                .map_err(|error| Error::CorruptData(error.to_string()))?;
            let inspection = gateway.inspect_point(
                &route,
                request_context.next_read_request_id(route.raft_group_id)?,
                row_key.clone(),
                transaction.start_ts(),
                request_context.remaining_timeout()?,
            )?;
            request_context.check_active()?;

            let Some(lock) = inspection.intent else {
                return inspection
                    .visible_row
                    .map(|encoded_row| decode_row(&encoded_row))
                    .transpose();
            };

            if resolution_attempt == MAX_FOREGROUND_INTENT_RESOLUTIONS {
                return Err(Error::TabletUnavailable {
                    reason: format!(
                        "row {} repeatedly acquired a new intent during foreground resolution",
                        lock.txn_id.0
                    ),
                });
            }
            resolve_foreground_intent(
                gateway.as_ref(),
                row_key,
                &encoded_key,
                &lock,
                request_context,
            )?;
        }

        Err(Error::TabletUnavailable {
            reason: "foreground intent resolution exceeded its bounded attempt count".to_string(),
        })
    }
}

const MAX_FOREGROUND_INTENT_RESOLUTIONS: usize = 3;
const MAX_FOREGROUND_SCAN_INTENT_RESOLUTIONS: usize = 256;

fn participant_dispatch_error_to_error(error: ParticipantDispatchError) -> Error {
    match error {
        ParticipantDispatchError::RouteRefreshRequired { reason }
        | ParticipantDispatchError::Unavailable { reason } => Error::TabletUnavailable { reason },
        ParticipantDispatchError::OutcomeUnknown { reason } => {
            Error::RequestOutcomeUnknown { identity: reason }
        }
        ParticipantDispatchError::WriteConflict { reason } => Error::WriteConflict(reason),
        ParticipantDispatchError::Rejected { reason } => Error::ConstraintViolation(reason),
    }
}

fn validate_scan_route_cover(span: &ScanSpan, routes: &[TabletScanRoute]) -> Result<()> {
    if routes.is_empty() {
        return Err(Error::CorruptData(
            "metadata returned no owners for a non-empty logical scan span".to_string(),
        ));
    }

    let mut tablet_ids = BTreeSet::new();
    for route in routes {
        route
            .route
            .validate()
            .map_err(|error| Error::CorruptData(error.to_string()))?;
        route.span.validate()?;
        if !tablet_ids.insert(route.route.tablet_id) {
            return Err(Error::CorruptData(format!(
                "metadata returned tablet {} more than once for one scan span",
                route.route.tablet_id.0
            )));
        }
    }

    // Legacy hash metadata cannot express ordered ownership intervals. Every
    // bucket therefore receives the complete logical span and the executor
    // performs a final ordered merge. Authoritative range metadata instead
    // must form one exact adjacent cover.
    if routes.iter().all(|route| route.span == *span) {
        return Ok(());
    }

    let mut next_start = span.start_key.clone();
    for (index, route) in routes.iter().enumerate() {
        if route.span.start_key != next_start {
            return Err(Error::CorruptData(
                "metadata scan routes contain a gap, overlap, or are out of order".to_string(),
            ));
        }
        if route.span.end_key.is_none() && index + 1 != routes.len() {
            return Err(Error::CorruptData(
                "an unbounded scan fragment was followed by another route".to_string(),
            ));
        }
        next_start = route.span.end_key.clone();
    }
    if next_start != span.end_key {
        return Err(Error::CorruptData(
            "metadata scan routes do not cover the complete requested span".to_string(),
        ));
    }
    Ok(())
}

fn resume_scan_routes(
    routes: Vec<TabletScanRoute>,
    resume_after: Option<&[u8]>,
    topology_refreshes: u32,
) -> Vec<PendingScanFragment> {
    routes
        .into_iter()
        .filter_map(|route| {
            let route_is_finished = resume_after.is_some_and(|resume_after| {
                route
                    .span
                    .end_key
                    .as_deref()
                    .is_some_and(|end_key| end_key <= resume_after)
            });
            if route_is_finished {
                return None;
            }
            let resume_for_route = resume_after
                .filter(|resume_after| {
                    route
                        .span
                        .start_key
                        .as_deref()
                        .is_none_or(|start_key| start_key <= *resume_after)
                })
                .map(ToOwned::to_owned);
            Some(PendingScanFragment {
                route,
                resume_after: resume_for_route,
                topology_refreshes,
            })
        })
        .collect()
}

fn scan_failure(tablet_id: TabletId, error: Error) -> Error {
    if matches!(
        error,
        Error::DistributedScanFailed { .. } | Error::WriteConflict(_)
    ) {
        // A transaction conflict carries restart-transaction semantics and
        // must not be flattened into the scan transport retry contract.
        return error;
    }
    let retryable = error.retry_action() == ragnordb_common::RetryAction::RetrySameRequest;
    Error::DistributedScanFailed {
        tablet_id,
        retryable,
        reason: error.to_string(),
    }
}

fn require_transaction<'a>(
    transaction: Option<&'a mut Transaction>,
    statement: &str,
) -> Result<&'a mut Transaction> {
    transaction.ok_or_else(|| {
        Error::InvalidArgument(format!(
            "{statement} requires an active transaction context"
        ))
    })
}

/// One row and its stable primary-key identity.
#[derive(Debug)]
struct KeyedRow {
    key: RowKey,
    row: Row,
}

fn emit_pending(
    key: RowKey,
    mutation: &Mutation,
    emit: &mut dyn FnMut(RowKey, Row) -> Result<()>,
) -> Result<()> {
    match mutation {
        Mutation::Put(row) => emit(key, decode_row(row)?),
        Mutation::Delete => Ok(()),
    }
}

fn span_contains(span: &ScanSpan, key: &[u8]) -> bool {
    span.start_key.as_deref().is_none_or(|start| start <= key)
        && span.end_key.as_deref().is_none_or(|end| key < end)
}

fn transaction_read_span(table_id: TableId, span: &ScanSpan) -> Result<TransactionReadSpan> {
    let encode = |key: &Option<Vec<u8>>| {
        key.clone()
            .map(|primary_key_bytes| {
                ragnordb_storage::key::encode_row_key(&RowKey {
                    table_id,
                    primary_key_bytes,
                })
            })
            .transpose()
    };
    TransactionReadSpan::new(table_id, encode(&span.start_key)?, encode(&span.end_key)?)
}

#[derive(Debug, PartialEq)]
enum AccessPath {
    Empty,
    Point(RowKey),
    Scan(ScanSpan),
}

fn ensure_result_row_limit(row_count: usize) -> Result<()> {
    if row_count > MAX_MATERIALIZED_RESULT_ROWS {
        return Err(Error::InvalidArgument(format!(
            "query result exceeds the materialized row limit of \
             {MAX_MATERIALIZED_RESULT_ROWS}; add a selective predicate"
        )));
    }

    Ok(())
}

/// Select point lookup only when every primary-key column is constrained by a
/// literal equality in an AND-connected predicate.
fn choose_access_path(schema: &TableSchema, filter: Option<&BoundExpr>) -> Result<AccessPath> {
    let Some(filter) = filter else {
        return Ok(AccessPath::Scan(ScanSpan::unbounded()));
    };

    let primary_key_ids = schema
        .primary_key_column_ids
        .iter()
        .copied()
        .collect::<BTreeSet<_>>();

    let mut equalities = BTreeMap::new();

    if collect_primary_key_equalities(filter, &primary_key_ids, &mut equalities) {
        return Ok(AccessPath::Empty);
    }

    let mut values = Vec::with_capacity(schema.primary_key_column_ids.len());

    for column_id in &schema.primary_key_column_ids {
        let Some(value) = equalities.get(column_id) else {
            return primary_key_scan(schema, filter, values);
        };

        let column = schema.column_by_id(*column_id).ok_or_else(|| {
            Error::SchemaMismatch(format!(
                "table {} references missing primary-key column ID {}",
                schema.name, column_id.0
            ))
        })?;

        if !value_matches_type(value, column.ty) {
            return Err(Error::SchemaMismatch(format!(
                "primary-key predicate for column {} requires {}, found {}",
                column.name,
                data_type_name(column.ty),
                value_type_name(value)
            )));
        }

        values.push(value.clone());
    }

    Ok(AccessPath::Point(make_row_key(schema.id, &values)?))
}

#[derive(Default)]
struct ColumnRange {
    lower: Option<(Value, bool)>,
    upper: Option<(Value, bool)>,
}

impl ColumnRange {
    fn collect(&mut self, expression: &BoundExpr, column: &ColumnSchema) {
        use BoundBinaryOperator::{
            And, GreaterThan, GreaterThanOrEqual, LessThan, LessThanOrEqual,
        };
        let BoundExprKind::Binary {
            left,
            operator,
            right,
        } = &expression.kind
        else {
            return;
        };
        if *operator == And {
            self.collect(left, column);
            self.collect(right, column);
            return;
        }
        let (bound, value, reversed) = match (&left.kind, &right.kind) {
            (BoundExprKind::Column(bound), BoundExprKind::Literal(value)) => (bound, value, false),
            (BoundExprKind::Literal(value), BoundExprKind::Column(bound)) => (bound, value, true),
            _ => return,
        };
        if bound.column_id != column.id
            || *value == Value::Null
            || !value_matches_type(value, column.ty)
        {
            return;
        }
        let (is_lower, inclusive) = match operator {
            GreaterThan => (!reversed, false),
            GreaterThanOrEqual => (!reversed, true),
            LessThan => (reversed, false),
            LessThanOrEqual => (reversed, true),
            _ => return,
        };
        let limit = if is_lower {
            &mut self.lower
        } else {
            &mut self.upper
        };
        let tighter = limit.as_ref().is_none_or(|(current, current_inclusive)| {
            match compare_key_values(value, current) {
                std::cmp::Ordering::Equal => *current_inclusive && !inclusive,
                std::cmp::Ordering::Greater => is_lower,
                std::cmp::Ordering::Less => !is_lower,
            }
        });
        if tighter {
            *limit = Some((value.clone(), inclusive));
        }
    }
}

fn compare_key_values(left: &Value, right: &Value) -> std::cmp::Ordering {
    match (left, right) {
        (Value::Int(left), Value::Int(right)) => left.cmp(right),
        (Value::Text(left), Value::Text(right)) => left.cmp(right),
        (Value::Bool(left), Value::Bool(right)) => left.cmp(right),
        _ => std::cmp::Ordering::Equal,
    }
}

fn next_key_value(value: &Value) -> Option<Value> {
    match value {
        Value::Int(value) => value.checked_add(1).map(Value::Int),
        Value::Text(value) => Some(Value::Text(format!("{value}\0"))),
        Value::Bool(value) => (!value).then_some(Value::Bool(true)),
        Value::Null => None,
    }
}

fn key_after_prefix(prefix: &[Value]) -> Result<Option<Vec<u8>>> {
    for (index, value) in prefix.iter().enumerate().rev() {
        if let Some(next) = next_key_value(value) {
            let mut values = prefix[..index].to_vec();
            values.push(next);
            return ragnordb_storage::key::encode_primary_key(&values).map(Some);
        }
    }
    Ok(None)
}

fn primary_key_scan(
    schema: &TableSchema,
    filter: &BoundExpr,
    prefix: Vec<Value>,
) -> Result<AccessPath> {
    let column_id = schema.primary_key_column_ids[prefix.len()];
    let mut range = ColumnRange::default();
    if let Some(column) = schema.column_by_id(column_id) {
        range.collect(filter, column);
    }
    let extended = |value: &Value| {
        let mut values = prefix.clone();
        values.push(value.clone());
        values
    };
    let encode = |values: &[Value]| ragnordb_storage::key::encode_primary_key(values);

    let start_key = match &range.lower {
        Some((value, true)) => Some(encode(&extended(value))?),
        Some((value, false)) => match next_key_value(value) {
            Some(next) => Some(encode(&extended(&next))?),
            None => return Ok(AccessPath::Empty),
        },
        None if prefix.is_empty() => None,
        None => Some(encode(&prefix)?),
    };
    let end_key = match &range.upper {
        Some((value, false)) => Some(encode(&extended(value))?),
        Some((value, true)) => key_after_prefix(&extended(value))?,
        None => key_after_prefix(&prefix)?,
    };
    if let (Some(start), Some(end)) = (&start_key, &end_key)
        && start >= end
    {
        return Ok(AccessPath::Empty);
    }
    Ok(AccessPath::Scan(ScanSpan::new(start_key, end_key)?))
}

/// Collect safe primary-key equalities.
///
/// Returns `true` when two predicates constrain the same primary-key column to
/// different literals, making the predicate unsatisfiable.
fn collect_primary_key_equalities(
    expression: &BoundExpr,
    primary_key_ids: &BTreeSet<ColumnId>,
    equalities: &mut BTreeMap<ColumnId, Value>,
) -> bool {
    let BoundExprKind::Binary {
        left,
        operator,
        right,
    } = &expression.kind
    else {
        return false;
    };

    if *operator == BoundBinaryOperator::And {
        return collect_primary_key_equalities(left, primary_key_ids, equalities)
            || collect_primary_key_equalities(right, primary_key_ids, equalities);
    }

    if *operator != BoundBinaryOperator::Equal {
        return false;
    }

    let column_and_value = match (&left.kind, &right.kind) {
        (BoundExprKind::Column(column), BoundExprKind::Literal(value))
        | (BoundExprKind::Literal(value), BoundExprKind::Column(column)) => Some((column, value)),

        _ => None,
    };

    let Some((column, value)) = column_and_value else {
        return false;
    };

    if value == &Value::Null || !primary_key_ids.contains(&column.column_id) {
        return false;
    }

    if let Some(existing) = equalities.get(&column.column_id) {
        return existing != value;
    }

    equalities.insert(column.column_id, value.clone());
    false
}

fn materialize_insert_row(
    schema: &TableSchema,
    target_columns: &[BoundColumnRef],
    source_values: Vec<Value>,
) -> Result<Row> {
    if source_values.len() != target_columns.len() {
        return Err(Error::SchemaMismatch(format!(
            "INSERT plan contains {} values for {} target columns",
            source_values.len(),
            target_columns.len()
        )));
    }

    let mut values = vec![Value::Null; schema.columns.len()];
    let mut assigned = BTreeSet::new();

    for (target, value) in target_columns.iter().zip(source_values) {
        let column = validate_bound_column(schema, target)?;

        if !assigned.insert(target.ordinal) {
            return Err(Error::SchemaMismatch(format!(
                "INSERT plan assigns column {} more than once",
                target.name
            )));
        }

        validate_constructed_value(column, &value)?;
        values[target.ordinal] = value;
    }

    let row = Row { values };
    validate_constructed_row(schema, &row)?;

    Ok(row)
}

fn row_key_for_constructed_row(schema: &TableSchema, row: &Row) -> Result<RowKey> {
    let mut values = Vec::with_capacity(schema.primary_key_column_ids.len());

    for column in schema.primary_key_columns()? {
        let ordinal = schema.column_ordinal(column.id).ok_or_else(|| {
            Error::SchemaMismatch(format!(
                "primary-key column {} has no row ordinal",
                column.name
            ))
        })?;

        let value = row.values.get(ordinal).ok_or_else(|| {
            Error::SchemaMismatch(format!(
                "constructed row does not contain primary-key \
                 column {}",
                column.name
            ))
        })?;

        if value == &Value::Null {
            return Err(Error::ConstraintViolation(format!(
                "primary-key column {} cannot be NULL",
                column.name
            )));
        }

        values.push(value.clone());
    }

    make_row_key(schema.id, &values)
}

fn project_row(row: &Row, projection: &[BoundColumnRef]) -> Result<Row> {
    let values = projection
        .iter()
        .map(|column| {
            row.values.get(column.ordinal).cloned().ok_or_else(|| {
                Error::CorruptData(format!(
                    "stored row has no ordinal {} for projected \
                         column {}",
                    column.ordinal, column.name
                ))
            })
        })
        .collect::<Result<Vec<_>>>()?;

    Ok(Row { values })
}

fn validate_update_assignment(
    schema: &TableSchema,
    assignment: &UpdateAssignmentPlan,
) -> Result<()> {
    validate_bound_column(schema, &assignment.column)?;

    if schema
        .primary_key_column_ids
        .contains(&assignment.column.column_id)
    {
        return Err(Error::ConstraintViolation(format!(
            "updating primary-key column {} is not supported",
            assignment.column.name
        )));
    }

    validate_expression_columns(schema, &assignment.value)
}

fn validate_filter(schema: &TableSchema, filter: &BoundExpr) -> Result<()> {
    if filter.data_type != ExpressionType::Bool {
        return Err(Error::SchemaMismatch(format!(
            "WHERE expression must return BOOL, found {}",
            filter.data_type
        )));
    }

    validate_expression_columns(schema, filter)
}

fn validate_expression_columns(schema: &TableSchema, expression: &BoundExpr) -> Result<()> {
    match &expression.kind {
        BoundExprKind::Column(column) => {
            validate_bound_column(schema, column)?;
        }

        BoundExprKind::Literal(_) => {}

        BoundExprKind::Unary { expression, .. } | BoundExprKind::IsNull { expression, .. } => {
            validate_expression_columns(schema, expression)?;
        }

        BoundExprKind::Binary { left, right, .. } => {
            validate_expression_columns(schema, left)?;
            validate_expression_columns(schema, right)?;
        }
    }

    Ok(())
}

fn validate_bound_column<'a>(
    schema: &'a TableSchema,
    column: &BoundColumnRef,
) -> Result<&'a ColumnSchema> {
    if column.table_id != schema.id {
        return Err(Error::SchemaMismatch(format!(
            "column {} belongs to table {}, but plan targets table {}",
            column.name, column.table_id.0, schema.id.0
        )));
    }

    let actual = schema.columns.get(column.ordinal).ok_or_else(|| {
        Error::SchemaMismatch(format!(
            "column {} uses invalid row ordinal {}",
            column.name, column.ordinal
        ))
    })?;

    if actual.id != column.column_id
        || actual.name != column.name
        || actual.ty != column.data_type
        || actual.nullable != column.nullable
    {
        return Err(Error::SchemaMismatch(format!(
            "bound metadata for column {} no longer matches schema \
             version {}",
            column.name, schema.schema_version
        )));
    }

    Ok(actual)
}

fn validate_constructed_row(schema: &TableSchema, row: &Row) -> Result<()> {
    if row.values.len() != schema.columns.len() {
        return Err(Error::SchemaMismatch(format!(
            "constructed row for table {} has {} values, expected {}",
            schema.name,
            row.values.len(),
            schema.columns.len()
        )));
    }

    for (column, value) in schema.columns.iter().zip(&row.values) {
        validate_constructed_value(column, value)?;
    }

    Ok(())
}

fn validate_constructed_value(column: &ColumnSchema, value: &Value) -> Result<()> {
    if value == &Value::Null {
        if column.nullable {
            return Ok(());
        }

        return Err(Error::ConstraintViolation(format!(
            "column {} cannot contain NULL",
            column.name
        )));
    }

    if !value_matches_type(value, column.ty) {
        return Err(Error::SchemaMismatch(format!(
            "column {} requires {}, found {}",
            column.name,
            data_type_name(column.ty),
            value_type_name(value)
        )));
    }

    Ok(())
}

fn validate_stored_keyed_row(schema: &TableSchema, keyed_row: &KeyedRow) -> Result<()> {
    validate_stored_row(schema, &keyed_row.row)?;

    let expected_key = stored_row_key(schema, &keyed_row.row)?;

    if expected_key != keyed_row.key {
        return Err(Error::CorruptData(format!(
            "stored row primary key does not match its tablet key \
             in table {}",
            schema.name
        )));
    }

    Ok(())
}

fn validate_stored_row(schema: &TableSchema, row: &Row) -> Result<()> {
    if row.values.len() != schema.columns.len() {
        return Err(Error::CorruptData(format!(
            "stored row for table {} has {} values, expected {}",
            schema.name,
            row.values.len(),
            schema.columns.len()
        )));
    }

    for (column, value) in schema.columns.iter().zip(&row.values) {
        if value == &Value::Null {
            if !column.nullable {
                return Err(Error::CorruptData(format!(
                    "stored row contains NULL in non-nullable \
                     column {}",
                    column.name
                )));
            }

            continue;
        }

        if !value_matches_type(value, column.ty) {
            return Err(Error::CorruptData(format!(
                "stored column {} contains {}, expected {}",
                column.name,
                value_type_name(value),
                data_type_name(column.ty)
            )));
        }
    }

    Ok(())
}

fn stored_row_key(schema: &TableSchema, row: &Row) -> Result<RowKey> {
    let mut values = Vec::with_capacity(schema.primary_key_column_ids.len());

    for column in schema.primary_key_columns()? {
        let ordinal = schema.column_ordinal(column.id).ok_or_else(|| {
            Error::CorruptData(format!(
                "primary-key column {} has no row ordinal",
                column.name
            ))
        })?;

        let value = row.values.get(ordinal).ok_or_else(|| {
            Error::CorruptData(format!(
                "stored row does not contain primary-key column {}",
                column.name
            ))
        })?;

        if value == &Value::Null {
            return Err(Error::CorruptData(format!(
                "stored primary-key column {} contains NULL",
                column.name
            )));
        }

        values.push(value.clone());
    }

    make_row_key(schema.id, &values).map_err(|error| {
        Error::CorruptData(format!("stored row has an invalid primary key: {error}"))
    })
}

fn value_matches_type(value: &Value, data_type: DataType) -> bool {
    matches!(
        (value, data_type),
        (Value::Int(_), DataType::Int)
            | (Value::Text(_), DataType::Text)
            | (Value::Bool(_), DataType::Bool)
    )
}

fn value_type_name(value: &Value) -> &'static str {
    match value {
        Value::Int(_) => "INT",
        Value::Text(_) => "TEXT",
        Value::Bool(_) => "BOOL",
        Value::Null => "NULL",
    }
}

fn data_type_name(data_type: DataType) -> &'static str {
    match data_type {
        DataType::Int => "INT",
        DataType::Text => "TEXT",
        DataType::Bool => "BOOL",
    }
}

/// Records the cost and successful mutation count at the transaction write-set
/// boundary shared by local and routed statement execution.
fn record_write_set_buffer<T>(
    started_at: Instant,
    mutation_count: usize,
    result: Result<T>,
) -> Result<T> {
    metrics::histogram!("ragnordb_txn_write_set_buffer_seconds")
        .record(started_at.elapsed().as_secs_f64());
    if result.is_ok() {
        metrics::counter!("ragnordb_txn_write_set_mutations_total")
            .increment(mutation_count as u64);
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use ragnordb_common::{
        catalog_codec::{ColumnDefinition, TableDefinition},
        command_codec::{CachedTabletCommandResult, TabletCommand},
        ids::{NodeId, RaftGroupId, ReplicaId, RequestId, TxnId},
        metadata_codec::PartitionSpec,
        rpc_codec::{ReplicaRoute, TabletRoute, TabletScanRow},
    };
    use ragnordb_sql::{analyze, parse_one, plan};
    use ragnordb_tablet::command::TabletCommandApplyResult;
    use ragnordb_txn::{LocalTransactionManager, TransactionFootprintPolicy, TransactionManager};

    #[test]
    fn root_identity_reset_does_not_restart_statement_deadline() {
        let mut context = TabletRequestContext::new_with_session_epoch(91, 4).unwrap();
        let cancelled = Arc::new(AtomicBool::new(false));
        let deadline = Instant::now() + Duration::from_secs(5);

        context
            .set_statement_deadline(deadline, cancelled, 5_000)
            .unwrap();
        context
            .reset_for_root_request_with_ack(91, 4, 37, Some(36))
            .unwrap();

        assert_eq!(context.deadline, deadline);
        assert_eq!(context.configured_timeout_ms, 5_000);
    }

    #[test]
    fn cancelled_request_context_rejects_further_foreground_work() {
        let mut context = TabletRequestContext::new(91).unwrap();
        let cancelled = Arc::new(AtomicBool::new(false));

        context
            .set_statement_deadline(
                Instant::now() + Duration::from_secs(5),
                Arc::clone(&cancelled),
                5_000,
            )
            .unwrap();

        assert!(context.remaining_timeout().is_ok());
        cancelled.store(true, Ordering::Release);

        assert!(matches!(
            context.remaining_timeout(),
            Err(Error::ProposalUnavailable { .. })
        ));
    }

    #[test]
    fn unsafe_gc_lease_fences_history_work_but_keeps_cleanup_available() {
        let mut context = TabletRequestContext::new(91).unwrap();
        let lease_healthy = Arc::new(AtomicBool::new(true));
        let lease_deadline = Arc::new(AtomicU64::new(wall_clock_millis() + 60_000));
        context.set_gc_protection_lease_health(
            Some(Arc::clone(&lease_healthy)),
            Some(Arc::clone(&lease_deadline)),
            0,
            true,
        );

        assert!(context.remaining_timeout().is_ok());
        lease_healthy.store(false, Ordering::Release);

        assert!(matches!(
            context.remaining_timeout(),
            Err(Error::ProposalUnavailable { reason })
                if reason.contains("history protection lease")
        ));

        context.set_gc_protection_lease_health(Some(lease_healthy), Some(lease_deadline), 0, false);
        assert!(context.remaining_timeout().is_ok());
    }

    /// Realistic bug caught: after process suspension, the renewal task and
    /// health bit may still look successful even though the replicated lease
    /// expired while the process was stopped.
    #[test]
    fn resumed_request_context_rejects_a_passively_expired_gc_lease() {
        let mut context = TabletRequestContext::new(91).unwrap();
        let lease_healthy = Arc::new(AtomicBool::new(true));
        let lease_deadline = Arc::new(AtomicU64::new(wall_clock_millis() + 60_000));
        context.set_gc_protection_lease_health(
            Some(lease_healthy),
            Some(Arc::clone(&lease_deadline)),
            0,
            true,
        );
        assert!(context.remaining_timeout().is_ok());

        // Model a scheduler pause that resumes after the shared wall-clock
        // deadline without relying on a sleep or changing the process clock.
        lease_deadline.store(wall_clock_millis().saturating_sub(1), Ordering::Release);

        assert!(matches!(
            context.remaining_timeout(),
            Err(Error::ProposalUnavailable { reason })
                if reason.contains("expired")
        ));
    }

    #[test]
    fn foreground_rpc_budget_ends_before_the_skew_adjusted_lease_deadline() {
        let mut context = TabletRequestContext::new(91).unwrap();
        let lease_healthy = Arc::new(AtomicBool::new(true));
        let lease_deadline = Arc::new(AtomicU64::new(wall_clock_millis() + 10_000));
        context.set_gc_protection_lease_health(
            Some(lease_healthy),
            Some(lease_deadline),
            2_000,
            true,
        );

        let remaining = context.remaining_timeout().unwrap();
        assert!(remaining <= Duration::from_secs(8));
    }

    #[test]
    fn statement_remaining_budget_only_decreases() {
        let mut context = TabletRequestContext::new(91).unwrap();

        context
            .set_statement_deadline(
                Instant::now() + Duration::from_secs(5),
                Arc::new(AtomicBool::new(false)),
                5_000,
            )
            .unwrap();

        let first = context.remaining_timeout().unwrap();
        std::thread::sleep(Duration::from_millis(5));
        let second = context.remaining_timeout().unwrap();

        assert!(second < first);
    }

    #[test]
    fn ddl_publishes_coherent_schema_and_routing_snapshots() {
        let mut executor = LocalExecutor::new();
        let before = executor.published_view();
        let parsed = parse_one("CREATE TABLE users (id INT PRIMARY KEY, name TEXT)").unwrap();
        let plan = plan(analyze(&parsed, executor.catalog()).unwrap());

        executor.execute(plan, None).unwrap();

        let after = executor.published_view();
        assert!(after.generation() > before.generation());
        assert_eq!(after.schema().generation(), after.generation());
        assert_eq!(after.routing().generation(), after.generation());
        assert!(after.schema().table_by_name("users").is_some());
        assert!(after.routing().router(TableId(1)).is_some());
        assert!(before.schema().table_by_name("users").is_none());
    }

    struct StaticMetadata {
        definition: TableDefinition,
        descriptor: TabletDescriptor,
    }

    struct RefreshingMetadata {
        definition: TableDefinition,
        descriptors: Mutex<Vec<TabletDescriptor>>,
    }

    impl MetadataTableCreator for StaticMetadata {
        fn create_table(
            &self,
            _request: CreateTableRequest,
            _request_id: RequestId,
            _timeout: Duration,
        ) -> Result<TableDefinition> {
            Err(Error::NotImplemented("static test metadata is read-only"))
        }

        fn table_descriptors(&self, table_id: TableId) -> Result<Vec<TabletDescriptor>> {
            if table_id != TableId(self.definition.table_id) {
                return Err(Error::SchemaMismatch("unknown test table".to_string()));
            }
            Ok(vec![self.descriptor.clone()])
        }

        fn list_tables(&self) -> Vec<TableDefinition> {
            vec![self.definition.clone()]
        }
    }

    impl MetadataTableCreator for RefreshingMetadata {
        fn create_table(
            &self,
            _request: CreateTableRequest,
            _request_id: RequestId,
            _timeout: Duration,
        ) -> Result<TableDefinition> {
            Err(Error::NotImplemented(
                "refreshing test metadata is read-only",
            ))
        }

        fn table_descriptors(&self, table_id: TableId) -> Result<Vec<TabletDescriptor>> {
            if table_id != TableId(self.definition.table_id) {
                return Err(Error::SchemaMismatch("unknown test table".to_string()));
            }
            Ok(self.descriptors.lock().unwrap().clone())
        }

        fn list_tables(&self) -> Vec<TableDefinition> {
            vec![self.definition.clone()]
        }
    }

    struct RecordingGateway {
        route: TabletRoute,
        row_key: Vec<u8>,
        row: Vec<u8>,
        read_requests: Mutex<Vec<RequestId>>,
        commands: Mutex<Vec<(RequestId, TabletCommand)>>,
        unknown_outcome_once: Mutex<bool>,
        outcome_queries: Mutex<Vec<LogicalCommandId>>,
    }

    struct RecordingScanGateway {
        routes: Vec<TabletScanRoute>,
        rows: BTreeMap<TabletId, TabletScanRow>,
        failed_tablet: Option<TabletId>,
        stale_tablet_once: Mutex<Option<TabletId>>,
        replacement_routes: Mutex<Option<Vec<TabletScanRoute>>>,
        read_timestamps: Mutex<Vec<Timestamp>>,
        scan_tablets: Mutex<Vec<TabletId>>,
    }

    struct MovingRouteGateway {
        route: Mutex<TabletRoute>,
    }

    impl TabletGateway for MovingRouteGateway {
        fn lookup_tablet_route(&self, _table_id: TableId, _key: &[u8]) -> Result<TabletRoute> {
            Ok(self.route.lock().unwrap().clone())
        }

        fn read_point(
            &self,
            _route: &TabletRoute,
            _request_id: RequestId,
            _row_key: RowKey,
            _read_timestamp: Timestamp,
            _timeout: Duration,
        ) -> Result<Option<Vec<u8>>> {
            Ok(None)
        }

        fn submit_command(
            &self,
            _route: &TabletRoute,
            _request_id: RequestId,
            _command: TabletCommand,
            _timeout: Duration,
        ) -> Result<TabletCommandApplyOutcome> {
            Ok(TabletCommandApplyOutcome {
                result: TabletCommandApplyResult::SingleShardCommit,
                deduplicated: false,
                read_floor: ragnordb_common::ids::Timestamp(0),
            })
        }
    }

    impl TabletGateway for RecordingScanGateway {
        fn lookup_tablet_route(&self, _table_id: TableId, _key: &[u8]) -> Result<TabletRoute> {
            Err(Error::NotImplemented(
                "point reads are unused by this scan test",
            ))
        }

        fn read_point(
            &self,
            _route: &TabletRoute,
            _request_id: RequestId,
            _row_key: RowKey,
            _read_timestamp: Timestamp,
            _timeout: Duration,
        ) -> Result<Option<Vec<u8>>> {
            Err(Error::NotImplemented(
                "point reads are unused by this scan test",
            ))
        }

        fn lookup_scan_routes(
            &self,
            _table_id: TableId,
            span: &ScanSpan,
        ) -> Result<Vec<TabletScanRoute>> {
            let replacement_active = self.stale_tablet_once.lock().unwrap().is_none();
            let routes = replacement_active
                .then(|| self.replacement_routes.lock().unwrap().clone())
                .flatten()
                .unwrap_or_else(|| self.routes.clone());
            Ok(routes
                .into_iter()
                .filter(|route| {
                    span.end_key.as_ref().is_none_or(|end| {
                        route
                            .span
                            .start_key
                            .as_ref()
                            .is_none_or(|start| start < end)
                    }) && span.start_key.as_ref().is_none_or(|start| {
                        route.span.end_key.as_ref().is_none_or(|end| end > start)
                    })
                })
                .map(|mut route| {
                    let owned = &mut route.span;
                    owned.start_key = owned.start_key.take().max(span.start_key.clone());
                    owned.end_key = [owned.end_key.take(), span.end_key.clone()]
                        .into_iter()
                        .flatten()
                        .min();
                    route
                })
                .collect())
        }

        fn scan_page(
            &self,
            route: &TabletRoute,
            _request_id: RequestId,
            span: &ScanSpan,
            resume_after: Option<&[u8]>,
            read_timestamp: Timestamp,
            _max_rows: u32,
            _max_bytes: u32,
            _timeout: Duration,
        ) -> Result<TabletScanBatch> {
            self.read_timestamps.lock().unwrap().push(read_timestamp);
            self.scan_tablets.lock().unwrap().push(route.tablet_id);
            if self.failed_tablet == Some(route.tablet_id) {
                return Err(Error::TabletUnavailable {
                    reason: "test tablet remains unavailable".to_string(),
                });
            }
            let stale_once = self
                .stale_tablet_once
                .lock()
                .unwrap()
                .is_some_and(|tablet| tablet == route.tablet_id);
            if stale_once && resume_after.is_some() {
                self.stale_tablet_once.lock().unwrap().take();
                return Err(Error::StaleTabletEpoch {
                    current_epoch: route.tablet_epoch + 1,
                    expected_epoch: route.tablet_epoch,
                });
            }
            let rows = if resume_after.is_none() {
                self.rows
                    .get(&route.tablet_id)
                    .filter(|row| span_contains(span, &row.key))
                    .cloned()
                    .into_iter()
                    .collect()
            } else {
                Vec::new()
            };
            Ok(if stale_once {
                let next_resume_after = rows.last().map(|row| row.key.clone());
                TabletScanBatch {
                    rows,
                    intents: Vec::new(),
                    next_resume_after,
                    exhausted: false,
                }
            } else {
                TabletScanBatch {
                    rows,
                    intents: Vec::new(),
                    next_resume_after: None,
                    exhausted: true,
                }
            })
        }

        fn submit_command(
            &self,
            _route: &TabletRoute,
            _request_id: RequestId,
            _command: TabletCommand,
            _timeout: Duration,
        ) -> Result<TabletCommandApplyOutcome> {
            Err(Error::NotImplemented(
                "commands are unused by this scan test",
            ))
        }
    }

    impl TabletGateway for RecordingGateway {
        fn lookup_tablet_route(&self, _table_id: TableId, _key: &[u8]) -> Result<TabletRoute> {
            Ok(self.route.clone())
        }

        fn read_point(
            &self,
            _route: &TabletRoute,
            request_id: RequestId,
            row_key: RowKey,
            _read_timestamp: Timestamp,
            _timeout: Duration,
        ) -> Result<Option<Vec<u8>>> {
            self.read_requests.lock().unwrap().push(request_id);
            let encoded = ragnordb_storage::key::encode_row_key(&row_key)?;
            Ok((encoded == self.row_key).then(|| self.row.clone()))
        }

        fn submit_command(
            &self,
            _route: &TabletRoute,
            request_id: RequestId,
            command: TabletCommand,
            _timeout: Duration,
        ) -> Result<TabletCommandApplyOutcome> {
            self.commands.lock().unwrap().push((request_id, command));
            Ok(TabletCommandApplyOutcome {
                result: TabletCommandApplyResult::SingleShardCommit,
                deduplicated: false,
                read_floor: ragnordb_common::ids::Timestamp(0),
            })
        }

        fn submit_command_with_identity_and_ack(
            &self,
            route: &TabletRoute,
            request_id: RequestId,
            _logical_command_id: LogicalCommandId,
            _acknowledged_through: Option<u64>,
            command: TabletCommand,
            timeout: Duration,
        ) -> Result<TabletCommandApplyOutcome> {
            let mut unknown_outcome_once = self.unknown_outcome_once.lock().unwrap();
            if *unknown_outcome_once {
                *unknown_outcome_once = false;
                return Err(Error::RequestOutcomeUnknown {
                    identity: "recording-gateway-test-command".to_string(),
                });
            }
            drop(unknown_outcome_once);
            self.submit_command(route, request_id, command, timeout)
        }

        fn query_original_outcome(
            &self,
            _route: &TabletRoute,
            _request_id: RequestId,
            logical_command_id: LogicalCommandId,
            _timeout: Duration,
        ) -> Result<Option<CachedTabletCommandOutcome>> {
            self.outcome_queries
                .lock()
                .unwrap()
                .push(logical_command_id);
            Ok(Some(CachedTabletCommandOutcome::Applied(
                CachedTabletCommandResult::SingleShardCommit,
            )))
        }
    }

    fn tablet_route(tablet_id: TabletId, raft_group_id: RaftGroupId) -> TabletRoute {
        TabletRoute {
            raft_group_id,
            tablet_id,
            tablet_epoch: 1,
            leader_replica_id: ReplicaId(1),
            replicas: vec![ReplicaRoute {
                replica_id: ReplicaId(1),
                node_id: NodeId(1),
            }]
            .into(),
        }
    }

    #[test]
    fn participant_owner_move_after_pending_fails_closed_before_dispatch() {
        let table_id = TableId(42);
        let key = ragnordb_storage::key::encode_row_key(
            &make_row_key(table_id, &[Value::Int(5)]).unwrap(),
        )
        .unwrap();
        let old_route = tablet_route(TabletId(142), RaftGroupId(242));
        let new_route = tablet_route(TabletId(143), RaftGroupId(243));
        let gateway: SharedTabletGateway = Arc::new(MovingRouteGateway {
            route: Mutex::new(new_route),
        });
        let mut transaction = Transaction::new(TxnId(700), Timestamp(10)).unwrap();
        transaction
            .buffer_put(
                key.clone(),
                encode_row(&Row {
                    values: vec![Value::Int(5), Value::Text("five".to_string())],
                })
                .unwrap(),
            )
            .unwrap();
        let mut coordinator = DistributedTransactionCoordinator::new(
            transaction,
            ClientRequestId {
                client_id: 700,
                session_epoch: 1,
                request_sequence: 1,
            },
            key.clone(),
        )
        .unwrap();
        let old_participant = participant_route(&old_route).unwrap();
        coordinator
            .set_participant_route(key.clone(), old_participant)
            .unwrap();
        coordinator.set_status_route(old_participant).unwrap();
        let plan = coordinator
            .participant_command_plan(ParticipantCommandPhase::Prewrite, &key)
            .unwrap();
        let request_context = TabletRequestContext::new(700).unwrap();
        let dispatcher = GatewayTransactionDispatcher::new(gateway, &request_context, true);

        let error = dispatcher.tablet_route_for_plan(&plan).unwrap_err();

        assert!(matches!(
            error,
            ParticipantDispatchError::Unavailable { .. }
        ));
        assert!(
            dispatcher
                .owner_change_after_pending
                .load(Ordering::Acquire)
        );
    }

    fn remote_executor() -> (LocalExecutor, Arc<RecordingGateway>, RowKey) {
        let table_id = TableId(42);
        let tablet_id = TabletId(142);
        let row_key = RowKey {
            table_id,
            primary_key_bytes: make_row_key(table_id, &[Value::Int(7)])
                .unwrap()
                .primary_key_bytes,
        };
        let descriptor = TabletDescriptor {
            tablet_id,
            table_id,
            raft_group_id: RaftGroupId(242),
            tablet_epoch: 1,
            partition: PartitionSpec::Hash {
                bucket: 0,
                bucket_count: 1,
            },
        };
        let definition = TableDefinition {
            table_id: table_id.0,
            name: "remote_users".to_string(),
            columns: vec![
                ColumnDefinition {
                    column_id: ColumnId(1),
                    name: "id".to_string(),
                    ty: DataType::Int,
                    nullable: false,
                },
                ColumnDefinition {
                    column_id: ColumnId(2),
                    name: "name".to_string(),
                    ty: DataType::Text,
                    nullable: false,
                },
            ],
            primary_key_column_ids: vec![ColumnId(1)],
            schema_version: 1,
            tablet_count: 1,
        };
        let route = TabletRoute {
            raft_group_id: descriptor.raft_group_id,
            tablet_id,
            tablet_epoch: descriptor.tablet_epoch,
            leader_replica_id: ReplicaId(1),
            replicas: vec![ReplicaRoute {
                replica_id: ReplicaId(1),
                node_id: NodeId(9),
            }]
            .into(),
        };
        let row = Row {
            values: vec![Value::Int(7), Value::Text("alice".to_string())],
        };
        let gateway = Arc::new(RecordingGateway {
            route,
            row_key: ragnordb_storage::key::encode_row_key(&row_key).unwrap(),
            row: encode_row(&row).unwrap(),
            read_requests: Mutex::new(Vec::new()),
            commands: Mutex::new(Vec::new()),
            unknown_outcome_once: Mutex::new(false),
            outcome_queries: Mutex::new(Vec::new()),
        });
        let mut executor = LocalExecutor::new();
        executor.replace_metadata_table_creator(Arc::new(StaticMetadata {
            definition,
            descriptor,
        }));
        executor.refresh_metadata_catalog().unwrap();
        executor.replace_tablet_gateway(gateway.clone());
        (executor, gateway, row_key)
    }

    #[test]
    fn oversized_participant_command_is_rejected_before_any_proposal() {
        // This catches partial transaction durability when a later participant
        // command exceeds its serialized size cap after the primary was sent.
        let (executor, gateway, row_key) = remote_executor();
        let key = ragnordb_storage::key::encode_row_key(&row_key).unwrap();
        let row = encode_row(&Row {
            values: vec![Value::Int(7), Value::Text("command-size-check".to_string())],
        })
        .unwrap();
        let mut transaction = Transaction::new_with_policy(
            TxnId(701),
            Timestamp(10),
            TransactionFootprintPolicy {
                max_participant_command_bytes: 1,
                ..TransactionFootprintPolicy::default()
            },
        )
        .unwrap();
        transaction.buffer_put(key, row).unwrap();
        let request_context = TabletRequestContext::new(701).unwrap();

        let error = executor
            .prepare_distributed_transaction(transaction, &request_context)
            .unwrap_err();

        assert!(matches!(error, Error::InvalidArgument(_)));
        assert!(gateway.commands.lock().unwrap().is_empty());
    }

    fn remote_scan_executor(
        failed_tablet: Option<TabletId>,
    ) -> (LocalExecutor, Arc<RecordingScanGateway>) {
        let table_id = TableId(52);
        let first_key = make_row_key(table_id, &[Value::Int(1)]).unwrap();
        let second_key = make_row_key(table_id, &[Value::Int(2)]).unwrap();
        let boundary = second_key.primary_key_bytes.clone();
        let descriptors = vec![
            TabletDescriptor {
                tablet_id: TabletId(152),
                table_id,
                raft_group_id: RaftGroupId(252),
                tablet_epoch: 1,
                partition: PartitionSpec::Range {
                    start_key: Vec::new(),
                    end_key: boundary.clone(),
                },
            },
            TabletDescriptor {
                tablet_id: TabletId(153),
                table_id,
                raft_group_id: RaftGroupId(253),
                tablet_epoch: 1,
                partition: PartitionSpec::Range {
                    start_key: boundary.clone(),
                    end_key: Vec::new(),
                },
            },
        ];
        let definition = TableDefinition {
            table_id: table_id.0,
            name: "remote_scan".to_string(),
            columns: vec![
                ColumnDefinition {
                    column_id: ColumnId(1),
                    name: "id".to_string(),
                    ty: DataType::Int,
                    nullable: false,
                },
                ColumnDefinition {
                    column_id: ColumnId(2),
                    name: "name".to_string(),
                    ty: DataType::Text,
                    nullable: false,
                },
            ],
            primary_key_column_ids: vec![ColumnId(1)],
            schema_version: 1,
            tablet_count: 1,
        };
        let routes = descriptors
            .iter()
            .map(|descriptor| TabletScanRoute {
                route: TabletRoute {
                    raft_group_id: descriptor.raft_group_id,
                    tablet_id: descriptor.tablet_id,
                    tablet_epoch: descriptor.tablet_epoch,
                    leader_replica_id: ReplicaId(1),
                    replicas: vec![ReplicaRoute {
                        replica_id: ReplicaId(1),
                        node_id: NodeId(9),
                    }]
                    .into(),
                },
                span: match &descriptor.partition {
                    PartitionSpec::Range { start_key, end_key } => ScanSpan::new(
                        (!start_key.is_empty()).then(|| start_key.clone()),
                        (!end_key.is_empty()).then(|| end_key.clone()),
                    )
                    .unwrap(),
                    PartitionSpec::Hash { .. } => unreachable!(),
                },
            })
            .collect::<Vec<_>>();
        let rows = BTreeMap::from([
            (
                TabletId(152),
                TabletScanRow {
                    key: first_key.primary_key_bytes,
                    row: encode_row(&Row {
                        values: vec![Value::Int(1), Value::Text("first".to_string())],
                    })
                    .unwrap(),
                },
            ),
            (
                TabletId(153),
                TabletScanRow {
                    key: second_key.primary_key_bytes,
                    row: encode_row(&Row {
                        values: vec![Value::Int(2), Value::Text("second".to_string())],
                    })
                    .unwrap(),
                },
            ),
            (
                TabletId(154),
                TabletScanRow {
                    key: make_row_key(table_id, &[Value::Int(1)])
                        .unwrap()
                        .primary_key_bytes,
                    row: encode_row(&Row {
                        values: vec![Value::Int(1), Value::Text("first".to_string())],
                    })
                    .unwrap(),
                },
            ),
        ]);
        let gateway = Arc::new(RecordingScanGateway {
            routes,
            rows,
            failed_tablet,
            stale_tablet_once: Mutex::new(None),
            replacement_routes: Mutex::new(None),
            read_timestamps: Mutex::new(Vec::new()),
            scan_tablets: Mutex::new(Vec::new()),
        });
        let mut executor = LocalExecutor::new();
        executor.replace_metadata_table_creator(Arc::new(RefreshingMetadata {
            definition,
            descriptors: Mutex::new(descriptors),
        }));
        executor.refresh_metadata_catalog().unwrap();
        executor.replace_tablet_gateway(gateway.clone());
        (executor, gateway)
    }

    /// Realistic bug caught: metadata tables previously rejected every scan,
    /// so rows owned by multiple range tablets could never be returned through
    /// an arbitrary SQL gateway at one snapshot timestamp.
    #[test]
    fn metadata_scan_fans_out_in_key_order_at_one_read_timestamp() {
        let (mut executor, gateway) = remote_scan_executor(None);
        let plan = build(&executor, "SELECT id, name FROM remote_scan");
        let mut transaction = Transaction::new(TxnId(1), Timestamp(77)).unwrap();
        let mut context = TabletRequestContext::new(900).unwrap();

        let result = executor
            .execute_with_request_context(plan, Some(&mut transaction), &mut context)
            .unwrap();
        let ExecutionResult::Query(result) = result else {
            panic!("expected query result");
        };
        assert_eq!(
            result.rows,
            vec![
                Row {
                    values: vec![Value::Int(1), Value::Text("first".to_string())]
                },
                Row {
                    values: vec![Value::Int(2), Value::Text("second".to_string())]
                },
            ]
        );
        assert_eq!(
            gateway.read_timestamps.lock().unwrap().as_slice(),
            &[Timestamp(77), Timestamp(77)]
        );
    }

    #[test]
    fn metadata_scan_merges_buffered_writes_in_key_order() {
        let (mut executor, _) = remote_scan_executor(None);
        let mut transaction = Transaction::new(TxnId(1), Timestamp(77)).unwrap();
        let mut context = TabletRequestContext::new(903).unwrap();
        let key = |id| {
            ragnordb_storage::key::encode_row_key(
                &make_row_key(TableId(52), &[Value::Int(id)]).unwrap(),
            )
            .unwrap()
        };
        let row = |id, name: &str| Row {
            values: vec![Value::Int(id), Value::Text(name.to_string())],
        };
        for (id, name) in [(0, "before"), (1, "updated"), (3, "after")] {
            transaction
                .buffer_put(key(id), encode_row(&row(id, name)).unwrap())
                .unwrap();
        }
        transaction.buffer_delete(key(2)).unwrap();

        let mut run = |sql: &str| {
            let plan = build(&executor, sql);
            executor
                .execute_with_request_context(plan, Some(&mut transaction), &mut context)
                .unwrap()
        };
        let mut rows = |sql: &str| match run(sql) {
            ExecutionResult::Query(result) => result.rows,
            other => panic!("expected query result, got {other:?}"),
        };
        assert_eq!(
            rows("SELECT id, name FROM remote_scan"),
            vec![row(0, "before"), row(1, "updated"), row(3, "after")]
        );
        assert_eq!(
            rows("SELECT id, name FROM remote_scan WHERE id > 0 AND id < 3"),
            vec![row(1, "updated")]
        );
        assert_eq!(
            rows("SELECT id, name FROM remote_scan WHERE id >= 2"),
            vec![row(3, "after")]
        );
        run("UPDATE remote_scan SET name = 'changed' WHERE id >= 2");
        run("DELETE FROM remote_scan WHERE id < 1");
        let mut rows = |sql: &str| match run(sql) {
            ExecutionResult::Query(result) => result.rows,
            other => panic!("expected query result, got {other:?}"),
        };
        assert_eq!(
            rows("SELECT id, name FROM remote_scan"),
            vec![row(1, "updated"), row(3, "changed")]
        );
    }

    /// Realistic bug caught: a stale epoch during a partially consumed tablet
    /// range could restart the whole scan or keep the stale tablet ID, causing
    /// duplicate rows or an omitted split successor.
    #[test]
    fn metadata_scan_reroutes_only_the_unfinished_span_after_stale_epoch() {
        let (mut executor, gateway) = remote_scan_executor(None);
        *gateway.stale_tablet_once.lock().unwrap() = Some(TabletId(152));
        let mut replacement = gateway.routes[0].clone();
        replacement.route.tablet_id = TabletId(154);
        replacement.route.raft_group_id = RaftGroupId(254);
        *gateway.replacement_routes.lock().unwrap() =
            Some(vec![replacement, gateway.routes[1].clone()]);

        let plan = build(&executor, "SELECT id, name FROM remote_scan");
        let mut transaction = Transaction::new(TxnId(1), Timestamp(77)).unwrap();
        let mut context = TabletRequestContext::new(902).unwrap();
        let result = executor
            .execute_with_request_context(plan, Some(&mut transaction), &mut context)
            .unwrap();
        let ExecutionResult::Query(result) = result else {
            panic!("expected query result");
        };
        assert_eq!(result.rows.len(), 2);
        assert_eq!(
            gateway.scan_tablets.lock().unwrap().as_slice(),
            &[TabletId(152), TabletId(152), TabletId(154), TabletId(153)]
        );
    }

    /// Realistic bug caught: returning rows from healthy tablets before a
    /// failed tablet was discovered would turn an incomplete distributed scan
    /// into an apparently successful V1 result.
    #[test]
    fn metadata_scan_fails_whole_result_and_identifies_unavailable_tablet() {
        let (mut executor, _) = remote_scan_executor(Some(TabletId(153)));
        let plan = build(&executor, "SELECT id, name FROM remote_scan");
        let mut transaction = Transaction::new(TxnId(1), Timestamp(77)).unwrap();
        let mut context = TabletRequestContext::new(901).unwrap();

        assert!(matches!(
            executor.execute_with_request_context(plan, Some(&mut transaction), &mut context),
            Err(Error::DistributedScanFailed {
                tablet_id: TabletId(153),
                retryable: true,
                ..
            })
        ));
    }

    /// Realistic bug caught: a committed tablet epoch change previously made
    /// every later metadata refresh fail as corruption, permanently pinning
    /// the SQL gateway to a stale route after a split, merge, or reassignment.
    #[test]
    fn metadata_refresh_replaces_a_complete_changed_route() {
        let table_id = TableId(42);
        let metadata = Arc::new(RefreshingMetadata {
            definition: TableDefinition {
                table_id: table_id.0,
                name: "refreshable".to_string(),
                columns: vec![ColumnDefinition {
                    column_id: ColumnId(1),
                    name: "id".to_string(),
                    ty: DataType::Int,
                    nullable: false,
                }],
                primary_key_column_ids: vec![ColumnId(1)],
                schema_version: 1,
                tablet_count: 1,
            },
            descriptors: Mutex::new(vec![TabletDescriptor {
                tablet_id: TabletId(142),
                table_id,
                raft_group_id: RaftGroupId(242),
                tablet_epoch: 1,
                partition: PartitionSpec::Range {
                    start_key: Vec::new(),
                    end_key: Vec::new(),
                },
            }]),
        });
        let mut executor = LocalExecutor::new();
        executor.replace_metadata_table_creator(metadata.clone());
        executor.refresh_metadata_catalog().unwrap();

        *metadata.descriptors.lock().unwrap() = vec![
            TabletDescriptor {
                tablet_id: TabletId(143),
                table_id,
                raft_group_id: RaftGroupId(243),
                tablet_epoch: 2,
                partition: PartitionSpec::Range {
                    start_key: Vec::new(),
                    end_key: vec![0x80],
                },
            },
            TabletDescriptor {
                tablet_id: TabletId(144),
                table_id,
                raft_group_id: RaftGroupId(244),
                tablet_epoch: 2,
                partition: PartitionSpec::Range {
                    start_key: vec![0x80],
                    end_key: Vec::new(),
                },
            },
        ];
        executor.refresh_metadata_catalog().unwrap();

        let route = executor.tablet_routers.get(&table_id).unwrap();
        assert_eq!(route.route_scan(), vec![TabletId(143), TabletId(144)]);
    }

    fn build(executor: &LocalExecutor, sql: &str) -> Plan {
        let parsed = parse_one(sql).unwrap();
        let bound = analyze(&parsed, executor.catalog()).unwrap();

        plan(bound)
    }

    fn create_memberships(executor: &mut LocalExecutor) {
        let create = build(
            executor,
            "CREATE TABLE memberships (
                user_id INT,
                group_id INT,
                role TEXT NOT NULL,
                PRIMARY KEY (user_id, group_id)
            )",
        );

        executor.execute(create, None).unwrap();
    }

    fn select_access_path(executor: &LocalExecutor, sql: &str) -> AccessPath {
        let Plan::Select(select) = build(executor, sql) else {
            panic!("expected SELECT plan");
        };

        let schema = executor.resolve_table(&select.table).unwrap();

        choose_access_path(schema.as_ref(), select.filter.as_ref()).unwrap()
    }

    #[test]
    fn access_path_selection_requires_the_complete_primary_key() {
        let mut executor = LocalExecutor::new();
        create_memberships(&mut executor);
        let span = |start: &[Value], end: &[Value]| {
            let encode =
                |values: &[Value]| Some(ragnordb_storage::key::encode_primary_key(values).unwrap());
            ScanSpan::new(encode(start), encode(end)).unwrap()
        };

        assert_eq!(
            select_access_path(
                &executor,
                "SELECT role FROM memberships
                 WHERE group_id = 20 AND user_id = 1",
            ),
            AccessPath::Point(make_row_key(TableId(1), &[Value::Int(1), Value::Int(20)]).unwrap())
        );

        assert_eq!(
            select_access_path(&executor, "SELECT role FROM memberships WHERE user_id = 1",),
            AccessPath::Scan(span(&[Value::Int(1)], &[Value::Int(2)]))
        );

        assert_eq!(
            select_access_path(
                &executor,
                "SELECT role FROM memberships
                 WHERE user_id = 1 AND group_id > 5 AND 9 >= group_id AND group_id > 2",
            ),
            AccessPath::Scan(span(
                &[Value::Int(1), Value::Int(6)],
                &[Value::Int(1), Value::Int(10)]
            ))
        );

        assert_eq!(
            select_access_path(
                &executor,
                "SELECT role FROM memberships WHERE user_id > 5 AND user_id < 6",
            ),
            AccessPath::Empty
        );

        assert_eq!(
            select_access_path(
                &executor,
                "SELECT role FROM memberships WHERE user_id > 5 OR group_id = 1",
            ),
            AccessPath::Scan(ScanSpan::unbounded())
        );

        assert_eq!(
            select_access_path(
                &executor,
                "SELECT role FROM memberships
                 WHERE user_id = 1 AND user_id = 2 AND group_id = 20",
            ),
            AccessPath::Empty
        );
    }

    /// Realistic bug caught: metadata-backed tables were visible to SQL
    /// analysis but a point read still attempted to access a missing local
    /// coordinator instead of using the gateway route.
    #[test]
    fn metadata_point_select_reads_through_tablet_gateway() {
        let (mut executor, gateway, _) = remote_executor();
        let plan = build(&executor, "SELECT name FROM remote_users WHERE id = 7");
        let mut transaction = Transaction::new(TxnId(1), Timestamp(10)).unwrap();
        let mut context = TabletRequestContext::new(77).unwrap();

        let result = executor
            .execute_with_request_context(plan, Some(&mut transaction), &mut context)
            .unwrap();

        let ExecutionResult::Query(result) = result else {
            panic!("expected a query result");
        };
        assert_eq!(
            result.rows,
            vec![Row {
                values: vec![Value::Text("alice".to_string())],
            }]
        );
        assert_eq!(gateway.read_requests.lock().unwrap().len(), 1);
        assert_eq!(gateway.read_requests.lock().unwrap()[0].client_id, 77);
    }

    /// Realistic bug caught: a single-tablet mutation on a remote metadata
    /// route could be buffered locally but had no commit path, causing the
    /// gateway to reject the transaction after SQL had accepted the write.
    #[test]
    fn metadata_single_table_insert_submits_one_replicated_command() {
        let (mut executor, gateway, _) = remote_executor();
        let plan = build(
            &executor,
            "INSERT INTO remote_users (id, name) VALUES (8, 'alice')",
        );
        let mut manager = LocalTransactionManager::new();
        let mut transaction = manager.begin_transaction().unwrap();
        let mut context = TabletRequestContext::new(88).unwrap();

        let result = executor
            .execute_with_request_context(plan, Some(&mut transaction), &mut context)
            .unwrap();
        assert_eq!(
            result,
            ExecutionResult::Mutation {
                operation: DmlOperation::Insert,
                affected_rows: 1,
            }
        );

        let outcome = executor
            .commit_transaction_outcome_with_request_context(
                transaction,
                &mut manager,
                &mut context,
            )
            .unwrap();
        assert_eq!(outcome.committed_writes, 1);
        assert_eq!(gateway.commands.lock().unwrap().len(), 1);
        let (request_id, command) = &gateway.commands.lock().unwrap()[0];
        assert_eq!(request_id.client_id, 88);
        assert_eq!(request_id.sequence, 1);
        assert_eq!(request_id.raft_group_id, RaftGroupId(242));
        assert!(matches!(command, TabletCommand::SingleShardCommit(_)));
    }

    /// Realistic bug caught: two logical tablet commands emitted by one SQL
    /// request reused the transport sequence as their durable identity,
    /// allowing a retry of the second command to collide with the first.
    #[test]
    fn logical_command_ordinals_share_one_root_request_identity() {
        let mut context = TabletRequestContext::new_with_session_epoch(91, 4).unwrap();
        context.reset_for_root_request(91, 4, 37).unwrap();

        let first = context
            .next_logical_command_id(CommandKind::SingleShardCommit)
            .unwrap();
        let second = context
            .next_logical_command_id(CommandKind::SingleShardCommit)
            .unwrap();

        assert_eq!(first.client_request_id, second.client_request_id);
        assert_eq!(first.client_request_id.request_sequence, 37);
        assert_eq!(first.command_ordinal, 1);
        assert_eq!(second.command_ordinal, 2);
    }

    /// Realistic bug caught: a metadata-owned tablet has no local SQL mirror,
    /// so follower-side derived-state publication must not reject a committed
    /// Raft command merely because there is no local coordinator to update.
    #[test]
    fn metadata_replicated_commit_does_not_require_a_local_sql_mirror() {
        let (mut executor, _, row_key) = remote_executor();
        let encoded_key = ragnordb_storage::key::encode_row_key(&row_key).unwrap();
        let command = SingleShardCommitCommand {
            txn_id: TxnId(1),
            start_timestamp: Timestamp(1),
            commit_timestamp: Timestamp(2),
            writes: vec![WriteEntry {
                key: encoded_key,
                row: Some(Row {
                    values: vec![Value::Int(7), Value::Text("alice".to_string())],
                }),
                op: WriteKind::Put,
            }],
        };

        assert_eq!(executor.apply_replicated_commit(&command).unwrap(), 0);
    }

    /// Realistic bug caught: a point-read sequence was previously counted as a
    /// command sequence, so implicit autocommit sent its first commit with
    /// sequence two and the tablet rejected it as a gap.
    #[test]
    fn implicit_remote_commit_reuses_connection_request_identity() {
        let (mut executor, gateway, _) = remote_executor();
        let mut session = SqlSession::with_client_id(99);
        let mut manager = LocalTransactionManager::new();

        let result = session
            .execute_sql(
                "INSERT INTO remote_users (id, name) VALUES (8, 'alice')",
                &mut executor,
                &mut manager,
            )
            .unwrap();

        assert!(matches!(
            result,
            ExecutionResult::Mutation {
                affected_rows: 1,
                ..
            }
        ));
        let reads = gateway.read_requests.lock().unwrap();
        let commands = gateway.commands.lock().unwrap();
        assert_eq!(reads.len(), 1);
        assert_eq!(commands.len(), 1);
        assert_eq!(reads[0].client_id, 99);
        assert_eq!(commands[0].0.client_id, 99);
        assert_eq!(reads[0].sequence, 1);
        assert_eq!(commands[0].0.sequence, 1);
    }

    /// Realistic bug caught: a command response can be lost after the tablet
    /// has durably applied the mutation. The executor must query the original
    /// logical identity and accept its retained outcome without submitting a
    /// second command that could duplicate the write.
    #[test]
    fn unknown_remote_commit_queries_original_outcome_without_resubmission() {
        let (mut executor, gateway, _) = remote_executor();
        *gateway.unknown_outcome_once.lock().unwrap() = true;
        let mut session = SqlSession::with_client_id(100);
        let mut manager = LocalTransactionManager::new();

        let result = session
            .execute_sql(
                "INSERT INTO remote_users (id, name) VALUES (8, 'alice')",
                &mut executor,
                &mut manager,
            )
            .unwrap();

        assert!(matches!(
            result,
            ExecutionResult::Mutation {
                affected_rows: 1,
                ..
            }
        ));
        assert!(gateway.commands.lock().unwrap().is_empty());
        assert_eq!(gateway.outcome_queries.lock().unwrap().len(), 1);
    }
}
