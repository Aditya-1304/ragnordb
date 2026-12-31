use super::*;

pub(super) const PREWRITE_CLEANUP_TIMEOUT: Duration = Duration::from_secs(2);

/// Routing refresher and phase dispatcher backed by the server-owned tablet
/// gateway. It carries no transaction authority; durable decisions remain in
/// the participant state machines and the coordinator only advances after the
/// exact logical command outcome is known.
pub(super) struct GatewayTransactionDispatcher {
    pub(super) gateway: SharedTabletGateway,
    pub(super) request_context: TabletRequestContext,
    pub(super) primary_prewrite_applied: bool,
    pub(super) primary_commit_applied: bool,
    pub(super) owner_change_after_pending: AtomicBool,
    pub(super) read_floor: Timestamp,
}

pub(super) struct GatewayParticipantRouteRefresher {
    pub(super) gateway: SharedTabletGateway,
    pub(super) deadline: Instant,
    pub(super) cancelled: Arc<AtomicBool>,
    pub(super) configured_timeout_ms: u64,
}

impl GatewayParticipantRouteRefresher {
    pub(super) fn new(
        gateway: SharedTabletGateway,
        request_context: &TabletRequestContext,
    ) -> Self {
        Self {
            gateway,
            deadline: request_context.deadline,
            cancelled: Arc::clone(&request_context.cancelled),
            configured_timeout_ms: request_context.configured_timeout_ms,
        }
    }

    pub(super) fn check_active(&self) -> Result<()> {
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
    pub(super) fn new(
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

    pub(super) fn remaining_timeout(&self) -> Result<Duration> {
        self.request_context.remaining_timeout()
    }

    pub(super) fn check_active(&self) -> Result<()> {
        self.remaining_timeout().map(|_| ())
    }

    pub(super) fn tablet_route_for_plan(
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

    fn dispatch_participants(
        &self,
        participants: &[&ParticipantCommandPlan],
        command: TabletCommand,
    ) -> std::result::Result<TabletCommandApplyOutcome, ParticipantDispatchError> {
        let logical_command_id = batch_command_id(participants)?;
        let mut route = None;
        for participant in participants {
            route = Some(self.tablet_route_for_plan(participant)?);
        }
        let route = route.expect("batch_command_id rejects empty batches");
        let request_id = request_id_for_logical_command(logical_command_id, route.raft_group_id)
            .map_err(rejected)?;
        self.dispatch_one(&route, request_id, logical_command_id, command)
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

        command_batches(keys, |(key, _)| key.len())
            .into_iter()
            .map(|batch| {
                let (keys, participants): (Vec<_>, Vec<_>) = batch.into_iter().unzip();
                let command = TabletCommand::Rollback(RollbackCommand {
                    txn_id: plan.command.txn_id,
                    start_timestamp: plan.command.start_timestamp,
                    keys: keys.into_iter().cloned().collect(),
                });
                self.dispatch_participants(&participants, command)
            })
            .collect()
    }
}

const MAX_BATCH_KEYS: usize = 128;
const MAX_BATCH_BYTES: usize = 64 * 1024;

fn command_batches<T>(items: Vec<T>, size: impl Fn(&T) -> usize) -> Vec<Vec<T>> {
    let mut batches: Vec<Vec<T>> = Vec::new();
    let mut bytes = 0;
    for item in items {
        let item_bytes = size(&item);
        match batches.last_mut() {
            Some(batch)
                if batch.len() < MAX_BATCH_KEYS && bytes + item_bytes <= MAX_BATCH_BYTES =>
            {
                bytes += item_bytes;
                batch.push(item);
            }
            _ => {
                bytes = item_bytes;
                batches.push(vec![item]);
            }
        }
    }
    batches
}

fn write_size(write: &WriteEntry) -> usize {
    let row = write.row.as_ref().map_or(0, |row| {
        row.values
            .iter()
            .map(|value| match value {
                Value::Text(text) => text.len() + 16,
                _ => 16,
            })
            .sum()
    });
    write.key.len() + row + 16
}

fn rejected(reason: &str) -> ParticipantDispatchError {
    ParticipantDispatchError::Rejected {
        reason: reason.to_string(),
    }
}

fn batch_command_id(
    participants: &[&ParticipantCommandPlan],
) -> std::result::Result<LogicalCommandId, ParticipantDispatchError> {
    let first = match participants {
        [] => return Err(rejected("participant batch is empty")),
        [participant] => return Ok(participant.logical_command_id),
        [first, ..] => first,
    };
    let mut keys = participants
        .iter()
        .map(|participant| participant.command_id.logical_mutation_id().as_key())
        .collect::<Vec<_>>();
    keys.sort_unstable();
    let mut identity = vec![u8::MAX];
    for key in keys {
        identity.extend_from_slice(&(key.len() as u64).to_be_bytes());
        identity.extend_from_slice(key);
    }
    participant_logical_command_id(
        first.command_id.txn_id(),
        first.command_id.phase(),
        &identity,
    )
    .map_err(rejected)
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

    let mut outcomes = Vec::new();
    for batch in command_batches(writes, |(write, _)| write_size(write)) {
        let (writes, participants): (Vec<_>, Vec<_>) = batch.into_iter().unzip();
        let includes_primary = writes
            .iter()
            .any(|write| write.key == plan.command.primary_key);
        let command = TabletCommand::Prewrite(PrewriteCommand {
            txn_id: plan.command.txn_id,
            start_timestamp: plan.command.start_timestamp,
            writes: writes.into_iter().cloned().collect(),
            primary_key: plan.command.primary_key.clone(),
            ttl_ms: plan.command.ttl_ms,
            pending_status: if includes_primary {
                plan.command.pending_status.clone()
            } else {
                None
            },
        });
        let outcome = dispatcher.dispatch_participants(&participants, command)?;
        dispatcher.primary_prewrite_applied |=
            includes_primary && plan.command.pending_status.is_some();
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

    fn dispatch_prewrite_parallel(
        &mut self,
        plans: &[ragnordb_txn::PrewriteBatchPlan],
    ) -> Vec<std::result::Result<Self::Output, ParticipantDispatchError>> {
        self.fan_out(plans, dispatch_prewrite_batch)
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

    fn dispatch_secondary_parallel(
        &mut self,
        plans: &[ragnordb_txn::CommitBatchPlan],
    ) -> Vec<std::result::Result<Self::SecondaryOutput, ParticipantDispatchError>> {
        if self.primary_commit_applied
            && let Some(plan) = plans.first()
            && self.commit_in_background(
                &plan.command,
                plans
                    .iter()
                    .flat_map(|plan| {
                        command_batches(
                            plan.command
                                .keys
                                .iter()
                                .zip(&plan.participant_plans)
                                .collect(),
                            |(key, _)| key.len(),
                        )
                    })
                    .collect(),
            )
        {
            return plans.iter().map(|_| Ok(Vec::new())).collect();
        }
        self.fan_out(plans, |dispatcher, plan| {
            dispatcher.dispatch_secondary(plan)
        })
    }
}

const MAX_PARALLEL_PARTICIPANTS: usize = 16;

impl GatewayTransactionDispatcher {
    fn fan_out<P: Sync, T: Send>(
        &mut self,
        plans: &[P],
        dispatch: impl Fn(&mut Self, &P) -> std::result::Result<T, ParticipantDispatchError> + Sync,
    ) -> Vec<std::result::Result<T, ParticipantDispatchError>> {
        if let [plan] = plans {
            return vec![dispatch(self, plan)];
        }
        let mut results = Vec::with_capacity(plans.len());
        for chunk in plans.chunks(MAX_PARALLEL_PARTICIPANTS) {
            let mut workers = chunk
                .iter()
                .map(|_| {
                    Self::new(
                        Arc::clone(&self.gateway),
                        &self.request_context,
                        self.primary_prewrite_applied,
                    )
                })
                .collect::<Vec<_>>();
            std::thread::scope(|scope| {
                let handles = workers
                    .iter_mut()
                    .zip(chunk)
                    .map(|(worker, plan)| {
                        let dispatch = &dispatch;
                        scope.spawn(move || dispatch(worker, plan))
                    })
                    .collect::<Vec<_>>();
                results.extend(handles.into_iter().map(|handle| {
                    handle.join().unwrap_or_else(|_| {
                        Err(ParticipantDispatchError::OutcomeUnknown {
                            reason: "participant dispatch thread panicked".to_string(),
                        })
                    })
                }));
            });
            for worker in workers {
                self.read_floor = self.read_floor.max(worker.read_floor);
                self.owner_change_after_pending.fetch_or(
                    worker.owner_change_after_pending.into_inner(),
                    Ordering::AcqRel,
                );
            }
        }
        results
    }

    fn commit_in_background(
        &self,
        template: &CommitCommand,
        batches: Vec<Vec<(&Vec<u8>, &ParticipantCommandPlan)>>,
    ) -> bool {
        let commits = batches
            .into_iter()
            .map(|batch| {
                let (keys, participants): (Vec<_>, Vec<_>) = batch.into_iter().unzip();
                Ok(background_commit::BackgroundCommit {
                    gateway: Arc::clone(&self.gateway),
                    logical_command_id: batch_command_id(&participants)?,
                    command: CommitCommand {
                        txn_id: template.txn_id,
                        start_timestamp: template.start_timestamp,
                        commit_timestamp: template.commit_timestamp,
                        keys: keys.into_iter().cloned().collect(),
                        committed_status: None,
                    },
                })
            })
            .collect::<std::result::Result<Vec<_>, ParticipantDispatchError>>();
        commits.is_ok_and(background_commit::try_submit)
    }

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

        let mut outcomes = Vec::new();
        let mut batches = command_batches(keys, |(key, _)| key.len()).into_iter();
        while let Some(batch) = batches.next() {
            let (keys, participants): (Vec<_>, Vec<_>) = batch.into_iter().unzip();
            let includes_primary =
                primary_key.is_some_and(|primary| keys.iter().any(|key| key.as_slice() == primary));
            let command = TabletCommand::Commit(CommitCommand {
                txn_id: plan.command.txn_id,
                start_timestamp: plan.command.start_timestamp,
                commit_timestamp: plan.command.commit_timestamp,
                keys: keys.into_iter().cloned().collect(),
                committed_status: committed_status.filter(|_| includes_primary).cloned(),
            });
            outcomes.push(self.dispatch_participants(&participants, command)?);
            if is_primary_batch && includes_primary {
                self.primary_commit_applied = true;
                if batches.len() > 0
                    && self.commit_in_background(&plan.command, batches.as_slice().to_vec())
                {
                    break;
                }
            }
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

pub(super) fn participant_route(route: &TabletRoute) -> Result<ParticipantRoute> {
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
        Error::RequestOutcomeUnknown { identity } | Error::RequestIdExpired { identity } => {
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

pub(super) fn remaining_statement_budget(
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
pub(super) fn wall_clock_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis().min(u64::MAX as u128) as u64)
        .unwrap_or(u64::MAX)
}

pub(super) fn submit_with_outcome_recovery(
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
        None,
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
                            None,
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

const PENDING_INTENT_WAIT: Duration = Duration::from_secs(1);
const MAX_PENDING_INTENT_PAUSE: Duration = Duration::from_millis(16);

/// Resolve one terminal intent only after consulting its authoritative primary
/// status record. Pending or unavailable status never authorizes a local guess.
pub(super) fn resolve_foreground_intent(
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
    let give_up = Instant::now() + PENDING_INTENT_WAIT;
    let mut pause = Duration::from_millis(1);
    let plan = loop {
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
            IntentResolutionDecision::Resolve(plan) => break plan,
            IntentResolutionDecision::Pending { .. } if Instant::now() < give_up => {
                std::thread::sleep(pause);
                pause = (pause * 2).min(MAX_PENDING_INTENT_PAUSE);
            }
            IntentResolutionDecision::Pending { .. } => {
                let retry_after_ms = ragnordb_txn::pending_intent_retry_after_ms(lock)?;
                return Err(Error::WriteConflict(format!(
                    "transaction {} has a pending intent on this row; retry after at most {retry_after_ms} ms",
                    lock.txn_id.0
                )));
            }
        }
    };
    let participant_route =
        gateway.lookup_tablet_route(row_key.table_id, &row_key.primary_key_bytes)?;
    participant_route
        .validate()
        .map_err(|error| Error::CorruptData(error.to_string()))?;
    let request_id =
        request_id_for_logical_command(plan.logical_command_id, participant_route.raft_group_id)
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
            "tablet returned a non-resolution outcome for an intent-resolution command".to_string(),
        ));
    }
    Ok(())
}

pub(super) const MAX_FOREGROUND_INTENT_RESOLUTIONS: usize = 3;

pub(super) const MAX_FOREGROUND_SCAN_INTENT_RESOLUTIONS: usize = 256;

pub(super) fn participant_dispatch_error_to_error(error: ParticipantDispatchError) -> Error {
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn batch_identity_names_the_exact_key_set() {
        let keys = [1, 2, 3].map(|id| {
            ragnordb_storage::key::encode_row_key(&RowKey {
                table_id: TableId(1),
                primary_key_bytes: ragnordb_storage::key::encode_primary_key(&[Value::Int(id)])
                    .unwrap(),
            })
            .unwrap()
        });
        let mut transaction = Transaction::new(TxnId(7), Timestamp(7)).unwrap();
        transaction
            .buffer_batch(
                keys.iter()
                    .map(|key| (key.clone(), Mutation::Delete))
                    .collect(),
            )
            .unwrap();
        let mut coordinator = DistributedTransactionCoordinator::new(
            transaction,
            TabletRequestContext::new(1).unwrap().root_request_id(),
            keys[0].clone(),
        )
        .unwrap();
        let plans = keys
            .iter()
            .map(|key| {
                coordinator
                    .set_participant_route(
                        key.clone(),
                        ParticipantRoute {
                            tablet_id: TabletId(1),
                            tablet_epoch: 1,
                            raft_group_id: RaftGroupId(2),
                            leader_replica_id: ragnordb_common::ids::ReplicaId(1),
                        },
                    )
                    .unwrap();
                coordinator
                    .participant_command_plan(ParticipantCommandPhase::Commit, key)
                    .unwrap()
            })
            .collect::<Vec<_>>();
        let id = |indexes: &[usize]| {
            batch_command_id(&indexes.iter().map(|&at| &plans[at]).collect::<Vec<_>>()).unwrap()
        };

        assert_eq!(id(&[0]), plans[0].logical_command_id);
        assert_eq!(id(&[0, 1, 2]), id(&[2, 0, 1]));
        assert_ne!(id(&[0, 1, 2]), id(&[0, 1]));
        assert_ne!(id(&[0, 1]), id(&[0]));
        assert_eq!(id(&[0, 1]).transaction_id(), Some(TxnId(7)));
    }
}
