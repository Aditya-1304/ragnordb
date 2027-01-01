//! Tablet RPC gateway and node-local request dispatcher.
//!
//! The physical transport only authenticates the source node and multiplexes
//! frames. This module owns the next boundary: it validates the typed tablet
//! payload, resolves the group to a Ready-owner handle, and sends the result
//! back with the original request identity. Keeping this logic outside the
//! Raft host prevents network retries from bypassing proposal/apply ordering.

mod attempt;
mod control;
mod dispatcher;
mod retry;
mod routing;
mod state;
mod wire;

pub(crate) use control::*;
pub(crate) use dispatcher::*;
use retry::*;
use routing::*;
pub(crate) use state::*;
use wire::*;

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{
        Arc, Mutex, RwLock,
        atomic::{AtomicBool, AtomicU64, Ordering},
        mpsc,
    },
    thread,
    time::{Duration, Instant},
};

use prost::Message;
use ragnordb_catalog::{Catalog, MetadataApplyOutcome, MetadataRejection, MetadataState};
use ragnordb_common::{
    Error, Result,
    codec::TxnStatusRecord,
    command_codec::{CachedTabletCommandOutcome, TabletCommand},
    ids::{
        LogicalCommandId, NodeId, RaftGroupId, ReplicaId, RequestId, RowKey, TableId, TabletId,
        Timestamp, TxnId,
    },
    metadata_codec::DesiredReplicaRole,
    proto::{mvcc, rpc},
    rpc_codec::{
        MessageType, MetadataProposalRequest, MetadataRequest, MetadataResponse, ReplicaRoute,
        RpcFrame, TabletCommandRequest, TabletCommandResponse, TabletOutcomeQueryRequest,
        TabletPointInspectionRequest, TabletPointReadInspection, TabletReadRequest, TabletRoute,
        TabletRouteCache, TabletScanBatch, TabletScanRequest, TabletTransactionStatusRequest,
    },
};
use ragnordb_exec::{PointReadCallback, PointReadTicket, TabletGateway, TabletScanRoute};
use ragnordb_multiraft::meta::MetadataRuntimeHandle;
use ragnordb_multiraft::transport::{
    NodeRaftTransport, NodeRpcInbound, RpcDelivery, RpcDeliveryStatus,
};
use ragnordb_tablet::command::{TabletCommandApplyOutcome, TabletCommandApplyResult};

/// One bounded route page and the generation of its committed metadata view.
pub type TabletRoutePage = (u64, Vec<(TableId, TabletRoute)>, bool);
use ragnordb_tablet::{ScanSpan, TabletRouter};

use crate::bootstrap::METADATA_RAFT_GROUP_ID;
use crate::multiraft_runtime::{
    HostWake, MetadataHostRequest, TIMESTAMP_ATTEMPT_TIMEOUT, TimestampWaiter,
};
use crate::replicated_tablet::{ReadSpan, ReplicatedTabletHandle, ReplicatedTabletStatus};
use crate::replicated_tablet::{TabletRpcCompletion, TabletRpcCompletionSink};

/// Group-qualified handles published by the lifecycle owner after a tablet
/// runtime has crossed its activation boundary.
pub type SharedTabletHandleRegistry =
    Arc<RwLock<BTreeMap<RaftGroupId, Arc<ReplicatedTabletHandle>>>>;

/// Client-side gateway for local and remote tablet operations.
#[derive(Clone)]
pub struct TabletRpcClient {
    transport: NodeRaftTransport,
    handles: SharedTabletHandleRegistry,
    rpc_state: RpcState,
    metadata: MetadataRuntimeHandle,
    /// One validated routing table is published per committed metadata
    /// generation. Request routing only clones this immutable view; it never
    /// rebuilds partition boundaries or placement routes on the hot path.
    routing_snapshot: Arc<RwLock<Arc<RoutingSnapshot>>>,
    route_cache: Arc<RwLock<TabletRouteCache>>,
}

impl TabletRpcClient {
    fn new(
        transport: NodeRaftTransport,
        handles: SharedTabletHandleRegistry,
        rpc_state: RpcState,
        metadata: MetadataRuntimeHandle,
    ) -> Self {
        Self {
            transport,
            handles,
            rpc_state,
            metadata,
            routing_snapshot: Arc::new(RwLock::new(Arc::new(RoutingSnapshot {
                generation: 0,
                tables: BTreeMap::new(),
                routes_by_tablet: BTreeMap::new(),
                start_keys: BTreeMap::new(),
            }))),
            route_cache: Arc::new(RwLock::new(TabletRouteCache::new())),
        }
    }

    /// Submit one command to a metadata-selected tablet route.
    pub fn submit_command(
        &self,
        route: &TabletRoute,
        request_id: RequestId,
        command: TabletCommand,
        timeout: Duration,
    ) -> Result<TabletCommandApplyOutcome> {
        self.submit_command_with_identity(route, request_id, None, command, timeout)
    }

    pub fn submit_command_with_identity(
        &self,
        route: &TabletRoute,
        request_id: RequestId,
        logical_command_id: Option<LogicalCommandId>,
        command: TabletCommand,
        timeout: Duration,
    ) -> Result<TabletCommandApplyOutcome> {
        self.submit_command_with_identity_and_ack(
            route,
            request_id,
            logical_command_id,
            None,
            command,
            timeout,
        )
    }

    pub fn submit_command_with_identity_and_ack(
        &self,
        route: &TabletRoute,
        request_id: RequestId,
        logical_command_id: Option<LogicalCommandId>,
        acknowledged_through: Option<u64>,
        command: TabletCommand,
        timeout: Duration,
    ) -> Result<TabletCommandApplyOutcome> {
        route
            .validate()
            .map_err(|error| Error::InvalidArgument(error.to_string()))?;
        if request_id.raft_group_id != route.raft_group_id {
            return Err(Error::InvalidArgument(
                "tablet command request group does not match its route".to_string(),
            ));
        }
        let request = TabletCommandRequest {
            request_id,
            logical_command_id,
            acknowledged_through,
            tablet_id: route.tablet_id,
            tablet_epoch: route.tablet_epoch,
            command: command.clone(),
            deadline_remaining_ms: None,
        };
        let deadline = std::time::Instant::now()
            .checked_add(timeout)
            .ok_or_else(|| Error::InvalidArgument("tablet retry deadline overflowed".into()))?;
        let mut current_route = route.clone();
        let mut last_error = None;
        let mut maybe_applied = false;
        let mut attempted_replicas = BTreeSet::new();

        let mut attempt = 0_u32;

        while Instant::now() < deadline {
            let (target_replica, target) =
                match next_unattempted_replica(&current_route, &attempted_replicas) {
                    Ok(target) => target,
                    Err(_) => {
                        attempted_replicas.clear();
                        thread::sleep(retry_backoff(
                            attempt,
                            deadline.saturating_duration_since(Instant::now()),
                        ));
                        continue;
                    }
                };
            attempted_replicas.insert((current_route.raft_group_id, target_replica));
            let attempt_timeout = mutation_attempt_timeout(deadline, attempt);
            if attempt_timeout.is_zero() {
                break;
            }

            let mut attempt_request = TabletCommandRequest {
                request_id: request.request_id.clone(),
                logical_command_id: request.logical_command_id,
                acknowledged_through: request.acknowledged_through,
                tablet_id: current_route.tablet_id,
                tablet_epoch: current_route.tablet_epoch,
                command: request.command.clone(),
                deadline_remaining_ms: None,
            };
            // RequestId is retained for transport correlation and legacy
            // group-scoped deduplication. V2 logical identity is the durable
            // idempotency key, so a topology move may update this routing
            // field while preserving the same logical command.
            attempt_request.request_id.raft_group_id = current_route.raft_group_id;
            match self.submit_command_to(
                target,
                current_route.raft_group_id,
                attempt_request,
                attempt_timeout,
                deadline,
            ) {
                Ok(outcome) => {
                    self.record_successful_leader(&current_route, target_replica);
                    return Ok(outcome);
                }
                Err(error) if is_retryable_tablet_error(&error) => {
                    attempt = attempt.saturating_add(1);
                    maybe_applied |= matches!(
                        error,
                        Error::ProposalUnavailable { .. } | Error::TabletUnavailable { .. }
                    );
                    let error = self.stale_if_merged(&current_route, error);
                    self.update_route_after_error(&mut current_route, target_replica, &error);
                    if matches!(error, Error::StaleTabletEpoch { .. }) {
                        let Some(refreshed) = self.route_for_command(
                            &current_route,
                            &command,
                            logical_command_id.is_some(),
                        ) else {
                            return Err(
                                if maybe_applied && !matches!(command, TabletCommand::Prewrite(_)) {
                                    Error::RequestOutcomeUnknown {
                                        identity: format!("{:?}: {error}", request.request_id),
                                    }
                                } else {
                                    error
                                },
                            );
                        };
                        current_route = refreshed;
                        // The rejecting leader may still be the correct leader
                        // after metadata returns the current epoch. Clear only
                        // attempts for the refreshed group so that leader can
                        // be retried without allowing a stale old-group
                        // target to be reused after a topology move.
                        attempted_replicas
                            .retain(|(group_id, _)| *group_id != current_route.raft_group_id);
                    }
                    last_error = Some(error);
                    let backoff = retry_backoff(
                        attempt,
                        deadline.saturating_duration_since(std::time::Instant::now()),
                    );
                    if !backoff.is_zero() {
                        thread::sleep(backoff);
                    }
                }
                Err(error) => {
                    self.update_route_after_error(&mut current_route, target_replica, &error);
                    return Err(error);
                }
            }
        }

        Err(last_error.unwrap_or_else(|| Error::TabletUnavailable {
            reason: "tablet retry deadline elapsed".to_string(),
        }))
    }

    /// Query a retained logical mutation outcome without re-executing the
    /// command. Callers must resolve the outcome before retrying an unknown
    /// mutation; a missing outcome remains an explicit `None` result.
    pub fn query_original_outcome(
        &self,
        route: &TabletRoute,
        request_id: RequestId,
        logical_command_id: LogicalCommandId,
        timeout: Duration,
    ) -> Result<Option<CachedTabletCommandOutcome>> {
        route
            .validate()
            .map_err(|error| Error::InvalidArgument(error.to_string()))?;
        if request_id.raft_group_id != route.raft_group_id {
            return Err(Error::InvalidArgument(
                "tablet outcome query request group does not match its route".to_string(),
            ));
        }

        let mut request = TabletOutcomeQueryRequest {
            request_id,
            logical_command_id,
            tablet_id: route.tablet_id,
            tablet_epoch: route.tablet_epoch,
            deadline_remaining_ms: None,
        };
        let deadline = std::time::Instant::now()
            .checked_add(timeout)
            .ok_or_else(|| {
                Error::InvalidArgument("tablet outcome retry deadline overflowed".into())
            })?;
        let mut current_route = route.clone();
        let mut attempted_replicas = BTreeSet::new();
        let mut last_error = None;

        let mut attempt = 0_u32;

        while Instant::now() < deadline {
            let (target_replica, target) =
                match next_unattempted_replica(&current_route, &attempted_replicas) {
                    Ok(target) => target,
                    Err(_) => {
                        attempted_replicas.clear();
                        thread::sleep(retry_backoff(
                            attempt,
                            deadline.saturating_duration_since(Instant::now()),
                        ));
                        continue;
                    }
                };
            attempted_replicas.insert((current_route.raft_group_id, target_replica));
            let attempt_timeout = retry_attempt_timeout(deadline, attempt);
            if attempt_timeout.is_zero() {
                break;
            }

            request.tablet_id = current_route.tablet_id;
            request.tablet_epoch = current_route.tablet_epoch;
            request.request_id.raft_group_id = current_route.raft_group_id;
            let result = if target == self.transport.local_node_id() {
                match self.local_handle(current_route.raft_group_id) {
                    Ok(handle) => handle
                        .query_original_outcome(request.clone(), attempt_timeout)
                        .and_then(|outcome| match outcome {
                            Some(outcome) => outcome
                                .encode_for_outcome_query()
                                .map(|result_data| Some((result_data, true)))
                                .map_err(|error| Error::CorruptData(error.to_string())),
                            None => Ok(Some((Vec::new(), false))),
                        }),
                    Err(error) => Err(error),
                }
            } else {
                request.deadline_remaining_ms = Some(forwarded_foreground_budget_millis(
                    deadline,
                    attempt_timeout,
                )?);

                self.send_remote(
                    target,
                    RpcFrame {
                        msg_type: MessageType::TabletOutcomeQueryRequest,
                        raft_group_id: current_route.raft_group_id,
                        payload: request.to_proto().encode_to_vec(),
                    },
                    request.request_id.clone(),
                    attempt_timeout,
                    false,
                )
                .and_then(|response| {
                    if !response.success {
                        return Err(response_error(response));
                    }
                    Ok(Some((response.result_data, response.found)))
                })
            };

            match result {
                Ok(Some((result_data, true))) => {
                    return CachedTabletCommandOutcome::decode_from_outcome_query(&result_data)
                        .map(Some)
                        .map_err(|error| Error::CorruptData(error.to_string()));
                }
                Ok(Some((_, false))) => return Ok(None),
                Ok(None) => return Ok(None),
                Err(error) if is_retryable_tablet_error(&error) => {
                    attempt = attempt.saturating_add(1);
                    if let Some(route) = self.route_after_merge(current_route.tablet_id) {
                        current_route = route;
                    } else if let Error::StaleTabletEpoch { current_epoch, .. } = error
                        && current_epoch > current_route.tablet_epoch
                    {
                        current_route.tablet_epoch = current_epoch;
                        request.tablet_epoch = current_epoch;
                    }
                    self.update_route_after_error(&mut current_route, target_replica, &error);
                    last_error = Some(error);
                    let backoff = retry_backoff(
                        attempt,
                        deadline.saturating_duration_since(std::time::Instant::now()),
                    );
                    if !backoff.is_zero() {
                        thread::sleep(backoff);
                    }
                }
                Err(error) => return Err(error),
            }
        }

        Err(last_error.unwrap_or_else(|| Error::TabletUnavailable {
            reason: "tablet outcome query retry deadline elapsed".to_string(),
        }))
    }

    /// Read one row from a metadata-selected tablet route.
    pub fn read_point(
        &self,
        route: &TabletRoute,
        request_id: RequestId,
        row_key: ragnordb_common::ids::RowKey,
        read_timestamp: ragnordb_common::ids::Timestamp,
        timeout: Duration,
    ) -> Result<Option<Vec<u8>>> {
        ensure_snapshot_not_collected(&self.metadata, read_timestamp)?;
        route
            .validate()
            .map_err(|error| Error::InvalidArgument(error.to_string()))?;
        if request_id.raft_group_id != route.raft_group_id {
            return Err(Error::InvalidArgument(
                "tablet read request group does not match its route".to_string(),
            ));
        }
        let mut request = TabletReadRequest {
            request_id,
            logical_command_id: None,
            tablet_id: route.tablet_id,
            tablet_epoch: route.tablet_epoch,
            row_key,
            read_timestamp,
            deadline_remaining_ms: None,
        };
        let deadline = std::time::Instant::now()
            .checked_add(timeout)
            .ok_or_else(|| {
                Error::InvalidArgument("tablet read retry deadline overflowed".into())
            })?;
        let mut current_route = route.clone();
        let mut last_error = None;
        let mut attempted_replicas = BTreeSet::new();
        let mut attempt = 0_u32;

        while !deadline.saturating_duration_since(Instant::now()).is_zero() {
            let (target_replica, target) =
                match next_unattempted_replica(&current_route, &attempted_replicas) {
                    Ok(target) => target,
                    Err(_) => {
                        attempted_replicas.clear();
                        let backoff = retry_backoff(
                            attempt,
                            deadline.saturating_duration_since(Instant::now()),
                        );
                        if !backoff.is_zero() {
                            thread::sleep(backoff);
                        }
                        continue;
                    }
                };
            attempted_replicas.insert((current_route.raft_group_id, target_replica));
            let attempt_timeout = retry_attempt_timeout(
                deadline,
                attempt.min(MAX_TABLET_RETRY_ATTEMPTS.saturating_sub(1)),
            );
            if attempt_timeout.is_zero() {
                break;
            }

            request.tablet_id = current_route.tablet_id;
            request.tablet_epoch = current_route.tablet_epoch;
            request.request_id.raft_group_id = current_route.raft_group_id;
            match self.read_point_to(
                target,
                current_route.raft_group_id,
                request.clone(),
                attempt_timeout,
                deadline,
            ) {
                Ok(row) => {
                    self.record_successful_leader(&current_route, target_replica);
                    return Ok(row);
                }
                Err(error) => {
                    let error = self.stale_if_merged(&current_route, error);
                    if !is_retryable_tablet_error(&error) {
                        return Err(error);
                    }
                    let route_refreshed =
                        if let Error::StaleTabletEpoch { current_epoch, .. } = &error {
                            if *current_epoch == 0 {
                                false
                            } else if let Ok(refreshed) = self.lookup_tablet_route(
                                request.row_key.table_id,
                                &request.row_key.primary_key_bytes,
                            ) {
                                current_route = refreshed;
                                true
                            } else {
                                false
                            }
                        } else {
                            false
                        };
                    if route_refreshed {
                        // A stale epoch can be returned by the current leader
                        // before the route's leader hint changes. Reusing the
                        // old group's attempted set would skip that leader on
                        // the refreshed route and turn a recoverable epoch
                        // change into a false LeaderUnknown result.
                        attempted_replicas
                            .retain(|(group_id, _)| *group_id != current_route.raft_group_id);
                    }
                    self.update_route_after_error(&mut current_route, target_replica, &error);
                    last_error = Some(error);
                    attempt = attempt.saturating_add(1);
                    let backoff = retry_backoff(
                        attempt,
                        deadline.saturating_duration_since(std::time::Instant::now()),
                    );
                    if !backoff.is_zero() {
                        thread::sleep(backoff);
                    }
                }
            }
        }

        Err(last_error.unwrap_or_else(|| Error::TabletUnavailable {
            reason: "tablet read retry deadline elapsed".to_string(),
        }))
    }

    /// Read the durable transaction decision from its designated primary
    /// tablet. The owner executes this through the same read barrier as point
    /// reads; absence remains `None` and is never upgraded to an abort result.
    pub fn transaction_status(
        &self,
        route: &TabletRoute,
        request_id: RequestId,
        txn_id: TxnId,
        timeout: Duration,
    ) -> Result<Option<TxnStatusRecord>> {
        route
            .validate()
            .map_err(|error| Error::InvalidArgument(error.to_string()))?;
        if request_id.raft_group_id != route.raft_group_id {
            return Err(Error::InvalidArgument(
                "transaction status request group does not match its route".to_string(),
            ));
        }
        if txn_id.0 == 0 {
            return Err(Error::InvalidArgument(
                "transaction status request requires a non-zero transaction ID".to_string(),
            ));
        }
        let deadline = Instant::now().checked_add(timeout).ok_or_else(|| {
            Error::InvalidArgument("transaction status deadline overflowed".into())
        })?;
        let mut current_route = route.clone();
        let mut request = TabletTransactionStatusRequest {
            request_id,
            tablet_id: route.tablet_id,
            tablet_epoch: route.tablet_epoch,
            txn_id,
            deadline_remaining_ms: None,
        };
        let mut attempted_replicas = BTreeSet::new();
        let mut last_error = None;
        let mut attempt = 0_u32;

        while !deadline.saturating_duration_since(Instant::now()).is_zero() {
            let (target_replica, target) =
                match next_unattempted_replica(&current_route, &attempted_replicas) {
                    Ok(target) => target,
                    Err(_) => {
                        attempted_replicas.clear();
                        let backoff = retry_backoff(
                            attempt,
                            deadline.saturating_duration_since(Instant::now()),
                        );
                        if !backoff.is_zero() {
                            thread::sleep(backoff);
                        }
                        continue;
                    }
                };
            attempted_replicas.insert((current_route.raft_group_id, target_replica));
            let attempt_timeout = retry_attempt_timeout(
                deadline,
                attempt.min(MAX_TABLET_RETRY_ATTEMPTS.saturating_sub(1)),
            );
            if attempt_timeout.is_zero() {
                break;
            }
            request.tablet_id = current_route.tablet_id;
            request.tablet_epoch = current_route.tablet_epoch;
            request.request_id.raft_group_id = current_route.raft_group_id;

            match self.transaction_status_to(
                target,
                current_route.raft_group_id,
                request.clone(),
                attempt_timeout,
                deadline,
            ) {
                Ok(status) => {
                    self.record_successful_leader(&current_route, target_replica);
                    return Ok(status);
                }
                Err(error) => {
                    let error = self.stale_if_merged(&current_route, error);
                    if !is_retryable_tablet_error(&error) {
                        return Err(error);
                    }
                    if matches!(error, Error::StaleTabletEpoch { .. }) {
                        return Err(error);
                    }
                    self.update_route_after_error(&mut current_route, target_replica, &error);
                    last_error = Some(error);
                    attempt = attempt.saturating_add(1);
                    let backoff =
                        retry_backoff(attempt, deadline.saturating_duration_since(Instant::now()));
                    if !backoff.is_zero() {
                        thread::sleep(backoff);
                    }
                }
            }
        }

        Err(last_error.unwrap_or_else(|| Error::TabletUnavailable {
            reason: "transaction status read retry deadline elapsed".to_string(),
        }))
    }

    /// Inspect the snapshot-visible row and any conflicting intent together
    /// on the participant tablet. The result is read-only; terminal intent
    /// resolution must be submitted as a separate replicated command.
    pub fn inspect_point(
        &self,
        route: &TabletRoute,
        request_id: RequestId,
        row_key: RowKey,
        read_timestamp: Timestamp,
        timeout: Duration,
    ) -> Result<TabletPointReadInspection> {
        ensure_snapshot_not_collected(&self.metadata, read_timestamp)?;
        route
            .validate()
            .map_err(|error| Error::InvalidArgument(error.to_string()))?;
        if request_id.raft_group_id != route.raft_group_id {
            return Err(Error::InvalidArgument(
                "point inspection request group does not match its route".to_string(),
            ));
        }
        let mut request = TabletPointInspectionRequest {
            request_id,
            tablet_id: route.tablet_id,
            tablet_epoch: route.tablet_epoch,
            row_key,
            read_timestamp,
            deadline_remaining_ms: None,
        };
        let deadline = Instant::now()
            .checked_add(timeout)
            .ok_or_else(|| Error::InvalidArgument("point inspection deadline overflowed".into()))?;
        let mut current_route = route.clone();
        let mut attempted_replicas = BTreeSet::new();
        let mut last_error = None;
        let mut attempt = 0_u32;

        while !deadline.saturating_duration_since(Instant::now()).is_zero() {
            let (target_replica, target) =
                match next_unattempted_replica(&current_route, &attempted_replicas) {
                    Ok(target) => target,
                    Err(_) => {
                        attempted_replicas.clear();
                        let backoff = retry_backoff(
                            attempt,
                            deadline.saturating_duration_since(Instant::now()),
                        );
                        if !backoff.is_zero() {
                            thread::sleep(backoff);
                        }
                        continue;
                    }
                };
            attempted_replicas.insert((current_route.raft_group_id, target_replica));
            let attempt_timeout = retry_attempt_timeout(
                deadline,
                attempt.min(MAX_TABLET_RETRY_ATTEMPTS.saturating_sub(1)),
            );
            if attempt_timeout.is_zero() {
                break;
            }
            request.tablet_id = current_route.tablet_id;
            request.tablet_epoch = current_route.tablet_epoch;
            request.request_id.raft_group_id = current_route.raft_group_id;

            match self.point_inspection_to(
                target,
                current_route.raft_group_id,
                request.clone(),
                attempt_timeout,
                deadline,
            ) {
                Ok(inspection) => {
                    self.record_successful_leader(&current_route, target_replica);
                    return Ok(inspection);
                }
                Err(error) => {
                    let error = self.stale_if_merged(&current_route, error);
                    if !is_retryable_tablet_error(&error) {
                        return Err(error);
                    }
                    let route_refreshed =
                        if let Error::StaleTabletEpoch { current_epoch, .. } = &error {
                            if *current_epoch == 0 {
                                false
                            } else if let Ok(refreshed) = self.lookup_tablet_route(
                                request.row_key.table_id,
                                &request.row_key.primary_key_bytes,
                            ) {
                                current_route = refreshed;
                                true
                            } else {
                                false
                            }
                        } else {
                            false
                        };
                    if route_refreshed {
                        attempted_replicas
                            .retain(|(group_id, _)| *group_id != current_route.raft_group_id);
                    }
                    self.update_route_after_error(&mut current_route, target_replica, &error);
                    last_error = Some(error);
                    attempt = attempt.saturating_add(1);
                    let backoff =
                        retry_backoff(attempt, deadline.saturating_duration_since(Instant::now()));
                    if !backoff.is_zero() {
                        thread::sleep(backoff);
                    }
                }
            }
        }

        Err(last_error.unwrap_or_else(|| Error::TabletUnavailable {
            reason: "point inspection retry deadline elapsed".to_string(),
        }))
    }

    /// Read one bounded scan page, retrying leader and transport failures on
    /// the same logical fragment. A stale epoch is returned to the executor so
    /// it can re-resolve the unfinished logical span; selecting one replacement
    /// tablet here would be incorrect after a split.
    #[allow(clippy::too_many_arguments)]
    pub fn scan_page(
        &self,
        route: &TabletRoute,
        request_id: RequestId,
        span: &ScanSpan,
        resume_after: Option<&[u8]>,
        read_timestamp: Timestamp,
        max_rows: u32,
        max_bytes: u32,
        timeout: Duration,
        reverse: bool,
    ) -> Result<TabletScanBatch> {
        route
            .validate()
            .map_err(|error| Error::InvalidArgument(error.to_string()))?;
        let request = TabletScanRequest {
            request_id,
            tablet_id: route.tablet_id,
            tablet_epoch: route.tablet_epoch,
            start_key: span.start_key.clone(),
            end_key: span.end_key.clone(),
            resume_after: resume_after.map(ToOwned::to_owned),
            read_timestamp,
            max_rows,
            max_bytes,
            rpc_attempt_id: None,
            deadline_remaining_ms: None,
            intent_only: false,
            reverse,
        };
        self.scan_request(route, request, timeout)
    }

    /// Enumerate a bounded page of tablet intents for the background cleaner.
    /// The distinct request mode returns lock metadata only and never reads or
    /// changes MVCC rows on behalf of the cleaner.
    #[allow(clippy::too_many_arguments)]
    pub fn scan_intents_page(
        &self,
        route: &TabletRoute,
        request_id: RequestId,
        span: &ScanSpan,
        resume_after: Option<&[u8]>,
        max_rows: u32,
        max_bytes: u32,
        timeout: Duration,
    ) -> Result<TabletScanBatch> {
        route
            .validate()
            .map_err(|error| Error::InvalidArgument(error.to_string()))?;
        let request = TabletScanRequest {
            request_id,
            tablet_id: route.tablet_id,
            tablet_epoch: route.tablet_epoch,
            start_key: span.start_key.clone(),
            end_key: span.end_key.clone(),
            resume_after: resume_after.map(ToOwned::to_owned),
            read_timestamp: Timestamp(1),
            max_rows,
            max_bytes,
            rpc_attempt_id: None,
            deadline_remaining_ms: None,
            intent_only: true,
            reverse: false,
        };
        self.scan_request(route, request, timeout)
    }

    fn scan_request(
        &self,
        route: &TabletRoute,
        mut request: TabletScanRequest,
        timeout: Duration,
    ) -> Result<TabletScanBatch> {
        if !request.intent_only {
            ensure_snapshot_not_collected(&self.metadata, request.read_timestamp)?;
        }
        route
            .validate()
            .map_err(|error| Error::InvalidArgument(error.to_string()))?;
        request
            .validate()
            .map_err(|error| Error::InvalidArgument(error.to_string()))?;
        let deadline = std::time::Instant::now()
            .checked_add(timeout)
            .ok_or_else(|| {
                Error::InvalidArgument("tablet scan retry deadline overflowed".into())
            })?;
        let mut current_route = route.clone();
        let mut last_error = None;
        let mut attempted_replicas = BTreeSet::new();

        let mut attempt = 0_u32;

        while Instant::now() < deadline {
            let (target_replica, target) =
                match next_unattempted_replica(&current_route, &attempted_replicas) {
                    Ok(target) => target,
                    Err(_) => {
                        attempted_replicas.clear();
                        thread::sleep(retry_backoff(
                            attempt,
                            deadline.saturating_duration_since(Instant::now()),
                        ));
                        continue;
                    }
                };
            attempted_replicas.insert((current_route.raft_group_id, target_replica));
            let attempt_timeout = retry_attempt_timeout(deadline, attempt);
            if attempt_timeout.is_zero() {
                break;
            }

            request.tablet_id = current_route.tablet_id;
            request.tablet_epoch = current_route.tablet_epoch;
            request.request_id.raft_group_id = current_route.raft_group_id;
            match self.scan_page_to(
                target,
                current_route.raft_group_id,
                request.clone(),
                attempt_timeout,
                deadline,
            ) {
                Ok(batch) => {
                    batch
                        .validate_for(&request)
                        .map_err(|error| Error::CorruptData(error.to_string()))?;
                    self.record_successful_leader(&current_route, target_replica);
                    return Ok(batch);
                }
                Err(error) if is_retryable_tablet_error(&error) => {
                    let error = self.stale_if_merged(&current_route, error);
                    if matches!(error, Error::StaleTabletEpoch { .. }) {
                        return Err(error);
                    }
                    attempt = attempt.saturating_add(1);
                    self.update_route_after_error(&mut current_route, target_replica, &error);
                    last_error = Some(error);
                    let backoff = retry_backoff(
                        attempt,
                        deadline.saturating_duration_since(std::time::Instant::now()),
                    );
                    if !backoff.is_zero() {
                        thread::sleep(backoff);
                    }
                }
                Err(error) => return Err(error),
            }
        }

        Err(last_error.unwrap_or_else(|| Error::TabletUnavailable {
            reason: "tablet scan retry deadline elapsed".to_string(),
        }))
    }
}

impl TabletGateway for TabletRpcClient {
    fn lookup_tablet_route(&self, table_id: TableId, key: &[u8]) -> Result<TabletRoute> {
        TabletRpcClient::lookup_tablet_route(self, table_id, key)
    }

    fn read_point(
        &self,
        route: &TabletRoute,
        request_id: RequestId,
        row_key: RowKey,
        read_timestamp: Timestamp,
        timeout: Duration,
    ) -> Result<Option<Vec<u8>>> {
        TabletRpcClient::read_point(self, route, request_id, row_key, read_timestamp, timeout)
    }

    fn start_point_read(
        &self,
        row_key: RowKey,
        client_id: u128,
        read_timestamp: Timestamp,
        timeout: Duration,
        done: PointReadCallback,
    ) -> Result<PointReadTicket> {
        TabletRpcClient::start_point_read(self, row_key, client_id, read_timestamp, timeout, done)
    }

    fn inspect_point(
        &self,
        route: &TabletRoute,
        request_id: RequestId,
        row_key: RowKey,
        read_timestamp: Timestamp,
        timeout: Duration,
    ) -> Result<TabletPointReadInspection> {
        TabletRpcClient::inspect_point(self, route, request_id, row_key, read_timestamp, timeout)
    }

    fn transaction_status(
        &self,
        route: &TabletRoute,
        request_id: RequestId,
        txn_id: TxnId,
        timeout: Duration,
    ) -> Result<Option<TxnStatusRecord>> {
        TabletRpcClient::transaction_status(self, route, request_id, txn_id, timeout)
    }

    fn lookup_scan_routes(
        &self,
        table_id: TableId,
        span: &ScanSpan,
    ) -> Result<Vec<TabletScanRoute>> {
        TabletRpcClient::lookup_scan_routes(self, table_id, span)
    }

    fn scan_page(
        &self,
        route: &TabletRoute,
        request_id: RequestId,
        span: &ScanSpan,
        resume_after: Option<&[u8]>,
        read_timestamp: Timestamp,
        max_rows: u32,
        max_bytes: u32,
        timeout: Duration,
        reverse: bool,
    ) -> Result<TabletScanBatch> {
        TabletRpcClient::scan_page(
            self,
            route,
            request_id,
            span,
            resume_after,
            read_timestamp,
            max_rows,
            max_bytes,
            timeout,
            reverse,
        )
    }

    fn submit_command(
        &self,
        route: &TabletRoute,
        request_id: RequestId,
        command: TabletCommand,
        timeout: Duration,
    ) -> Result<TabletCommandApplyOutcome> {
        TabletRpcClient::submit_command(self, route, request_id, command, timeout)
    }

    fn submit_command_with_identity(
        &self,
        route: &TabletRoute,
        request_id: RequestId,
        logical_command_id: LogicalCommandId,
        command: TabletCommand,
        timeout: Duration,
    ) -> Result<TabletCommandApplyOutcome> {
        TabletRpcClient::submit_command_with_identity(
            self,
            route,
            request_id,
            Some(logical_command_id),
            command,
            timeout,
        )
    }

    fn submit_command_with_identity_and_ack(
        &self,
        route: &TabletRoute,
        request_id: RequestId,
        logical_command_id: LogicalCommandId,
        acknowledged_through: Option<u64>,
        command: TabletCommand,
        timeout: Duration,
    ) -> Result<TabletCommandApplyOutcome> {
        TabletRpcClient::submit_command_with_identity_and_ack(
            self,
            route,
            request_id,
            Some(logical_command_id),
            acknowledged_through,
            command,
            timeout,
        )
    }

    fn query_original_outcome(
        &self,
        route: &TabletRoute,
        request_id: RequestId,
        logical_command_id: LogicalCommandId,
        timeout: Duration,
    ) -> Result<Option<CachedTabletCommandOutcome>> {
        TabletRpcClient::query_original_outcome(
            self,
            route,
            request_id,
            logical_command_id,
            timeout,
        )
    }
}

#[cfg(test)]
mod tests;
