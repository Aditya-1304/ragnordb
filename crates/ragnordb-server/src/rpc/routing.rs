use super::*;
use ragnordb_common::command_codec::{CommitCommand, ResolveIntentCommand, RollbackCommand};

#[derive(Debug, Clone)]
pub(super) struct RoutingSnapshot {
    pub(super) generation: u64,
    pub(super) tables: BTreeMap<TableId, TableRoutingSnapshot>,
    /// Global ordered index lets background workers seek directly to a route
    /// cursor instead of rescanning every route on every bounded page.
    pub(super) routes_by_tablet: BTreeMap<(TableId, TabletId), TabletRoute>,
    pub(super) start_keys: BTreeMap<TabletId, (TableId, Vec<u8>)>,
}

#[derive(Debug, Clone)]
pub(super) struct TableRoutingSnapshot {
    router: Arc<TabletRouter>,
    pub(super) routes_by_tablet: BTreeMap<ragnordb_common::ids::TabletId, TabletRoute>,
}

impl TabletRpcClient {
    /// Load a complete routing snapshot, rebuilding it only after the
    /// metadata publication generation changes.
    ///
    /// The metadata state is immutable after publication. Building the
    /// derived view is therefore safe outside the snapshot lock; the short
    /// write section only swaps one Arc after all tables and routes have
    /// passed validation.
    pub(super) fn routing_snapshot(&self) -> Result<Arc<RoutingSnapshot>> {
        let (generation, state) = self.metadata.state_snapshot_with_generation();
        {
            let current = self
                .routing_snapshot
                .read()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if current.generation == generation {
                return Ok(current.clone());
            }
        }

        let mut replacement = build_routing_snapshot(generation, &state)?;
        let mut current = self
            .routing_snapshot
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if current.generation < generation {
            for (tablet_id, start) in &current.start_keys {
                replacement
                    .start_keys
                    .entry(*tablet_id)
                    .or_insert_with(|| start.clone());
            }
            *current = Arc::new(replacement);
        }
        Ok(current.clone())
    }

    fn route_with_leader_hint(&self, base_route: &TabletRoute) -> Result<TabletRoute> {
        let mut route = base_route.clone();
        let published_leader = self
            .handles
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(&route.raft_group_id)
            .and_then(|handle| handle.status().leader_replica_id)
            .map(ReplicaId)
            .filter(|leader| {
                route
                    .replicas
                    .iter()
                    .any(|replica| replica.replica_id == *leader)
            });
        if let Some(leader) = published_leader {
            route.leader_replica_id = leader;
        }
        if let Some(cached_leader) = self.cached_leader_for(&route) {
            route.leader_replica_id = cached_leader;
        }
        route
            .validate()
            .map_err(|error| Error::CorruptData(error.to_string()))?;
        self.cache_authoritative_route(&route);
        Ok(route)
    }

    /// Resolve the current committed metadata route for one point key.
    ///
    /// Metadata placement is read-only here. The returned leader is only a
    /// hint; a tablet response may refresh it after a leadership transition.
    pub fn lookup_tablet_route(&self, table_id: TableId, key: &[u8]) -> Result<TabletRoute> {
        let snapshot = self.routing_snapshot()?;
        let table = snapshot.tables.get(&table_id).ok_or_else(|| {
            Error::SchemaMismatch(format!("metadata has no table {}", table_id.0))
        })?;
        let tablet_id = table.router.route_point(key)?;
        let route = table.routes_by_tablet.get(&tablet_id).ok_or_else(|| {
            Error::CorruptData("metadata route selected an unknown tablet".to_string())
        })?;
        self.route_with_leader_hint(route)
    }

    /// Resolve one logical span against a single committed metadata snapshot.
    /// The returned physical routes are deliberately paired with clipped
    /// logical fragments so a stale epoch can be re-resolved without treating
    /// the original tablet-ID list as progress.
    pub fn lookup_scan_routes(
        &self,
        table_id: TableId,
        span: &ScanSpan,
    ) -> Result<Vec<TabletScanRoute>> {
        span.validate()?;
        let snapshot = self.routing_snapshot()?;
        let table = snapshot.tables.get(&table_id).ok_or_else(|| {
            Error::SchemaMismatch(format!("metadata has no table {}", table_id.0))
        })?;
        table
            .router
            .route_scan_fragments(span)?
            .into_iter()
            .map(|fragment| {
                let route = table
                    .routes_by_tablet
                    .get(&fragment.tablet_id)
                    .ok_or_else(|| {
                        Error::CorruptData(
                            "metadata scan route selected an unknown tablet".to_string(),
                        )
                    })?;
                Ok(TabletScanRoute {
                    route: self.route_with_leader_hint(route)?,
                    span: fragment.span,
                })
            })
            .collect()
    }

    /// Return one route for every tablet in the current committed metadata
    /// view. Background lifecycle workers use this snapshot to schedule bounded
    /// per-tablet work without enumerating physical Raft groups independently.
    pub fn all_tablet_routes(&self) -> Result<Vec<(TableId, TabletRoute)>> {
        self.all_tablet_routes_with_generation()
            .map(|(_, routes)| routes)
    }

    pub fn all_tablet_routes_with_generation(&self) -> Result<(u64, Vec<(TableId, TabletRoute)>)> {
        let snapshot = self.routing_snapshot()?;
        let routes = snapshot
            .routes_by_tablet
            .iter()
            .map(|((table_id, _tablet_id), route)| {
                Ok((*table_id, self.route_with_leader_hint(route)?))
            })
            .collect::<Result<Vec<_>>>()?;
        Ok((snapshot.generation, routes))
    }

    /// Return one bounded, lexicographically ordered page of committed tablet
    /// routes. Cleaner scheduling uses this cursor instead of cloning every
    /// route into a per-pass work list.
    pub fn tablet_route_page_with_generation(
        &self,
        after: Option<(TableId, TabletId)>,
        limit: usize,
    ) -> Result<TabletRoutePage> {
        if limit == 0 {
            return Err(Error::InvalidArgument(
                "tablet route page limit must be non-zero".into(),
            ));
        }
        let snapshot = self.routing_snapshot()?;
        use std::ops::Bound::{Excluded, Unbounded};

        let candidates = match after {
            Some(cursor) => snapshot
                .routes_by_tablet
                .range((Excluded(cursor), Unbounded))
                .take(limit.saturating_add(1))
                .collect::<Vec<_>>(),
            None => snapshot
                .routes_by_tablet
                .iter()
                .take(limit.saturating_add(1))
                .collect::<Vec<_>>(),
        };
        let has_more = candidates.len() > limit;
        let routes = candidates
            .into_iter()
            .take(limit)
            .map(|((table_id, _tablet_id), route)| {
                Ok((*table_id, self.route_with_leader_hint(route)?))
            })
            .collect::<Result<Vec<_>>>()?;
        Ok((snapshot.generation, routes, has_more))
    }

    /// Return the local tablet lifecycle status when this node hosts the
    /// requested group. This is intentionally read-only: callers use the
    /// serving-leader bit to distinguish an elected Raft leader from a tablet
    /// that has completed its current-term activation boundary.
    pub fn merged_away_tablets(&self) -> Vec<u64> {
        self.metadata.state_snapshot().merged_away_tablets()
    }

    pub fn tablet_status(&self, group_id: RaftGroupId) -> Option<ReplicatedTabletStatus> {
        self.handles
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(&group_id)
            .map(|handle| handle.status())
    }

    fn cached_leader_for(&self, route: &TabletRoute) -> Option<ReplicaId> {
        let cache = self
            .route_cache
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let cached = cache.get(route.tablet_id)?;
        (cached.raft_group_id == route.raft_group_id
            && cached.tablet_epoch == route.tablet_epoch
            && cached.replicas == route.replicas)
            .then(|| cache.leader_hint(route.tablet_id).ok().flatten())
            .flatten()
    }

    fn cache_authoritative_route(&self, route: &TabletRoute) {
        // Route publication is immutable on the request path. The read check
        // keeps the common route-cache hit off the write lock; only a new or
        // topology-changed identity enters the short publication section.
        {
            let cache = self
                .route_cache
                .read()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if cache
                .get(route.tablet_id)
                .is_some_and(|cached| same_route_identity(cached, route))
            {
                return;
            }
        }

        let mut cache = self
            .route_cache
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if cache
            .get(route.tablet_id)
            .is_some_and(|cached| same_route_identity(cached, route))
        {
            return;
        }
        let _ = cache.insert(route.clone());
    }

    pub(super) fn record_successful_leader(&self, route: &TabletRoute, leader: ReplicaId) {
        let mut updated = route.clone();
        if !apply_leader_hint(&mut updated, leader) {
            return;
        }

        let mut cache = self
            .route_cache
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        match cache.get(route.tablet_id).cloned() {
            Some(cached) if same_route_identity(&cached, route) => {
                let _ = cache.update_leader(route.tablet_id, leader);
            }
            Some(_) => {}
            None => {
                let _ = cache.insert(updated);
            }
        }
    }

    pub(super) fn route_after_merge(&self, tablet_id: TabletId) -> Option<TabletRoute> {
        let snapshot = self.routing_snapshot().ok()?;
        let (table_id, start_key) = snapshot.start_keys.get(&tablet_id)?;
        self.lookup_tablet_route(*table_id, start_key)
            .ok()
            .filter(|route| route.tablet_id != tablet_id)
    }

    pub(super) fn stale_if_merged(&self, route: &TabletRoute, error: Error) -> Error {
        if !is_retryable_tablet_error(&error)
            || matches!(error, Error::StaleTabletEpoch { .. })
            || self
                .metadata
                .state_snapshot()
                .tablet(route.tablet_id)
                .is_some()
        {
            return error;
        }
        Error::StaleTabletEpoch {
            current_epoch: route.tablet_epoch + 1,
            expected_epoch: route.tablet_epoch,
        }
    }

    pub(super) fn update_route_after_error(
        &self,
        route: &mut TabletRoute,
        rejected_leader: ReplicaId,
        error: &Error,
    ) {
        let mut cache = self
            .route_cache
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        match error {
            Error::NotLeader {
                leader_id: Some(leader_id),
            } => {
                let leader = ReplicaId(*leader_id);
                if apply_leader_hint(route, leader) {
                    let _ = cache.update_leader_if_current(
                        route.tablet_id,
                        Some(rejected_leader),
                        Some(leader),
                    );
                } else {
                    let _ = cache.invalidate_leader(route.tablet_id, rejected_leader);
                }
            }
            Error::NotLeader { leader_id: None } | Error::LeaderUnknown => {
                let _ = cache.invalidate_leader(route.tablet_id, rejected_leader);
            }
            Error::ProposalUnavailable { .. }
            | Error::TabletUnavailable { .. }
            | Error::RequestOutcomeUnknown { .. } => {
                // A transport timeout can leave the destination's outcome
                // unknown, but it still proves that this gateway must not
                // keep selecting the failed replica as its cached leader.
                // Mutation callers resolve the original identity separately;
                // read callers can immediately use the remaining placement.
                let _ = cache.invalidate_leader(route.tablet_id, rejected_leader);
            }
            _ => {}
        }
    }

    pub(super) fn route_for_command(
        &self,
        route: &TabletRoute,
        command: &TabletCommand,
        allow_topology_move: bool,
    ) -> Option<TabletRoute> {
        let keys: Vec<&[u8]> = match command {
            TabletCommand::SingleShardCommit(command) => {
                command.writes.iter().map(|w| w.key.as_slice()).collect()
            }
            TabletCommand::Commit(CommitCommand { keys, .. })
            | TabletCommand::Rollback(RollbackCommand { keys, .. })
            | TabletCommand::ResolveIntent(ResolveIntentCommand { keys, .. }) => {
                keys.iter().map(Vec::as_slice).collect()
            }
            TabletCommand::PublishAbortedTransactionStatus(command) => {
                vec![&command.status_record.primary_key]
            }
            TabletCommand::HeartbeatTransactionStatus(command) => {
                vec![&command.expected_status.primary_key]
            }
            TabletCommand::ExpirePendingTransactionStatus(command) => {
                vec![&command.expected_status.primary_key]
            }
            TabletCommand::Prewrite(_)
            | TabletCommand::PruneTransactionStatuses(_)
            | TabletCommand::Split(_)
            | TabletCommand::Merge(_)
            | TabletCommand::Catalog(_)
            | TabletCommand::Noop(_) => return None,
        };
        let mut current: Option<TabletRoute> = None;
        for key in keys {
            let row_key = ragnordb_storage::key::decode_row_key(key).ok()?;
            let next = self
                .lookup_tablet_route(row_key.table_id, &row_key.primary_key_bytes)
                .ok()?;
            if current
                .as_ref()
                .is_some_and(|current| current.tablet_id != next.tablet_id)
            {
                return None;
            }
            current.get_or_insert(next);
        }
        current.filter(|next| allow_topology_move || next.raft_group_id == route.raft_group_id)
    }
}

fn build_routing_snapshot(generation: u64, state: &MetadataState) -> Result<RoutingSnapshot> {
    let mut tables = BTreeMap::new();
    let mut global_routes_by_tablet = BTreeMap::new();
    let mut start_keys = BTreeMap::new();
    for schema in state.list_tables() {
        let table_id = schema.id;
        let descriptors = state.tablets_for_table(table_id);
        if descriptors.is_empty() && schema.is_dropped() {
            continue;
        }
        let router = TabletRouter::new(table_id, &descriptors).map_err(|error| {
            Error::CorruptData(format!(
                "metadata route for table {} is invalid: {error}",
                table_id.0
            ))
        })?;

        let mut routes_by_tablet = BTreeMap::new();
        for descriptor in descriptors {
            if let ragnordb_common::metadata_codec::PartitionSpec::Range { start_key, .. } =
                &descriptor.partition
            {
                start_keys.insert(descriptor.tablet_id, (table_id, start_key.clone()));
            }
            let placement = state
                .desired_placement(descriptor.tablet_id)
                .ok_or_else(|| {
                    Error::CorruptData(format!(
                        "tablet {} has no desired placement",
                        descriptor.tablet_id.0
                    ))
                })?;
            let replicas = placement
                .replicas
                .iter()
                .map(|replica| ReplicaRoute {
                    replica_id: replica.replica_id,
                    node_id: replica.node_id,
                })
                .collect::<Vec<_>>();
            let leader_replica_id = placement
                .replicas
                .iter()
                .find(|replica| replica.role == DesiredReplicaRole::Voter)
                .or_else(|| placement.replicas.first())
                .map(|replica| replica.replica_id)
                .ok_or_else(|| {
                    Error::CorruptData("tablet placement has no replicas".to_string())
                })?;
            let route = TabletRoute {
                raft_group_id: descriptor.raft_group_id,
                tablet_id: descriptor.tablet_id,
                tablet_epoch: descriptor.tablet_epoch,
                leader_replica_id,
                replicas: replicas.into(),
            };
            route
                .validate()
                .map_err(|error| Error::CorruptData(error.to_string()))?;
            if routes_by_tablet
                .insert(descriptor.tablet_id, route.clone())
                .is_some()
            {
                return Err(Error::CorruptData(format!(
                    "metadata contains duplicate tablet {} in table {}",
                    descriptor.tablet_id.0, table_id.0
                )));
            }
            if global_routes_by_tablet
                .insert((table_id, descriptor.tablet_id), route)
                .is_some()
            {
                return Err(Error::CorruptData(format!(
                    "metadata contains duplicate route for tablet {} in table {}",
                    descriptor.tablet_id.0, table_id.0
                )));
            }
        }

        tables.insert(
            table_id,
            TableRoutingSnapshot {
                router: Arc::new(router),
                routes_by_tablet,
            },
        );
    }

    Ok(RoutingSnapshot {
        generation,
        tables,
        routes_by_tablet: global_routes_by_tablet,
        start_keys,
    })
}

pub(super) fn apply_leader_hint(route: &mut TabletRoute, leader: ReplicaId) -> bool {
    if route.node_for_replica(leader).is_none() {
        return false;
    }
    route.leader_replica_id = leader;
    true
}

fn same_route_identity(left: &TabletRoute, right: &TabletRoute) -> bool {
    left.raft_group_id == right.raft_group_id
        && left.tablet_id == right.tablet_id
        && left.tablet_epoch == right.tablet_epoch
        && left.replicas == right.replicas
}
