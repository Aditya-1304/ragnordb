use super::{split::*, *};
use crate::{
    node_lifecycle::eligible_replacement_nodes, replicated_tablet::ReplicatedTabletHandle,
};
use ragnordb_common::command_codec::{NoopCommand, TabletCommand};

const MOVE_TIMEOUT: Duration = Duration::from_secs(300);
const NODE_RETRY: Duration = Duration::from_secs(300);
const TRANSFER_RETRY: Duration = Duration::from_secs(30);
const TRANSFER_ATTEMPT: Duration = Duration::from_millis(500);
const TRANSFER_POLL: Duration = Duration::from_millis(50);
const CAUGHT_UP_ENTRIES: u64 = 1024;
const MAX_MOVES: usize = 2;

fn is_active(state: &MetadataState, node_id: NodeId) -> bool {
    state
        .nodes()
        .any(|node| node.node_id == node_id && node.lifecycle == NodeLifecycle::Active)
}

fn leader_assignment(state: &MetadataState) -> BTreeMap<TabletId, (NodeId, ReplicaId)> {
    let mut assigned = state
        .nodes()
        .filter(|node| node.lifecycle == NodeLifecycle::Active)
        .map(|node| (node.node_id, 0))
        .collect::<BTreeMap<_, usize>>();
    let mut tablets = state.tablets().collect::<Vec<_>>();
    tablets.sort_by_key(|descriptor| descriptor.tablet_id);
    let mut leaders = BTreeMap::new();
    for descriptor in tablets {
        let Some(placement) = state.desired_placement(descriptor.tablet_id) else {
            continue;
        };
        let preferred = &placement.placement_policy.preferred_leader_nodes;
        let Some(replica) = placement
            .replicas
            .iter()
            .filter(|replica| {
                replica.role == DesiredReplicaRole::Voter
                    && assigned.contains_key(&replica.node_id)
                    && (preferred.is_empty() || preferred.contains(&replica.node_id))
            })
            .min_by_key(|replica| (assigned[&replica.node_id], replica.node_id))
        else {
            continue;
        };
        *assigned.entry(replica.node_id).or_default() += 1;
        leaders.insert(descriptor.tablet_id, (replica.node_id, replica.replica_id));
    }
    leaders
}

impl TabletSplitter {
    pub(super) fn finish_moves(&self, state: &MetadataState) -> Result<()> {
        let now = Instant::now();
        {
            let mut progress = self.progress();
            let Progress {
                moves,
                node_retry_at,
                ..
            } = &mut *progress;
            moves.retain(|tablet_id, (pending, _)| {
                if state.replica_move(*tablet_id) == Some(pending) {
                    return true;
                }
                let moved = state.desired_placement(*tablet_id).is_none_or(|placement| {
                    placement
                        .replicas
                        .iter()
                        .any(|replica| replica.replica_id == pending.target_replica_id)
                });
                if !moved {
                    node_retry_at.insert(pending.target_node_id, now + NODE_RETRY);
                }
                false
            });
            node_retry_at.retain(|_, at| *at > now);
            for pending in state.replica_moves() {
                moves.entry(pending.tablet_id).or_insert((*pending, now));
            }
        }
        for pending in state.replica_moves() {
            let Some(handle) = state
                .tablet(pending.tablet_id)
                .and_then(|descriptor| self.led_tablet(descriptor))
            else {
                continue;
            };
            let status = handle.status();
            let target = pending.target_replica_id.0;
            let joined = status.voters.contains(&target)
                && status.outgoing_voters.is_empty()
                && status.replica_match_indices.iter().any(|(replica, index)| {
                    *replica == target && index + CAUGHT_UP_ENTRIES >= status.commit_index
                });
            let expired = self
                .progress()
                .moves
                .get(&pending.tablet_id)
                .is_some_and(|(_, since)| since.elapsed() > MOVE_TIMEOUT);
            let abort = !is_active(state, pending.target_node_id) || (expired && !joined);
            if joined || abort {
                self.propose(MetadataCommand::FinishReplicaMove {
                    tablet_id: pending.tablet_id,
                    target_replica_id: pending.target_replica_id,
                    abort,
                })?;
                tracing::info!(
                    tablet_id = pending.tablet_id.0,
                    target_node_id = pending.target_node_id.0,
                    abort,
                    "replica move ended"
                );
            }
        }
        Ok(())
    }

    fn leads_metadata(&self) -> bool {
        self.host_status
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .groups
            .iter()
            .any(|group| {
                group.identity.raft_group_id == self.metadata_group
                    && group.role == Some(MultiRaftRole::Leader)
            })
    }

    pub(super) fn balance_replicas(&self, state: &MetadataState) -> Result<()> {
        if !self.rebalance || !self.leads_metadata() || state.replica_moves().count() >= MAX_MOVES {
            return Ok(());
        }
        let mut counts = state
            .nodes()
            .filter(|node| node.lifecycle == NodeLifecycle::Active)
            .map(|node| (node.node_id, 0))
            .collect::<BTreeMap<_, usize>>();
        let placements = state
            .tablets()
            .filter_map(|descriptor| state.desired_placement(descriptor.tablet_id))
            .collect::<Vec<_>>();
        for replica in placements.iter().flat_map(|placement| &placement.replicas) {
            if let Some(count) = counts.get_mut(&replica.node_id) {
                *count += 1;
            }
        }
        let mut order = counts.into_iter().collect::<Vec<_>>();
        order.sort_by_key(|(node_id, count)| (*count, *node_id));
        let resting = self.progress().node_retry_at.clone();
        for (source, most) in order.iter().rev() {
            for (target, fewest) in &order {
                if most.saturating_sub(*fewest) < 2 {
                    break;
                }
                if resting.contains_key(target) {
                    continue;
                }
                let candidate = placements.iter().find_map(|placement| {
                    let replica = placement
                        .replicas
                        .iter()
                        .find(|replica| replica.node_id == *source)?;
                    (!state.tablet_is_changing(placement.tablet_id)
                        && eligible_replacement_nodes(state, placement, *source).contains(target))
                    .then_some((placement.tablet_id, replica.replica_id))
                });
                if let Some((tablet_id, source_replica_id)) = candidate {
                    return self.propose(MetadataCommand::BeginReplicaMove {
                        tablet_id,
                        source_replica_id,
                        target_node_id: *target,
                    });
                }
            }
        }
        Ok(())
    }

    pub(super) fn balance_leaders(&self, state: &MetadataState) -> Result<()> {
        if !self.rebalance {
            return Ok(());
        }
        let now = Instant::now();
        self.progress().transfer_retry_at.retain(|_, at| *at > now);
        for (tablet_id, (node_id, replica_id)) in leader_assignment(state) {
            if node_id == self.node_id
                || state.tablet_is_changing(tablet_id)
                || self.progress().transfer_retry_at.contains_key(&tablet_id)
            {
                continue;
            }
            let Some(handle) = state
                .tablet(tablet_id)
                .and_then(|descriptor| self.led_tablet(descriptor))
            else {
                continue;
            };
            let moved = self.transfer_leader(&handle, replica_id);
            if !matches!(moved, Ok(true)) {
                self.progress()
                    .transfer_retry_at
                    .insert(tablet_id, now + TRANSFER_RETRY);
            }
            return moved.map(|_| ());
        }
        Ok(())
    }

    fn transfer_leader(&self, handle: &ReplicatedTabletHandle, target: ReplicaId) -> Result<bool> {
        handle.change_topology(
            TabletCommand::Noop(NoopCommand),
            handle.status().tablet_epoch,
            TRANSFER_ATTEMPT,
        )?;
        let reached = handle.status().commit_index;
        let mut deadline = Instant::now() + TRANSFER_ATTEMPT;
        while !handle
            .status()
            .replica_match_indices
            .iter()
            .any(|(replica, index)| *replica == target.0 && *index >= reached)
        {
            if Instant::now() >= deadline {
                return Ok(false);
            }
            thread::sleep(SPLIT_POLL);
        }
        deadline = Instant::now() + TRANSFER_ATTEMPT;
        let mut next = Instant::now();
        while handle.is_leader() {
            if Instant::now() >= deadline {
                return Ok(false);
            }
            if Instant::now() >= next {
                handle.transfer_leader(target);
                next = Instant::now() + TRANSFER_POLL;
            }
            thread::sleep(SPLIT_POLL);
        }
        Ok(true)
    }
}
