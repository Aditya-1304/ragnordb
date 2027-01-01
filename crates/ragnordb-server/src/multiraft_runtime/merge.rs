use super::{split::*, *};
use crate::replicated_tablet::ReplicatedTabletStatus;
use ragnordb_common::{
    command_codec::{AbsorbTablet, MergeTablet, TabletCommand},
    metadata_codec::{MergePhase, MergeStep, PartitionSpec, TabletMerge},
};
use ragnordb_tablet::snapshot::MERGE_SEED_REPLICA;

pub(super) const MERGE_POLL: Duration = Duration::from_millis(10);
const SMALL_FOR: Duration = Duration::from_secs(10);
const PREPARE_TIMEOUT: Duration = Duration::from_secs(300);
const SEAL_TIMEOUT: Duration = Duration::from_secs(5);
const MERGE_RETRY: Duration = Duration::from_secs(60);

fn nodes(state: &MetadataState, tablet_id: TabletId) -> BTreeSet<NodeId> {
    state
        .desired_placement(tablet_id)
        .into_iter()
        .flat_map(|placement| &placement.replicas)
        .map(|replica| replica.node_id)
        .collect()
}

impl TabletSplitter {
    pub(super) fn merge_is_urgent(&self) -> bool {
        let busy_until = self.progress().busy_until;
        busy_until.is_some_and(|at| at > Instant::now())
            || self.metadata.state_snapshot().tablet_merges().any(|merge| {
                merge.phase != MergePhase::Preparing || merge.acknowledged.contains(&self.node_id)
            })
    }

    pub(super) fn advance_merges(&self) -> Result<()> {
        let state = self.metadata.state_snapshot();
        let mut first_error = self.forget_finished_merges(&state).err();
        for merge in state.tablet_merges() {
            if self.local_replica(&state, merge.tablet_id).is_none() {
                continue;
            }
            let since = {
                let mut progress = self.progress();
                let watch = progress
                    .merges
                    .entry(merge.tablet_id)
                    .or_insert_with(|| (merge.clone(), Instant::now()));
                if (watch.0.merged_tablet_id, watch.0.phase)
                    != (merge.merged_tablet_id, merge.phase)
                {
                    *watch = (merge.clone(), Instant::now());
                }
                watch.1
            };
            if let Err(error) = self.advance_merge(&state, merge, since.elapsed()) {
                first_error.get_or_insert(error);
            }
        }
        first_error.map_or(Ok(()), Err)
    }

    fn forget_finished_merges(&self, state: &MetadataState) -> Result<()> {
        let finished = self
            .progress()
            .merges
            .values()
            .map(|(merge, _)| merge.clone())
            .filter(|merge| {
                state
                    .tablet_merge(merge.tablet_id)
                    .is_none_or(|current| current.merged_tablet_id != merge.merged_tablet_id)
            })
            .collect::<Vec<_>>();
        for merge in finished {
            self.remove_seed(&merge)?;
            let mut progress = self.progress();
            progress.merges.remove(&merge.tablet_id);
            if state.tablet(merge.merged_tablet_id).is_some() {
                progress
                    .merge_retry_at
                    .insert(merge.tablet_id, Instant::now() + MERGE_RETRY);
            }
        }
        Ok(())
    }

    fn remove_seed(&self, merge: &TabletMerge) -> Result<()> {
        self.snapshots
            .remove_replica_state(
                merge.merged_raft_group_id,
                MERGE_SEED_REPLICA,
                merge.tablet_id,
            )
            .map(|_| ())
            .map_err(|error| Error::RecoveryFailed {
                reason: error.to_string(),
            })
    }

    fn merge_step(&self, merge: &TabletMerge, step: MergeStep) -> Result<()> {
        self.progress().busy_until = Some(Instant::now() + SPLIT_CHECK_INTERVAL);
        tracing::debug!(
            tablet_id = merge.tablet_id.0,
            merged_tablet_id = merge.merged_tablet_id.0,
            ?step,
            "tablet merge step"
        );
        self.propose(MetadataCommand::TabletMergeStep {
            tablet_id: merge.tablet_id,
            merged_tablet_id: merge.merged_tablet_id,
            step,
        })
    }

    fn advance_merge(
        &self,
        state: &MetadataState,
        merge: &TabletMerge,
        elapsed: Duration,
    ) -> Result<()> {
        let acknowledged = merge.acknowledged.contains(&self.node_id);
        let Some(descriptor) = state.tablet(merge.tablet_id) else {
            return Ok(());
        };
        let merged_leader = || {
            self.handle(merge.merged_raft_group_id)
                .filter(|handle| handle.is_leader())
        };
        match merge.phase {
            MergePhase::Preparing => {
                if elapsed > PREPARE_TIMEOUT {
                    return self.merge_step(merge, MergeStep::Abort);
                }
                if state.replica_move(merge.merged_tablet_id).is_some() {
                    return Ok(());
                }
                let kept = nodes(state, merge.tablet_id);
                let moving = nodes(state, merge.merged_tablet_id);
                if kept != moving {
                    let source = state
                        .desired_placement(merge.merged_tablet_id)
                        .into_iter()
                        .flat_map(|placement| &placement.replicas)
                        .find(|replica| !kept.contains(&replica.node_id));
                    if let (Some(_), Some(source), Some(target)) = (
                        self.led_tablet(descriptor),
                        source,
                        kept.difference(&moving).next(),
                    ) {
                        return self.propose(MetadataCommand::BeginReplicaMove {
                            tablet_id: merge.merged_tablet_id,
                            source_replica_id: source.replica_id,
                            target_node_id: *target,
                        });
                    }
                    return Ok(());
                }
                if !acknowledged
                    && self.is_settled(state, merge.tablet_id)?
                    && self.is_settled(state, merge.merged_tablet_id)?
                {
                    return self.merge_step(merge, MergeStep::Ready(self.node_id));
                }
            }
            MergePhase::Sealing => {
                if elapsed > SEAL_TIMEOUT {
                    return self.merge_step(merge, MergeStep::Abort);
                }
                if let Some(handle) = merged_leader()
                    && handle.status().tablet_epoch == merge.merged_epoch
                {
                    handle.change_topology(
                        TabletCommand::Merge(MergeTablet::Seal {
                            into: merge.tablet_id,
                        }),
                        merge.merged_epoch,
                        SPLIT_REPLY,
                    )?;
                }
                if !acknowledged
                    && self
                        .snapshots
                        .latest_snapshot(
                            merge.merged_raft_group_id,
                            MERGE_SEED_REPLICA,
                            merge.tablet_id,
                        )
                        .map_err(|error| Error::RecoveryFailed {
                            reason: error.to_string(),
                        })?
                        .is_some_and(|seed| seed.metadata.tablet_epoch == merge.merged_epoch + 1)
                {
                    return self.merge_step(merge, MergeStep::Sealed(self.node_id));
                }
            }
            MergePhase::Merged => {
                let Some(handle) = self.handle(descriptor.raft_group_id) else {
                    return Ok(());
                };
                if handle.is_leader() && handle.status().tablet_epoch == merge.epoch {
                    let read_floor =
                        self.control
                            .allocate_timestamps(Timestamp(0), 1, SPLIT_ATTEMPT)?;
                    handle.change_topology(
                        TabletCommand::Merge(MergeTablet::Absorb(AbsorbTablet {
                            raft_group_id: merge.merged_raft_group_id,
                            epoch: merge.merged_epoch + 1,
                            start_key: merge.start_key.clone(),
                            boundary: merge.boundary.clone(),
                            end_key: merge.end_key.clone(),
                            read_floor,
                        })),
                        merge.epoch,
                        SPLIT_REPLY,
                    )?;
                    tracing::info!(
                        tablet_id = merge.tablet_id.0,
                        merged_tablet_id = merge.merged_tablet_id.0,
                        "tablets merged"
                    );
                }
                let status = handle.status();
                if !acknowledged
                    && status.tablet_epoch > merge.epoch
                    && status.snapshot_index >= status.absorbed_index
                {
                    self.remove_seed(merge)?;
                    return self.merge_step(merge, MergeStep::Absorbed(self.node_id));
                }
            }
            MergePhase::Aborting => {
                if let Some(handle) = merged_leader() {
                    let epoch = merge.merged_epoch + 2;
                    let current = handle.status().tablet_epoch;
                    if current < epoch {
                        handle.change_topology(
                            TabletCommand::Merge(MergeTablet::Unseal { epoch }),
                            current,
                            SPLIT_REPLY,
                        )?;
                    }
                    return self.merge_step(merge, MergeStep::Aborted);
                }
            }
        }
        Ok(())
    }

    fn is_settled(&self, state: &MetadataState, tablet_id: TabletId) -> Result<bool> {
        let (Some(tables), Some(descriptor), Some(placement), Some(replica_id)) = (
            &self.tables,
            state.tablet(tablet_id),
            state.desired_placement(tablet_id),
            self.local_replica(state, tablet_id),
        ) else {
            return Ok(false);
        };
        let group = descriptor.raft_group_id;
        let Some(ReplicatedTabletStatus {
            voters,
            learners,
            outgoing_voters,
            last_removed_replica,
            ..
        }) = self.handle(group).map(|handle| {
            if !tables.is_published(group, replica_id) {
                handle.flush();
            }
            handle.status()
        })
        else {
            return Ok(false);
        };
        let desired = placement
            .replicas
            .iter()
            .map(|replica| replica.replica_id.0)
            .collect::<BTreeSet<_>>();
        Ok(learners.is_empty()
            && outgoing_voters.is_empty()
            && voters.into_iter().collect::<BTreeSet<_>>() == desired
            && last_removed_replica
                .is_none_or(|(removed, ..)| state.is_replica_retired(group, ReplicaId(removed)))
            && tables.is_published(group, replica_id)
            && tables.is_trimmed(group, replica_id)?)
    }

    pub(super) fn begin_merges(&self, state: &MetadataState) -> Result<()> {
        let Some(tables) = self.tables.as_ref().filter(|_| self.merge_bytes > 0) else {
            return Ok(());
        };
        let mut starts = BTreeMap::new();
        for descriptor in state.tablets() {
            if state.is_table_dropped(descriptor.table_id) {
                continue;
            }
            if let PartitionSpec::Range { start_key, .. } = &descriptor.partition {
                starts.insert((descriptor.table_id, start_key), descriptor);
            }
        }
        let owned_bytes = |descriptor: &TabletDescriptor| {
            tables.owned_bytes(
                descriptor.raft_group_id,
                self.local_replica(state, descriptor.tablet_id)?,
            )
        };
        let mut small = BTreeMap::new();
        for descriptor in starts.values() {
            let PartitionSpec::Range { end_key, .. } = &descriptor.partition else {
                continue;
            };
            if end_key.is_empty() || state.tablet_is_changing(descriptor.tablet_id) {
                continue;
            }
            let Some(merged) = starts.get(&(descriptor.table_id, end_key)) else {
                continue;
            };
            if state.tablet_is_changing(merged.tablet_id) || self.led_tablet(descriptor).is_none() {
                continue;
            }
            if let (Some(bytes), Some(merged_bytes)) =
                (owned_bytes(descriptor), owned_bytes(merged))
                && bytes + merged_bytes < self.merge_bytes
            {
                small.insert(descriptor.tablet_id, merged.tablet_id);
            }
        }
        let now = Instant::now();
        let ready = {
            let mut progress = self.progress();
            progress.merge_retry_at.retain(|_, at| *at > now);
            progress
                .small
                .retain(|tablet_id, (merged, _)| small.get(tablet_id) == Some(merged));
            for (tablet_id, merged) in small {
                progress.small.entry(tablet_id).or_insert((merged, now));
            }
            progress
                .small
                .iter()
                .find(|(tablet_id, (_, since))| {
                    now.duration_since(*since) >= SMALL_FOR
                        && !progress.merge_retry_at.contains_key(tablet_id)
                })
                .map(|(tablet_id, (merged, _))| (*tablet_id, *merged))
        };
        let Some((tablet_id, merged_tablet_id)) = ready else {
            return Ok(());
        };
        self.progress().small.remove(&tablet_id);
        self.propose(MetadataCommand::TabletMergeStep {
            tablet_id,
            merged_tablet_id,
            step: MergeStep::Begin,
        })
    }
}
