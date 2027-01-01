use super::{merge::MERGE_POLL, *};
use crate::replicated_tablet::ReplicatedTabletHandle;
use ragnordb_common::{
    command_codec::{SplitTablet, TabletCommand},
    metadata_codec::{ReplicaMove, TabletMerge, TabletSplit},
};
use ragnordb_storage::lsm::TableStore;
use tokio_util::sync::CancellationToken;

pub(super) const SPLIT_CHECK_INTERVAL: Duration = Duration::from_secs(1);
pub(super) const SPLIT_POLL: Duration = Duration::from_millis(5);
const CAMPAIGN_RETRY: Duration = Duration::from_millis(40);
pub(super) const SPLIT_ATTEMPT: Duration = Duration::from_secs(2);
pub(super) const SPLIT_REPLY: Duration = Duration::from_secs(30);

#[derive(Clone)]
pub struct TabletSplitter {
    pub(super) metadata: MetadataRuntimeHandle,
    pub(super) control: MetadataProposalClient,
    pub(super) handles: SharedTabletHandleRegistry,
    pub(super) tables: Option<Arc<TableStore>>,
    pub(super) node_id: NodeId,
    pub(super) split_bytes: u64,
    pub(super) merge_bytes: u64,
    pub(super) rebalance: bool,
    pub(super) metadata_group: RaftGroupId,
    pub(super) host_status: SharedMultiRaftHostStatus,
    pub(super) snapshots: Arc<FileTabletSnapshotStore>,
    pub(super) progress: Arc<Mutex<Progress>>,
}

#[derive(Default)]
pub(super) struct Progress {
    pub(super) full_pass_at: Option<Instant>,
    pub(super) busy_until: Option<Instant>,
    pub(super) merges: BTreeMap<TabletId, (TabletMerge, Instant)>,
    pub(super) small: BTreeMap<TabletId, (TabletId, Instant)>,
    pub(super) merge_retry_at: BTreeMap<TabletId, Instant>,
    pub(super) moves: BTreeMap<TabletId, (ReplicaMove, Instant)>,
    pub(super) node_retry_at: BTreeMap<NodeId, Instant>,
    pub(super) transfer_retry_at: BTreeMap<TabletId, Instant>,
}

impl TabletSplitter {
    pub async fn run(self, shutdown: CancellationToken) {
        loop {
            tokio::select! {
                biased;
                _ = shutdown.cancelled() => return,
                _ = tokio::time::sleep(self.interval()) => {}
            }
            let splitter = self.clone();
            let stopping = shutdown.clone();
            match tokio::task::spawn_blocking(move || splitter.pass(&stopping)).await {
                Ok(Ok(())) => {}
                Ok(Err(error)) => tracing::debug!(%error, "tablet split will be retried"),
                Err(error) => tracing::warn!(%error, "tablet split task failed"),
            }
        }
    }

    fn interval(&self) -> Duration {
        if self.merge_is_urgent() {
            MERGE_POLL
        } else {
            SPLIT_CHECK_INTERVAL
        }
    }

    pub(super) fn progress(&self) -> std::sync::MutexGuard<'_, Progress> {
        self.progress
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub(super) fn handle(&self, group: RaftGroupId) -> Option<Arc<ReplicatedTabletHandle>> {
        self.handles
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(&group)
            .cloned()
    }

    pub(super) fn local_replica(
        &self,
        state: &MetadataState,
        tablet_id: TabletId,
    ) -> Option<ReplicaId> {
        state
            .desired_placement(tablet_id)?
            .replicas
            .iter()
            .find(|replica| replica.node_id == self.node_id)
            .map(|replica| replica.replica_id)
    }

    pub(super) fn led_tablet(
        &self,
        descriptor: &TabletDescriptor,
    ) -> Option<Arc<ReplicatedTabletHandle>> {
        self.handle(descriptor.raft_group_id)
            .filter(|handle| handle.is_leader())
    }

    fn pass(&self, shutdown: &CancellationToken) -> Result<()> {
        let mut first_error = self.advance_merges().err();
        {
            let mut progress = self.progress();
            if progress
                .full_pass_at
                .is_some_and(|at| at.elapsed() < SPLIT_CHECK_INTERVAL)
            {
                return first_error.map_or(Ok(()), Err);
            }
            progress.full_pass_at = Some(Instant::now());
        }
        let state = self.metadata.state_snapshot();
        for descriptor in state.tablets() {
            if shutdown.is_cancelled() {
                break;
            }
            let Some(handle) = self.led_tablet(descriptor) else {
                continue;
            };
            let result = match state.tablet_split(descriptor.tablet_id) {
                Some(split) => self.finish(&state, descriptor, split, &handle, shutdown),
                None if state.tablet_is_changing(descriptor.tablet_id)
                    || state.is_table_dropped(descriptor.table_id) =>
                {
                    Ok(())
                }
                None => self.begin(&state, descriptor, shutdown),
            };
            if let Err(error) = result {
                first_error.get_or_insert(error);
            }
        }
        for result in [
            self.begin_merges(&state),
            self.finish_moves(&state),
            self.balance_replicas(&state),
            self.balance_leaders(&state),
        ] {
            if let Err(error) = result {
                first_error.get_or_insert(error);
            }
        }
        first_error.map_or(Ok(()), Err)
    }

    fn begin(
        &self,
        state: &MetadataState,
        descriptor: &TabletDescriptor,
        shutdown: &CancellationToken,
    ) -> Result<()> {
        let (Some(tables), Some(replica)) = (
            self.tables.as_ref().filter(|_| self.split_bytes > 0),
            self.local_replica(state, descriptor.tablet_id),
        ) else {
            return Ok(());
        };
        let Some(split_key) =
            tables.split_point(descriptor.raft_group_id, replica, self.split_bytes)?
        else {
            return Ok(());
        };
        self.propose(MetadataCommand::BeginTabletSplit {
            tablet_id: descriptor.tablet_id,
            split_key,
        })?;
        let deadline = Instant::now() + SPLIT_ATTEMPT;
        while Instant::now() < deadline {
            let state = self.metadata.state_snapshot();
            if let (Some(split), Some(descriptor), Some(handle)) = (
                state.tablet_split(descriptor.tablet_id),
                state.tablet(descriptor.tablet_id),
                self.led_tablet(descriptor),
            ) {
                return self.finish(&state, descriptor, split, &handle, shutdown);
            }
            thread::sleep(SPLIT_POLL);
        }
        Ok(())
    }

    fn finish(
        &self,
        state: &MetadataState,
        descriptor: &TabletDescriptor,
        split: &TabletSplit,
        handle: &ReplicatedTabletHandle,
        shutdown: &CancellationToken,
    ) -> Result<()> {
        let placement = state
            .desired_placement(descriptor.tablet_id)
            .ok_or_else(|| {
                Error::CorruptData(format!(
                    "tablet {} has no desired placement",
                    descriptor.tablet_id.0
                ))
            })?;
        let command = SplitTablet {
            child_tablet_id: split.child_tablet_id,
            child_raft_group_id: split.child_raft_group_id,
            voters: placement
                .replicas
                .iter()
                .map(|replica| replica.replica_id.0)
                .collect(),
        };
        let deadline = Instant::now() + SPLIT_ATTEMPT;
        while let Err(error) = handle.change_topology(
            TabletCommand::Split(command.clone()),
            descriptor.tablet_epoch,
            SPLIT_REPLY,
        ) {
            if shutdown.is_cancelled()
                || Instant::now() >= deadline
                || !matches!(
                    error,
                    Error::ProposalUnavailable { .. } | Error::WriteConflict(_)
                )
            {
                return Err(error);
            }
            thread::sleep(SPLIT_POLL);
        }
        self.propose(MetadataCommand::FinishTabletSplit {
            tablet_id: descriptor.tablet_id,
            child_tablet_id: split.child_tablet_id,
        })?;
        self.elect(split.child_raft_group_id);
        tracing::info!(
            tablet_id = descriptor.tablet_id.0,
            child_tablet_id = split.child_tablet_id.0,
            "tablet split"
        );
        Ok(())
    }

    fn elect(&self, group: RaftGroupId) {
        let deadline = Instant::now() + SPLIT_ATTEMPT;
        let mut retry = CAMPAIGN_RETRY;
        let mut next = Instant::now();
        while Instant::now() < deadline {
            if let Some(handle) = self.handle(group) {
                if handle.status().leader_replica_id.is_some() {
                    return;
                }
                if Instant::now() >= next {
                    handle.campaign();
                    next = Instant::now() + retry;
                    retry *= 2;
                }
            }
            thread::sleep(SPLIT_POLL);
        }
    }

    pub(super) fn propose(&self, command: MetadataCommand) -> Result<()> {
        match self.control.propose_admin_command(command, SPLIT_ATTEMPT)? {
            MetadataApplyOutcome::Rejected(rejection) => {
                Err(Error::InvalidArgument(format!("{rejection:?}")))
            }
            _ => Ok(()),
        }
    }
}
