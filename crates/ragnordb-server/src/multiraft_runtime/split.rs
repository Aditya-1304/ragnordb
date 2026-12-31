use super::*;
use crate::replicated_tablet::ReplicatedTabletHandle;
use ragnordb_common::{command_codec::SplitTablet, metadata_codec::TabletSplit};
use ragnordb_storage::lsm::TableStore;
use tokio_util::sync::CancellationToken;

const SPLIT_CHECK_INTERVAL: Duration = Duration::from_secs(1);
const SPLIT_POLL: Duration = Duration::from_millis(5);
const CAMPAIGN_RETRY: Duration = Duration::from_millis(40);
const SPLIT_ATTEMPT: Duration = Duration::from_secs(2);
const SPLIT_REPLY: Duration = Duration::from_secs(30);

#[derive(Clone)]
pub struct TabletSplitter {
    pub(super) metadata: MetadataRuntimeHandle,
    pub(super) control: MetadataProposalClient,
    pub(super) handles: SharedTabletHandleRegistry,
    pub(super) tables: Option<Arc<TableStore>>,
    pub(super) node_id: NodeId,
    pub(super) split_bytes: u64,
}

impl TabletSplitter {
    pub async fn run(self, shutdown: CancellationToken) {
        loop {
            tokio::select! {
                biased;
                _ = shutdown.cancelled() => return,
                _ = tokio::time::sleep(SPLIT_CHECK_INTERVAL) => {}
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

    fn led_tablet(&self, descriptor: &TabletDescriptor) -> Option<Arc<ReplicatedTabletHandle>> {
        self.handles
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(&descriptor.raft_group_id)
            .filter(|handle| handle.is_leader())
            .cloned()
    }

    fn pass(&self, shutdown: &CancellationToken) -> Result<()> {
        let state = self.metadata.state_snapshot();
        let mut first_error = None;
        for descriptor in state.tablets() {
            if shutdown.is_cancelled() {
                break;
            }
            let Some(handle) = self.led_tablet(descriptor) else {
                continue;
            };
            let result = match state.tablet_split(descriptor.tablet_id) {
                Some(split) => self.finish(&state, descriptor, split, &handle, shutdown),
                None => self.begin(&state, descriptor, shutdown),
            };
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
            state
                .desired_placement(descriptor.tablet_id)
                .and_then(|placement| {
                    placement
                        .replicas
                        .iter()
                        .find(|replica| replica.node_id == self.node_id)
                }),
        ) else {
            return Ok(());
        };
        let Some(split_key) = tables.split_point(
            descriptor.raft_group_id,
            replica.replica_id,
            self.split_bytes,
        )?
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
        while let Err(error) = handle.split(command.clone(), descriptor.tablet_epoch, SPLIT_REPLY) {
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
            let handle = self
                .handles
                .read()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .get(&group)
                .cloned();
            if let Some(handle) = handle {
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

    fn propose(&self, command: MetadataCommand) -> Result<()> {
        match self.control.propose_admin_command(command, SPLIT_ATTEMPT)? {
            MetadataApplyOutcome::Rejected(rejection) => {
                Err(Error::InvalidArgument(format!("{rejection:?}")))
            }
            _ => Ok(()),
        }
    }
}
