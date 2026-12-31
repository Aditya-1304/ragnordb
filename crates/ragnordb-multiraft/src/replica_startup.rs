//! authoritative construction of one tablet replica from durable state
//!
//! new groups derive their initial quorum from an exactly-once bootstrap file
//! Existing groups load that durable authority, reconstruct Raft from one
//! shared-WAL recovery result, restore any referenced tablet snapshot, and
//! replay only the committed suffix not represented by the snapshot

use std::{borrow::Cow, sync::Arc};

use raft::{
    core::{node::RaftNode, ready::Ready},
    storage::mem::MemStorage,
    types::{HardState, Snapshot},
};
use ragnordb_common::{
    ids::ReplicaId,
    raft_bootstrap::{RaftGroupBootstrap, RaftGroupBootstrapError},
};
use ragnordb_storage::{
    lsm::{DEFAULT_TABLET_ACTIVE_MEMTABLE_BYTES, NodeMemtableBudget, RecoveryFrontier},
    mvcc::MemtableMvcc,
};
use ragnordb_tablet::{
    Tablet,
    command::{TabletCommandApplyError, TabletStateMachine},
    snapshot::{
        FileTabletSnapshotStore, TabletSnapshotInstallError, TabletSnapshotInstallTarget,
        TabletSnapshotPointer, TabletSnapshotStoreError, restore_stored_snapshot,
    },
};
use wal::lsn::Lsn;

use crate::{
    bootstrap::{
        BootstrapGroupError, BootstrapStore, bootstrap_group_exactly_once,
        load_durable_group_bootstrap,
    },
    runtime::{AppliedRaftFrontier, RaftReadyLoop, ReadyLoopError},
    snapshot::{TabletSnapshotIntegrationError, TabletSnapshotTransfer, raft_pointer_for_tablet},
    storage::{
        adapter::{RaftLogStoreAdapter, RaftStableStoreAdapter, RaftStorageAdapters},
        codec::{DurableRaftEntryPayload, RaftReplicaIdentity, RaftSnapshotPointerRecord},
        persistence::{RaftPersistenceBatch, RaftPersistenceError, RaftWal, RaftWalStorage},
        recovery::RecoveredRaftReplica,
    },
    tablet_apply::{TabletApplyError, TabletCommandApplier},
};

/// Ready loop type returned for a newly bootstrapped group
pub type BootstrappedTabletReadyLoop<W> =
    RaftReadyLoop<W, MemStorage<Vec<u8>, Vec<u8>>, MemStorage<Vec<u8>, Vec<u8>>>;

/// readyloop type reconstructed from acknowledged durable Raft adapters
pub type RecoveredTabletReadyLoop<W> =
    RaftReadyLoop<W, RaftLogStoreAdapter, RaftStableStoreAdapter>;

/// new tablet replica whose bootstrap Ready has already crossed persistence
pub struct BootstrappedTabletReplica<W: RaftWal> {
    pub bootstrap: RaftGroupBootstrap,
    pub ready_loop: BootstrappedTabletReadyLoop<W>,
    pub tablet: TabletCommandApplier<MemtableMvcc>,
    /// Host may release these messages only after receiving this value. A
    /// durable bootstrap can legitimately produce no Ready records when a
    /// process restarts before Raft has emitted any persistent state.
    pub initial_ready: Option<Ready<Vec<u8>, Vec<u8>>>,
}

/// New dynamic replica whose initial ConfState is only a committed membership
/// witness. The local identity is deliberately absent until AddLearner is
/// applied by Raft.
pub struct BootstrappedJoiningTabletReplica<W: RaftWal> {
    pub ready_loop: BootstrappedTabletReadyLoop<W>,
    pub tablet: TabletCommandApplier<MemtableMvcc>,
    pub initial_ready: Option<Ready<Vec<u8>, Vec<u8>>>,
}

/// existing tablet replica reconstructed entirely from durable authorities
pub struct RecoveredTabletReplica<W: RaftWal> {
    pub bootstrap: RaftGroupBootstrap,
    pub ready_loop: RecoveredTabletReadyLoop<W>,
    pub tablet: TabletCommandApplier<MemtableMvcc>,
}

/// Existing dynamic replica reconstructed from its joining witness and shared
/// WAL. Unlike [`RecoveredTabletReplica`], this type intentionally carries no
/// mutable or synthetic bootstrap authority.
pub struct RecoveredJoiningTabletReplica<W: RaftWal> {
    pub ready_loop: RecoveredTabletReadyLoop<W>,
    pub tablet: TabletCommandApplier<MemtableMvcc>,
}

/// return the identity and initial configuration used while the shared WAL is
/// reconstructed. Later committed configuration entries supersede this initial
/// state inside `RecoveredRaftStorage::finish_configurations`
pub fn initial_recovery_configuration(
    bootstrap: &RaftGroupBootstrap,
    local_replica_id: ReplicaId,
) -> Result<(RaftReplicaIdentity, raft::types::ConfState), TabletReplicaStartupError> {
    bootstrap.validate()?;
    if !bootstrap.replica_to_node.contains_key(&local_replica_id) {
        return Err(TabletReplicaStartupError::ReplicaMissingFromBootstrap(
            local_replica_id,
        ));
    }

    let identity = RaftReplicaIdentity::new(bootstrap.raft_group_id, local_replica_id)
        .map_err(|error| TabletReplicaStartupError::Identity(error.to_string()))?;
    Ok((identity, bootstrap.to_core_conf_state()?))
}

/// create a new group through the exactly-once bootstrap authority and persist
/// its initial Ready before returning it to transport or proposal routing
#[allow(clippy::too_many_arguments)]
pub fn bootstrap_tablet_replica<W, S>(
    bootstrap_store: &mut S,
    requested: &RaftGroupBootstrap,
    local_replica_id: ReplicaId,
    wal: W,
    target: &TabletSnapshotInstallTarget,
    election_timeout: u64,
    heartbeat_interval: u64,
    memtable_budget: NodeMemtableBudget,
) -> Result<BootstrappedTabletReplica<W>, TabletReplicaStartupError>
where
    W: RaftWal,
    S: BootstrapStore,
{
    bootstrap_group_exactly_once(bootstrap_store, requested)?;
    let bootstrap = load_durable_group_bootstrap(bootstrap_store, requested.raft_group_id)?
        .ok_or(TabletReplicaStartupError::MissingDurableBootstrap)?;
    validate_target(&bootstrap, local_replica_id, target)?;

    let (identity, conf_state) = initial_recovery_configuration(&bootstrap, local_replica_id)?;
    let raft = RaftNode::bootstrap(
        local_replica_id
            .to_raft()
            .map_err(|reason| TabletReplicaStartupError::Identity(reason.to_string()))?,
        conf_state,
        MemStorage::new(),
        MemStorage::new(),
        election_timeout,
        heartbeat_interval,
    )
    .map_err(|error| TabletReplicaStartupError::RaftInitialization(format!("{error:?}")))?;

    let tablet = Tablet::new_with_memtable_budget(
        target.tablet_id,
        target.table_id,
        memtable_budget,
        DEFAULT_TABLET_ACTIVE_MEMTABLE_BYTES,
    )
    .map_err(|error| TabletReplicaStartupError::Tablet(error.to_string()))?;
    let tablet = TabletStateMachine::new_with_replica(
        tablet,
        target.tablet_epoch,
        target.raft_group_id,
        local_replica_id,
    )?;
    let mut ready_loop = RaftReadyLoop::new(raft, RaftWalStorage::new(wal, identity));
    let initial_ready = ready_loop.persist_next_ready(None)?;

    Ok(BootstrappedTabletReplica {
        bootstrap,
        ready_loop,
        tablet: TabletCommandApplier::new(tablet),
        initial_ready,
    })
}

/// Bootstrap a passive dynamic joiner without rewriting immutable group
/// bootstrap authority. The witness is persisted by the caller's lifecycle
/// registry before this function is invoked.
pub fn bootstrap_joining_tablet_replica<W>(
    local_replica_id: ReplicaId,
    conf_state: raft::types::ConfState,
    wal: W,
    target: &TabletSnapshotInstallTarget,
    election_timeout: u64,
    heartbeat_interval: u64,
    memtable_budget: NodeMemtableBudget,
) -> Result<BootstrappedJoiningTabletReplica<W>, TabletReplicaStartupError>
where
    W: RaftWal,
{
    let local_raft_id = local_replica_id
        .to_raft()
        .map_err(|reason| TabletReplicaStartupError::Identity(reason.to_string()))?;
    let bootstrap = if conf_state.contains(local_raft_id) {
        RaftNode::bootstrap
    } else {
        RaftNode::bootstrap_joining
    };
    let raft = bootstrap(
        local_raft_id,
        conf_state,
        MemStorage::new(),
        MemStorage::new(),
        election_timeout,
        heartbeat_interval,
    )
    .map_err(|error| TabletReplicaStartupError::RaftInitialization(format!("{error:?}")))?;
    let tablet = Tablet::new_with_memtable_budget(
        target.tablet_id,
        target.table_id,
        memtable_budget,
        DEFAULT_TABLET_ACTIVE_MEMTABLE_BYTES,
    )
    .map_err(|error| TabletReplicaStartupError::Tablet(error.to_string()))?;
    let state_machine = TabletStateMachine::new_with_replica(
        tablet,
        target.tablet_epoch,
        target.raft_group_id,
        local_replica_id,
    )?;
    let mut ready_loop = RaftReadyLoop::new(
        raft,
        RaftWalStorage::new(
            wal,
            RaftReplicaIdentity::new(target.raft_group_id, local_replica_id)
                .map_err(|error| TabletReplicaStartupError::Identity(error.to_string()))?,
        ),
    );
    let initial_ready = ready_loop.persist_next_ready(None)?;
    Ok(BootstrappedJoiningTabletReplica {
        ready_loop,
        tablet: TabletCommandApplier::new(state_machine),
        initial_ready,
    })
}

pub fn persist_split_seed<W: RaftWal>(
    wal: W,
    local_replica_id: ReplicaId,
    pointer: &TabletSnapshotPointer,
) -> Result<(RecoveredRaftReplica, Lsn), TabletReplicaStartupError> {
    let identity = RaftReplicaIdentity::new(pointer.metadata.raft_group_id, local_replica_id)
        .map_err(|error| TabletReplicaStartupError::Identity(error.to_string()))?;
    let mut storage = RaftWalStorage::new(wal, identity);
    storage.persist(RaftPersistenceBatch {
        snapshot: Some(raft_pointer_for_tablet(identity, pointer)?),
        entries: Vec::new(),
        hard_state: Some(HardState {
            current_term: pointer.metadata.last_included_term,
            voted_for: None,
            commit: pointer.metadata.last_included_index,
        }),
    })?;
    Ok((
        RecoveredRaftReplica::from_storage(&storage),
        storage.durable_end_lsn().unwrap_or(Lsn::ZERO),
    ))
}

type RestoredLocalState<'a> = (
    TabletCommandApplier<MemtableMvcc>,
    Option<AppliedRaftFrontier>,
    Option<(&'a RaftSnapshotPointerRecord, Snapshot<Vec<u8>>)>,
);

fn restore_local_state<'a>(
    identity: RaftReplicaIdentity,
    recovered: &'a RecoveredRaftReplica,
    snapshot_store: &Arc<FileTabletSnapshotStore>,
    target: &TabletSnapshotInstallTarget,
    local_replica_id: ReplicaId,
    memtable_budget: &NodeMemtableBudget,
) -> Result<RestoredLocalState<'a>, TabletReplicaStartupError> {
    let tablet_error =
        |error: ragnordb_common::Error| TabletReplicaStartupError::Tablet(error.to_string());
    let flushed = MemtableMvcc::recover(
        memtable_budget.clone(),
        DEFAULT_TABLET_ACTIVE_MEMTABLE_BYTES,
        target.raft_group_id,
        local_replica_id,
        recovered
            .snapshot()
            .map_or(0, |pointer| pointer.last_included_index)
            .max(recovered.progress().truncated_through_index),
    )
    .map_err(tablet_error)?;
    let flushed = match flushed {
        Some((storage, metadata)) => {
            let RecoveryFrontier::ReplicatedTablet {
                applied_index,
                applied_term,
                ..
            } = metadata.frontier
            else {
                return Err(TabletReplicaStartupError::RecoveredIdentityMismatch);
            };
            let tablet = Tablet::with_storage(target.tablet_id, target.table_id, storage)
                .map_err(tablet_error)?;
            let state_machine = TabletStateMachine::recover(tablet, target.tablet_epoch, metadata)?;
            Some((
                TabletCommandApplier::new(state_machine),
                Some(AppliedRaftFrontier::new(applied_index, applied_term)),
            ))
        }
        None => None,
    };

    let Some(raft_pointer) = recovered.snapshot() else {
        if recovered.progress().truncated_through_index != 0 {
            return Err(TabletReplicaStartupError::MissingSnapshotForCompactedLog {
                truncated_through: recovered.progress().truncated_through_index,
            });
        }
        if let Some((tablet, frontier)) = flushed {
            return Ok((tablet, frontier, None));
        }
        let tablet = Tablet::new_with_memtable_budget(
            target.tablet_id,
            target.table_id,
            memtable_budget.clone(),
            DEFAULT_TABLET_ACTIVE_MEMTABLE_BYTES,
        )
        .map_err(tablet_error)?;
        let state_machine = TabletStateMachine::new_with_replica(
            tablet,
            target.tablet_epoch,
            target.raft_group_id,
            local_replica_id,
        )?;
        return Ok((TabletCommandApplier::new(state_machine), None, None));
    };

    let image = snapshot_store.load_verified_by_name(&raft_pointer.file_name)?;
    let tablet_pointer = TabletSnapshotPointer {
        metadata: image.metadata.clone(),
        file_name: raft_pointer.file_name.clone(),
    };
    if &raft_pointer_for_tablet(identity, &tablet_pointer)? != raft_pointer {
        return Err(TabletReplicaStartupError::SnapshotPointerMismatch);
    }
    let (tablet, frontier) = match flushed {
        Some(flushed) => flushed,
        None => {
            let restored = restore_stored_snapshot(
                snapshot_store,
                &image,
                target,
                local_replica_id,
                memtable_budget.clone(),
                DEFAULT_TABLET_ACTIVE_MEMTABLE_BYTES,
            )?;
            (
                TabletCommandApplier::new(restored.state_machine),
                Some(AppliedRaftFrontier::new(
                    restored.frontier.index,
                    restored.frontier.term,
                )),
            )
        }
    };
    let snapshot = TabletSnapshotTransfer::from_image(image)?.into_core_snapshot();
    Ok((tablet, frontier, Some((raft_pointer, snapshot))))
}

fn committed_through_tables(
    recovered: &RecoveredRaftReplica,
    applied: Option<AppliedRaftFrontier>,
) -> Result<Cow<'_, RecoveredRaftReplica>, TabletReplicaStartupError> {
    let applied = applied.map_or(0, |frontier| frontier.index);
    recovered.committed_through(applied).ok_or_else(|| {
        TabletReplicaStartupError::CommitNotReconstructed {
            commit: recovered.hard_state().map_or(0, |state| state.commit),
            applied,
        }
    })
}

/// reconstruct an existing tablet replica from durable bootstrap, snapshot, and
/// shared WAL state without accepting static seed membership as authority
#[allow(clippy::too_many_arguments)]
pub fn recover_tablet_replica<W: RaftWal>(
    bootstrap: RaftGroupBootstrap,
    local_replica_id: ReplicaId,
    wal: W,
    durable_end_lsn: Lsn,
    recovered: &RecoveredRaftReplica,
    snapshot_store: &Arc<FileTabletSnapshotStore>,
    target: &TabletSnapshotInstallTarget,
    election_timeout: u64,
    heartbeat_interval: u64,
    memtable_budget: NodeMemtableBudget,
) -> Result<RecoveredTabletReplica<W>, TabletReplicaStartupError> {
    validate_target(&bootstrap, local_replica_id, target)?;
    let (identity, _) = initial_recovery_configuration(&bootstrap, local_replica_id)?;
    if recovered.identity() != identity {
        return Err(TabletReplicaStartupError::RecoveredIdentityMismatch);
    }

    let (mut tablet, mut applied_frontier, core_snapshot) = restore_local_state(
        identity,
        recovered,
        snapshot_store,
        target,
        local_replica_id,
        &memtable_budget,
    )?;
    tablet = tablet.with_split_seeds(Arc::clone(snapshot_store), target.cluster_id.clone());
    let recovered = committed_through_tables(recovered, applied_frontier)?;
    let recovered = recovered.as_ref();

    let commit = recovered
        .hard_state()
        .map(|state| state.commit)
        .unwrap_or(0);
    let mut applied_index = applied_frontier.map(|frontier| frontier.index).unwrap_or(0);

    for entry in recovered.log_view().entries() {
        if entry.record.index <= applied_index {
            continue;
        }
        if entry.record.index > commit {
            break;
        }

        let expected_index = applied_index.saturating_add(1);
        if entry.record.index != expected_index {
            return Err(TabletReplicaStartupError::CommittedSuffixGap {
                expected: expected_index,
                received: entry.record.index,
            });
        }

        if let DurableRaftEntryPayload::Normal(command) = &entry.record.payload {
            tablet.apply_committed_entry(
                crate::proposal::ProposalPosition {
                    term: entry.record.term,
                    index: entry.record.index,
                },
                command,
            )?;
        } else {
            tablet
                .state_machine_mut()
                .apply_frontier_only_at(entry.record.index, entry.record.term)
                .map_err(TabletApplyError::FatalApply)?;
        }

        applied_index = entry.record.index;
        applied_frontier = Some(AppliedRaftFrontier::new(
            entry.record.index,
            entry.record.term,
        ));
    }

    if applied_index != commit {
        return Err(TabletReplicaStartupError::CommitNotReconstructed {
            commit,
            applied: applied_index,
        });
    }

    let adapters = RaftStorageAdapters::from_recovered(recovered)
        .map_err(|error| TabletReplicaStartupError::RaftAdapter(error.to_string()))?;
    let raft = RaftNode::restart_with_last_removed_replica(
        local_replica_id
            .to_raft()
            .map_err(|reason| TabletReplicaStartupError::Identity(reason.to_string()))?,
        adapters.log,
        adapters.stable,
        election_timeout,
        heartbeat_interval,
        recovered
            .snapshot()
            .and_then(|pointer| pointer.last_removed_replica),
    )
    .map_err(|error| TabletReplicaStartupError::RaftInitialization(format!("{error:?}")))?;
    let persistence = RaftWalStorage::from_recovered(wal, recovered, durable_end_lsn)?;
    let mut ready_loop = RaftReadyLoop::new(raft, persistence);

    if let Some((pointer, snapshot)) = core_snapshot {
        ready_loop.restore_persisted_snapshot(pointer, snapshot)?;
    }
    if let Some(frontier) = applied_frontier {
        ready_loop.advance_applied_frontier(frontier)?;
    }

    Ok(RecoveredTabletReplica {
        bootstrap,
        ready_loop,
        tablet,
    })
}

/// Recover a dynamic replica whose initial membership authority is the
/// durable joining witness rather than an immutable group bootstrap.
///
/// The same WAL replay and snapshot checks are used for both phases of the
/// lifetime. Before `AddLearner` commits, the Raft core restarts in joining
/// mode; after that entry is part of the committed ConfState, ordinary restart
/// is required so a removed identity cannot be revived through the passive
/// constructor.
#[allow(clippy::too_many_arguments)]
pub fn recover_joining_tablet_replica<W: RaftWal>(
    local_replica_id: ReplicaId,
    wal: W,
    durable_end_lsn: Lsn,
    recovered: &RecoveredRaftReplica,
    snapshot_store: &Arc<FileTabletSnapshotStore>,
    target: &TabletSnapshotInstallTarget,
    election_timeout: u64,
    heartbeat_interval: u64,
    memtable_budget: NodeMemtableBudget,
) -> Result<RecoveredJoiningTabletReplica<W>, TabletReplicaStartupError> {
    let identity = RaftReplicaIdentity::new(target.raft_group_id, local_replica_id)
        .map_err(|error| TabletReplicaStartupError::Identity(error.to_string()))?;
    if recovered.identity() != identity {
        return Err(TabletReplicaStartupError::RecoveredIdentityMismatch);
    }
    if target.cluster_id.is_empty()
        || target.raft_group_id.0 == 0
        || target.tablet_id.0 == 0
        || target.table_id.0 == 0
        || target.tablet_epoch == 0
        || local_replica_id.0 == 0
    {
        return Err(TabletReplicaStartupError::Identity(
            "dynamic replica recovery target contains a reserved identity".to_string(),
        ));
    }

    let (mut tablet, mut applied_frontier, core_snapshot) = restore_local_state(
        identity,
        recovered,
        snapshot_store,
        target,
        local_replica_id,
        &memtable_budget,
    )?;
    tablet = tablet.with_split_seeds(Arc::clone(snapshot_store), target.cluster_id.clone());
    let recovered = committed_through_tables(recovered, applied_frontier)?;
    let recovered = recovered.as_ref();

    let commit = recovered
        .hard_state()
        .map(|state| state.commit)
        .unwrap_or(0);
    let mut applied_index = applied_frontier.map(|frontier| frontier.index).unwrap_or(0);
    for entry in recovered.log_view().entries() {
        if entry.record.index <= applied_index {
            continue;
        }
        if entry.record.index > commit {
            break;
        }
        let expected_index = applied_index.saturating_add(1);
        if entry.record.index != expected_index {
            return Err(TabletReplicaStartupError::CommittedSuffixGap {
                expected: expected_index,
                received: entry.record.index,
            });
        }
        if let DurableRaftEntryPayload::Normal(command) = &entry.record.payload {
            tablet.apply_committed_entry(
                crate::proposal::ProposalPosition {
                    term: entry.record.term,
                    index: entry.record.index,
                },
                command,
            )?;
        } else {
            tablet
                .state_machine_mut()
                .apply_frontier_only_at(entry.record.index, entry.record.term)
                .map_err(TabletApplyError::FatalApply)?;
        }
        applied_index = entry.record.index;
        applied_frontier = Some(AppliedRaftFrontier::new(
            entry.record.index,
            entry.record.term,
        ));
    }
    if applied_index != commit {
        return Err(TabletReplicaStartupError::CommitNotReconstructed {
            commit,
            applied: applied_index,
        });
    }

    let adapters = RaftStorageAdapters::from_recovered(recovered)
        .map_err(|error| TabletReplicaStartupError::RaftAdapter(error.to_string()))?;
    let raft =
        match recovered.conf_state() {
            Some(conf_state)
                if conf_state.contains(local_replica_id.to_raft().map_err(|reason| {
                    TabletReplicaStartupError::Identity(reason.to_string())
                })?) =>
            {
                RaftNode::restart_with_last_removed_replica(
                    local_replica_id.to_raft().map_err(|reason| {
                        TabletReplicaStartupError::Identity(reason.to_string())
                    })?,
                    adapters.log,
                    adapters.stable,
                    election_timeout,
                    heartbeat_interval,
                    recovered
                        .snapshot()
                        .and_then(|pointer| pointer.last_removed_replica),
                )
            }
            Some(_) | None => RaftNode::restart_joining_with_last_removed_replica(
                local_replica_id
                    .to_raft()
                    .map_err(|reason| TabletReplicaStartupError::Identity(reason.to_string()))?,
                adapters.log,
                adapters.stable,
                election_timeout,
                heartbeat_interval,
                recovered
                    .snapshot()
                    .and_then(|pointer| pointer.last_removed_replica),
            ),
        }
        .map_err(|error| TabletReplicaStartupError::RaftInitialization(format!("{error:?}")))?;
    let persistence = RaftWalStorage::from_recovered(wal, recovered, durable_end_lsn)?;
    let mut ready_loop = RaftReadyLoop::new(raft, persistence);
    if let Some((pointer, snapshot)) = core_snapshot {
        ready_loop.restore_persisted_snapshot(pointer, snapshot)?;
    }
    if let Some(frontier) = applied_frontier {
        ready_loop.advance_applied_frontier(frontier)?;
    }
    Ok(RecoveredJoiningTabletReplica { ready_loop, tablet })
}

fn validate_target(
    bootstrap: &RaftGroupBootstrap,
    local_replica_id: ReplicaId,
    target: &TabletSnapshotInstallTarget,
) -> Result<(), TabletReplicaStartupError> {
    bootstrap.validate()?;
    if bootstrap.cluster_id != target.cluster_id {
        return Err(TabletReplicaStartupError::ClusterMismatch);
    }
    if bootstrap.raft_group_id != target.raft_group_id {
        return Err(TabletReplicaStartupError::RaftGroupMismatch);
    }
    if !bootstrap.replica_to_node.contains_key(&local_replica_id) {
        return Err(TabletReplicaStartupError::ReplicaMissingFromBootstrap(
            local_replica_id,
        ));
    }
    Ok(())
}

#[derive(Debug, thiserror::Error)]
pub enum TabletReplicaStartupError {
    #[error("durable bootstrap failed: {0}")]
    Bootstrap(#[from] BootstrapGroupError),
    #[error("invalid durable bootstrap: {0}")]
    BootstrapEnvelope(#[from] RaftGroupBootstrapError),
    #[error("durable bootstrap record is missing")]
    MissingDurableBootstrap,
    #[error("bootstrap did not produce an initial Ready generation")]
    MissingBootstrapReady,
    #[error("replica {0:?} is not present in the durable bootstrap mapping")]
    ReplicaMissingFromBootstrap(ReplicaId),
    #[error("replica startup cluster does not match durable bootstrap")]
    ClusterMismatch,
    #[error("replica startup Raft group does not match durable bootstrap")]
    RaftGroupMismatch,
    #[error("recovered Raft identity does not match durable bootstrap")]
    RecoveredIdentityMismatch,
    #[error("invalid Raft replica identity: {0}")]
    Identity(String),
    #[error("Raft initialization failed: {0}")]
    RaftInitialization(String),
    #[error("Raft storage adapter failed: {0}")]
    RaftAdapter(String),
    #[error("tablet construction failed: {0}")]
    Tablet(String),
    #[error("tablet command failed during durable replay: {0}")]
    TabletCommand(#[from] TabletCommandApplyError),
    #[error("committed tablet replay failed: {0}")]
    TabletApply(#[from] TabletApplyError),
    #[error("tablet snapshot store failed: {0}")]
    SnapshotStore(#[from] TabletSnapshotStoreError),
    #[error("tablet snapshot restore failed: {0}")]
    SnapshotRestore(#[from] TabletSnapshotInstallError),
    #[error("tablet/Raft snapshot integration failed: {0}")]
    SnapshotIntegration(#[from] TabletSnapshotIntegrationError),
    #[error("tablet snapshot metadata does not exactly match the durable Raft pointer")]
    SnapshotPointerMismatch,
    #[error("compacted Raft log through {truncated_through} has no recoverable tablet snapshot")]
    MissingSnapshotForCompactedLog { truncated_through: u64 },
    #[error("committed suffix has a gap: expected index {expected}, received {received}")]
    CommittedSuffixGap { expected: u64, received: u64 },
    #[error("HardState commit {commit} was reconstructed only through index {applied}")]
    CommitNotReconstructed { commit: u64, applied: u64 },
    #[error("Raft persistence initialization failed: {0}")]
    Persistence(#[from] RaftPersistenceError),
    #[error("Raft Ready-loop initialization failed: {0}")]
    Ready(#[from] ReadyLoopError),
}
