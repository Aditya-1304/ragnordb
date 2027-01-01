//! deterministic apply boundary for replicated tablet commands
//!
//! Raft decides command order, while this module validates that each committed
//! envelope targets this tablet generation before dispatching its payload. The
//! state machine also owns replicated request deduplication.

mod apply;
mod delta;
mod outcome;
mod prepare;
mod restore;
mod state_backend;

use delta::*;
pub use outcome::*;
pub use state_backend::*;

use std::{
    collections::{BTreeMap, BTreeSet},
    ops::{Deref, DerefMut},
};

use ragnordb_common::{
    Error,
    codec::{TxnStatus, TxnStatusRecord, WriteKind},
    command_codec::{
        CachedTabletCommandOutcome, CachedTabletCommandRejection, CachedTabletCommandRejectionKind,
        CachedTabletCommandResult, ClientDeduplicationSnapshot, CommitCommand,
        ExpirePendingTransactionStatus, HeartbeatTransactionStatus, MergeTablet, PrewriteCommand,
        PruneTransactionStatuses, PublishAbortedTransactionStatus, ResolveIntentCommand,
        RollbackCommand, STATUS_PRUNER_CLIENT_ID, SingleShardCommitCommand, TabletCommand,
        TabletCommandEnvelope, TabletCommandEnvelopeError, TabletStateMachineSnapshot,
        TabletStateMachineSnapshotError,
    },
    encoding::encode_row,
    ids::{ClientRequestId, CommandKind, LogicalCommandId, RaftGroupId, ReplicaId, TabletId},
};
use ragnordb_storage::{
    key::decode_row_key,
    lsm::{
        CommandDelta, CommandGenerationMetadata, LegacyOutcomeEdit, LogicalOutcomeEdit,
        MAX_COMMAND_DELTA_BYTES, MemoryReservation, RecoveryFrontier, RetryFloorEdit,
        TabletStorageIdentity, TxnStatusEdit,
    },
    mvcc::{InMemoryMvcc, Mutation, MvccDelta, MvccReadGeneration, MvccStats, MvccStorage},
};

use crate::Tablet;

/// replicated state machine owner for one tablet generation
///
/// wrapping `Tablet` keeps replication metadata out of the existing local
/// execution API. Every command must pass this boundary before a payload is
/// allowed to inspect or mutate MVCC state
///
/// Each instance belongs to one Raft group. The complete `(client, group)` key
/// prevents request sequences from being conflated when node-level diagnostics
/// or future state aggregation observes more than one group.
#[derive(Debug)]
pub struct TabletStateMachine<S = InMemoryMvcc> {
    backend: InMemoryTabletStateBackend<S>,
    epoch: u64,
    raft_group_id: RaftGroupId,
    /// Private batch overlay; it is never part of a published generation.
    staged_command_delta: Option<CommandDelta>,
    /// Capacity retained by the local leader for the committed entry now being applied.
    pending_memtable_reservation: Option<MemoryReservation>,
}

impl<S> Deref for TabletStateMachine<S> {
    type Target = InMemoryTabletStateBackend<S>;

    fn deref(&self) -> &Self::Target {
        &self.backend
    }
}

impl<S> DerefMut for TabletStateMachine<S> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.backend
    }
}

/// On-demand counts for investigating retained state growth in one tablet.
///
/// The MVCC portion walks the current in-memory version maps. Callers should
/// sample this snapshot at diagnostic checkpoints, not on the transaction
/// apply path.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TabletStateDiagnostics {
    pub mvcc: MvccStats,
    pub legacy_cached_outcomes: usize,
    pub logical_cached_outcomes: usize,
    pub retry_floor_entries: usize,
    pub transaction_status_records: usize,
}

impl<S: MvccStorage> TabletStateMachine<S> {
    /// Capture a state-growth snapshot for an explicit diagnostics sample.
    pub fn state_diagnostics(&self) -> TabletStateDiagnostics {
        TabletStateDiagnostics {
            mvcc: self.tablet.stats(),
            legacy_cached_outcomes: self.client_deduplication.len(),
            logical_cached_outcomes: self.logical_command_deduplication.len(),
            retry_floor_entries: self.logical_client_retry_horizons.len(),
            transaction_status_records: self.transaction_statuses.len(),
        }
    }

    /// Borrow the tablet state owned by this replicated state machine.
    pub fn tablet(&self) -> &Tablet<S> {
        &self.tablet
    }

    /// return the tablet descriptor epoch represented by this state machine
    pub fn epoch(&self) -> u64 {
        self.retry_floor(TABLET_EPOCH_SESSION).unwrap_or(self.epoch)
    }

    pub fn absorbed_index(&self) -> u64 {
        self.retry_floor(ABSORBED_INDEX_SESSION).unwrap_or(0)
    }

    pub fn initial_epoch(&self) -> u64 {
        self.epoch
    }

    /// return the Raft group that owns this tablet state machine
    pub fn raft_group_id(&self) -> RaftGroupId {
        self.raft_group_id
    }

    /// Return the complete Raft position covered by the last published tablet
    /// command generation, when this instance has applied a committed entry.
    pub fn recovery_frontier(&self) -> Option<RecoveryFrontier> {
        TabletStateBackend::recovery_frontier(&self.backend)
    }

    /// Pin MVCC records and all tablet command metadata from one published
    /// generation. The reference backend materializes owned memory state;
    /// storage backends may substitute a lightweight immutable handle.
    pub fn pin_generation(&self) -> Result<PinnedTabletStateGeneration, TabletCommandApplyError> {
        TabletStateBackend::pin_generation(&self.backend)
    }

    /// Return the replica lifetime bound to this tablet storage instance.
    pub fn replica_id(&self) -> ReplicaId {
        self.storage_identity.replica_id
    }

    /// Read a transaction decision only after validating the durable record
    /// against its map key and status invariants.
    pub fn transaction_status(
        &self,
        txn_id: ragnordb_common::ids::TxnId,
    ) -> Result<Option<&TxnStatusRecord>, TabletCommandApplyError> {
        let Some(status) = self.transaction_statuses.get(&txn_id) else {
            return Ok(None);
        };
        status
            .validate()
            .map_err(|reason| TabletCommandApplyError::CorruptState {
                reason: format!("stored transaction status is invalid: {reason}"),
            })?;
        if status.txn_id != txn_id {
            return Err(TabletCommandApplyError::CorruptState {
                reason: format!(
                    "transaction status map key {txn_id:?} differs from record ID {:?}",
                    status.txn_id
                ),
            });
        }
        let primary_key_matches_table = decode_row_key(&status.primary_key)
            .is_ok_and(|key| key.table_id == self.tablet.table_id());
        if !primary_key_matches_table {
            return Err(TabletCommandApplyError::CorruptState {
                reason: format!(
                    "stored transaction status {txn_id:?} is not owned by tablet {}",
                    self.tablet.id().0
                ),
            });
        }
        Ok(Some(status))
    }

    /// Validate routing and storage-key structure before proposing a command.
    ///
    /// This boundary contains no state-dependent conflict checks. The Ready
    /// runtime can therefore call it before Raft admission, while `apply` calls
    /// it again defensively for recovered or remotely received entries.
    pub fn validate_proposal(
        &self,
        envelope: &TabletCommandEnvelope,
    ) -> Result<(), TabletCommandApplyError> {
        envelope.validate()?;

        let local_tablet_id = self.tablet.id();
        if envelope.tablet_id != local_tablet_id {
            return Err(TabletCommandApplyError::TabletIdMismatch {
                local_tablet_id,
                requested_tablet_id: envelope.tablet_id,
            });
        }
        let current_epoch = self.epoch();
        if envelope.expected_epoch != current_epoch {
            return Err(TabletCommandApplyError::TabletEpochMismatch {
                current_epoch,
                expected_epoch: envelope.expected_epoch,
            });
        }
        if envelope.request_id.raft_group_id != self.raft_group_id {
            return Err(TabletCommandApplyError::RaftGroupMismatch {
                local_raft_group_id: self.raft_group_id,
                requested_raft_group_id: envelope.request_id.raft_group_id,
            });
        }

        match &envelope.command {
            TabletCommand::Prewrite(command) => {
                self.validate_encoded_key(&command.primary_key)?;
                for write in &command.writes {
                    self.validate_owned_key(&write.key)?;
                }
                if let Some(status) = &command.pending_status {
                    self.validate_status_authority(status)?;
                }
            }
            TabletCommand::SingleShardCommit(command) => {
                for write in &command.writes {
                    self.validate_owned_key(&write.key)?;
                }
            }
            TabletCommand::Commit(command) => {
                self.validate_owned_key_slice(&command.keys)?;
                if let Some(status) = &command.committed_status {
                    self.validate_status_authority(status)?;
                }
            }
            TabletCommand::Rollback(command) => {
                self.validate_owned_key_slice(&command.keys)?;
            }
            TabletCommand::ResolveIntent(command) => {
                self.validate_owned_key_slice(&command.keys)?;
            }
            TabletCommand::PublishAbortedTransactionStatus(command) => {
                self.validate_status_authority(&command.status_record)?;
            }
            TabletCommand::HeartbeatTransactionStatus(command) => {
                self.validate_status_authority(&command.expected_status)?;
                self.validate_status_authority(&command.next_status)?;
            }
            TabletCommand::ExpirePendingTransactionStatus(command) => {
                self.validate_status_authority(&command.expected_status)?;
            }
            TabletCommand::PruneTransactionStatuses(command) => {
                command
                    .validate()
                    .map_err(|reason| TabletCommandApplyError::InvalidCommand {
                        reason: reason.to_string(),
                    })?
            }
            TabletCommand::Split(_)
            | TabletCommand::Merge(_)
            | TabletCommand::Catalog(_)
            | TabletCommand::Noop(_) => {}
        }

        Ok(())
    }

    fn transaction_status_current(
        &self,
        txn_id: ragnordb_common::ids::TxnId,
    ) -> Option<TxnStatusRecord> {
        let staged = self.staged_command_delta.as_ref().and_then(|delta| {
            delta
                .transaction_status_edits
                .iter()
                .rev()
                .find(|edit| status_edit_txn_id(edit) == txn_id)
        });
        match staged {
            Some(TxnStatusEdit::Put { status, .. }) => Some(status.clone()),
            Some(TxnStatusEdit::Delete { .. }) => None,
            None => self.transaction_statuses.get(&txn_id).cloned(),
        }
    }
}

fn same_status_identity(existing: &TxnStatusRecord, next: &TxnStatusRecord) -> bool {
    existing.txn_id == next.txn_id
        && existing.start_timestamp == next.start_timestamp
        && existing.primary_key == next.primary_key
        && existing.participant_tablet_ids == next.participant_tablet_ids
}

/// Sparse result of command validation. No public state changes until the
/// command delta containing these edits reaches its single publication point.
struct PreparedTabletCommand {
    result: TabletCommandApplyResult,
    mvcc: MvccDelta,
    transaction_status_edits: Vec<TxnStatusEdit>,
    retry_floor_edits: Vec<RetryFloorEdit>,
    logical_outcome_edits: Vec<LogicalOutcomeEdit>,
}

const STATUS_PRUNE_BATCH: usize = 4096;

const TRANSACTION_FLOOR_SESSION: (u128, u64) = (STATUS_PRUNER_CLIENT_ID, 1);
pub const TABLET_EPOCH_SESSION: (u128, u64) = (STATUS_PRUNER_CLIENT_ID, 3);
const ABSORBED_INDEX_SESSION: (u128, u64) = (STATUS_PRUNER_CLIENT_ID, 4);

impl PreparedTabletCommand {
    fn without_edits(result: TabletCommandApplyResult) -> Self {
        Self {
            result,
            mvcc: MvccDelta::default(),
            transaction_status_edits: Vec::new(),
            retry_floor_edits: Vec::new(),
            logical_outcome_edits: Vec::new(),
        }
    }

    fn with_mvcc(result: TabletCommandApplyResult, mvcc: MvccDelta) -> Self {
        Self {
            result,
            mvcc,
            transaction_status_edits: Vec::new(),
            retry_floor_edits: Vec::new(),
            logical_outcome_edits: Vec::new(),
        }
    }
}

#[cfg(test)]
mod tests;
