//! typed bridge from committed Raft entries to one tablet state machine
//!
//! raft owns ordering and durability. This module owns only the boundary that
//! decodes a committed command, invokes deterministic tablet apply, and
//! preserves the resulting RequestId and Raft position for proposal tracking

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Instant,
};

use raft::types::LogIndex;
use ragnordb_common::{
    command_codec::{
        MergeTablet, TabletCommand, TabletCommandBatchEnvelope, TabletCommandBatchEnvelopeError,
        TabletCommandEnvelope, TabletCommandEnvelopeError,
    },
    ids::{RequestId, Timestamp},
};
use ragnordb_storage::lsm::MemoryReservation;
use ragnordb_storage::mvcc::{InMemoryMvcc, MvccStorage};
use ragnordb_tablet::{
    command::{TabletCommandApplyError, TabletCommandApplyOutcome, TabletStateMachine},
    snapshot::{
        AppliedTabletFrontier, FileTabletSnapshotStore, MERGE_SEED_REPLICA, TabletSeed,
        absorb_merge_seed, publish_seed,
    },
};

use crate::{
    proposal::{ProposalPosition, ProposalRegistry, ProposalRegistryError},
    read_fence::ReadFence,
};

/// result produced after one committed tablet command has applied successfully
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppliedTabletCommand {
    /// client identity preserved from the durable command envelope
    pub request_id: RequestId,

    /// exact Raft term and index of the applied entry
    pub position: ProposalPosition,

    /// deterministic tablet result, including deduplication provenance
    pub outcome: TabletCommandApplyOutcome,
}

impl AppliedTabletCommand {
    /// resolve the matching proposal waiter after tablet apply succeeds
    pub fn resolve(
        self,
        registry: &mut ProposalRegistry<TabletCommandApplyOutcome, TabletCommandApplyError>,
    ) -> Result<(), ProposalRegistryError> {
        registry.resolve_applied(&self.request_id, self.position, self.outcome)
    }
}

/// deterministic database rejection produced while applying a committed entry
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RejectedTabletCommand {
    /// client identity preserved from the durable command envelope
    pub request_id: RequestId,

    /// exact Raft term and index of the applied entry
    pub position: ProposalPosition,

    /// stable rejection returned to the proposal owner
    pub rejection: TabletCommandApplyError,
}

impl RejectedTabletCommand {
    /// resolve the matching proposal waiter with a known non-retryable result
    pub fn resolve(
        self,
        registry: &mut ProposalRegistry<TabletCommandApplyOutcome, TabletCommandApplyError>,
    ) -> Result<(), ProposalRegistryError> {
        registry.resolve_rejected(&self.request_id, self.position, self.rejection)
    }
}

/// disposition of one valid committed tablet command envelope
///
/// Both variants have consumed their Raft log position. `Rejected` represents
/// an ordinary deterministic database result, so callers must advance the
/// applied frontier after handling it just as they do for `Applied`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CommittedTabletCommandDisposition {
    Applied(AppliedTabletCommand),
    Rejected(RejectedTabletCommand),
}

/// Complete result for one committed Raft entry. A batch keeps the entry
/// position common while exposing one disposition for every subcommand.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CommittedTabletCommandEntry {
    Single(CommittedTabletCommandDisposition),
    Batch(Vec<CommittedTabletCommandDisposition>),
}

impl CommittedTabletCommandDisposition {
    /// resolve a leader-owned waiter while allowing follower-only apply events
    /// to be ignored by the higher-level runtime.
    pub fn resolve(
        self,
        registry: &mut ProposalRegistry<TabletCommandApplyOutcome, TabletCommandApplyError>,
    ) -> Result<(), ProposalRegistryError> {
        match self {
            Self::Applied(applied) => applied.resolve(registry),
            Self::Rejected(rejected) => rejected.resolve(registry),
        }
    }
}

/// errors raised before a committed tablet entry can produce an apply result
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum TabletApplyError {
    #[error("committed Raft entry has an invalid position: term={term}, index={index}")]
    InvalidRaftPosition { term: u64, index: LogIndex },

    #[error("committed tablet command envelope is invalid: {0}")]
    InvalidEnvelope(#[from] TabletCommandEnvelopeError),

    #[error("committed tablet command batch is invalid: {reason}")]
    InvalidBatch { reason: String },

    #[error("tablet command apply encountered a fatal state-machine failure: {0}")]
    FatalApply(TabletCommandApplyError),
}

/// applies committed command bytes to one replicated tablet state machine
#[derive(Debug)]
pub struct TabletCommandApplier<S = InMemoryMvcc> {
    state_machine: TabletStateMachine<S>,
    pending_memtable_reservations: Arc<Mutex<HashMap<(u64, u64), MemoryReservation>>>,
    read_fence: Mutex<ReadFence>,
    split_seeds: Option<(Arc<FileTabletSnapshotStore>, String)>,
    draining_until: Mutex<Option<Instant>>,
}

impl<S: MvccStorage> TabletCommandApplier<S> {
    /// construct an applier around an already validated tablet state machine
    pub fn new(state_machine: TabletStateMachine<S>) -> Self {
        Self {
            state_machine,
            pending_memtable_reservations: Arc::new(Mutex::new(HashMap::new())),
            read_fence: Mutex::default(),
            split_seeds: None,
            draining_until: Mutex::default(),
        }
    }

    pub fn drain_transactions(&self, until: Instant) {
        *self
            .draining_until
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(until);
    }

    pub fn draining(&self) -> bool {
        self.draining_until
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .is_some_and(|until| Instant::now() < until)
    }

    pub fn with_split_seeds(
        mut self,
        store: Arc<FileTabletSnapshotStore>,
        cluster_id: String,
    ) -> Self {
        self.split_seeds = Some((store, cluster_id));
        self
    }

    fn prepare_topology(
        &mut self,
        position: ProposalPosition,
        envelope: &TabletCommandEnvelope,
    ) -> Result<(), TabletApplyError> {
        if !matches!(
            envelope.command,
            TabletCommand::Split(_)
                | TabletCommand::Merge(MergeTablet::Seal { .. } | MergeTablet::Absorb(_))
        ) {
            return Ok(());
        }
        if !self
            .state_machine
            .topology_would_apply(envelope)
            .map_err(TabletApplyError::FatalApply)?
        {
            return Ok(());
        }
        let failed = |reason: String| {
            TabletApplyError::FatalApply(TabletCommandApplyError::StorageFailure { reason })
        };
        let (store, cluster_id) = self
            .split_seeds
            .as_ref()
            .ok_or_else(|| failed("this replica cannot store tablet seeds".to_string()))?;
        let state_machine = &mut self.state_machine;
        let frontier = AppliedTabletFrontier::new(position.index, position.term);
        match &envelope.command {
            TabletCommand::Split(split) => {
                let replica_id = state_machine.replica_id();
                if !split.voters.contains(&replica_id.0) {
                    return Ok(());
                }
                let seed = TabletSeed {
                    raft_group_id: split.child_raft_group_id,
                    replica_id,
                    tablet_id: split.child_tablet_id,
                    tablet_epoch: state_machine.initial_epoch(),
                    voters: &split.voters,
                };
                publish_seed(store, state_machine, cluster_id, &seed, frontier)
            }
            TabletCommand::Merge(MergeTablet::Seal { into }) => {
                let seed = TabletSeed {
                    raft_group_id: state_machine.raft_group_id(),
                    replica_id: MERGE_SEED_REPLICA,
                    tablet_id: *into,
                    tablet_epoch: state_machine.epoch() + 1,
                    voters: &[MERGE_SEED_REPLICA.0],
                };
                publish_seed(store, state_machine, cluster_id, &seed, frontier)
            }
            TabletCommand::Merge(MergeTablet::Absorb(absorb)) => {
                absorb_merge_seed(store, state_machine, absorb)
            }
            _ => Ok(()),
        }
        .map_err(|error| failed(error.to_string()))
    }

    fn read_fence(&self) -> std::sync::MutexGuard<'_, ReadFence> {
        self.read_fence
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub fn activate_read_fence(&self, floor: Timestamp) {
        self.read_fence().activate(floor);
    }

    pub fn fence_read(&self, key: Option<&[u8]>, timestamp: Timestamp) -> u64 {
        self.read_fence().read(key, timestamp)
    }

    pub fn commit_floor<'a>(&self, keys: impl Iterator<Item = &'a [u8]>) -> Timestamp {
        self.read_fence().commit_floor(keys)
    }

    pub fn record_commit<'a>(&self, keys: impl Iterator<Item = &'a [u8]>, index: u64) {
        self.read_fence().record_commit(keys, index);
    }

    /// Retain a proposal's exact capacity lease until its Raft position applies
    /// or the applied frontier proves that proposal was superseded.
    pub fn retain_memtable_admission(
        &self,
        position: ProposalPosition,
        reservation: Option<MemoryReservation>,
    ) {
        let Some(reservation) = reservation else {
            return;
        };
        let key = (position.term, position.index);
        let mut pending = self
            .pending_memtable_reservations
            .lock()
            .expect("tablet admission reservation lock poisoned");
        assert!(
            pending.insert(key, reservation).is_none(),
            "memtable admission already exists for one Raft position"
        );
    }

    /// Count local proposals whose freeze-slot reservations have not yet
    /// reached apply or been superseded.
    pub fn pending_memtable_admission_count(&self) -> usize {
        self.pending_memtable_reservations
            .lock()
            .expect("tablet admission reservation lock poisoned")
            .len()
    }

    pub fn pending_memtable_admission_bytes(&self) -> usize {
        self.pending_memtable_reservations
            .lock()
            .expect("tablet admission reservation lock poisoned")
            .values()
            .map(MemoryReservation::bytes)
            .sum()
    }

    /// Drop proposal leases whose positions are covered by the applied prefix.
    /// This releases reservations for entries overwritten by a later leader.
    pub fn release_memtable_admissions_through(&self, applied_index: u64) {
        self.pending_memtable_reservations
            .lock()
            .expect("tablet admission reservation lock poisoned")
            .retain(|(_, index), _| *index > applied_index);
    }

    /// Share outstanding group-local leases with a replacement applier during
    /// snapshot installation so accepted proposals keep their capacity claim.
    pub fn inherit_memtable_admissions(&mut self, previous: &Self) {
        self.pending_memtable_reservations = Arc::clone(&previous.pending_memtable_reservations);
        self.split_seeds.clone_from(&previous.split_seeds);
    }

    /// borrow the underlying tablet state machine for diagnostics and reads
    pub fn state_machine(&self) -> &TabletStateMachine<S> {
        &self.state_machine
    }

    /// mutably borrow the underlying tablet state machine for controlled
    /// snapshot or lifecycle operations
    pub fn state_machine_mut(&mut self) -> &mut TabletStateMachine<S> {
        &mut self.state_machine
    }

    /// decode and apply one committed Raft entry
    ///
    /// this method intentionally performs no proposal admission. The entry is
    /// already committed, so only deterministic decode, routing validation,
    /// deduplication, and MVCC application are allowed here
    pub fn apply_committed(
        &mut self,
        position: ProposalPosition,
        command: &[u8],
    ) -> Result<CommittedTabletCommandDisposition, TabletApplyError> {
        if position.term == 0 || position.index == 0 {
            return Err(TabletApplyError::InvalidRaftPosition {
                term: position.term,
                index: position.index,
            });
        }

        let envelope = TabletCommandEnvelope::decode(command)?;
        self.apply_envelope(position, envelope, None)
    }

    /// Decode a committed entry that may be either a legacy single envelope or
    /// a bounded multi-command envelope.
    pub fn apply_committed_entry(
        &mut self,
        position: ProposalPosition,
        command: &[u8],
    ) -> Result<CommittedTabletCommandEntry, TabletApplyError> {
        let reservation = self
            .pending_memtable_reservations
            .lock()
            .map_err(|_| {
                TabletApplyError::FatalApply(TabletCommandApplyError::CorruptState {
                    reason: "tablet admission reservation lock is poisoned".to_string(),
                })
            })?
            .remove(&(position.term, position.index));
        self.apply_committed_entry_with_reservation(position, command, reservation)
    }

    /// Apply a committed entry using capacity retained by the local leader.
    /// Followers and recovery use `apply_committed_entry` and reserve progress
    /// capacity from the storage backend during publication.
    pub fn apply_committed_entry_with_reservation(
        &mut self,
        position: ProposalPosition,
        command: &[u8],
        reservation: Option<MemoryReservation>,
    ) -> Result<CommittedTabletCommandEntry, TabletApplyError> {
        if position.term == 0 || position.index == 0 {
            return Err(TabletApplyError::InvalidRaftPosition {
                term: position.term,
                index: position.index,
            });
        }

        match TabletCommandEnvelope::decode(command) {
            Ok(envelope) => Ok(CommittedTabletCommandEntry::Single(self.apply_envelope(
                position,
                envelope,
                reservation,
            )?)),
            Err(single_error) => {
                let batch = match TabletCommandBatchEnvelope::decode(command) {
                    Ok(batch) => batch,
                    Err(batch_error) => {
                        if matches!(batch_error, TabletCommandBatchEnvelopeError::Decode(_)) {
                            // Preserve the legacy error shape for bytes that
                            // are not a batch, so existing corruption
                            // diagnostics remain stable.
                            return Err(TabletApplyError::InvalidEnvelope(single_error));
                        }
                        return Err(TabletApplyError::InvalidBatch {
                            reason: batch_error.to_string(),
                        });
                    }
                };

                // Validate every subcommand before mutating the state machine.
                // This prevents a malformed later command from turning a
                // committed batch into a partially reinterpreted transition.
                for (index, envelope) in batch.commands.iter().enumerate() {
                    if let Err(source) = self.state_machine.validate_proposal(envelope)
                        && !is_routing_rejection(&source)
                    {
                        return Err(TabletApplyError::InvalidBatch {
                            reason: format!("subcommand {index}: {source}"),
                        });
                    }
                }
                self.state_machine
                    .command_batch_delta_upper_bound(&batch.commands)
                    .map_err(TabletApplyError::FatalApply)?;

                let envelopes = batch.commands;
                let request_ids = envelopes
                    .iter()
                    .map(|envelope| envelope.request_id.clone())
                    .collect::<Vec<_>>();
                let outcomes = self
                    .state_machine
                    .apply_committed_batch_at_with_reservation(
                        envelopes,
                        position.index,
                        position.term,
                        reservation,
                    )
                    .map_err(TabletApplyError::FatalApply)?;
                let dispositions = request_ids
                    .into_iter()
                    .zip(outcomes)
                    .map(|(request_id, outcome)| match outcome {
                        Ok(outcome) => Ok(CommittedTabletCommandDisposition::Applied(
                            AppliedTabletCommand {
                                request_id,
                                position,
                                outcome,
                            },
                        )),
                        Err(rejection) if is_deterministic_rejection(&rejection) => Ok(
                            CommittedTabletCommandDisposition::Rejected(RejectedTabletCommand {
                                request_id,
                                position,
                                rejection,
                            }),
                        ),
                        Err(source) => Err(TabletApplyError::FatalApply(source)),
                    })
                    .collect::<Result<Vec<_>, _>>()?;

                Ok(CommittedTabletCommandEntry::Batch(dispositions))
            }
        }
    }

    fn apply_envelope(
        &mut self,
        position: ProposalPosition,
        envelope: TabletCommandEnvelope,
        reservation: Option<MemoryReservation>,
    ) -> Result<CommittedTabletCommandDisposition, TabletApplyError> {
        let request_id = envelope.request_id.clone();
        self.state_machine
            .command_delta_upper_bound(&envelope)
            .map_err(TabletApplyError::FatalApply)?;
        self.prepare_topology(position, &envelope)?;
        let changes_topology = matches!(
            envelope.command,
            TabletCommand::Split(_) | TabletCommand::Merge(_)
        );
        let absorbed_floor = match &envelope.command {
            TabletCommand::Merge(MergeTablet::Absorb(absorb)) => Some(absorb.read_floor),
            _ => None,
        };
        let prewrite_keys = match &envelope.command {
            TabletCommand::Prewrite(command) => command
                .writes
                .iter()
                .map(|write| write.key.clone())
                .collect::<Vec<_>>(),
            _ => Vec::new(),
        };
        match self.state_machine.apply_committed_at_with_reservation(
            envelope,
            position.index,
            position.term,
            reservation,
        ) {
            Ok(mut outcome) => {
                if changes_topology && let Err(error) = self.state_machine.flush_tables() {
                    if absorbed_floor.is_some() {
                        return Err(TabletApplyError::FatalApply(
                            TabletCommandApplyError::StorageFailure {
                                reason: error.to_string(),
                            },
                        ));
                    }
                    tracing::warn!(%error, "a tablet will flush its new epoch later");
                }
                if let Some(floor) = absorbed_floor {
                    self.read_fence().read(None, floor);
                }
                if !prewrite_keys.is_empty() {
                    outcome.read_floor = self.commit_floor(prewrite_keys.iter().map(Vec::as_slice));
                }
                Ok(CommittedTabletCommandDisposition::Applied(
                    AppliedTabletCommand {
                        request_id,
                        position,
                        outcome,
                    },
                ))
            }
            Err(rejection) if is_deterministic_rejection(&rejection) => Ok(
                CommittedTabletCommandDisposition::Rejected(RejectedTabletCommand {
                    request_id,
                    position,
                    rejection,
                }),
            ),
            Err(source) => Err(TabletApplyError::FatalApply(source)),
        }
    }
}

fn is_routing_rejection(error: &TabletCommandApplyError) -> bool {
    matches!(
        error,
        TabletCommandApplyError::RaftGroupMismatch { .. }
            | TabletCommandApplyError::TabletIdMismatch { .. }
            | TabletCommandApplyError::TabletEpochMismatch { .. }
    )
}

/// Return whether a state-machine error is a normal deterministic result of a
/// valid committed envelope rather than evidence that local replica state can
/// no longer be trusted.
fn is_deterministic_rejection(error: &TabletCommandApplyError) -> bool {
    matches!(
        error,
        TabletCommandApplyError::RaftGroupMismatch { .. }
            | TabletCommandApplyError::TabletIdMismatch { .. }
            | TabletCommandApplyError::TabletEpochMismatch { .. }
            | TabletCommandApplyError::StaleRequestSequence { .. }
            | TabletCommandApplyError::RequestSequenceGap { .. }
            | TabletCommandApplyError::RequestSequenceExhausted { .. }
            | TabletCommandApplyError::RequestIdExpired { .. }
            | TabletCommandApplyError::AcknowledgementRegression { .. }
            | TabletCommandApplyError::InvalidCommand { .. }
            | TabletCommandApplyError::WriteConflict { .. }
            | TabletCommandApplyError::UnsupportedCommand { .. }
    )
}
