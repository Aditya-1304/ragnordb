use super::*;

impl<S: MvccStorage> TabletStateMachine<S> {
    /// return the next admissible request sequence for one client in this
    /// replicated tablet group
    ///
    /// Runtime-owned clients, such as the leader read-barrier client, must use
    /// this state after snapshot restore or WAL replay. Restarting a volatile
    /// counter at one would otherwise make the first post-restart command stale.
    pub fn next_sequence_for_client(
        &self,
        client_id: u128,
    ) -> Result<u64, TabletCommandApplyError> {
        let key = ClientDeduplicationKey {
            client_id,
            raft_group_id: self.raft_group_id,
        };

        match self.client_deduplication.get(&key) {
            Some(state) => state
                .last_sequence_applied
                .checked_add(1)
                .ok_or(TabletCommandApplyError::RequestSequenceExhausted { client_id }),
            None => Ok(1),
        }
    }

    /// Look up a retained V2 mutation outcome without routing a retry through
    /// the command executor. A missing value is not proof of non-commit; the
    /// caller must first establish that the current ownership generation has
    /// the complete retry-horizon state.
    pub fn logical_command_outcome(
        &self,
        logical_command_id: &LogicalCommandId,
    ) -> Option<&CachedTabletCommandOutcome> {
        self.logical_command_deduplication
            .get(logical_command_id)
            .map(|state| &state.cached_outcome)
    }

    pub(super) fn outcomes_through(
        &self,
        (client_id, session_epoch): (u128, u64),
        acknowledged_through: u64,
    ) -> impl Iterator<Item = LogicalCommandId> + '_ {
        let first = LogicalCommandId {
            client_request_id: ClientRequestId {
                client_id,
                session_epoch,
                request_sequence: 0,
            },
            command_ordinal: 0,
            kind: CommandKind::Read,
        };
        let last = ClientRequestId {
            request_sequence: acknowledged_through,
            ..first.client_request_id
        };
        self.logical_command_deduplication
            .range(first..)
            .map(|(id, _)| *id)
            .take_while(move |id| id.client_request_id <= last)
    }

    pub(super) fn retry_floor(&self, session: (u128, u64)) -> Option<u64> {
        self.staged_command_delta
            .as_ref()
            .and_then(|delta| {
                delta
                    .retry_floor_edits
                    .iter()
                    .rev()
                    .find_map(|edit| match edit {
                        RetryFloorEdit::Advance {
                            client_id,
                            session_epoch,
                            acknowledged_through,
                        } if (*client_id, *session_epoch) == session => Some(*acknowledged_through),
                        _ => None,
                    })
            })
            .or_else(|| self.logical_client_retry_horizons.get(&session).copied())
    }

    pub(super) fn logical_outcome(
        &self,
        id: &LogicalCommandId,
    ) -> Option<CachedTabletCommandOutcome> {
        if let Some(staged) = &self.staged_command_delta {
            for edit in staged.logical_outcome_edits.iter().rev() {
                match edit {
                    LogicalOutcomeEdit::Put {
                        id: edited_id,
                        outcome,
                    } if edited_id == id => return Some(outcome.clone()),
                    LogicalOutcomeEdit::Delete { id: edited_id } if edited_id == id => {
                        return None;
                    }
                    _ => {}
                }
            }
        }
        self.logical_command_deduplication
            .get(id)
            .map(|state| state.cached_outcome.clone())
    }

    pub(super) fn legacy_outcome(&self, client_id: u128) -> Option<ClientDeduplicationState> {
        if let Some(staged) = &self.staged_command_delta
            && let Some(state) =
                staged
                    .legacy_outcome_edits
                    .iter()
                    .rev()
                    .find_map(|edit| match edit {
                        LegacyOutcomeEdit::Put {
                            client_id: edited_client,
                            last_sequence_applied,
                            outcome,
                        } if *edited_client == client_id => Some(ClientDeduplicationState {
                            last_sequence_applied: *last_sequence_applied,
                            cached_outcome: outcome.clone(),
                        }),
                        _ => None,
                    })
        {
            return Some(state);
        }
        self.client_deduplication
            .get(&ClientDeduplicationKey {
                client_id,
                raft_group_id: self.raft_group_id,
            })
            .cloned()
    }
}

pub(super) fn is_deterministic_apply_rejection(error: &TabletCommandApplyError) -> bool {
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

pub(super) fn map_database_error(error: Error) -> TabletCommandApplyError {
    match error {
        Error::InvalidArgument(reason) => TabletCommandApplyError::InvalidCommand { reason },

        Error::WriteConflict(reason) => TabletCommandApplyError::WriteConflict { reason },

        Error::CorruptData(reason) => TabletCommandApplyError::CorruptState { reason },

        error => TabletCommandApplyError::StorageFailure {
            reason: error.to_string(),
        },
    }
}

pub(super) fn map_publication_error(error: Error) -> TabletCommandApplyError {
    match error {
        Error::CorruptData(reason) => TabletCommandApplyError::CorruptState { reason },
        error => TabletCommandApplyError::StorageFailure {
            reason: error.to_string(),
        },
    }
}

pub(super) fn outcome_result(
    outcome: CachedTabletCommandOutcome,
) -> Result<TabletCommandApplyOutcome, TabletCommandApplyError> {
    match outcome {
        CachedTabletCommandOutcome::Applied(result) => {
            Ok(TabletCommandApplyOutcome::deduplicated(result.into()))
        }
        CachedTabletCommandOutcome::Rejected(rejection) => {
            Err(error_from_cached_rejection(&rejection))
        }
    }
}

pub(super) fn cached_rejection_from_error(
    error: &TabletCommandApplyError,
) -> Option<CachedTabletCommandRejection> {
    let (kind, reason) = match error {
        TabletCommandApplyError::InvalidCommand { reason } => (
            CachedTabletCommandRejectionKind::InvalidCommand,
            reason.clone(),
        ),
        TabletCommandApplyError::WriteConflict { reason } => (
            CachedTabletCommandRejectionKind::WriteConflict,
            reason.clone(),
        ),
        TabletCommandApplyError::UnsupportedCommand { command } => (
            CachedTabletCommandRejectionKind::UnsupportedCommand,
            command.clone(),
        ),
        _ => return None,
    };
    Some(CachedTabletCommandRejection { kind, reason })
}

fn error_from_cached_rejection(
    rejection: &CachedTabletCommandRejection,
) -> TabletCommandApplyError {
    match rejection.kind {
        CachedTabletCommandRejectionKind::InvalidCommand => {
            TabletCommandApplyError::InvalidCommand {
                reason: rejection.reason.clone(),
            }
        }
        CachedTabletCommandRejectionKind::WriteConflict => TabletCommandApplyError::WriteConflict {
            reason: rejection.reason.clone(),
        },
        CachedTabletCommandRejectionKind::UnsupportedCommand => {
            TabletCommandApplyError::UnsupportedCommand {
                command: rejection.reason.clone(),
            }
        }
    }
}

/// last successfully applied request and result for one client in this Raft
/// group’s sequence namespace
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct ClientDeduplicationState {
    pub(super) last_sequence_applied: u64,
    pub(super) cached_outcome: CachedTabletCommandOutcome,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct ClientDeduplicationKey {
    pub(super) client_id: u128,
    pub(super) raft_group_id: RaftGroupId,
}

/// result and provenance for one state machine apply attempt
///
/// callers return `result` to the client in both cases. The `deduplicated` flag
/// lets proposal tracking and diagnostics distinguish a fresh transition from
/// an exact retry served by replicated state
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TabletCommandApplyOutcome {
    pub result: TabletCommandApplyResult,
    pub deduplicated: bool,
    pub read_floor: ragnordb_common::ids::Timestamp,
}

impl TabletCommandApplyOutcome {
    pub(super) fn applied(result: TabletCommandApplyResult) -> Self {
        Self {
            result,
            deduplicated: false,
            read_floor: ragnordb_common::ids::Timestamp(0),
        }
    }

    pub(super) fn deduplicated(result: TabletCommandApplyResult) -> Self {
        Self {
            result,
            deduplicated: true,
            read_floor: ragnordb_common::ids::Timestamp(0),
        }
    }
}

/// deterministic result produced by applying a replicated tablet command
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TabletCommandApplyResult {
    ///  no-op passed target validation and intentionally changed no MVCC
    /// state. Later phases use this result for replicated barriers
    Noop,

    /// A complete single-tablet write batch committed atomically.
    SingleShardCommit,

    /// One distributed transaction intent was installed atomically.
    Prewrite,

    /// One distributed intent was committed into a visible MVCC write.
    Commit,

    /// One distributed intent was removed and protected by a rollback marker.
    Rollback,

    /// One intent was resolved according to the durable transaction status.
    ResolveIntent,

    /// One pending transaction was durably marked aborted after participant
    /// rollback completed.
    PublishAbortedTransactionStatus,

    /// One pending transaction lease was durably extended at its status tablet.
    HeartbeatTransactionStatus,

    PruneTransactionStatuses,
}

impl From<TabletCommandApplyResult> for CachedTabletCommandResult {
    fn from(result: TabletCommandApplyResult) -> Self {
        match result {
            TabletCommandApplyResult::Noop => Self::Noop,
            TabletCommandApplyResult::SingleShardCommit => Self::SingleShardCommit,
            TabletCommandApplyResult::Prewrite => Self::Prewrite,
            TabletCommandApplyResult::Commit => Self::Commit,
            TabletCommandApplyResult::Rollback => Self::Rollback,
            TabletCommandApplyResult::ResolveIntent => Self::ResolveIntent,
            TabletCommandApplyResult::PublishAbortedTransactionStatus => {
                Self::PublishAbortedTransactionStatus
            }
            TabletCommandApplyResult::HeartbeatTransactionStatus => {
                Self::HeartbeatTransactionStatus
            }
            TabletCommandApplyResult::PruneTransactionStatuses => Self::PruneTransactionStatuses,
        }
    }
}

impl From<CachedTabletCommandResult> for TabletCommandApplyResult {
    fn from(result: CachedTabletCommandResult) -> Self {
        match result {
            CachedTabletCommandResult::Noop => Self::Noop,
            CachedTabletCommandResult::SingleShardCommit => Self::SingleShardCommit,
            CachedTabletCommandResult::Prewrite => Self::Prewrite,
            CachedTabletCommandResult::Commit => Self::Commit,
            CachedTabletCommandResult::Rollback => Self::Rollback,
            CachedTabletCommandResult::ResolveIntent => Self::ResolveIntent,
            CachedTabletCommandResult::PublishAbortedTransactionStatus => {
                Self::PublishAbortedTransactionStatus
            }
            CachedTabletCommandResult::HeartbeatTransactionStatus => {
                Self::HeartbeatTransactionStatus
            }
            CachedTabletCommandResult::PruneTransactionStatuses => Self::PruneTransactionStatuses,
        }
    }
}

/// failure while restoring command metadata into a tablet state machine
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum TabletStateMachineRestoreError {
    #[error(
        "tablet snapshot belongs to tablet {snapshot_tablet_id:?}, but the supplied tablet is {local_tablet_id:?}"
    )]
    TabletIdMismatch {
        local_tablet_id: TabletId,
        snapshot_tablet_id: TabletId,
    },

    #[error("invalid tablet state-machine snapshot: {0}")]
    InvalidSnapshot(#[from] TabletStateMachineSnapshotError),
}

/// deterministic rejection returned by the tablet apply boundary
#[derive(Debug, Clone, thiserror::Error, PartialEq, Eq)]
pub enum TabletCommandApplyError {
    #[error("tablet state-machine epoch must be non-zero")]
    ZeroTabletEpoch,

    #[error("tablet state-machine Raft group ID must be non-zero")]
    ZeroRaftGroupId,

    #[error("tablet state-machine replica ID must be non-zero")]
    ZeroReplicaId,

    #[error("committed Raft position is invalid: term={term}, index={index}")]
    InvalidRaftPosition { index: u64, term: u64 },

    #[error(
        "request targets Raft group {requested_raft_group_id:?}, but this state machine owns {local_raft_group_id:?}"
    )]
    RaftGroupMismatch {
        local_raft_group_id: RaftGroupId,
        requested_raft_group_id: RaftGroupId,
    },

    #[error(
        "tablet command targets tablet {requested_tablet_id:?}, but this state machine owns {local_tablet_id:?}"
    )]
    TabletIdMismatch {
        local_tablet_id: TabletId,
        requested_tablet_id: TabletId,
    },

    #[error(
        "tablet command expects epoch {expected_epoch}, but the current tablet epoch is {current_epoch}"
    )]
    TabletEpochMismatch {
        current_epoch: u64,
        expected_epoch: u64,
    },

    #[error(
        "request sequence {received_sequence} is stale; client state has already applied sequence {last_sequence_applied}"
    )]
    StaleRequestSequence {
        last_sequence_applied: u64,
        received_sequence: u64,
    },

    #[error(
        "request sequence gap after {last_sequence_applied}: expected {expected_sequence}, received {received_sequence}"
    )]
    RequestSequenceGap {
        last_sequence_applied: u64,
        expected_sequence: u64,
        received_sequence: u64,
    },

    #[error("request sequence space is exhausted for client {client_id:#034x}")]
    RequestSequenceExhausted { client_id: u128 },

    #[error(
        "request identity client {client_id:#034x}, session {session_epoch}, sequence {sequence} expired at acknowledgement {acknowledged_through}"
    )]
    RequestIdExpired {
        client_id: u128,
        session_epoch: u64,
        sequence: u64,
        acknowledged_through: u64,
    },

    #[error(
        "request acknowledgement regressed for client {client_id:#034x}, session {session_epoch}: existing {existing}, received {received}"
    )]
    AcknowledgementRegression {
        client_id: u128,
        session_epoch: u64,
        existing: u64,
        received: u64,
    },

    #[error("invalid tablet command: {reason}")]
    InvalidCommand { reason: String },

    #[error("tablet command encountered a write conflict: {reason}")]
    WriteConflict { reason: String },

    #[error("tablet command detected corrupt MVCC state: {reason}")]
    CorruptState { reason: String },

    #[error("tablet storage could not execute the command: {reason}")]
    StorageFailure { reason: String },

    #[error("tablet command payload {command} is not implemented by this state machine")]
    UnsupportedCommand { command: String },

    #[error("invalid tablet command envelope: {0}")]
    InvalidEnvelope(#[from] TabletCommandEnvelopeError),
}
