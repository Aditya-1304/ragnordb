use super::*;

impl<S: MvccStorage> TabletStateMachine<S> {
    pub(super) fn prepare_retry_horizon_edits(
        &self,
        delta: &mut CommandDelta,
        logical_command_id: LogicalCommandId,
        acknowledged_through: Option<u64>,
    ) -> Result<(), TabletCommandApplyError> {
        let Some(acknowledged_through) = acknowledged_through else {
            return Ok(());
        };
        let session = (
            logical_command_id.client_request_id.client_id,
            logical_command_id.client_request_id.session_epoch,
        );
        if let Some(previous) = self.retry_floor(session) {
            if acknowledged_through < previous {
                return Err(TabletCommandApplyError::AcknowledgementRegression {
                    client_id: session.0,
                    session_epoch: session.1,
                    existing: previous,
                    received: acknowledged_through,
                });
            }
            if acknowledged_through == previous {
                return Ok(());
            }
        }
        if acknowledged_through == 0 {
            return Ok(());
        }

        delta.retry_floor_edits.push(RetryFloorEdit::Advance {
            client_id: session.0,
            session_epoch: session.1,
            acknowledged_through,
        });
        let mut retained_ids = self
            .outcomes_through(session, acknowledged_through)
            .collect::<BTreeSet<_>>();
        if let Some(staged) = &self.staged_command_delta {
            for edit in &staged.logical_outcome_edits {
                match edit {
                    LogicalOutcomeEdit::Put { id, .. } => {
                        retained_ids.insert(*id);
                    }
                    LogicalOutcomeEdit::Delete { id } => {
                        retained_ids.remove(id);
                    }
                }
            }
        }
        for id in retained_ids {
            let request = id.client_request_id;
            if (request.client_id, request.session_epoch) == session
                && request.request_sequence <= acknowledged_through
            {
                delta
                    .logical_outcome_edits
                    .push(LogicalOutcomeEdit::Delete { id });
            }
        }
        Ok(())
    }

    pub(super) fn prepare_command(
        &self,
        command: TabletCommand,
        applied_index: u64,
    ) -> Result<PreparedTabletCommand, TabletCommandApplyError> {
        match command {
            TabletCommand::Noop(_) => Ok(PreparedTabletCommand::without_edits(
                TabletCommandApplyResult::Noop,
            )),
            TabletCommand::SingleShardCommit(command) => self.prepare_single_shard_commit(command),
            TabletCommand::Prewrite(command) => self.prepare_prewrite(command),
            TabletCommand::Commit(command) => self.prepare_commit(command),
            TabletCommand::PublishAbortedTransactionStatus(command) => {
                self.prepare_publish_aborted_transaction_status(command)
            }
            TabletCommand::HeartbeatTransactionStatus(command) => {
                self.prepare_heartbeat_transaction_status(command)
            }
            TabletCommand::ExpirePendingTransactionStatus(command) => {
                self.prepare_expire_pending_transaction_status(command)
            }
            TabletCommand::PruneTransactionStatuses(command) => {
                Ok(self.prepare_prune_transaction_statuses(command))
            }
            TabletCommand::Split(_) | TabletCommand::Merge(MergeTablet::Seal { .. }) => {
                self.prepare_drained_epoch()
            }
            TabletCommand::Merge(MergeTablet::Unseal { epoch }) => Ok(advance_epoch(epoch)),
            TabletCommand::Merge(MergeTablet::Absorb(_)) => {
                let mut prepared = advance_epoch(self.epoch() + 1);
                let (client_id, session_epoch) = ABSORBED_INDEX_SESSION;
                prepared.retry_floor_edits.push(RetryFloorEdit::Advance {
                    client_id,
                    session_epoch,
                    acknowledged_through: applied_index,
                });
                Ok(prepared)
            }
            TabletCommand::Rollback(command) => self.prepare_rollback(command),
            TabletCommand::ResolveIntent(command) => self.prepare_resolve_intent(command),
            // Catalog publication is materialized by the server catalog owner.
            // The tablet state machine still deduplicates and orders the command
            // at this exact Raft position.
            TabletCommand::Catalog(_) => Ok(PreparedTabletCommand::without_edits(
                TabletCommandApplyResult::Noop,
            )),
        }
    }

    fn prepare_single_shard_commit(
        &self,
        command: SingleShardCommitCommand,
    ) -> Result<PreparedTabletCommand, TabletCommandApplyError> {
        if command.writes.is_empty() {
            return Err(TabletCommandApplyError::InvalidCommand {
                reason: "single-shard commit requires at least one write".to_string(),
            });
        }

        let mut mutations = BTreeMap::new();

        for write in command.writes {
            self.validate_owned_key(&write.key)?;

            let mutation = mutation_from_command(write.op, write.row)?;

            if mutations.insert(write.key, mutation).is_some() {
                return Err(TabletCommandApplyError::InvalidCommand {
                    reason: "single-shard commit contains a duplicate row key".to_string(),
                });
            }
        }

        let mvcc = if let Some(staged) = &self.staged_command_delta {
            self.tablet.storage.prepare_commit_batch_with_overlay(
                &staged.mvcc,
                command.txn_id,
                command.start_timestamp,
                command.commit_timestamp,
                &mutations,
            )
        } else {
            self.tablet.storage.prepare_commit_batch(
                command.txn_id,
                command.start_timestamp,
                command.commit_timestamp,
                &mutations,
            )
        }
        .map_err(map_database_error)?;

        Ok(PreparedTabletCommand::with_mvcc(
            TabletCommandApplyResult::SingleShardCommit,
            mvcc,
        ))
    }

    fn prepare_prewrite(
        &self,
        command: PrewriteCommand,
    ) -> Result<PreparedTabletCommand, TabletCommandApplyError> {
        let txn_id = command.txn_id;
        let start_timestamp = command.start_timestamp;
        if let Some(floor) = self.retry_floor(TRANSACTION_FLOOR_SESSION)
            && start_timestamp.0 < floor
        {
            return Err(TabletCommandApplyError::WriteConflict {
                reason: format!(
                    "transaction start {} is below the tablet transaction floor {floor}",
                    start_timestamp.0
                ),
            });
        }
        let primary_key = command.primary_key.clone();
        let pending_status = command.pending_status.clone();
        let mut mutations = BTreeMap::new();
        for write in command.writes {
            self.validate_owned_key(&write.key)?;
            let mutation = mutation_from_command(write.op, write.row)?;
            if mutations.insert(write.key, mutation).is_some() {
                return Err(TabletCommandApplyError::InvalidCommand {
                    reason: "prewrite contains a duplicate row key".to_string(),
                });
            }
        }

        let status_transition = self.validate_prewrite_status_transition(
            txn_id,
            start_timestamp,
            &primary_key,
            &mutations,
            pending_status.as_ref(),
        )?;

        let mvcc = if let Some(staged) = &self.staged_command_delta {
            self.tablet.storage.prepare_prewrite_batch_with_overlay(
                &staged.mvcc,
                command.txn_id,
                command.start_timestamp,
                &mutations,
                &command.primary_key,
                command.ttl_ms,
            )
        } else {
            self.tablet.storage.prepare_prewrite_batch(
                command.txn_id,
                command.start_timestamp,
                &mutations,
                &command.primary_key,
                command.ttl_ms,
            )
        }
        .map_err(map_database_error)?;

        let transaction_status_edits = status_transition
            .map(|status| vec![TxnStatusEdit::Put { txn_id, status }])
            .unwrap_or_default();
        Ok(PreparedTabletCommand {
            result: TabletCommandApplyResult::Prewrite,
            mvcc,
            transaction_status_edits,
            retry_floor_edits: Vec::new(),
            logical_outcome_edits: Vec::new(),
        })
    }

    pub(super) fn validate_owned_key(&self, key: &[u8]) -> Result<(), TabletCommandApplyError> {
        let row_key =
            decode_row_key(key).map_err(|error| TabletCommandApplyError::InvalidCommand {
                reason: format!("malformed encoded row key: {error}"),
            })?;

        if row_key.table_id != self.tablet.table_id() {
            return Err(TabletCommandApplyError::InvalidCommand {
                reason: format!(
                    "row belongs to table {}, but tablet {} owns table {}",
                    row_key.table_id.0,
                    self.tablet.id().0,
                    self.tablet.table_id().0
                ),
            });
        }

        Ok(())
    }

    pub(super) fn validate_encoded_key(&self, key: &[u8]) -> Result<(), TabletCommandApplyError> {
        decode_row_key(key)
            .map(|_| ())
            .map_err(|error| TabletCommandApplyError::InvalidCommand {
                reason: format!("malformed encoded row key: {error}"),
            })
    }

    pub(super) fn validate_status_authority(
        &self,
        status: &TxnStatusRecord,
    ) -> Result<(), TabletCommandApplyError> {
        status
            .validate()
            .map_err(|reason| TabletCommandApplyError::InvalidCommand {
                reason: format!("invalid transaction status record: {reason}"),
            })?;
        let primary_tablet_id = status.primary_tablet_id().map_err(|reason| {
            TabletCommandApplyError::InvalidCommand {
                reason: format!("invalid transaction status authority: {reason}"),
            }
        })?;
        if primary_tablet_id != self.tablet.id() {
            return Err(TabletCommandApplyError::InvalidCommand {
                reason: format!(
                    "transaction status belongs to primary tablet {}, but this state machine owns {}",
                    primary_tablet_id.0,
                    self.tablet.id().0
                ),
            });
        }
        self.validate_owned_key(&status.primary_key)
    }

    pub(super) fn validate_owned_key_slice(
        &self,
        keys: &[Vec<u8>],
    ) -> Result<(), TabletCommandApplyError> {
        for key in keys {
            self.validate_owned_key(key)?;
        }
        Ok(())
    }

    fn prepare_commit(
        &self,
        command: CommitCommand,
    ) -> Result<PreparedTabletCommand, TabletCommandApplyError> {
        let txn_id = command.txn_id;
        let start_timestamp = command.start_timestamp;
        let commit_timestamp = command.commit_timestamp;
        let committed_status = command.committed_status.clone();
        let keys = self.validate_owned_keys(command.keys)?;
        let status_transition = self.validate_commit_status_transition(
            txn_id,
            start_timestamp,
            commit_timestamp,
            &keys,
            committed_status.as_ref(),
        )?;

        let mvcc = if let Some(staged) = &self.staged_command_delta {
            self.tablet
                .storage
                .prepare_commit_intents_batch_with_overlay(
                    &staged.mvcc,
                    command.txn_id,
                    command.start_timestamp,
                    command.commit_timestamp,
                    &keys,
                )
        } else {
            self.tablet.storage.prepare_commit_intents_batch(
                command.txn_id,
                command.start_timestamp,
                command.commit_timestamp,
                &keys,
            )
        }
        .map_err(map_database_error)?;

        let transaction_status_edits = status_transition
            .map(|status| vec![TxnStatusEdit::Put { txn_id, status }])
            .unwrap_or_default();
        Ok(PreparedTabletCommand {
            result: TabletCommandApplyResult::Commit,
            mvcc,
            transaction_status_edits,
            retry_floor_edits: Vec::new(),
            logical_outcome_edits: Vec::new(),
        })
    }

    fn prepare_publish_aborted_transaction_status(
        &self,
        command: PublishAbortedTransactionStatus,
    ) -> Result<PreparedTabletCommand, TabletCommandApplyError> {
        let mut status = command.status_record;
        if let Some(existing) = self.transaction_status_current(status.txn_id) {
            status
                .participant_tablet_ids
                .clone_from(&existing.participant_tablet_ids);
        }
        self.validate_status_authority(&status)?;
        let should_replace = self.validate_abort_status_transition(&status)?;
        let transaction_status_edits = if should_replace {
            vec![TxnStatusEdit::Put {
                txn_id: status.txn_id,
                status,
            }]
        } else {
            Vec::new()
        };
        Ok(PreparedTabletCommand {
            result: TabletCommandApplyResult::PublishAbortedTransactionStatus,
            mvcc: MvccDelta::default(),
            transaction_status_edits,
            retry_floor_edits: Vec::new(),
            logical_outcome_edits: Vec::new(),
        })
    }

    fn prepare_heartbeat_transaction_status(
        &self,
        command: HeartbeatTransactionStatus,
    ) -> Result<PreparedTabletCommand, TabletCommandApplyError> {
        command
            .validate()
            .map_err(|reason| TabletCommandApplyError::InvalidCommand {
                reason: reason.to_string(),
            })?;

        let expected = &command.expected_status;
        let Some(current) = self.transaction_status_current(expected.txn_id) else {
            return Err(TabletCommandApplyError::WriteConflict {
                reason: "transaction status disappeared before heartbeat apply".to_string(),
            });
        };
        if &current != expected {
            return Err(TabletCommandApplyError::WriteConflict {
                reason: "transaction status changed before heartbeat apply".to_string(),
            });
        }

        Ok(PreparedTabletCommand {
            result: TabletCommandApplyResult::HeartbeatTransactionStatus,
            mvcc: MvccDelta::default(),
            transaction_status_edits: vec![TxnStatusEdit::Put {
                txn_id: expected.txn_id,
                status: command.next_status,
            }],
            retry_floor_edits: Vec::new(),
            logical_outcome_edits: Vec::new(),
        })
    }

    pub(super) fn transaction_retry_expired(
        &self,
        id: &LogicalCommandId,
        command: &TabletCommand,
    ) -> Option<TabletCommandApplyError> {
        let txn_id = id.transaction_id()?;
        let floor = self.retry_floor(TRANSACTION_FLOOR_SESSION)?;
        let decides = match command {
            TabletCommand::SingleShardCommit(_) => true,
            TabletCommand::Commit(commit) => {
                commit.committed_status.is_some()
                    && self.transaction_status_current(txn_id).is_none()
            }
            _ => false,
        };
        (decides && txn_id.0 < floor).then_some(TabletCommandApplyError::RequestIdExpired {
            client_id: id.client_request_id.client_id,
            session_epoch: id.client_request_id.session_epoch,
            sequence: id.client_request_id.request_sequence,
            acknowledged_through: floor,
        })
    }

    fn outcome_is_staged(&self, id: &LogicalCommandId) -> bool {
        self.staged_command_delta.as_ref().is_some_and(|delta| {
            delta.logical_outcome_edits.iter().any(|edit| {
                let (LogicalOutcomeEdit::Put { id: staged, .. }
                | LogicalOutcomeEdit::Delete { id: staged }) = edit;
                staged == id
            })
        })
    }

    pub fn topology_would_apply(
        &self,
        envelope: &TabletCommandEnvelope,
    ) -> Result<bool, TabletCommandApplyError> {
        if envelope.logical_command_id.is_some()
            || self.validate_proposal(envelope).is_err()
            || envelope.request_id.sequence
                != self.next_sequence_for_client(envelope.request_id.client_id)?
        {
            return Ok(false);
        }
        match &envelope.command {
            TabletCommand::Split(_) | TabletCommand::Merge(MergeTablet::Seal { .. }) => {
                self.has_open_transactions().map(|open| !open)
            }
            _ => Ok(true),
        }
    }

    pub fn has_open_transactions(&self) -> Result<bool, TabletCommandApplyError> {
        let intents = self
            .tablet
            .storage
            .scan_intent_page(None, None, None, 1)
            .map_err(map_database_error)?;
        Ok(!intents.locks.is_empty()
            || self
                .transaction_statuses
                .values()
                .any(|status| status.status == TxnStatus::Pending))
    }

    fn prepare_drained_epoch(&self) -> Result<PreparedTabletCommand, TabletCommandApplyError> {
        if self.has_open_transactions()? {
            return Err(TabletCommandApplyError::WriteConflict {
                reason: "tablet has open transactions and cannot split or merge yet".to_string(),
            });
        }
        Ok(advance_epoch(self.epoch() + 1))
    }

    fn prepare_prune_transaction_statuses(
        &self,
        command: PruneTransactionStatuses,
    ) -> PreparedTabletCommand {
        let resolved = command
            .resolved_tablet_ids
            .into_iter()
            .collect::<BTreeSet<_>>();
        let staged = self
            .staged_command_delta
            .iter()
            .flat_map(|delta| &delta.transaction_status_edits)
            .map(status_edit_txn_id)
            .collect::<BTreeSet<_>>();
        let transaction_status_edits = self
            .transaction_statuses
            .iter()
            .filter(|(txn_id, status)| {
                status.status != TxnStatus::Pending
                    && status.start_timestamp < command.prune_below
                    && !staged.contains(txn_id)
                    && status
                        .participant_tablet_ids
                        .iter()
                        .all(|tablet| resolved.contains(tablet))
            })
            .take(STATUS_PRUNE_BATCH)
            .map(|(txn_id, _)| TxnStatusEdit::Delete { txn_id: *txn_id })
            .collect::<Vec<_>>();
        let logical_outcome_edits = self
            .logical_command_deduplication
            .range(..LogicalCommandId::first_of_transaction(command.prune_below.0))
            .map(|(id, _)| *id)
            .filter(|id| id.transaction_id().is_some() && !self.outcome_is_staged(id))
            .take(STATUS_PRUNE_BATCH)
            .map(|id| LogicalOutcomeEdit::Delete { id })
            .collect::<Vec<_>>();
        let (client_id, session_epoch) = TRANSACTION_FLOOR_SESSION;
        let retry_floor_edits = self
            .retry_floor(TRANSACTION_FLOOR_SESSION)
            .is_none_or(|current| current < command.floor.0)
            .then_some(RetryFloorEdit::Advance {
                client_id,
                session_epoch,
                acknowledged_through: command.floor.0,
            })
            .into_iter()
            .collect();
        PreparedTabletCommand {
            result: if transaction_status_edits.is_empty() && logical_outcome_edits.is_empty() {
                TabletCommandApplyResult::Noop
            } else {
                TabletCommandApplyResult::PruneTransactionStatuses
            },
            mvcc: MvccDelta::default(),
            transaction_status_edits,
            retry_floor_edits,
            logical_outcome_edits,
        }
    }

    fn prepare_expire_pending_transaction_status(
        &self,
        command: ExpirePendingTransactionStatus,
    ) -> Result<PreparedTabletCommand, TabletCommandApplyError> {
        command
            .validate()
            .map_err(|reason| TabletCommandApplyError::InvalidCommand {
                reason: reason.to_string(),
            })?;

        let expected = &command.expected_status;
        let aborted = TxnStatusRecord {
            status: TxnStatus::Aborted,
            commit_timestamp: None,
            ..expected.clone()
        };
        let Some(current) = self.transaction_status_current(expected.txn_id) else {
            return Err(TabletCommandApplyError::WriteConflict {
                reason: "transaction status disappeared before expiry apply".to_string(),
            });
        };
        if current == aborted {
            return Ok(PreparedTabletCommand::without_edits(
                TabletCommandApplyResult::PublishAbortedTransactionStatus,
            ));
        }
        if &current != expected {
            return Err(TabletCommandApplyError::WriteConflict {
                reason: "transaction status changed before expiry apply".to_string(),
            });
        }

        Ok(PreparedTabletCommand {
            result: TabletCommandApplyResult::PublishAbortedTransactionStatus,
            mvcc: MvccDelta::default(),
            transaction_status_edits: vec![TxnStatusEdit::Put {
                txn_id: expected.txn_id,
                status: aborted,
            }],
            retry_floor_edits: Vec::new(),
            logical_outcome_edits: Vec::new(),
        })
    }

    fn validate_prewrite_status_transition(
        &self,
        txn_id: ragnordb_common::ids::TxnId,
        start_timestamp: ragnordb_common::ids::Timestamp,
        primary_key: &[u8],
        writes: &BTreeMap<Vec<u8>, Mutation>,
        status: Option<&TxnStatusRecord>,
    ) -> Result<Option<TxnStatusRecord>, TabletCommandApplyError> {
        let existing_status = self.transaction_status_current(txn_id);
        let existing = existing_status.as_ref();
        let Some(status) = status else {
            if existing.is_some_and(|record| {
                record.primary_key.as_slice() == primary_key
                    && writes.contains_key(&record.primary_key)
            }) {
                return Err(TabletCommandApplyError::InvalidCommand {
                    reason: "primary prewrite is missing its pending status record".to_string(),
                });
            }
            return Ok(None);
        };

        self.validate_status_authority(status)?;
        if status.txn_id != txn_id || status.start_timestamp != start_timestamp {
            return Err(TabletCommandApplyError::InvalidCommand {
                reason: "pending status identity does not match prewrite".to_string(),
            });
        }
        if status.primary_key != primary_key || !writes.contains_key(&status.primary_key) {
            return Err(TabletCommandApplyError::InvalidCommand {
                reason: "pending status primary key must be included in primary prewrite"
                    .to_string(),
            });
        }

        match existing {
            None => Ok(Some(status.clone())),
            Some(existing) if existing == status => Ok(None),
            Some(existing) if !same_status_identity(existing, status) => {
                Err(TabletCommandApplyError::CorruptState {
                    reason: format!(
                        "transaction status identity changed for transaction {txn_id:?}"
                    ),
                })
            }
            Some(existing) if existing.status != TxnStatus::Pending => {
                Err(TabletCommandApplyError::InvalidCommand {
                    reason: "terminal transaction status cannot return to pending".to_string(),
                })
            }
            Some(_) => Err(TabletCommandApplyError::InvalidCommand {
                reason: "pending transaction status changed after publication".to_string(),
            }),
        }
    }

    fn validate_commit_status_transition(
        &self,
        txn_id: ragnordb_common::ids::TxnId,
        start_timestamp: ragnordb_common::ids::Timestamp,
        commit_timestamp: ragnordb_common::ids::Timestamp,
        keys: &BTreeSet<Vec<u8>>,
        status: Option<&TxnStatusRecord>,
    ) -> Result<Option<TxnStatusRecord>, TabletCommandApplyError> {
        let existing_status = self.transaction_status_current(txn_id);
        let existing = existing_status.as_ref();
        let Some(status) = status else {
            if let Some(existing) = existing
                && keys.contains(&existing.primary_key)
            {
                return Err(TabletCommandApplyError::InvalidCommand {
                    reason: "primary commit is missing its committed status record".to_string(),
                });
            }
            return Ok(None);
        };

        self.validate_status_authority(status)?;
        if status.txn_id != txn_id
            || status.start_timestamp != start_timestamp
            || status.commit_timestamp != Some(commit_timestamp)
        {
            return Err(TabletCommandApplyError::InvalidCommand {
                reason: "committed status identity does not match commit".to_string(),
            });
        }
        if !keys.contains(&status.primary_key) {
            return Err(TabletCommandApplyError::InvalidCommand {
                reason: "primary commit must include its status record primary key".to_string(),
            });
        }

        match existing {
            None => Err(TabletCommandApplyError::InvalidCommand {
                reason: "committed status requires an existing pending status".to_string(),
            }),
            Some(existing) if !same_status_identity(existing, status) => {
                Err(TabletCommandApplyError::CorruptState {
                    reason: format!(
                        "transaction status identity changed for transaction {txn_id:?}"
                    ),
                })
            }
            Some(existing) if existing.status == TxnStatus::Pending => Ok(Some(status.clone())),
            Some(existing) if existing == status => Ok(None),
            Some(existing) if existing.status == TxnStatus::Aborted => {
                Err(TabletCommandApplyError::InvalidCommand {
                    reason: "aborted transaction cannot be committed".to_string(),
                })
            }
            Some(_) => Err(TabletCommandApplyError::InvalidCommand {
                reason: "committed transaction status conflicts with the existing decision"
                    .to_string(),
            }),
        }
    }

    fn validate_abort_status_transition(
        &self,
        status: &TxnStatusRecord,
    ) -> Result<bool, TabletCommandApplyError> {
        let Some(existing) = self.transaction_status_current(status.txn_id) else {
            return Err(TabletCommandApplyError::InvalidCommand {
                reason: "aborted status requires an existing pending status".to_string(),
            });
        };
        if !same_status_identity(&existing, status) {
            return Err(TabletCommandApplyError::CorruptState {
                reason: format!(
                    "transaction status identity changed for transaction {:?}",
                    status.txn_id
                ),
            });
        }
        match existing.status {
            TxnStatus::Pending => Ok(true),
            TxnStatus::Aborted if &existing == status => Ok(false),
            TxnStatus::Aborted => Err(TabletCommandApplyError::InvalidCommand {
                reason: "aborted transaction status conflicts with the existing decision"
                    .to_string(),
            }),
            TxnStatus::Committed => Err(TabletCommandApplyError::InvalidCommand {
                reason: "committed transaction cannot be aborted".to_string(),
            }),
        }
    }

    fn prepare_rollback(
        &self,
        command: RollbackCommand,
    ) -> Result<PreparedTabletCommand, TabletCommandApplyError> {
        let keys = self.validate_owned_keys(command.keys)?;

        let mvcc = if let Some(staged) = &self.staged_command_delta {
            self.tablet
                .storage
                .prepare_rollback_intents_batch_with_overlay(
                    &staged.mvcc,
                    command.txn_id,
                    command.start_timestamp,
                    &keys,
                )
        } else {
            self.tablet.storage.prepare_rollback_intents_batch(
                command.txn_id,
                command.start_timestamp,
                &keys,
            )
        }
        .map_err(map_database_error)?;

        Ok(PreparedTabletCommand::with_mvcc(
            TabletCommandApplyResult::Rollback,
            mvcc,
        ))
    }

    fn prepare_resolve_intent(
        &self,
        command: ResolveIntentCommand,
    ) -> Result<PreparedTabletCommand, TabletCommandApplyError> {
        let keys = self.validate_owned_keys(command.keys)?;

        let mvcc = match (command.resolved_status, command.commit_timestamp) {
            (TxnStatus::Committed, Some(commit_timestamp)) => {
                if let Some(staged) = &self.staged_command_delta {
                    self.tablet
                        .storage
                        .prepare_commit_intents_batch_with_overlay(
                            &staged.mvcc,
                            command.txn_id,
                            command.start_timestamp,
                            commit_timestamp,
                            &keys,
                        )
                } else {
                    self.tablet.storage.prepare_commit_intents_batch(
                        command.txn_id,
                        command.start_timestamp,
                        commit_timestamp,
                        &keys,
                    )
                }
                .map_err(map_database_error)?
            }

            (TxnStatus::Aborted, None) => if let Some(staged) = &self.staged_command_delta {
                self.tablet
                    .storage
                    .prepare_rollback_intents_batch_with_overlay(
                        &staged.mvcc,
                        command.txn_id,
                        command.start_timestamp,
                        &keys,
                    )
            } else {
                self.tablet.storage.prepare_rollback_intents_batch(
                    command.txn_id,
                    command.start_timestamp,
                    &keys,
                )
            }
            .map_err(map_database_error)?,

            (TxnStatus::Pending, _) => {
                return Err(TabletCommandApplyError::InvalidCommand {
                    reason: "pending transaction cannot be resolved".to_string(),
                });
            }

            (TxnStatus::Committed, None) => {
                return Err(TabletCommandApplyError::InvalidCommand {
                    reason: "committed intent resolution requires commit_timestamp".to_string(),
                });
            }

            (TxnStatus::Aborted, Some(_)) => {
                return Err(TabletCommandApplyError::InvalidCommand {
                    reason: "aborted intent resolution must not contain commit_timestamp"
                        .to_string(),
                });
            }
        };

        Ok(PreparedTabletCommand::with_mvcc(
            TabletCommandApplyResult::ResolveIntent,
            mvcc,
        ))
    }

    fn validate_owned_keys(
        &self,
        keys: Vec<Vec<u8>>,
    ) -> Result<BTreeSet<Vec<u8>>, TabletCommandApplyError> {
        if keys.is_empty() {
            return Err(TabletCommandApplyError::InvalidCommand {
                reason: "participant command requires at least one row key".to_string(),
            });
        }
        let mut unique = BTreeSet::new();
        for key in keys {
            self.validate_owned_key(&key)?;
            if !unique.insert(key) {
                return Err(TabletCommandApplyError::InvalidCommand {
                    reason: "participant command contains a duplicate row key".to_string(),
                });
            }
        }
        Ok(unique)
    }
}

fn advance_epoch(epoch: u64) -> PreparedTabletCommand {
    let (client_id, session_epoch) = TABLET_EPOCH_SESSION;
    let mut prepared = PreparedTabletCommand::without_edits(TabletCommandApplyResult::Noop);
    prepared.retry_floor_edits.push(RetryFloorEdit::Advance {
        client_id,
        session_epoch,
        acknowledged_through: epoch,
    });
    prepared
}
