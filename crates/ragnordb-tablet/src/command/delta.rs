use super::*;

impl<S: MvccStorage> TabletStateMachine<S> {
    /// Conservatively estimate the complete sparse storage delta for one
    /// envelope before it is proposed to Raft. The bound includes staged
    /// family edits, retry outcomes/floor pruning, and ordered-index overhead.
    pub fn command_delta_upper_bound(
        &self,
        envelope: &TabletCommandEnvelope,
    ) -> Result<usize, TabletCommandApplyError> {
        let mut size = 64usize;
        match &envelope.command {
            TabletCommand::SingleShardCommit(command) => {
                for write in &command.writes {
                    if let Some(row) = &write.row {
                        add_delta_record_bound(
                            &mut size,
                            write.key.len(),
                            encoded_row_upper_bound(row)?,
                        )?;
                    }
                    add_delta_record_bound(&mut size, write.key.len(), 24)?;
                    add_delta_record_bound(&mut size, write.key.len(), 0)?;
                }
            }
            TabletCommand::Prewrite(command) => {
                for write in &command.writes {
                    if let Some(row) = &write.row {
                        add_delta_record_bound(
                            &mut size,
                            write.key.len(),
                            encoded_row_upper_bound(row)?,
                        )?;
                    }
                    add_delta_record_bound(
                        &mut size,
                        write.key.len(),
                        command
                            .primary_key
                            .len()
                            .checked_add(32)
                            .ok_or_else(|| delta_size_error("lock value byte count overflowed"))?,
                    )?;
                }
                if let Some(status) = &command.pending_status {
                    add_status_record_bound(&mut size, status)?;
                }
            }
            TabletCommand::Commit(command) => {
                for key in &command.keys {
                    add_delta_record_bound(&mut size, key.len(), 24)?;
                    add_delta_record_bound(&mut size, key.len(), 0)?;
                }
                if let Some(status) = &command.committed_status {
                    add_status_record_bound(&mut size, status)?;
                }
            }
            TabletCommand::Rollback(command) => {
                for key in &command.keys {
                    add_delta_record_bound(&mut size, key.len(), 24)?;
                    add_delta_record_bound(&mut size, key.len(), 0)?;
                    add_delta_record_bound(&mut size, key.len(), 0)?;
                }
            }
            TabletCommand::ResolveIntent(command) => {
                for key in &command.keys {
                    add_delta_record_bound(&mut size, key.len(), 24)?;
                    add_delta_record_bound(&mut size, key.len(), 0)?;
                    add_delta_record_bound(&mut size, key.len(), 0)?;
                }
            }
            TabletCommand::PublishAbortedTransactionStatus(command) => {
                add_status_record_bound(&mut size, &command.status_record)?;
            }
            TabletCommand::HeartbeatTransactionStatus(command) => {
                add_status_record_bound(&mut size, &command.next_status)?;
            }
            TabletCommand::ExpirePendingTransactionStatus(command) => {
                add_status_record_bound(&mut size, &command.expected_status)?;
            }
            TabletCommand::PruneTransactionStatuses(_) => {
                add_delta_record_bound(&mut size, 32, 32)?;
                size += STATUS_PRUNE_BATCH * (144 + 256);
            }
            TabletCommand::Split(_) | TabletCommand::Merge(_) => {
                add_delta_record_bound(&mut size, 32, 32)?;
                add_delta_record_bound(&mut size, 32, 32)?;
            }
            TabletCommand::Noop(_) | TabletCommand::Catalog(_) => {}
        }

        // Rejected outcomes may contain a bounded diagnostic. Reserve the
        // entire format limit so admission does not depend on the eventual
        // deterministic result.
        add_delta_record_bound(&mut size, 64, 16 + 4096)?;
        if let Some(id) = envelope.logical_command_id
            && let Some(acknowledged_through) = envelope.acknowledged_through
        {
            add_delta_record_bound(&mut size, 32, 32)?;
            let session = (
                id.client_request_id.client_id,
                id.client_request_id.session_epoch,
            );
            let pruned = self.outcomes_through(session, acknowledged_through).count();
            for _ in 0..pruned {
                add_delta_record_bound(&mut size, 64, 0)?;
            }
        }

        if size > MAX_COMMAND_DELTA_BYTES {
            return Err(delta_size_error(format!(
                "estimated command delta {size} exceeds the {MAX_COMMAND_DELTA_BYTES}-byte limit"
            )));
        }
        Ok(size)
    }

    /// Bound a semantic batch by summing each envelope's conservative size.
    /// Shared records may overcount here; the pre-proposal check must err on
    /// the safe side.
    pub fn command_batch_delta_upper_bound(
        &self,
        envelopes: &[TabletCommandEnvelope],
    ) -> Result<usize, TabletCommandApplyError> {
        let mut total = 0usize;
        for envelope in envelopes {
            total = total
                .checked_add(self.command_delta_upper_bound(envelope)?)
                .ok_or_else(|| delta_size_error("command batch estimate overflowed"))?;
            if total > MAX_COMMAND_DELTA_BYTES {
                return Err(delta_size_error(format!(
                    "estimated command batch exceeds the {MAX_COMMAND_DELTA_BYTES}-byte limit"
                )));
            }
        }
        Ok(total)
    }
}

fn delta_size_error(reason: impl Into<String>) -> TabletCommandApplyError {
    TabletCommandApplyError::InvalidCommand {
        reason: reason.into(),
    }
}

fn add_delta_record_bound(
    total: &mut usize,
    key_bytes: usize,
    value_bytes: usize,
) -> Result<(), TabletCommandApplyError> {
    let charged = key_bytes
        .checked_add(value_bytes)
        .and_then(|payload| payload.checked_mul(2))
        .and_then(|payload| payload.checked_add(128))
        .ok_or_else(|| delta_size_error("command delta record size overflowed"))?;
    *total = total
        .checked_add(charged)
        .ok_or_else(|| delta_size_error("command delta total size overflowed"))?;
    Ok(())
}

fn encoded_row_upper_bound(
    row: &ragnordb_common::codec::Row,
) -> Result<usize, TabletCommandApplyError> {
    u32::try_from(row.values.len())
        .map_err(|_| delta_size_error("row contains too many values for V1 encoding"))?;
    let mut size = 5usize;
    for value in &row.values {
        let encoded = match value {
            ragnordb_common::codec::Value::Int(_) => 9,
            ragnordb_common::codec::Value::Text(text) => 5usize
                .checked_add(text.len())
                .ok_or_else(|| delta_size_error("row text size overflowed"))?,
            ragnordb_common::codec::Value::Bool(_) => 2,
            ragnordb_common::codec::Value::Decimal(_) => 17,
            ragnordb_common::codec::Value::Null => 1,
        };
        size = size
            .checked_add(encoded)
            .ok_or_else(|| delta_size_error("encoded row size overflowed"))?;
    }
    Ok(size)
}

fn add_status_record_bound(
    total: &mut usize,
    status: &TxnStatusRecord,
) -> Result<(), TabletCommandApplyError> {
    let participant_bytes = status
        .participant_tablet_ids
        .len()
        .checked_mul(8)
        .ok_or_else(|| delta_size_error("transaction participant size overflowed"))?;
    let value_bytes = status
        .primary_key
        .len()
        .checked_add(participant_bytes)
        .and_then(|size| size.checked_add(64))
        .ok_or_else(|| delta_size_error("transaction status size overflowed"))?;
    add_delta_record_bound(total, 8, value_bytes)
}

pub(super) fn status_edit_txn_id(edit: &TxnStatusEdit) -> ragnordb_common::ids::TxnId {
    let (TxnStatusEdit::Put { txn_id, .. } | TxnStatusEdit::Delete { txn_id }) = edit;
    *txn_id
}

pub(super) fn merge_command_delta(
    staged: &mut CommandDelta,
    mut next: CommandDelta,
) -> Result<(), TabletCommandApplyError> {
    for edit in next.mvcc.edits.drain(..) {
        let identity = mvcc_edit_identity(&edit);
        staged
            .mvcc
            .edits
            .retain(|existing| mvcc_edit_identity(existing) != identity);
        staged.mvcc.edits.push(edit);
    }

    for edit in next.transaction_status_edits {
        let txn_id = status_edit_txn_id(&edit);
        staged
            .transaction_status_edits
            .retain(|existing| status_edit_txn_id(existing) != txn_id);
        staged.transaction_status_edits.push(edit);
    }

    for edit in next.logical_outcome_edits {
        let id = match &edit {
            LogicalOutcomeEdit::Put { id, .. } | LogicalOutcomeEdit::Delete { id } => *id,
        };
        staged
            .logical_outcome_edits
            .retain(|existing| match existing {
                LogicalOutcomeEdit::Put {
                    id: existing_id, ..
                }
                | LogicalOutcomeEdit::Delete { id: existing_id } => *existing_id != id,
            });
        staged.logical_outcome_edits.push(edit);
    }

    for edit in next.legacy_outcome_edits {
        let client_id = match &edit {
            LegacyOutcomeEdit::Put { client_id, .. } => *client_id,
        };
        staged.legacy_outcome_edits.retain(|existing| {
            !matches!(existing, LegacyOutcomeEdit::Put { client_id: existing_id, .. } if *existing_id == client_id)
        });
        staged.legacy_outcome_edits.push(edit);
    }

    for edit in next.retry_floor_edits {
        match edit {
            RetryFloorEdit::Advance {
                client_id,
                session_epoch,
                acknowledged_through,
            } => {
                let key = (client_id, session_epoch);
                if let Some(RetryFloorEdit::Advance {
                    acknowledged_through: existing,
                    ..
                }) = staged.retry_floor_edits.iter_mut().find(|existing| {
                    matches!(existing, RetryFloorEdit::Advance { client_id: existing_client, session_epoch: existing_epoch, .. } if (*existing_client, *existing_epoch) == key)
                }) {
                    *existing = (*existing).max(acknowledged_through);
                } else {
                    staged.retry_floor_edits.push(RetryFloorEdit::Advance {
                        client_id,
                        session_epoch,
                        acknowledged_through,
                    });
                }
            }
        }
    }

    if next.frontier.is_some() {
        staged.frontier = next.frontier;
    }

    let estimated = staged.encoded_size_upper_bound().map_err(|error| {
        TabletCommandApplyError::StorageFailure {
            reason: format!("staged command delta size overflowed: {error}"),
        }
    })?;
    if estimated > MAX_COMMAND_DELTA_BYTES {
        return Err(TabletCommandApplyError::StorageFailure {
            reason: format!(
                "staged command delta exceeds the {MAX_COMMAND_DELTA_BYTES}-byte limit"
            ),
        });
    }
    Ok(())
}

fn mvcc_edit_identity(edit: &ragnordb_storage::mvcc::MvccRecordEdit) -> (u8, &[u8], u64) {
    use ragnordb_storage::mvcc::MvccRecordEdit;
    match edit {
        MvccRecordEdit::PutDefault { key, start_ts, .. }
        | MvccRecordEdit::DeleteDefault { key, start_ts } => (0, key, start_ts.0),
        MvccRecordEdit::PutLock { key, .. } | MvccRecordEdit::DeleteLock { key } => (1, key, 0),
        MvccRecordEdit::PutWrite { key, write_ts, .. } => (2, key, write_ts.0),
    }
}

pub(super) fn mutation_from_command(
    op: WriteKind,
    row: Option<ragnordb_common::codec::Row>,
) -> Result<Mutation, TabletCommandApplyError> {
    match (op, row) {
        (WriteKind::Put, Some(row)) => encode_row(&row)
            .map(Mutation::Put)
            .map_err(map_database_error),

        (WriteKind::Delete, None) => Ok(Mutation::Delete),

        (WriteKind::Put, None) => Err(TabletCommandApplyError::InvalidCommand {
            reason: "Put command requires a complete row".to_string(),
        }),

        (WriteKind::Delete, Some(_)) => Err(TabletCommandApplyError::InvalidCommand {
            reason: "Delete command must not contain a row".to_string(),
        }),

        (WriteKind::Rollback, _) => Err(TabletCommandApplyError::InvalidCommand {
            reason: "Rollback is not a valid write mutation payload".to_string(),
        }),
    }
}
