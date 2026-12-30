use super::*;

pub(super) const MANIFEST_MAGIC: u64 = u64::from_le_bytes(*b"RGNRMAN1");

pub(super) fn load_metadata(
    tables: &[Arc<Table>],
    storage_identity: TabletStorageIdentity,
    frontier: RecoveryFrontier,
) -> Result<CommandGenerationMetadata> {
    let mut metadata = CommandGenerationMetadata {
        storage_identity,
        transaction_status_edits: Vec::new(),
        logical_outcome_edits: Vec::new(),
        legacy_outcome_edits: Vec::new(),
        retry_floor_edits: Vec::new(),
        frontier,
    };
    for record in Merge::new(tables, &namespace_prefix(RecordNamespace::TxnPrimaryStatus))? {
        let (key, value) = record?;
        let Some(value) = value else { continue };
        let key = InternalKeyV1::decode(&key)?;
        match decode_value_v1(&value)? {
            ValueRecordV1::TransactionStatus(status) => {
                metadata.transaction_status_edits.push(TxnStatusEdit::Put {
                    txn_id: status.txn_id,
                    status,
                });
            }
            ValueRecordV1::LogicalOutcome(outcome) => {
                let id = key
                    .retry_outcome_id()
                    .ok_or_else(|| corrupt("retry outcome has another key"))?;
                metadata
                    .logical_outcome_edits
                    .push(LogicalOutcomeEdit::Put { id, outcome });
            }
            ValueRecordV1::LegacyOutcome {
                last_sequence_applied,
                outcome,
            } => {
                let client_id = key
                    .logical_identity()
                    .try_into()
                    .map(u128::from_be_bytes)
                    .map_err(|_| corrupt("legacy outcome has another key"))?;
                metadata.legacy_outcome_edits.push(LegacyOutcomeEdit::Put {
                    client_id,
                    last_sequence_applied,
                    outcome,
                });
            }
            ValueRecordV1::RetryFloor {
                client_id,
                session_epoch,
                acknowledged_through,
            } => metadata.retry_floor_edits.push(RetryFloorEdit::Advance {
                client_id,
                session_epoch,
                acknowledged_through,
            }),
            _ => return Err(corrupt("metadata key holds another record")),
        }
    }
    Ok(metadata)
}

impl TabletFiles {
    fn write_manifest(
        &self,
        tables: &[Arc<Table>],
        frontier: RecoveryFrontier,
        replaced: &mut bool,
    ) -> Result<()> {
        let RecoveryFrontier::ReplicatedTablet {
            applied_index,
            applied_term,
            ..
        } = frontier
        else {
            return Err(corrupt("only replicated tablets publish tables"));
        };
        let mut bytes = Vec::new();
        for word in [
            MANIFEST_MAGIC,
            self.identity.tablet_id.0,
            self.identity.table_id.0,
            self.identity.raft_group_id.0,
            self.identity.replica_id.0,
            applied_index,
            applied_term,
        ]
        .into_iter()
        .chain(tables.iter().map(|table| table.id))
        {
            bytes.extend_from_slice(&word.to_le_bytes());
        }
        bytes.extend_from_slice(&crc32c::crc32c(&bytes).to_le_bytes());
        let temporary = self.directory.join("MANIFEST.tmp");
        let mut write = || {
            let mut file = File::create(&temporary)?;
            file.write_all(&bytes)?;
            file.sync_all()?;
            sync_dir(&self.directory)?;
            sync_dir(&self.store.root)?;
            fs::rename(&temporary, self.directory.join(MANIFEST))?;
            *replaced = true;
            sync_dir(&self.directory)
        };
        write().map_err(storage)
    }

    /// A panic while publishing can leave the manifest ahead of the tables in
    /// memory. Publishing again would drop tables, so only a restart may.
    pub(super) fn publication_guard(&self) -> Result<MutexGuard<'_, ()>> {
        self.publication
            .lock()
            .map_err(|_| storage("a thread panicked while publishing tables; restart to recover"))
    }

    pub(super) fn publish(
        &self,
        table: Arc<Table>,
        edit: impl FnOnce(&mut Vec<Arc<Table>>, Arc<Table>) -> Vec<Arc<Table>>,
        flushed: Option<(u64, RecoveryFrontier)>,
    ) -> Result<bool> {
        let _publication = self.publication_guard().inspect_err(|_| {
            let _ = fs::remove_file(&table.path);
        })?;
        let (mut tables, frontier, closed) = {
            let state = lock(&self.state);
            (state.tables.clone(), state.frontier, state.closed)
        };
        let path = table.path.clone();
        let replaced = edit(&mut tables, table);
        let frontier = flushed.map(|(_, frontier)| frontier).or(frontier);
        let mut manifest_replaced = false;
        let written = match frontier {
            _ if closed => Ok(false),
            Some(frontier) => self
                .write_manifest(&tables, frontier, &mut manifest_replaced)
                .map(|()| true),
            None => Err(corrupt("tables have no recovery frontier")),
        };
        if !matches!(written, Ok(true)) {
            if !manifest_replaced {
                let _ = fs::remove_file(path);
            }
            return written;
        }
        let mut state = lock(&self.state);
        state.tables = tables;
        state.frontier = frontier;
        state.published = true;
        state.version += 1;
        if let Some((generation, _)) = flushed {
            state.flushed_generation = Some(generation);
        }
        self.changed.notify_all();
        drop(state);
        for table in replaced {
            let _ = fs::remove_file(&table.path);
        }
        Ok(true)
    }
}
