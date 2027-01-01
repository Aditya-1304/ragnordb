use super::*;

pub(super) enum FlushTask {
    Flush(Arc<TabletFiles>),
    Release(Arc<ImmutableMemtableGeneration>),
}

#[derive(Debug, Default)]
pub(super) struct FilesState {
    pub(super) tables: Vec<Arc<Table>>,
    pub(super) frontier: Option<RecoveryFrontier>,
    pub(super) flushed_generation: Option<u64>,
    pub(super) error: Option<String>,
    pub(super) version: u64,
    pub(super) published: bool,
    pub(super) closed: bool,
}

#[derive(Debug)]
pub(super) struct TabletFiles {
    pub(super) store: Arc<TableStore>,
    pub(super) directory: PathBuf,
    pub(super) identity: TabletStorageIdentity,
    pub(super) state: Mutex<FilesState>,
    pub(super) changed: Condvar,
    pub(super) publication: Mutex<()>,
    pub(super) compaction: Mutex<()>,
    pub(super) pending: Mutex<VecDeque<Arc<ImmutableMemtableGeneration>>>,
    pub(super) staged: Mutex<Vec<Arc<Table>>>,
}

impl TabletFiles {
    pub(super) fn write_table(
        &self,
        expected_entries: usize,
        fill: impl FnOnce(&mut TableWriter) -> Result<()>,
    ) -> Result<Arc<Table>> {
        let _memory = progress_charge(MemoryUse::Flush, expected_entries.saturating_mul(2));
        fs::create_dir_all(&self.directory).map_err(storage)?;
        let id = self.store.next_id.fetch_add(1, Ordering::Relaxed);
        let path = table_path(&self.directory, id);
        let written = TableWriter::create(&path, expected_entries)
            .and_then(|mut writer| {
                fill(&mut writer)?;
                writer.finish()
            })
            .and_then(|()| Table::open(path.clone(), id, self.store.cache.clone()));
        if written.is_err() {
            let _ = fs::remove_file(&path);
        }
        written.map(Arc::new)
    }

    pub(super) fn write_generation(
        &self,
        generation: &ImmutableMemtableGeneration,
    ) -> Result<Arc<Table>> {
        let _memory = progress_charge(MemoryUse::Flush, generation.charged_bytes());
        let records = generation_records(generation)?;
        self.write_table(records.len(), |writer| {
            for (key, value) in &records {
                match value {
                    Value::Row(row) => writer.add(
                        key,
                        Some(&encode_value_v1(&ValueRecordV1::DefaultRow(row.to_vec()))?),
                    )?,
                    Value::Encoded(value) => writer.add(key, value.as_deref())?,
                }
            }
            Ok(())
        })
    }

    pub(super) fn flush(&self, generation: &ImmutableMemtableGeneration) -> Result<()> {
        let frontier = generation
            .frontier
            .ok_or_else(|| corrupt("frozen generation has no recovery frontier"))?;
        let staged = lock(&self.staged).clone();
        self.publish(
            self.write_generation(generation)?,
            |tables, table| {
                tables.extend(staged);
                tables.push(table);
                Vec::new()
            },
            Some((generation.id, frontier)),
        )?;
        lock(&self.staged).clear();
        Ok(())
    }

    pub(super) fn flush_next(self: Arc<Self>) {
        let Some(generation) = lock(&self.pending).front().cloned() else {
            return;
        };
        self.flush_until_durable(&generation);
        let more = {
            let mut pending = lock(&self.pending);
            pending.pop_front();
            !pending.is_empty()
        };
        if more {
            let _ = self.store.flushes.send(FlushTask::Flush(self.clone()));
        }
    }

    fn flush_until_durable(self: &Arc<Self>, generation: &ImmutableMemtableGeneration) {
        if lock(&self.state).tables.len() >= STALL_TABLES
            && let Err(error) = self.compact(None)
        {
            lock(&self.state).error = Some(error.to_string());
        }
        while !lock(&self.state).closed {
            match self.flush(generation) {
                Ok(()) => {
                    let _ = self.store.compactions.send(self.clone());
                    return;
                }
                Err(error) => lock(&self.state).error = Some(error.to_string()),
            }
            thread::sleep(FLUSH_RETRY);
        }
    }
}

#[derive(Debug)]
pub(crate) struct TabletFilesOwner(pub(super) Arc<TabletFiles>);

pub(crate) struct FilesUpdate {
    pub(crate) version: u64,
    pub(crate) tables: Vec<Arc<Table>>,
    pub(crate) flushed_generation: Option<u64>,
}

impl TabletFilesOwner {
    pub(crate) fn ingest(&self, generation: &ImmutableMemtableGeneration) -> Result<()> {
        let table = self.0.write_generation(generation)?;
        let mut state = lock(&self.0.state);
        state.tables.push(table);
        state.frontier = generation.frontier;
        state.version += 1;
        Ok(())
    }

    pub(crate) fn checkpoint(
        &self,
        target: &Path,
        minimum_index: u64,
    ) -> Result<Option<TableCheckpoint>> {
        let _publication = self.0.publication_guard()?;
        let (tables, frontier) = {
            let state = lock(&self.0.state);
            if !state.published || state.closed {
                return Ok(None);
            }
            (state.tables.clone(), state.frontier)
        };
        let Some(RecoveryFrontier::ReplicatedTablet {
            applied_index,
            applied_term,
            ..
        }) = frontier
        else {
            return Ok(None);
        };
        if applied_index < minimum_index {
            return Ok(None);
        }
        fs::create_dir(target).map_err(storage)?;
        for table in &tables {
            fs::hard_link(&table.path, table_path(target, table.id)).map_err(storage)?;
        }
        Ok(Some(TableCheckpoint {
            applied_index,
            applied_term,
            tables: tables.iter().map(|table| table.description()).collect(),
        }))
    }

    pub(crate) fn update_since(&self, version: u64) -> Option<FilesUpdate> {
        let state = lock(&self.0.state);
        (state.version != version).then(|| FilesUpdate {
            version: state.version,
            tables: state.tables.clone(),
            flushed_generation: state.flushed_generation,
        })
    }

    pub(crate) fn wait_past(&self, version: u64, timeout: Duration) -> bool {
        let state = lock(&self.0.state);
        !self
            .0
            .changed
            .wait_timeout_while(state, timeout, |state| state.version == version)
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .1
            .timed_out()
    }

    pub(crate) fn take_error(&self) -> Option<String> {
        lock(&self.0.state).error.take()
    }

    pub(crate) fn release(&self, generation: Arc<ImmutableMemtableGeneration>) {
        let _ = self.0.store.flushes.send(FlushTask::Release(generation));
    }

    pub(crate) fn discard(&self) {
        self.close(true);
    }

    fn close(&self, discard: bool) {
        let publication = self.0.publication.lock();
        let mut state = lock(&self.0.state);
        state.closed = true;
        if discard || (publication.is_ok() && !state.published) {
            for table in state.tables.drain(..) {
                let _ = fs::remove_file(&table.path);
            }
        }
    }
}

impl Drop for TabletFilesOwner {
    fn drop(&mut self) {
        self.close(false);
    }
}

impl ImmutableMemtableSink for TabletFilesOwner {
    fn try_submit(
        &self,
        generation: Arc<ImmutableMemtableGeneration>,
    ) -> std::result::Result<(), FlushHandoffError> {
        let mut pending = lock(&self.0.pending);
        pending.push_back(generation);
        if pending.len() > 1 {
            return Ok(());
        }
        self.0
            .store
            .flushes
            .send(FlushTask::Flush(self.0.clone()))
            .map_err(|_| FlushHandoffError::Closed)
    }
}
