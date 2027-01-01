use super::*;
use ragnordb_catalog::{Catalog, TableSchema};
use ragnordb_common::{
    catalog_codec::{IndexDefinition, TableDefinition, dropped_name},
    ids::TableId,
};
use ragnordb_sql::BoundCreateIndex;

const SCHEMA_WAIT: Duration = Duration::from_secs(5);
const DDL_TIMEOUT: Duration = Duration::from_secs(10);
const BACKFILL_STALL: Duration = Duration::from_secs(30);
const BACKFILL_ROWS: usize = 1_000;
const MIN_BACKFILL_ROWS: usize = 16;
const RETRY_DELAY: Duration = Duration::from_millis(5);

impl DatabaseServices {
    pub(super) fn schema_generation(&self) -> u64 {
        self.shared_transaction_manager
            .as_deref()
            .map_or(0, SharedTransactionManager::schema_generation_shared)
    }

    pub(super) fn publish(&self, executor: &LocalExecutor) {
        self.published_view_generation
            .store(executor.published_view().generation(), Ordering::Release);
        self.index_generation.store(
            executor.schema_snapshot().index_generation(),
            Ordering::Release,
        );
    }

    pub(super) fn refresh_schema(&self) -> Result<()> {
        let mut executor = self.write_executor()?;
        executor.refresh_metadata_catalog_changed()?;
        self.publish(&executor);
        Ok(())
    }

    pub(super) fn sync_schema(&self, transaction: &mut ragnordb_txn::Transaction) -> Result<()> {
        transaction.set_schema_generation(self.wait_for_schema()?);
        Ok(())
    }

    pub(super) fn sync_latest_schema(&self) -> Result<()> {
        self.latest_timestamp()?;
        self.wait_for_schema().map(drop)
    }

    fn latest_timestamp(&self) -> Result<Timestamp> {
        self.with_transaction_manager(|manager| manager.allocate_commit_timestamp(Timestamp(0)))
    }

    fn wait_for_schema(&self) -> Result<u64> {
        let generation = self.schema_generation();
        let deadline = Instant::now() + SCHEMA_WAIT;
        while self.index_generation.load(Ordering::Acquire) < generation {
            self.refresh_schema()?;
            if self.index_generation.load(Ordering::Acquire) >= generation {
                break;
            }
            if Instant::now() >= deadline {
                return Err(Error::ProposalUnavailable {
                    reason: "this node has not received the latest schema yet".to_string(),
                });
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        Ok(generation)
    }

    pub(super) fn create_index(&self, plan: &BoundCreateIndex) -> Result<ExecutionResult> {
        self.latest_timestamp()?;
        self.wait_for_schema()?;
        let existing = self
            .read_executor()?
            .schema_snapshot()
            .index_by_name(&plan.name);
        let index = match existing {
            Some(index) => {
                let resumes = index.index.as_ref().is_some_and(|definition| {
                    definition.ready_ts == IndexDefinition::BUILDING
                        && definition.table_id == plan.table_id
                        && definition.column_ids == plan.column_ids
                        && definition.unique == plan.unique
                });
                if !resumes {
                    if plan.if_not_exists {
                        return Ok(ExecutionResult::CreatedIndex { index_id: index.id });
                    }
                    return Err(Error::ConstraintViolation(format!(
                        "index already exists: {}",
                        plan.name
                    )));
                }
                index
            }
            None => {
                let detached = self.read_executor()?.detached_remote_execution_view();
                let topology = detached.create_index(plan, DDL_TIMEOUT)?;
                let index = Arc::new(TableSchema::from_definition(topology.definition)?);
                self.wait_for_table(index.id, index.schema_version)?;
                index
            }
        };
        match self.build_index(&index) {
            Err(error @ Error::ConstraintViolation(_)) => {
                self.set_index_state(&index, IndexDefinition::DROPPED)?;
                Err(error)
            }
            Err(error) => Err(error),
            Ok(()) => Ok(ExecutionResult::CreatedIndex { index_id: index.id }),
        }
    }

    pub(super) fn drop_index(&self, name: &str, if_exists: bool) -> Result<ExecutionResult> {
        self.latest_timestamp()?;
        self.wait_for_schema()?;
        self.refresh_schema()?;
        let index = self.read_executor()?.schema_snapshot().index_by_name(name);
        match index.filter(|index| !index.is_dropped()) {
            Some(index) => self.set_index_state(&index, IndexDefinition::DROPPED)?,
            None if if_exists => {}
            None => return Err(Error::SchemaMismatch(format!("unknown index: {name}"))),
        }
        Ok(ExecutionResult::DroppedIndex)
    }

    fn set_index_state(&self, index: &TableSchema, ready_ts: Timestamp) -> Result<()> {
        let mut updated = self
            .read_executor()?
            .schema_snapshot()
            .table_by_id(index.id)
            .ok_or_else(|| Error::SchemaMismatch(format!("unknown index: {}", index.name)))?
            .to_definition();
        updated.schema_version += 1;
        if ready_ts == IndexDefinition::DROPPED {
            updated.name = dropped_name(&index.name, index.id.0);
        }
        if let Some(definition) = &mut updated.index {
            definition.ready_ts = ready_ts;
        }
        self.update_table(updated)
    }

    pub(super) fn change_tables(&self, tables: Vec<TableDefinition>) -> Result<()> {
        if tables.is_empty() {
            return Ok(());
        }
        for table in tables {
            self.update_table(table)?;
        }
        self.wait_until_granted("the metadata leader has not applied the schema change")
    }

    fn update_table(&self, updated: TableDefinition) -> Result<()> {
        let (table_id, version) = (TableId(updated.table_id), updated.schema_version);
        let detached = self.read_executor()?.detached_remote_execution_view();
        if let Err(error) = detached.update_table(updated, DDL_TIMEOUT) {
            if matches!(
                error,
                Error::WriteConflict(_) | Error::ConstraintViolation(_)
            ) {
                self.sync_latest_schema()?;
                let current = self
                    .read_executor()?
                    .schema_snapshot()
                    .table_by_id(table_id);
                if current.is_none_or(|current| current.schema_version >= version) {
                    return Err(Error::WriteConflict(
                        "the schema was changed by another statement".to_string(),
                    ));
                }
            }
            return Err(error);
        }
        self.wait_for_table(table_id, version)
    }

    fn wait_for_table(&self, table_id: TableId, version: u64) -> Result<()> {
        let deadline = Instant::now() + SCHEMA_WAIT;
        loop {
            self.refresh_schema()?;
            let current = self
                .read_executor()?
                .schema_snapshot()
                .table_by_id(table_id);
            if current.is_some_and(|current| current.schema_version >= version)
                || Instant::now() >= deadline
            {
                return Ok(());
            }
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    fn wait_until_granted(&self, reason: &str) -> Result<()> {
        let started = Instant::now();
        let published = self.index_generation.load(Ordering::Acquire);
        while self.schema_generation() < published {
            let result = self.latest_timestamp();
            if started.elapsed() > BACKFILL_STALL {
                return result.and(Err(Error::ProposalUnavailable {
                    reason: reason.to_string(),
                }));
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        Ok(())
    }

    fn build_index(&self, index: &TableSchema) -> Result<()> {
        self.wait_until_granted("the metadata leader has not applied the new index")?;
        let mut last_progress = Instant::now();

        let mut client = [0_u8; 16];
        getrandom::fill(&mut client).map_err(|error| Error::Configuration(error.to_string()))?;
        let mut session = SqlSession::with_client_id(u128::from_le_bytes(client).max(1));
        let mut cursor = None;
        let mut rows = BACKFILL_ROWS;
        loop {
            session.set_tablet_request_deadline(
                Instant::now() + DDL_TIMEOUT,
                Arc::default(),
                DDL_TIMEOUT.as_millis() as u64,
            )?;
            let result = self.run_autocommit(&mut session, |session, transaction| {
                let executor = self.read_executor()?.detached_remote_execution_view();
                executor.backfill_index(
                    index,
                    cursor.as_ref(),
                    rows,
                    transaction,
                    session.request_context_mut(),
                )
            });
            session.release_statement_memory();
            match result {
                Ok(Some(next)) => {
                    cursor = Some(next);
                    last_progress = Instant::now();
                    rows = (rows * 2).min(BACKFILL_ROWS);
                }
                Ok(None) => break,
                Err(error @ (Error::ConstraintViolation(_) | Error::SchemaMismatch(_))) => {
                    return Err(error);
                }
                Err(error) if last_progress.elapsed() > BACKFILL_STALL => return Err(error),
                Err(_) => {
                    rows = (rows / 4).max(MIN_BACKFILL_ROWS);
                    std::thread::sleep(RETRY_DELAY);
                }
            }
        }
        let ready_ts = self.latest_timestamp()?;
        self.set_index_state(index, ready_ts)
    }
}
