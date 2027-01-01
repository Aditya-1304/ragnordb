use super::*;

/// Temporary materialized-result boundary until the client protocol streams.
pub const MAX_MATERIALIZED_RESULT_ROWS: usize = 100_000;

impl LocalExecutor {
    /// Execute one logical plan.
    ///
    /// SELECT and DML plans require a transaction supplied by the caller. CREATE
    /// TABLE is autocommit-only and therefore rejects an attached transaction.
    /// Session transitions for BEGIN, COMMIT, and ROLLBACK are introduced in
    /// Phase 2.8 and are deliberately not simulated here.
    pub fn execute(
        &mut self,
        plan: Plan,
        transaction: Option<&mut Transaction>,
    ) -> Result<ExecutionResult> {
        self.execute_inner(plan, transaction, None)
    }

    /// Execute one logical plan with the connection identity needed for
    /// metadata-routed tablet reads and single-tablet commits.
    pub fn execute_with_request_context(
        &mut self,
        plan: Plan,
        transaction: Option<&mut Transaction>,
        request_context: &mut TabletRequestContext,
    ) -> Result<ExecutionResult> {
        self.execute_inner(plan, transaction, Some(request_context))
    }

    /// Execute a SELECT through bounded row batches.
    ///
    /// The sink is called only after a row has passed SQL filtering and
    /// projection. A sink supplied by the server is responsible for bounded
    /// transport backpressure; when it reports cancellation this method stops
    /// requesting further tablet pages and returns without publishing a
    /// successful end marker.
    pub fn execute_select_streaming(
        &self,
        plan: Plan,
        transaction: &mut Transaction,
        request_context: &mut TabletRequestContext,
        sink: &mut dyn QueryResultSink,
        max_rows: usize,
        max_bytes: usize,
    ) -> Result<QueryStreamSummary> {
        if max_rows == 0 || max_bytes == 0 {
            return Err(Error::InvalidArgument(
                "streaming result batch limits must be greater than zero".to_string(),
            ));
        }

        let mut batch = Vec::new();
        let mut batch_bytes = 0_usize;
        let mut rows_read = 0_u64;
        let mut emit = |sink: &mut dyn QueryResultSink, projected: Row| -> Result<()> {
            if sink.cancelled() {
                return Err(Error::StatementTimeout { timeout_ms: 0 });
            }
            let encoded_size = encode_row(&projected)?.len();
            if encoded_size > max_bytes {
                return Err(Error::InvalidArgument(
                    "one projected row exceeds the streaming byte budget".to_string(),
                ));
            }
            if !batch.is_empty()
                && (batch.len() >= max_rows || batch_bytes + encoded_size > max_bytes)
            {
                let rows = std::mem::take(&mut batch);
                sink.push_batch(rows)?;
                batch_bytes = 0;
            }
            batch_bytes += encoded_size;
            batch.push(projected);
            rows_read = rows_read.saturating_add(1);
            Ok(())
        };

        let plan = match plan {
            Plan::Select(plan) => plan,
            Plan::Query(query) => {
                let result =
                    self.execute_query(*query, transaction, Some(request_context), usize::MAX)?;
                sink.start(result.columns, transaction.start_ts())?;
                for row in result.rows {
                    emit(sink, row)?;
                }
                if !batch.is_empty() {
                    sink.push_batch(batch)?;
                }
                return Ok(QueryStreamSummary {
                    read_ts: transaction.start_ts(),
                    rows_read,
                });
            }
            _ => {
                return Err(Error::UnsupportedSql(
                    "streaming result mode currently supports SELECT only".to_string(),
                ));
            }
        };

        let SelectPlan {
            table,
            projection,
            filter,
        } = plan;
        let schema = self.resolve_table(&table)?;
        if projection.is_empty() {
            return Err(Error::SchemaMismatch(
                "SELECT plan contains an empty projection".to_string(),
            ));
        }
        for column in &projection {
            validate_bound_column(schema.as_ref(), column)?;
        }
        if let Some(filter) = &filter {
            validate_filter(schema.as_ref(), filter)?;
        }
        let columns = projection
            .iter()
            .map(|column| ResultColumn {
                name: column.name.clone(),
                data_type: column.data_type,
                nullable: column.nullable,
            })
            .collect();
        sink.start(columns, transaction.start_ts())?;

        self.for_each_match(
            transaction,
            schema.as_ref(),
            filter.as_ref(),
            Some(request_context),
            ScanHint::default(),
            &mut |matched| {
                emit(sink, project_row(&matched.row, &projection)?)?;
                Ok(true)
            },
        )?;
        if !batch.is_empty() {
            sink.push_batch(batch)?;
        }
        Ok(QueryStreamSummary {
            read_ts: transaction.start_ts(),
            rows_read,
        })
    }

    fn execute_inner(
        &mut self,
        plan: Plan,
        transaction: Option<&mut Transaction>,
        request_context: Option<&mut TabletRequestContext>,
    ) -> Result<ExecutionResult> {
        match plan {
            Plan::CreateTable(plan) => {
                if transaction.is_some() {
                    return Err(Error::InvalidArgument(
                        "CREATE TABLE is autocommit-only and must not \
                         receive a transaction context"
                            .to_string(),
                    ));
                }

                self.execute_create_table(plan)
            }

            Plan::Insert(plan) => self.execute_insert(
                plan,
                require_transaction(transaction, "INSERT")?,
                request_context,
            ),

            Plan::Select(plan) => self.execute_select(
                plan,
                require_transaction(transaction, "SELECT")?,
                request_context,
            ),

            Plan::Query(query) => self
                .execute_query(
                    *query,
                    require_transaction(transaction, "SELECT")?,
                    request_context,
                    MAX_MATERIALIZED_RESULT_ROWS,
                )
                .map(ExecutionResult::Query),

            Plan::Update(plan) => self.execute_update(
                plan,
                require_transaction(transaction, "UPDATE")?,
                request_context,
            ),

            Plan::Delete(plan) => self.execute_delete(
                plan,
                require_transaction(transaction, "DELETE")?,
                request_context,
            ),

            Plan::ShowTables => self.execute_show_tables(),

            Plan::CreateIndex(_)
            | Plan::DropIndex { .. }
            | Plan::DropTables(_)
            | Plan::AlterTable(_) => Err(Error::NotImplemented(
                "schema changes need a metadata-backed table",
            )),

            // The distributed server replaces this with its bounded registry
            // snapshot. The local compatibility executor has no durable
            // transaction lifecycle entries, so its accurate result is empty.
            Plan::ShowTransactions => Ok(ExecutionResult::Query(ResultSet {
                columns: transaction_diagnostic_columns(),
                rows: Vec::new(),
            })),

            Plan::Begin | Plan::Commit | Plan::Rollback => Err(Error::NotImplemented(
                "transaction-control plans are handled by the \
                     Phase 2.8 session layer",
            )),
        }
    }

    fn execute_create_table(&mut self, plan: CreateTablePlan) -> Result<ExecutionResult> {
        let CreateTablePlan {
            table_name,
            columns,
            primary_key_column_ids,
            unique,
        } = plan;
        if !unique.is_empty() {
            return Err(Error::NotImplemented(
                "indexes need a metadata-backed table",
            ));
        }

        let outcome = {
            let catalog = &mut self.catalog;
            let timestamp = &mut self.next_local_catalog_timestamp;

            catalog.create_table(table_name, columns, primary_key_column_ids, || {
                let next = timestamp.checked_add(1).ok_or_else(|| {
                    Error::Configuration("local catalog timestamp space is exhausted".to_string())
                })?;

                *timestamp = next;
                Ok(Timestamp(next))
            })?
        };

        self.install_catalog_table(outcome)
    }

    /// Execute CREATE TABLE using the shared database timestamp authority.
    pub fn execute_create_table_durable<M>(
        &mut self,
        plan: CreateTablePlan,
        transaction_manager: &mut M,
    ) -> Result<ExecutionResult>
    where
        M: TransactionManager + ?Sized,
    {
        let CreateTablePlan {
            table_name,
            columns,
            primary_key_column_ids,
            unique,
        } = plan;
        if !unique.is_empty() {
            return Err(Error::NotImplemented(
                "indexes need a metadata-backed table",
            ));
        }

        let outcome =
            self.catalog
                .create_table(table_name, columns, primary_key_column_ids, || {
                    transaction_manager.allocate_commit_timestamp(Timestamp(0))
                })?;

        self.install_catalog_table(outcome)
    }

    fn install_catalog_table(&mut self, outcome: CatalogCreateOutcome) -> Result<ExecutionResult> {
        let table_id = outcome.schema.id;
        let replay_from_end_lsn = outcome.wal_extent.end_lsn;

        if self.tablets.contains_key(&table_id) {
            let error = self.catalog.stop_for_recovery(format!(
                "durable catalog table {} already has a local tablet",
                table_id.0
            ));

            return Err(error);
        }

        let tablet = Tablet::new(TabletId(table_id.0), table_id).map_err(|source| {
            self.catalog.stop_for_recovery(format!(
                "durable catalog table {} could not create its \
                         local tablet: {}",
                table_id.0, source
            ))
        })?;

        let coordinator =
            SingleNodeCommitCoordinator::with_participant(tablet, self.commit_log.clone())
                .map_err(|source| {
                    self.catalog.stop_for_recovery(format!(
                        "durable catalog table {} could not create its \
                     commit coordinator: {}",
                        table_id.0, source
                    ))
                })?;

        self.tablets.insert(table_id, coordinator);
        self.install_single_tablet_router(table_id)?;

        self.replay_from_end_lsn = self.replay_from_end_lsn.max(replay_from_end_lsn);

        Ok(ExecutionResult::CreatedTable { table_id })
    }

    pub(super) fn execute_show_tables(&self) -> Result<ExecutionResult> {
        let rows = self
            .schema_snapshot()
            .list_tables()
            .into_iter()
            .filter(|table| table.index.is_none() && !table.is_dropped())
            .take(MAX_MATERIALIZED_RESULT_ROWS + 1)
            .map(|table| Row {
                values: vec![Value::Text(table.name.clone())],
            })
            .collect::<Vec<_>>();

        ensure_result_row_limit(rows.len())?;

        Ok(ExecutionResult::Query(ResultSet {
            columns: vec![ResultColumn {
                name: "table_name".to_string(),
                data_type: DataType::Text,
                nullable: false,
            }],
            rows,
        }))
    }

    pub(super) fn execute_insert(
        &self,
        plan: InsertPlan,
        transaction: &mut Transaction,
        mut request_context: Option<&mut TabletRequestContext>,
    ) -> Result<ExecutionResult> {
        let InsertPlan {
            table,
            target_columns,
            mut rows,
            source,
            on_conflict,
            returning,
        } = plan;

        let schema = self.resolve_table(&table)?;

        for column in &target_columns {
            validate_bound_column(schema.as_ref(), column)?;
        }

        if let Some(query) = source {
            let result = self.execute_query(
                *query,
                transaction,
                request_context.as_deref_mut(),
                MAX_MATERIALIZED_RESULT_ROWS,
            )?;
            rows = result.rows.into_iter().map(|row| row.values).collect();
        }
        let conflict_on = on_conflict.as_ref().map(|action| action.on);
        let do_nothing = on_conflict
            .as_ref()
            .is_some_and(|action| action.assignments.is_empty());
        let keep_first = do_nothing && !matches!(conflict_on, Some(ConflictOn::Index(_)));

        let mut prepared = Vec::with_capacity(rows.len());
        let mut statement_keys = BTreeSet::new();

        // Construct every row and key before touching the transaction buffer.
        // This gives a multi-row INSERT statement an all-or-nothing preparation
        // boundary for malformed rows and duplicate input keys.
        for values in rows {
            let row = materialize_insert_row(schema.as_ref(), &target_columns, values)?;

            let key = row_key_for_constructed_row(schema.as_ref(), &row)?;

            if !statement_keys.insert(key.clone()) {
                if keep_first {
                    continue;
                }
                return Err(Error::ConstraintViolation(
                    "INSERT statement contains duplicate primary keys".to_string(),
                ));
            }

            prepared.push((key, row));
        }

        if prepared.is_empty() {
            return Ok(ExecutionResult::Mutation {
                operation: DmlOperation::Insert,
                affected_rows: 0,
                returning: returning_rows(returning.as_ref(), [])?,
            });
        }

        // Establish the complete routing destination before performing any
        // duplicate checks. A statement spanning tablets must fail at this
        // boundary even when one of its keys already exists locally.
        self.single_destination(schema.id, prepared.iter().map(|(key, _)| key))?;

        let mut conflicting = match conflict_on {
            Some(ConflictOn::Index(index)) => Some(self.conflicting_rows(
                &schema,
                index,
                &mut prepared,
                do_nothing,
                transaction,
                &mut request_context,
            )?),
            _ => None,
        };
        let keys = prepared.iter().map(|(key, _)| key).collect::<Vec<_>>();
        let stored = self.point_rows(transaction, &keys, &mut request_context, true)?;
        let mut changes = Vec::with_capacity(prepared.len());
        for (position, ((key, row), stored)) in prepared.into_iter().zip(stored).enumerate() {
            let existing = match &mut conflicting {
                Some(conflicting) => conflicting[position].take(),
                None => None,
            };
            let existing = match (existing, stored) {
                (None, Some(row)) if conflicting.is_none() && on_conflict.is_some() => {
                    Some(KeyedRow {
                        key: key.clone(),
                        row,
                    })
                }
                (None, Some(_)) => {
                    return Err(Error::ConstraintViolation(format!(
                        "cannot insert duplicate primary key into table {}",
                        schema.name
                    )));
                }
                (existing, _) => existing,
            };
            let (Some(existing), Some(action)) = (existing, &on_conflict) else {
                changes.push(RowChange {
                    key,
                    old: None,
                    new: Some(row),
                });
                continue;
            };
            if do_nothing {
                continue;
            }
            let mut combined = existing.row.clone();
            combined.values.extend(row.values);
            if let Some(filter) = &action.filter
                && !expression::evaluate_filter(filter, &combined)?
            {
                continue;
            }
            let mut updated = existing.row.clone();
            for assignment in &action.assignments {
                let column = validate_bound_column(schema.as_ref(), &assignment.column)?;
                updated.values[assignment.column.ordinal] =
                    coerce_value(column, evaluate(&assignment.value, &combined)?)?;
            }
            validate_constructed_row(schema.as_ref(), &updated)?;
            changes.push(RowChange {
                key: existing.key,
                old: Some(existing.row),
                new: Some(updated),
            });
        }
        if conflict_on == Some(ConflictOn::Any) {
            self.drop_unique_conflicts(&schema, &mut changes, transaction, &mut request_context)?;
        }
        let affected_rows = changes.len();
        let returning = returning_rows(
            returning.as_ref(),
            changes.iter().filter_map(|change| change.new.as_ref()),
        )?;
        self.buffer_changes(&schema, changes, transaction, &mut request_context)?;

        Ok(ExecutionResult::Mutation {
            operation: DmlOperation::Insert,
            affected_rows,
            returning,
        })
    }

    pub(super) fn buffer_mutations(
        &self,
        table_id: TableId,
        mutations: Vec<RowMutation>,
        mut writes: BTreeMap<Vec<u8>, Mutation>,
        transaction: &mut Transaction,
    ) -> Result<()> {
        if mutations.is_empty() {
            return Ok(());
        }
        let count = mutations.len();
        let tablet_id = self.single_destination(
            table_id,
            mutations.iter().map(|mutation| match mutation {
                RowMutation::Put { key, .. } | RowMutation::Delete { key } => key,
            }),
        )?;
        let started = Instant::now();
        let result = if self.is_local_compatibility_route(table_id, tablet_id) {
            self.local_tablet_for_route(table_id, tablet_id)?
                .buffer_batch(transaction, mutations)
        } else {
            for mutation in mutations {
                let (key, mutation) = match mutation {
                    RowMutation::Put { key, row } => (key, Mutation::Put(encode_row(&row)?)),
                    RowMutation::Delete { key } => (key, Mutation::Delete),
                };
                writes.insert(ragnordb_storage::key::encode_row_key(&key)?, mutation);
            }
            transaction.buffer_batch(writes)
        };
        record_write_set_buffer(started, count, result)
    }

    fn matching_target_rows(
        &self,
        schema: &TableSchema,
        mut filter: BoundExpr,
        env: &mut query::QueryEnv,
    ) -> Result<Vec<KeyedRow>> {
        self.resolve_subqueries(&mut filter, None, env)?;
        validate_filter(schema, &filter)?;
        if !filter.has_subquery() {
            return self.matching_rows(
                env.transaction,
                schema,
                Some(&filter),
                env.context.as_deref_mut(),
            );
        }
        let mut conjuncts = Vec::new();
        filter.conjuncts(&mut conjuncts);
        let (correlated, plain): (Vec<_>, Vec<_>) =
            conjuncts.into_iter().partition(BoundExpr::has_subquery);
        let matched = self.matching_rows(
            env.transaction,
            schema,
            BoundExpr::all(plain).as_ref(),
            env.context.as_deref_mut(),
        )?;
        let Some(mut correlated) = BoundExpr::all(correlated) else {
            return Ok(matched);
        };
        self.batch_subqueries(&mut correlated, matched.iter().map(|m| &m.row), env)?;
        let mut kept = Vec::new();
        for row in matched {
            if self.evaluate_correlated(&correlated, &row.row, env)? == Value::Bool(true) {
                kept.push(row);
            }
        }
        Ok(kept)
    }

    pub(super) fn execute_select(
        &self,
        plan: SelectPlan,
        transaction: &mut Transaction,
        request_context: Option<&mut TabletRequestContext>,
    ) -> Result<ExecutionResult> {
        let SelectPlan {
            table,
            projection,
            filter,
        } = plan;

        let schema = self.resolve_table(&table)?;

        if projection.is_empty() {
            return Err(Error::SchemaMismatch(
                "SELECT plan contains an empty projection".to_string(),
            ));
        }

        for column in &projection {
            validate_bound_column(schema.as_ref(), column)?;
        }

        if let Some(filter) = &filter {
            validate_filter(schema.as_ref(), filter)?;
        }

        let memory = request_context
            .as_deref()
            .map(|context| context.memory.clone());
        let mut rows = Vec::new();
        self.for_each_match(
            transaction,
            schema.as_ref(),
            filter.as_ref(),
            request_context,
            ScanHint::default(),
            &mut |matched: KeyedRow| {
                ensure_result_row_limit(rows.len() + 1)?;
                let row = project_row(&matched.row, &projection)?;
                charge_row(memory.as_ref(), &matched.key, &row)?;
                rows.push(row);
                Ok(true)
            },
        )?;

        let columns = projection
            .into_iter()
            .map(|column| ResultColumn {
                name: column.name,
                data_type: column.data_type,
                nullable: column.nullable,
            })
            .collect();

        Ok(ExecutionResult::Query(ResultSet { columns, rows }))
    }

    pub(super) fn execute_update(
        &self,
        plan: UpdatePlan,
        transaction: &mut Transaction,
        request_context: Option<&mut TabletRequestContext>,
    ) -> Result<ExecutionResult> {
        let UpdatePlan {
            table,
            mut assignments,
            filter,
            returning,
        } = plan;

        let schema = self.resolve_table(&table)?;

        if assignments.is_empty() {
            return Err(Error::InvalidArgument(
                "UPDATE plan contains no assignments".to_string(),
            ));
        }

        let mut env = query::QueryEnv::new(transaction, request_context);
        for assignment in &mut assignments {
            self.resolve_subqueries(&mut assignment.value, None, &mut env)?;
            validate_update_assignment(schema.as_ref(), assignment)?;
        }

        let update_read_started = Instant::now();
        let matching_result = self.matching_target_rows(schema.as_ref(), filter, &mut env);
        metrics::histogram!("ragnordb_txn_update_read_seconds")
            .record(update_read_started.elapsed().as_secs_f64());
        let matching = matching_result?;
        for assignment in &mut assignments {
            let rows = matching.iter().map(|matched| &matched.row);
            self.batch_subqueries(&mut assignment.value, rows, &mut env)?;
        }

        // Evaluate all assignments for all rows before buffering anything. All
        // right-hand expressions observe the row as it existed before this
        // UPDATE statement, matching SQL simultaneous-assignment semantics.
        let mut prepared = Vec::with_capacity(matching.len());
        for matched in matching {
            let row = assign_row(
                schema.as_ref(),
                &assignments,
                &matched.row,
                &mut |expression, row| self.evaluate_correlated(expression, row, &mut env),
            )?;
            prepared.push(RowChange {
                key: matched.key,
                old: Some(matched.row),
                new: Some(row),
            });
        }

        let affected_rows = prepared.len();
        let returning = returning_rows(
            returning.as_ref(),
            prepared.iter().filter_map(|change| change.new.as_ref()),
        )?;
        self.buffer_changes(&schema, prepared, env.transaction, &mut env.context)?;

        Ok(ExecutionResult::Mutation {
            operation: DmlOperation::Update,
            affected_rows,
            returning,
        })
    }

    pub(super) fn execute_delete(
        &self,
        plan: DeletePlan,
        transaction: &mut Transaction,
        request_context: Option<&mut TabletRequestContext>,
    ) -> Result<ExecutionResult> {
        let DeletePlan {
            table,
            filter,
            returning,
        } = plan;

        let schema = self.resolve_table(&table)?;
        let mut env = query::QueryEnv::new(transaction, request_context);
        let matching = self.matching_target_rows(schema.as_ref(), filter, &mut env)?;

        let affected_rows = matching.len();
        let returning = returning_rows(returning.as_ref(), matching.iter().map(|row| &row.row))?;
        let changes = matching
            .into_iter()
            .map(|matched| RowChange {
                key: matched.key,
                old: Some(matched.row),
                new: None,
            })
            .collect();
        self.buffer_changes(&schema, changes, env.transaction, &mut env.context)?;

        Ok(ExecutionResult::Mutation {
            operation: DmlOperation::Delete,
            affected_rows,
            returning,
        })
    }
}

pub(super) fn assign_row(
    schema: &TableSchema,
    assignments: &[UpdateAssignmentPlan],
    original: &Row,
    eval: &mut query::Evaluate,
) -> Result<Row> {
    let evaluated = assignments
        .iter()
        .map(|assignment| eval(&assignment.value, original))
        .collect::<Result<Vec<_>>>()?;
    let mut updated = original.clone();
    for (assignment, value) in assignments.iter().zip(evaluated) {
        let column = validate_bound_column(schema, &assignment.column)?;
        let value = coerce_value(column, value)?;
        validate_constructed_value(column, &value)?;
        updated.values[assignment.column.ordinal] = value;
    }
    validate_constructed_row(schema, &updated)?;
    Ok(updated)
}

fn require_transaction<'a>(
    transaction: Option<&'a mut Transaction>,
    statement: &str,
) -> Result<&'a mut Transaction> {
    transaction.ok_or_else(|| {
        Error::InvalidArgument(format!(
            "{statement} requires an active transaction context"
        ))
    })
}

/// Records the cost and successful mutation count at the transaction write-set
/// boundary shared by local and routed statement execution.
pub(super) fn record_write_set_buffer<T>(
    started_at: Instant,
    mutation_count: usize,
    result: Result<T>,
) -> Result<T> {
    metrics::histogram!("ragnordb_txn_write_set_buffer_seconds")
        .record(started_at.elapsed().as_secs_f64());
    if result.is_ok() {
        metrics::counter!("ragnordb_txn_write_set_mutations_total")
            .increment(mutation_count as u64);
    }
    result
}
