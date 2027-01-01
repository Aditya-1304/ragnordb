use super::*;
use ragnordb_sql::{
    bound::{BoundBinaryOperator, BoundExprKind},
    planner::SelectPlan,
};

pub struct PointReadTemplate {
    generation: u64,
    creator: SharedMetadataTableCreator,
    gateway: SharedTabletGateway,
    schema: Arc<TableSchema>,
    key_type: DataType,
    projection: Vec<BoundColumnRef>,
    columns: Vec<ResultColumn>,
}

pub fn split_point_literal(sql: &str) -> Option<(&str, Value)> {
    let (prefix, value) = if let Some(body) = sql.strip_suffix('\'') {
        let start = body.rfind('\'')?;
        if body[start..].contains('\\') {
            return None;
        }
        (&body[..start], Value::Text(body[start + 1..].to_string()))
    } else {
        let prefix = sql.trim_end_matches(|c: char| c.is_ascii_digit());
        (prefix, Value::Int(sql[prefix.len()..].parse().ok()?))
    };
    let safe = prefix.len() <= 512
        && prefix.trim_end().ends_with('=')
        && !prefix.contains(['\'', '"', '`', '#', '$', '\\'])
        && !prefix.contains("--")
        && !prefix.contains("/*");
    safe.then_some((prefix, value))
}

impl LocalExecutor {
    pub fn point_mutation(&self, plan: Plan) -> Result<Option<PointMutation>> {
        let (table, filter, assignments, returning) = match plan {
            Plan::Update(plan) if !plan.assignments.is_empty() => (
                plan.table,
                plan.filter,
                Some(plan.assignments),
                plan.returning,
            ),
            Plan::Delete(plan) => (plan.table, plan.filter, None, plan.returning),
            _ => return Ok(None),
        };
        let (Some(creator), Some(gateway)) = (&self.metadata_table_creator, &self.tablet_gateway)
        else {
            return Ok(None);
        };
        if self.metadata_generation.is_none()
            || creator.metadata_generation() != self.metadata_generation
        {
            return Ok(None);
        }
        let schema = self.resolve_table(&table)?;
        if !self.is_metadata_table(schema.id)
            || filter.has_subquery()
            || assignments.iter().flatten().any(|a| a.value.has_subquery())
        {
            return Ok(None);
        }
        let indexed = self
            .schema_snapshot()
            .indexes_of(schema.id)
            .iter()
            .any(|index| {
                assignments.as_ref().is_none_or(|assignments| {
                    assignments
                        .iter()
                        .any(|a| index.column_by_id(a.column.column_id).is_some())
                })
            });
        if indexed {
            return Ok(None);
        }
        validate_filter(&schema, &filter)?;
        for assignment in assignments.iter().flatten() {
            validate_update_assignment(&schema, assignment)?;
        }
        let AccessPath::Point(key) = choose_access_path(&schema, Some(&filter))? else {
            return Ok(None);
        };
        Ok(Some(PointMutation {
            gateway: gateway.clone(),
            schema,
            key,
            filter,
            assignments,
            returning,
        }))
    }

    pub fn point_read_template(
        &self,
        plan: &Plan,
        literal: &Value,
    ) -> Result<Option<PointReadTemplate>> {
        let Plan::Select(SelectPlan {
            table,
            projection,
            filter: Some(filter),
        }) = plan
        else {
            return Ok(None);
        };
        let (Some(creator), Some(gateway), Some(generation)) = (
            &self.metadata_table_creator,
            &self.tablet_gateway,
            self.metadata_generation,
        ) else {
            return Ok(None);
        };
        let BoundExprKind::Binary {
            left,
            operator: BoundBinaryOperator::Equal,
            right,
        } = &filter.kind
        else {
            return Ok(None);
        };
        let (BoundExprKind::Column(column), BoundExprKind::Literal(value)) =
            (&left.kind, &right.kind)
        else {
            return Ok(None);
        };
        let schema = self.resolve_table(table)?;
        if value != literal
            || schema.primary_key_column_ids != [column.column_id]
            || !value_matches_type(value, column.data_type)
            || !self.is_metadata_table(schema.id)
        {
            return Ok(None);
        }
        for column in projection {
            validate_bound_column(schema.as_ref(), column)?;
        }
        Ok(Some(PointReadTemplate {
            generation,
            creator: creator.clone(),
            gateway: gateway.clone(),
            key_type: column.data_type,
            projection: projection.clone(),
            columns: projection
                .iter()
                .map(|column| ResultColumn {
                    name: column.name.clone(),
                    data_type: column.data_type,
                    nullable: column.nullable,
                })
                .collect(),
            schema,
        }))
    }
}

pub fn own_point_write(
    transaction: &mut Transaction,
    key: &RowKey,
) -> Result<Option<Option<Vec<u8>>>> {
    let encoded_key = ragnordb_storage::key::encode_row_key(key)?;
    transaction.record_read(encoded_key.clone())?;
    Ok(pending_point(transaction, &encoded_key))
}

pub(super) fn pending_point(transaction: &Transaction, key: &[u8]) -> Option<Option<Vec<u8>>> {
    transaction
        .pending_write(key)
        .map(|mutation| match mutation {
            Mutation::Put(encoded_row) => Some(encoded_row.clone()),
            Mutation::Delete => None,
        })
}

pub struct PointMutation {
    gateway: SharedTabletGateway,
    schema: Arc<TableSchema>,
    key: RowKey,
    filter: BoundExpr,
    assignments: Option<Vec<UpdateAssignmentPlan>>,
    returning: Option<Returning>,
}

impl PointMutation {
    pub fn gateway(&self) -> &SharedTabletGateway {
        &self.gateway
    }

    pub fn key(&self) -> &RowKey {
        &self.key
    }

    pub fn apply(
        self,
        transaction: &mut Transaction,
        encoded_row: Option<Vec<u8>>,
    ) -> Result<ExecutionResult> {
        let operation = match self.assignments {
            Some(_) => DmlOperation::Update,
            None => DmlOperation::Delete,
        };
        let mut affected = None;
        if let Some(encoded_row) = encoded_row {
            let current = KeyedRow {
                key: self.key,
                row: decode_schema_row(&self.schema, &encoded_row)?,
            };
            validate_stored_keyed_row(&self.schema, &current)?;
            if expression::evaluate_filter(&self.filter, &current.row)? {
                let (mutation, row) = match &self.assignments {
                    Some(assignments) => {
                        let row = statement::assign_row(
                            &self.schema,
                            assignments,
                            &current.row,
                            &mut evaluate,
                        )?;
                        (Mutation::Put(encode_row(&row)?), row)
                    }
                    None => (Mutation::Delete, current.row),
                };
                let writes = BTreeMap::from([(
                    ragnordb_storage::key::encode_row_key(&current.key)?,
                    mutation,
                )]);
                affected = Some(row);
                statement::record_write_set_buffer(
                    Instant::now(),
                    1,
                    transaction.buffer_batch(writes),
                )?;
            }
        }
        Ok(ExecutionResult::Mutation {
            operation,
            affected_rows: usize::from(affected.is_some()),
            returning: returning_rows(self.returning.as_ref(), &affected)?,
        })
    }
}

impl PointReadTemplate {
    pub fn is_current(&self) -> bool {
        self.creator.metadata_generation() == Some(self.generation)
    }

    pub fn key(&self, value: Value) -> Result<RowKey> {
        if !value_matches_type(&value, self.key_type) {
            return Err(Error::SchemaMismatch(
                "primary-key literal type does not match its column".to_string(),
            ));
        }
        make_row_key(self.schema.id, &[value])
    }

    pub fn gateway(&self) -> &SharedTabletGateway {
        &self.gateway
    }

    pub fn finish(&self, key: RowKey, encoded_row: Option<Vec<u8>>) -> Result<ExecutionResult> {
        let mut rows = Vec::new();
        if let Some(encoded_row) = encoded_row {
            let row = KeyedRow {
                key,
                row: decode_schema_row(&self.schema, &encoded_row)?,
            };
            validate_stored_keyed_row(&self.schema, &row)?;
            rows.push(project_row(&row.row, &self.projection)?);
        }
        Ok(ExecutionResult::Query(ResultSet {
            columns: self.columns.clone(),
            rows,
        }))
    }
}
