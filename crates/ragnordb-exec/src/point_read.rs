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

    pub fn own_write(
        &self,
        transaction: &mut Transaction,
        key: &RowKey,
    ) -> Result<Option<Option<Vec<u8>>>> {
        let encoded_key = ragnordb_storage::key::encode_row_key(key)?;
        transaction.record_read(encoded_key.clone())?;
        Ok(transaction
            .pending_write(&encoded_key)
            .map(|mutation| match mutation {
                Mutation::Put(encoded_row) => Some(encoded_row.clone()),
                Mutation::Delete => None,
            }))
    }

    pub fn start(
        &self,
        key: RowKey,
        client_id: u128,
        read_timestamp: Timestamp,
        timeout: Duration,
        done: PointReadCallback,
    ) -> Result<PointReadTicket> {
        self.gateway
            .start_point_read(key, client_id, read_timestamp, timeout, done)
    }

    pub fn finish(&self, key: RowKey, encoded_row: Option<Vec<u8>>) -> Result<ExecutionResult> {
        let mut rows = Vec::new();
        if let Some(encoded_row) = encoded_row {
            let row = KeyedRow {
                key,
                row: decode_row(&encoded_row)?,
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
