use super::*;

pub(super) fn materialize_insert_row(
    schema: &TableSchema,
    target_columns: &[BoundColumnRef],
    source_values: Vec<Value>,
) -> Result<Row> {
    if source_values.len() != target_columns.len() {
        return Err(Error::SchemaMismatch(format!(
            "INSERT plan contains {} values for {} target columns",
            source_values.len(),
            target_columns.len()
        )));
    }

    let mut values = vec![Value::Null; schema.columns.len()];
    let mut assigned = BTreeSet::new();

    for (target, value) in target_columns.iter().zip(source_values) {
        let column = validate_bound_column(schema, target)?;

        if !assigned.insert(target.ordinal) {
            return Err(Error::SchemaMismatch(format!(
                "INSERT plan assigns column {} more than once",
                target.name
            )));
        }

        validate_constructed_value(column, &value)?;
        values[target.ordinal] = value;
    }

    let row = Row { values };
    validate_constructed_row(schema, &row)?;

    Ok(row)
}

pub(super) fn row_key_for_constructed_row(schema: &TableSchema, row: &Row) -> Result<RowKey> {
    let mut values = Vec::with_capacity(schema.primary_key_column_ids.len());

    for column in schema.primary_key_columns()? {
        let ordinal = schema.column_ordinal(column.id).ok_or_else(|| {
            Error::SchemaMismatch(format!(
                "primary-key column {} has no row ordinal",
                column.name
            ))
        })?;

        let value = row.values.get(ordinal).ok_or_else(|| {
            Error::SchemaMismatch(format!(
                "constructed row does not contain primary-key \
                 column {}",
                column.name
            ))
        })?;

        if value == &Value::Null {
            return Err(Error::ConstraintViolation(format!(
                "primary-key column {} cannot be NULL",
                column.name
            )));
        }

        values.push(value.clone());
    }

    make_row_key(schema.id, &values)
}

pub(super) fn project_row(row: &Row, projection: &[BoundColumnRef]) -> Result<Row> {
    let values = projection
        .iter()
        .map(|column| {
            row.values.get(column.ordinal).cloned().ok_or_else(|| {
                Error::CorruptData(format!(
                    "stored row has no ordinal {} for projected \
                         column {}",
                    column.ordinal, column.name
                ))
            })
        })
        .collect::<Result<Vec<_>>>()?;

    Ok(Row { values })
}

pub(super) fn validate_update_assignment(
    schema: &TableSchema,
    assignment: &UpdateAssignmentPlan,
) -> Result<()> {
    validate_bound_column(schema, &assignment.column)?;

    if schema
        .primary_key_column_ids
        .contains(&assignment.column.column_id)
    {
        return Err(Error::ConstraintViolation(format!(
            "updating primary-key column {} is not supported",
            assignment.column.name
        )));
    }

    validate_expression_columns(schema, &assignment.value)
}

pub(super) fn validate_filter(schema: &TableSchema, filter: &BoundExpr) -> Result<()> {
    if filter.data_type != ExpressionType::Bool {
        return Err(Error::SchemaMismatch(format!(
            "WHERE expression must return BOOL, found {}",
            filter.data_type
        )));
    }

    validate_expression_columns(schema, filter)
}

fn validate_expression_columns(schema: &TableSchema, expression: &BoundExpr) -> Result<()> {
    match &expression.kind {
        BoundExprKind::Column(column) => {
            validate_bound_column(schema, column)?;
        }

        BoundExprKind::Literal(_) => {}

        BoundExprKind::Unary { expression, .. } | BoundExprKind::IsNull { expression, .. } => {
            validate_expression_columns(schema, expression)?;
        }

        BoundExprKind::Binary { left, right, .. } => {
            validate_expression_columns(schema, left)?;
            validate_expression_columns(schema, right)?;
        }
    }

    Ok(())
}

pub(super) fn validate_bound_column<'a>(
    schema: &'a TableSchema,
    column: &BoundColumnRef,
) -> Result<&'a ColumnSchema> {
    if column.table_id != schema.id {
        return Err(Error::SchemaMismatch(format!(
            "column {} belongs to table {}, but plan targets table {}",
            column.name, column.table_id.0, schema.id.0
        )));
    }

    let actual = schema.columns.get(column.ordinal).ok_or_else(|| {
        Error::SchemaMismatch(format!(
            "column {} uses invalid row ordinal {}",
            column.name, column.ordinal
        ))
    })?;

    if actual.id != column.column_id
        || actual.name != column.name
        || actual.ty != column.data_type
        || actual.nullable != column.nullable
    {
        return Err(Error::SchemaMismatch(format!(
            "bound metadata for column {} no longer matches schema \
             version {}",
            column.name, schema.schema_version
        )));
    }

    Ok(actual)
}

pub(super) fn validate_constructed_row(schema: &TableSchema, row: &Row) -> Result<()> {
    if row.values.len() != schema.columns.len() {
        return Err(Error::SchemaMismatch(format!(
            "constructed row for table {} has {} values, expected {}",
            schema.name,
            row.values.len(),
            schema.columns.len()
        )));
    }

    for (column, value) in schema.columns.iter().zip(&row.values) {
        validate_constructed_value(column, value)?;
    }

    Ok(())
}

pub(super) fn validate_constructed_value(column: &ColumnSchema, value: &Value) -> Result<()> {
    if value == &Value::Null {
        if column.nullable {
            return Ok(());
        }

        return Err(Error::ConstraintViolation(format!(
            "column {} cannot contain NULL",
            column.name
        )));
    }

    if !value_matches_type(value, column.ty) {
        return Err(Error::SchemaMismatch(format!(
            "column {} requires {}, found {}",
            column.name,
            data_type_name(column.ty),
            value_type_name(value)
        )));
    }

    Ok(())
}

pub(super) fn validate_stored_keyed_row(schema: &TableSchema, keyed_row: &KeyedRow) -> Result<()> {
    validate_stored_row(schema, &keyed_row.row)?;

    let expected_key = stored_row_key(schema, &keyed_row.row)?;

    if expected_key != keyed_row.key {
        return Err(Error::CorruptData(format!(
            "stored row primary key does not match its tablet key \
             in table {}",
            schema.name
        )));
    }

    Ok(())
}

fn validate_stored_row(schema: &TableSchema, row: &Row) -> Result<()> {
    if row.values.len() != schema.columns.len() {
        return Err(Error::CorruptData(format!(
            "stored row for table {} has {} values, expected {}",
            schema.name,
            row.values.len(),
            schema.columns.len()
        )));
    }

    for (column, value) in schema.columns.iter().zip(&row.values) {
        if value == &Value::Null {
            if !column.nullable {
                return Err(Error::CorruptData(format!(
                    "stored row contains NULL in non-nullable \
                     column {}",
                    column.name
                )));
            }

            continue;
        }

        if !value_matches_type(value, column.ty) {
            return Err(Error::CorruptData(format!(
                "stored column {} contains {}, expected {}",
                column.name,
                value_type_name(value),
                data_type_name(column.ty)
            )));
        }
    }

    Ok(())
}

fn stored_row_key(schema: &TableSchema, row: &Row) -> Result<RowKey> {
    let mut values = Vec::with_capacity(schema.primary_key_column_ids.len());

    for column in schema.primary_key_columns()? {
        let ordinal = schema.column_ordinal(column.id).ok_or_else(|| {
            Error::CorruptData(format!(
                "primary-key column {} has no row ordinal",
                column.name
            ))
        })?;

        let value = row.values.get(ordinal).ok_or_else(|| {
            Error::CorruptData(format!(
                "stored row does not contain primary-key column {}",
                column.name
            ))
        })?;

        if value == &Value::Null {
            return Err(Error::CorruptData(format!(
                "stored primary-key column {} contains NULL",
                column.name
            )));
        }

        values.push(value.clone());
    }

    make_row_key(schema.id, &values).map_err(|error| {
        Error::CorruptData(format!("stored row has an invalid primary key: {error}"))
    })
}

pub(super) fn value_matches_type(value: &Value, data_type: DataType) -> bool {
    matches!(
        (value, data_type),
        (Value::Int(_), DataType::Int)
            | (Value::Text(_), DataType::Text)
            | (Value::Bool(_), DataType::Bool)
    )
}

pub(super) fn value_type_name(value: &Value) -> &'static str {
    match value {
        Value::Int(_) => "INT",
        Value::Text(_) => "TEXT",
        Value::Bool(_) => "BOOL",
        Value::Null => "NULL",
    }
}

pub(super) fn data_type_name(data_type: DataType) -> &'static str {
    match data_type {
        DataType::Int => "INT",
        DataType::Text => "TEXT",
        DataType::Bool => "BOOL",
    }
}
