use super::*;

pub(super) const MAX_LISTED_KEYS: usize = 4096;

#[derive(Debug, PartialEq)]
pub(super) enum AccessPath {
    Empty,
    Point(RowKey),
    Points(Vec<RowKey>),
    Scan(ScanSpan),
}

pub(super) const MAX_INDEX_SPANS: usize = 256;

pub(super) fn ensure_result_row_limit(row_count: usize) -> Result<()> {
    if row_count > MAX_MATERIALIZED_RESULT_ROWS {
        return Err(Error::InvalidArgument(format!(
            "query result exceeds the materialized row limit of \
             {MAX_MATERIALIZED_RESULT_ROWS}; add a selective predicate"
        )));
    }

    Ok(())
}

/// Select point lookup only when every primary-key column is constrained by a
/// literal equality in an AND-connected predicate.
pub(super) fn choose_access_path(
    schema: &TableSchema,
    filter: Option<&BoundExpr>,
) -> Result<AccessPath> {
    let Some(filter) = filter else {
        return Ok(AccessPath::Scan(ScanSpan::unbounded()));
    };

    let primary_key_ids = schema
        .primary_key_column_ids
        .iter()
        .copied()
        .collect::<BTreeSet<_>>();

    let mut equalities = BTreeMap::new();

    if collect_primary_key_equalities(filter, &primary_key_ids, &mut equalities) {
        return Ok(AccessPath::Empty);
    }

    if let Some(keys) = listed_keys(schema, filter, &equalities)? {
        return Ok(if keys.is_empty() {
            AccessPath::Empty
        } else {
            AccessPath::Points(keys)
        });
    }

    let mut values = Vec::with_capacity(schema.primary_key_column_ids.len());

    for column_id in &schema.primary_key_column_ids {
        let Some(value) = equalities.get(column_id) else {
            return primary_key_scan(schema, filter, values);
        };

        let column = schema.column_by_id(*column_id).ok_or_else(|| {
            Error::SchemaMismatch(format!(
                "table {} references missing primary-key column ID {}",
                schema.name, column_id.0
            ))
        })?;

        if !value_matches_type(value, column.ty) {
            return Err(Error::SchemaMismatch(format!(
                "primary-key predicate for column {} requires {}, found {}",
                column.name,
                data_type_name(column.ty),
                value_type_name(value)
            )));
        }

        values.push(value.clone());
    }

    Ok(AccessPath::Point(make_row_key(schema.id, &values)?))
}

pub(super) fn collect_lists(
    expression: &BoundExpr,
    lists: &mut BTreeMap<ColumnId, BTreeSet<Value>>,
) {
    let (column, values) = match &expression.kind {
        BoundExprKind::Binary {
            left,
            operator: BoundBinaryOperator::And,
            right,
        } => {
            collect_lists(left, lists);
            collect_lists(right, lists);
            return;
        }
        BoundExprKind::InList { expression, list } => {
            let values = list.iter().map(|item| match &item.kind {
                BoundExprKind::Literal(value) => Some(value.clone()),
                _ => None,
            });
            (expression, values.collect::<Option<BTreeSet<_>>>())
        }
        BoundExprKind::InSet { expression, values } if values.len() <= MAX_LISTED_KEYS => {
            (expression, Some(values.iter().cloned().collect()))
        }
        _ => return,
    };
    if let (BoundExprKind::Column(column), Some(mut values)) = (&column.kind, values) {
        values.remove(&Value::Null);
        lists.entry(column.column_id).or_insert(values);
    }
}

fn listed_keys(
    schema: &TableSchema,
    filter: &BoundExpr,
    equalities: &BTreeMap<ColumnId, Value>,
) -> Result<Option<Vec<RowKey>>> {
    let mut lists = BTreeMap::new();
    collect_lists(filter, &mut lists);
    if lists.is_empty() {
        return Ok(None);
    }
    let mut listed = false;
    let mut keys = vec![Vec::new()];
    for column_id in &schema.primary_key_column_ids {
        let values = match (equalities.get(column_id), lists.remove(column_id)) {
            (Some(value), _) => BTreeSet::from([value.clone()]),
            (None, Some(values)) => {
                listed = true;
                values
            }
            (None, None) => return Ok(None),
        };
        let matches = schema
            .column_by_id(*column_id)
            .is_some_and(|column| values.iter().all(|v| value_matches_type(v, column.ty)));
        if !matches || keys.len() * values.len() > MAX_LISTED_KEYS {
            return Ok(None);
        }
        keys = keys
            .into_iter()
            .flat_map(|prefix: Vec<Value>| {
                values.iter().map(move |value| {
                    let mut key = prefix.clone();
                    key.push(value.clone());
                    key
                })
            })
            .collect();
    }
    if !listed {
        return Ok(None);
    }
    keys.iter()
        .map(|values| make_row_key(schema.id, values))
        .collect::<Result<_>>()
        .map(Some)
}

#[derive(Default)]
pub(super) struct ColumnRange {
    pub(super) lower: Option<(Value, bool)>,
    pub(super) upper: Option<(Value, bool)>,
}

impl ColumnRange {
    pub(super) fn collect(&mut self, expression: &BoundExpr, column: &ColumnSchema) {
        use BoundBinaryOperator::{
            And, GreaterThan, GreaterThanOrEqual, LessThan, LessThanOrEqual,
        };
        let BoundExprKind::Binary {
            left,
            operator,
            right,
        } = &expression.kind
        else {
            return;
        };
        if *operator == And {
            self.collect(left, column);
            self.collect(right, column);
            return;
        }
        let (bound, value, reversed) = match (&left.kind, &right.kind) {
            (BoundExprKind::Column(bound), BoundExprKind::Literal(value)) => (bound, value, false),
            (BoundExprKind::Literal(value), BoundExprKind::Column(bound)) => (bound, value, true),
            _ => return,
        };
        if bound.column_id != column.id
            || *value == Value::Null
            || !value_matches_type(value, column.ty)
        {
            return;
        }
        let (is_lower, inclusive) = match operator {
            GreaterThan => (!reversed, false),
            GreaterThanOrEqual => (!reversed, true),
            LessThan => (reversed, false),
            LessThanOrEqual => (reversed, true),
            _ => return,
        };
        let limit = if is_lower {
            &mut self.lower
        } else {
            &mut self.upper
        };
        let tighter = limit.as_ref().is_none_or(|(current, current_inclusive)| {
            match compare_key_values(value, current) {
                std::cmp::Ordering::Equal => *current_inclusive && !inclusive,
                std::cmp::Ordering::Greater => is_lower,
                std::cmp::Ordering::Less => !is_lower,
            }
        });
        if tighter {
            *limit = Some((value.clone(), inclusive));
        }
    }
}

fn compare_key_values(left: &Value, right: &Value) -> std::cmp::Ordering {
    match (left, right) {
        (Value::Int(left), Value::Int(right)) => left.cmp(right),
        (Value::Text(left), Value::Text(right)) => left.cmp(right),
        (Value::Bool(left), Value::Bool(right)) => left.cmp(right),
        (Value::Decimal(left), Value::Decimal(right)) => left.cmp(right),
        _ => std::cmp::Ordering::Equal,
    }
}

fn next_key_value(value: &Value) -> Option<Value> {
    match value {
        Value::Int(value) => value.checked_add(1).map(Value::Int),
        Value::Text(value) => Some(Value::Text(format!("{value}\0"))),
        Value::Bool(value) => (!value).then_some(Value::Bool(true)),
        Value::Decimal(value) => value
            .raw()
            .checked_add(1)
            .map(|raw| Value::Decimal(Decimal::from_raw(raw))),
        Value::Null => None,
    }
}

pub(super) fn key_after_prefix(prefix: &[Value]) -> Result<Option<Vec<u8>>> {
    for (index, value) in prefix.iter().enumerate().rev() {
        if let Some(next) = next_key_value(value) {
            let mut values = prefix[..index].to_vec();
            values.push(next);
            return ragnordb_storage::key::encode_primary_key(&values).map(Some);
        }
    }
    Ok(None)
}

pub(super) fn primary_key_scan(
    schema: &TableSchema,
    filter: &BoundExpr,
    prefix: Vec<Value>,
) -> Result<AccessPath> {
    let column_id = schema.primary_key_column_ids[prefix.len()];
    let mut range = ColumnRange::default();
    if let Some(column) = schema.column_by_id(column_id) {
        range.collect(filter, column);
    }
    let extended = |value: &Value| {
        let mut values = prefix.clone();
        values.push(value.clone());
        values
    };
    let encode = |values: &[Value]| ragnordb_storage::key::encode_primary_key(values);

    let start_key = match &range.lower {
        Some((value, true)) => Some(encode(&extended(value))?),
        Some((value, false)) => match next_key_value(value) {
            Some(next) => Some(encode(&extended(&next))?),
            None => return Ok(AccessPath::Empty),
        },
        None if prefix.is_empty() => None,
        None => Some(encode(&prefix)?),
    };
    let end_key = match &range.upper {
        Some((value, false)) => Some(encode(&extended(value))?),
        Some((value, true)) => key_after_prefix(&extended(value))?,
        None if range.lower.is_some() && schema.index.is_some() => {
            Some(encode(&extended(&Value::Null))?)
        }
        None => key_after_prefix(&prefix)?,
    };
    if let (Some(start), Some(end)) = (&start_key, &end_key)
        && start >= end
    {
        return Ok(AccessPath::Empty);
    }
    Ok(AccessPath::Scan(ScanSpan::new(start_key, end_key)?))
}

/// Collect safe primary-key equalities.
///
/// Returns `true` when two predicates constrain the same primary-key column to
/// different literals, making the predicate unsatisfiable.
pub(super) fn collect_primary_key_equalities(
    expression: &BoundExpr,
    primary_key_ids: &BTreeSet<ColumnId>,
    equalities: &mut BTreeMap<ColumnId, Value>,
) -> bool {
    let BoundExprKind::Binary {
        left,
        operator,
        right,
    } = &expression.kind
    else {
        return false;
    };

    if *operator == BoundBinaryOperator::And {
        return collect_primary_key_equalities(left, primary_key_ids, equalities)
            || collect_primary_key_equalities(right, primary_key_ids, equalities);
    }

    if *operator != BoundBinaryOperator::Equal {
        return false;
    }

    let column_and_value = match (&left.kind, &right.kind) {
        (BoundExprKind::Column(column), BoundExprKind::Literal(value))
        | (BoundExprKind::Literal(value), BoundExprKind::Column(column)) => Some((column, value)),

        _ => None,
    };

    let Some((column, value)) = column_and_value else {
        return false;
    };

    if value == &Value::Null || !primary_key_ids.contains(&column.column_id) {
        return false;
    }

    if let Some(existing) = equalities.get(&column.column_id) {
        return existing != value;
    }

    equalities.insert(column.column_id, value.clone());
    false
}
