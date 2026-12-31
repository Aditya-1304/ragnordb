use std::{
    cmp::Ordering,
    collections::{HashMap, HashSet},
};

use ragnordb_sql::{
    AggregateFunction, BoundGrouping, BoundQuery, BoundRelation, JoinKind, KeyedRows, KeyedValues,
    QueryBody, RelationSource, RowLock, SelectBody, SetOperation, SortKey, SubqueryKind,
};

use super::{expression::evaluate_filter, *};

const MAX_LOOKUP_ROWS: usize = MAX_LISTED_KEYS;
const MAX_LOOKUP_RANGES: usize = 256;

type Emit<'a> = dyn FnMut(Row) -> Result<bool> + 'a;
pub(super) type Evaluate<'a> = dyn FnMut(&BoundExpr, &Row) -> Result<Value> + 'a;

pub(super) struct QueryEnv<'a> {
    pub(super) transaction: &'a mut Transaction,
    pub(super) context: Option<&'a mut TabletRequestContext>,
    working: HashMap<usize, Vec<Row>>,
}

impl<'a> QueryEnv<'a> {
    pub(super) fn new(
        transaction: &'a mut Transaction,
        context: Option<&'a mut TabletRequestContext>,
    ) -> Self {
        Self {
            transaction,
            context,
            working: HashMap::new(),
        }
    }

    fn memory(&self) -> Option<Arc<MemoryCharge>> {
        self.context
            .as_deref()
            .map(|context| context.memory.clone())
    }

    fn check_active(&self) -> Result<()> {
        self.context
            .as_deref()
            .map_or(Ok(()), TabletRequestContext::check_active)
    }
}

struct Buffer {
    memory: Option<Arc<MemoryCharge>>,
    rows: Vec<Row>,
    bytes: usize,
    charged: usize,
}

impl Buffer {
    fn new(memory: Option<Arc<MemoryCharge>>) -> Self {
        Self {
            memory,
            rows: Vec::new(),
            bytes: 0,
            charged: 0,
        }
    }

    fn charge(&mut self, bytes: usize) -> Result<()> {
        self.bytes += bytes;
        if self.bytes > self.charged {
            if let Some(memory) = &self.memory {
                memory.try_grow(self.bytes - self.charged)?;
            }
            self.charged = self.bytes;
        }
        Ok(())
    }

    fn push(&mut self, row: Row) -> Result<()> {
        self.charge(row_bytes(&row))?;
        self.rows.push(row);
        Ok(())
    }
}

struct Sorter<'a> {
    order: &'a [SortKey],
    needed: Option<usize>,
    buffer: Buffer,
}

impl Sorter<'_> {
    fn push(&mut self, row: Row) -> Result<bool> {
        self.buffer.push(row)?;
        let Some(needed) = self.needed else {
            return Ok(true);
        };
        if self.order.is_empty() {
            return Ok(self.buffer.rows.len() < needed);
        }
        if self.buffer.rows.len() >= needed.saturating_mul(2).saturating_add(1024) {
            self.sort();
            self.buffer.rows.truncate(needed);
            self.buffer.bytes = self.buffer.rows.iter().map(row_bytes).sum();
        }
        Ok(true)
    }

    fn sort(&mut self) {
        let order = self.order;
        if !order.is_empty() {
            self.buffer.rows.sort_by(|left, right| {
                order
                    .iter()
                    .map(|key| {
                        compare(
                            &left.values[key.ordinal],
                            &right.values[key.ordinal],
                            key.descending,
                            key.nulls_first,
                        )
                    })
                    .find(|ordering| ordering.is_ne())
                    .unwrap_or(Ordering::Equal)
            });
        }
    }

    fn finish(mut self) -> Vec<Row> {
        self.sort();
        self.buffer.rows
    }
}

pub(super) fn compare(
    left: &Value,
    right: &Value,
    descending: bool,
    nulls_first: bool,
) -> Ordering {
    match (left == &Value::Null, right == &Value::Null) {
        (true, true) => Ordering::Equal,
        (true, false) if nulls_first => Ordering::Less,
        (true, false) => Ordering::Greater,
        (false, true) if nulls_first => Ordering::Greater,
        (false, true) => Ordering::Less,
        _ if descending => right.cmp(left),
        _ => left.cmp(right),
    }
}

#[derive(Default)]
pub(super) struct Accumulator {
    count: i64,
    decimal: bool,
    sum: i128,
    best: Option<Value>,
    seen: HashSet<Value>,
}

impl Accumulator {
    pub(super) fn add(
        &mut self,
        function: AggregateFunction,
        distinct: bool,
        value: Value,
    ) -> Result<usize> {
        if value == Value::Null {
            return Ok(0);
        }
        let mut bytes = 0;
        if distinct {
            bytes = size_of::<Value>() * 2
                + match &value {
                    Value::Text(text) => text.len(),
                    _ => 0,
                };
            if !self.seen.insert(value.clone()) {
                return Ok(0);
            }
        }
        self.count += 1;
        match (function, value) {
            (AggregateFunction::Sum | AggregateFunction::Avg, Value::Int(value)) => {
                self.sum += i128::from(value);
            }
            (AggregateFunction::Sum | AggregateFunction::Avg, Value::Decimal(value)) => {
                self.decimal = true;
                self.sum = self.sum.checked_add(value.raw()).ok_or_else(sum_overflow)?;
            }
            (AggregateFunction::Min, value) if self.best.as_ref().is_none_or(|b| value < *b) => {
                self.best = Some(value);
            }
            (AggregateFunction::Max, value) if self.best.as_ref().is_none_or(|b| value > *b) => {
                self.best = Some(value);
            }
            _ => {}
        }
        Ok(bytes)
    }

    pub(super) fn finish(&self, function: AggregateFunction) -> Result<Value> {
        match function {
            AggregateFunction::Count => Ok(Value::Int(self.count)),
            _ if self.count == 0 => Ok(Value::Null),
            AggregateFunction::Sum if self.decimal => {
                Ok(Value::Decimal(Decimal::from_raw(self.sum)))
            }
            AggregateFunction::Sum => i64::try_from(self.sum)
                .map(Value::Int)
                .map_err(|_| sum_overflow()),
            AggregateFunction::Avg => {
                let average = if self.decimal {
                    Decimal::from_raw(self.sum).checked_div(self.count.into())
                } else {
                    Decimal::ratio(self.sum, self.count)
                };
                average.map(Value::Decimal).ok_or_else(sum_overflow)
            }
            AggregateFunction::Min | AggregateFunction::Max => {
                Ok(self.best.clone().unwrap_or(Value::Null))
            }
        }
    }
}

fn sum_overflow() -> Error {
    Error::InvalidArgument("numeric overflow in SUM or AVG".to_string())
}

struct Groups {
    index: HashMap<Vec<Value>, usize>,
    accumulators: Vec<Vec<Accumulator>>,
    buffer: Buffer,
}

impl Groups {
    fn add(&mut self, grouping: &BoundGrouping, row: &Row, eval: &mut Evaluate) -> Result<()> {
        let key = grouping
            .keys
            .iter()
            .map(|key| eval(key, row))
            .collect::<Result<Vec<_>>>()?;
        let group = match self.index.get(&key) {
            Some(group) => *group,
            None => {
                let group = self.accumulators.len();
                self.buffer.push(Row {
                    values: key.clone(),
                })?;
                self.buffer.charge(
                    row_bytes(&self.buffer.rows[group])
                        + grouping.aggregates.len() * size_of::<Accumulator>(),
                )?;
                self.index.insert(key, group);
                self.accumulators.push(
                    grouping
                        .aggregates
                        .iter()
                        .map(|_| Accumulator::default())
                        .collect(),
                );
                group
            }
        };
        for (aggregate, accumulator) in grouping
            .aggregates
            .iter()
            .zip(&mut self.accumulators[group])
        {
            let value = match &aggregate.argument {
                Some(argument) => eval(argument, row)?,
                None => Value::Int(1),
            };
            let bytes = accumulator.add(aggregate.function, aggregate.distinct, value)?;
            self.buffer.charge(bytes)?;
        }
        Ok(())
    }

    fn finish(mut self, grouping: &BoundGrouping) -> Result<Vec<Row>> {
        if grouping.keys.is_empty() && self.accumulators.is_empty() {
            self.buffer.rows.push(Row { values: Vec::new() });
            self.accumulators.push(
                grouping
                    .aggregates
                    .iter()
                    .map(|_| Accumulator::default())
                    .collect(),
            );
        }
        self.accumulators
            .into_iter()
            .zip(self.buffer.rows)
            .map(|(accumulators, key)| {
                let mut values = accumulators
                    .into_iter()
                    .zip(&grouping.aggregates)
                    .map(|(accumulator, aggregate)| accumulator.finish(aggregate.function))
                    .collect::<Result<Vec<_>>>()?;
                values.extend(key.values);
                Ok(Row { values })
            })
            .collect()
    }
}

struct Output<'a> {
    seen: Option<(HashSet<Vec<Value>>, Buffer)>,
    sorter: Sorter<'a>,
}

impl Output<'_> {
    fn accept(&mut self, projection: &[BoundExpr], row: &Row, eval: &mut Evaluate) -> Result<bool> {
        let values = projection
            .iter()
            .map(|expression| eval(expression, row))
            .collect::<Result<Vec<_>>>()?;
        if let Some((seen, buffer)) = &mut self.seen {
            if seen.contains(&values) {
                return Ok(true);
            }
            seen.insert(values.clone());
            buffer.charge(row_bytes(&Row {
                values: values.clone(),
            }))?;
        }
        self.sorter.push(Row { values })
    }
}

struct Built {
    rows: Vec<Row>,
    index: HashMap<Vec<Value>, Vec<usize>>,
    matched: Vec<bool>,
}

impl Built {
    fn new(relation: &BoundRelation, rows: Vec<Row>) -> Result<Self> {
        let mut index = HashMap::<_, Vec<usize>>::new();
        for (position, row) in rows.iter().enumerate() {
            if let Some(key) = join_key(relation.keys.iter().map(|(_, own)| own), row)? {
                index.entry(key).or_default().push(position);
            }
        }
        Ok(Self {
            matched: vec![false; rows.len()],
            rows,
            index,
        })
    }

    fn probe(&mut self, relation: &BoundRelation, row: Row, emit: &mut Emit) -> Result<bool> {
        let mut found = false;
        let key = join_key(relation.keys.iter().map(|(other, _)| other), &row)?;
        let candidates = key.and_then(|key| self.index.get(&key));
        for position in candidates.into_iter().flatten() {
            let mut joined = row.clone();
            joined.values[relation.offset..relation.offset + relation.width]
                .clone_from_slice(&self.rows[*position].values);
            if let Some(on) = &relation.on
                && !evaluate_filter(on, &joined)?
            {
                continue;
            }
            found = true;
            self.matched[*position] = true;
            if !emit(joined)? {
                return Ok(false);
            }
        }
        if !found && matches!(relation.join, JoinKind::Left | JoinKind::Full) {
            return emit(row);
        }
        Ok(true)
    }

    fn emit_unmatched(
        self,
        relation: &BoundRelation,
        width: usize,
        emit: &mut Emit,
    ) -> Result<bool> {
        if matches!(relation.join, JoinKind::Right | JoinKind::Full) {
            for (row, matched) in self.rows.into_iter().zip(self.matched) {
                if !matched && !emit(place(relation, row, width))? {
                    return Ok(false);
                }
            }
        }
        Ok(true)
    }
}

fn join_key<'a>(
    expressions: impl Iterator<Item = &'a BoundExpr>,
    row: &Row,
) -> Result<Option<Vec<Value>>> {
    let mut key = Vec::new();
    for expression in expressions {
        match evaluate(expression, row)? {
            Value::Null => return Ok(None),
            value => key.push(value),
        }
    }
    Ok(Some(key))
}

fn place(relation: &BoundRelation, row: Row, width: usize) -> Row {
    if row.values.len() == width {
        return row;
    }
    let mut values = vec![Value::Null; width];
    for (slot, value) in values[relation.offset..].iter_mut().zip(row.values) {
        *slot = value;
    }
    Row { values }
}

struct Batched {
    query: BoundQuery,
    outer: Vec<BoundExpr>,
    inner: Vec<(usize, BoundExpr)>,
    missing: Option<(BoundGrouping, Option<BoundExpr>, BoundExpr)>,
    skip: usize,
    take: usize,
}

fn count_outer(expression: &BoundExpr) -> usize {
    usize::from(matches!(expression.kind, BoundExprKind::Outer(_)))
        + expression
            .children()
            .into_iter()
            .map(count_outer)
            .sum::<usize>()
}

fn decorrelate(query: &BoundQuery) -> Option<Batched> {
    let mut query = query.clone();
    let mut references = 0;
    query.visit_outer(&mut |_| references += 1);
    let QueryBody::Select(body) = &mut query.body else {
        return None;
    };
    if query.limit == Some(0) || !body.windows.is_empty() {
        return None;
    }

    let mut outer = Vec::new();
    let mut inner = Vec::new();
    for (index, relation) in body.relations.iter_mut().enumerate() {
        if relation.join != JoinKind::Inner {
            continue;
        }
        let mut conjuncts = Vec::new();
        if let Some(filter) = relation.filter.take() {
            filter.conjuncts(&mut conjuncts);
        }
        let mut kept = Vec::new();
        for conjunct in conjuncts {
            let pair = match &conjunct.kind {
                BoundExprKind::Binary {
                    left,
                    operator: BoundBinaryOperator::Equal,
                    right,
                } => {
                    let has_column =
                        |e: &BoundExpr| e.any(&|n| matches!(n.kind, BoundExprKind::Column(_)));
                    let is_outer = |e: &BoundExpr| count_outer(e) > 0 && !has_column(e);
                    let is_inner = |e: &BoundExpr| count_outer(e) == 0 && has_column(e);
                    if conjunct.has_subquery() {
                        None
                    } else if is_outer(left) && is_inner(right) {
                        Some((left, right))
                    } else if is_outer(right) && is_inner(left) {
                        Some((right, left))
                    } else {
                        None
                    }
                }
                _ => None,
            };
            let Some((outside, inside)) = pair else {
                kept.push(conjunct);
                continue;
            };
            references -= count_outer(outside);
            let mut outside = (**outside).clone();
            outside.visit_mut(&mut |node| {
                if let BoundExprKind::Outer(column) = &node.kind {
                    node.kind = BoundExprKind::Column(column.clone());
                }
            });
            outer.push(outside);
            inner.push((index, (**inside).clone()));
        }
        relation.filter = BoundExpr::all(kept);
    }
    if outer.is_empty() || references != 0 {
        return None;
    }

    let missing = body
        .grouping
        .as_ref()
        .filter(|grouping| grouping.keys.is_empty())
        .map(|grouping| {
            (
                grouping.clone(),
                body.having.clone(),
                body.projection[0].clone(),
            )
        });
    let outputs = query.columns.len();
    for key in &mut query.order_by {
        if key.ordinal >= outputs {
            key.ordinal += inner.len();
        }
    }
    let (skip, take) = (query.offset, query.limit.take().unwrap_or(usize::MAX));
    query.offset = 0;
    query.correlated = false;
    for (relation, expression) in &inner {
        let offset = body.relations[*relation].offset;
        let mut key = expression.clone();
        key.visit_mut(&mut |node| {
            if let BoundExprKind::Column(column) = &mut node.kind {
                column.ordinal += offset;
            }
        });
        if let Some(grouping) = &mut body.grouping {
            let ordinal = grouping.aggregates.len() + grouping.keys.len();
            let column = BoundColumnRef {
                table_id: TableId(0),
                column_id: ColumnId(0),
                ordinal,
                name: String::new(),
                data_type: key.data_type.into(),
                nullable: key.nullable,
            };
            grouping.keys.push(key);
            key = BoundExpr::column(column);
        }
        query.columns.push(QueryColumn {
            name: String::new(),
            data_type: key.data_type,
            nullable: key.nullable,
        });
        body.projection.insert(query.columns.len() - 1, key);
    }
    Some(Batched {
        query,
        outer,
        inner,
        missing: missing.filter(|_| skip == 0),
        skip,
        take,
    })
}

fn referenced_columns(body: &mut SelectBody) -> Option<BTreeSet<ColumnId>> {
    let mut columns = BTreeSet::new();
    let single = body.relations.len() == 1;
    for expression in body.expressions_mut() {
        if !single || expression.has_subquery() {
            return None;
        }
        filter_columns(expression, &mut columns);
    }
    Some(columns)
}

impl LocalExecutor {
    pub(super) fn execute_query(
        &self,
        query: BoundQuery,
        transaction: &mut Transaction,
        context: Option<&mut TabletRequestContext>,
        max_rows: usize,
    ) -> Result<ResultSet> {
        let columns = result_columns(&query.columns);
        let mut env = QueryEnv::new(transaction, context);
        let rows = self.run_query(query, &mut env)?;
        if rows.len() > max_rows {
            ensure_result_row_limit(rows.len())?;
        }
        if let Some(memory) = env.memory() {
            memory.try_grow(
                rows.iter().map(row_bytes).sum::<usize>() * (MATERIALIZED_ROW_COPIES - 1),
            )?;
        }
        Ok(ResultSet { columns, rows })
    }

    fn run_query(&self, query: BoundQuery, env: &mut QueryEnv) -> Result<Vec<Row>> {
        env.check_active()?;
        let BoundQuery {
            body,
            columns,
            order_by,
            limit,
            offset,
            locks,
            ..
        } = query;
        if limit == Some(0) {
            return Ok(Vec::new());
        }
        let needed = limit.map(|limit| limit.saturating_add(offset));
        let mut sorter = Sorter {
            order: &order_by,
            needed,
            buffer: Buffer::new(env.memory()),
        };
        let rows = match body {
            QueryBody::Select(body) => self.run_select(*body, sorter, env)?,
            QueryBody::Working(id) => env.working.get(&id).cloned().unwrap_or_default(),
            QueryBody::Recursive {
                id,
                all,
                base,
                step,
            } => {
                let mut seen = HashSet::new();
                let mut working = self.run_query(*base, env)?;
                loop {
                    working.retain(|row| all || seen.insert(row.values.clone()));
                    if working.is_empty() {
                        break;
                    }
                    for row in &working {
                        sorter.buffer.push(row.clone())?;
                    }
                    env.working.insert(id, working);
                    working = self.run_query((*step).clone(), env)?;
                }
                env.working.remove(&id);
                sorter.finish()
            }
            QueryBody::Set {
                operation,
                all,
                left,
                right,
            } => {
                let left = self.run_query(*left, env)?;
                let right = self.run_query(*right, env)?;
                let mut seen = HashSet::new();
                let right_rows = match operation {
                    SetOperation::Union => HashSet::new(),
                    _ => right.iter().map(|row| row.values.clone()).collect(),
                };
                let candidates = left.into_iter().chain(match operation {
                    SetOperation::Union => right,
                    _ => Vec::new(),
                });
                for row in candidates {
                    let keep = match operation {
                        SetOperation::Union => true,
                        SetOperation::Intersect => right_rows.contains(&row.values),
                        SetOperation::Except => !right_rows.contains(&row.values),
                    };
                    if keep && (all || seen.insert(row.values.clone())) && !sorter.push(row)? {
                        break;
                    }
                }
                sorter.finish()
            }
        };
        let mut rows = rows
            .into_iter()
            .skip(offset)
            .take(limit.unwrap_or(usize::MAX))
            .collect::<Vec<_>>();
        for lock in &locks {
            self.lock_rows(lock, &rows, env)?;
        }
        for row in &mut rows {
            row.values.truncate(columns.len());
        }
        Ok(rows)
    }

    fn lock_rows(&self, lock: &RowLock, rows: &[Row], env: &mut QueryEnv) -> Result<()> {
        let schema = self.resolve_table(&lock.table)?;
        let mut locked = BTreeMap::new();
        for row in rows {
            let row = Row {
                values: row.values[lock.start..lock.start + lock.width].to_vec(),
            };
            if row.values.iter().all(|value| *value == Value::Null) {
                continue;
            }
            let key = row_key_for_constructed_row(schema.as_ref(), &row)?;
            let encoded = ragnordb_storage::key::encode_row_key(&key)?;
            if env.transaction.pending_write(&encoded).is_none() {
                locked.insert(key, row);
            }
        }
        let mutations = locked
            .into_iter()
            .map(|(key, row)| RowMutation::Put { key, row })
            .collect();
        self.buffer_mutations(schema.id, mutations, BTreeMap::new(), env.transaction)
    }

    fn run_select(
        &self,
        mut body: SelectBody,
        mut sorter: Sorter,
        env: &mut QueryEnv,
    ) -> Result<Vec<Row>> {
        for expression in body.expressions_mut() {
            self.resolve_subqueries(expression, None, env)?;
        }
        let mut hint = ScanHint::default();
        if let Some(reverse) = self.scan_order(&body, sorter.order)? {
            sorter.order = &[];
            hint.reverse = reverse;
        } else if let Some((index, reverse)) =
            self.index_scan_order(&body, &sorter, env.transaction.start_ts())?
        {
            sorter.order = &[];
            hint.reverse = reverse;
            hint.index = Some(index);
        }
        hint.columns = referenced_columns(&mut body);
        let SelectBody {
            relations,
            width,
            mut filter,
            mut grouping,
            mut having,
            mut windows,
            mut projection,
            distinct,
        } = body;
        let direct = grouping.is_none() && windows.is_empty();
        hint.expected = sorter
            .needed
            .filter(|_| sorter.order.is_empty() && direct && !distinct);

        let mut row_expressions = filter.iter_mut().collect::<Vec<_>>();
        if let Some(grouping) = &mut grouping {
            row_expressions.extend(&mut grouping.keys);
            row_expressions.extend(grouping.aggregates.iter_mut().flat_map(|a| &mut a.argument));
        } else if direct {
            row_expressions.extend(&mut projection);
        }
        let source = if row_expressions.iter().any(|e| e.has_subquery()) {
            let collect = ScanHint {
                expected: None,
                ..hint.clone()
            };
            let rows = self
                .collect_relations(&relations, width, None, collect, env)?
                .0;
            for expression in row_expressions {
                self.batch_subqueries(expression, rows.iter(), env)?;
            }
            Some(rows)
        } else {
            None
        };

        let mut output = Output {
            seen: distinct.then(|| (HashSet::new(), Buffer::new(env.memory()))),
            sorter,
        };
        let mut groups = grouping.as_ref().map(|_| Groups {
            index: HashMap::new(),
            accumulators: Vec::new(),
            buffer: Buffer::new(env.memory()),
        });
        let mut collected = Buffer::new(env.memory());
        let mut accept = |row: Row, eval: &mut Evaluate| -> Result<bool> {
            if let Some(filter) = &filter
                && eval(filter, &row)? != Value::Bool(true)
            {
                return Ok(true);
            }
            if let (Some(groups), Some(grouping)) = (&mut groups, &grouping) {
                groups.add(grouping, &row, eval)?;
            } else if direct {
                return output.accept(&projection, &row, eval);
            } else {
                collected.push(row)?;
            }
            Ok(true)
        };
        match source {
            Some(rows) => {
                for row in rows {
                    if !accept(row, &mut |e, row| self.evaluate_correlated(e, row, env))? {
                        break;
                    }
                }
            }
            None => {
                self.run_relations(&relations, width, hint, env, &mut |row| {
                    accept(row, &mut |e, row| evaluate(e, row))
                })?;
            }
        }
        if direct {
            return Ok(output.sorter.finish());
        }

        let mut rows = match (groups, &grouping) {
            (Some(groups), Some(grouping)) => groups.finish(grouping)?,
            _ => collected.rows,
        };
        if let Some(having) = &mut having {
            self.batch_subqueries(having, rows.iter(), env)?;
            let mut kept = Vec::new();
            for row in rows {
                if self.evaluate_correlated(having, &row, env)? == Value::Bool(true) {
                    kept.push(row);
                }
            }
            rows = kept;
        }
        let mut outputs = Vec::with_capacity(windows.len());
        for window in &mut windows {
            for expression in window.expressions_mut() {
                self.batch_subqueries(expression, rows.iter(), env)?;
            }
            let mut eval = |e: &BoundExpr, row: &Row| self.evaluate_correlated(e, row, env);
            outputs.push(window::evaluate_window(window, &rows, &mut eval)?);
        }
        for values in outputs {
            for (row, value) in rows.iter_mut().zip(values) {
                row.values.push(value);
            }
        }
        for expression in &mut projection {
            self.batch_subqueries(expression, rows.iter(), env)?;
        }
        for row in rows {
            let mut eval = |e: &BoundExpr, row: &Row| self.evaluate_correlated(e, row, env);
            if !output.accept(&projection, &row, &mut eval)? {
                break;
            }
        }
        Ok(output.sorter.finish())
    }

    pub(super) fn batch_subqueries<'r>(
        &self,
        expression: &mut BoundExpr,
        rows: impl ExactSizeIterator<Item = &'r Row> + Clone,
        env: &mut QueryEnv,
    ) -> Result<()> {
        if !expression.has_subquery() || rows.len() == 0 {
            return Ok(());
        }
        for child in expression.children_mut() {
            self.batch_subqueries(child, rows.clone(), env)?;
        }
        let BoundExprKind::Subquery { kind, query } = &expression.kind else {
            return Ok(());
        };
        let Some(batched) = decorrelate(query) else {
            return Ok(());
        };
        let Batched {
            mut query,
            outer,
            inner,
            missing,
            skip,
            take,
        } = batched;
        let QueryBody::Select(body) = &mut query.body else {
            return Ok(());
        };
        if rows.len() <= MAX_LOOKUP_RANGES && self.scans_key_prefix(body, &inner)? {
            return Ok(());
        }

        for (outer, (relation, inner)) in outer.iter().zip(&inner) {
            let mut values = HashSet::new();
            for row in rows.clone() {
                values.insert(evaluate(outer, row)?);
                if values.len() > MAX_LOOKUP_ROWS {
                    break;
                }
            }
            if values.len() <= MAX_LOOKUP_ROWS {
                let listed = BoundExpr::new(
                    BoundExprKind::InSet {
                        expression: Box::new(inner.clone()),
                        values: Arc::new(values),
                    },
                    ExpressionType::Bool,
                    true,
                );
                let filter = &mut body.relations[*relation].filter;
                *filter = BoundExpr::all(filter.take().into_iter().chain([listed]));
            }
        }

        let missing = match missing {
            Some((mut grouping, having, mut value)) => {
                for aggregate in &mut grouping.aggregates {
                    aggregate.argument = None;
                }
                let values = grouping
                    .aggregates
                    .iter()
                    .map(|a| Accumulator::default().finish(a.function))
                    .collect::<Result<_>>()?;
                let row = Row { values };
                self.resolve_subqueries(&mut value, None, env)?;
                let kept = match having {
                    Some(mut having) => {
                        self.resolve_subqueries(&mut having, None, env)?;
                        evaluate(&having, &row)? == Value::Bool(true)
                    }
                    None => true,
                };
                if kept {
                    KeyedValues {
                        values: HashSet::from([evaluate(&value, &row)?]),
                        rows: 1,
                    }
                } else {
                    KeyedValues::default()
                }
            }
            None => KeyedValues::default(),
        };
        let key_start = query.columns.len() - outer.len();
        let mut groups = HashMap::<_, (usize, KeyedValues)>::new();
        for mut row in self.run_query(query, env)? {
            let key = row.values.split_off(key_start);
            if key.contains(&Value::Null) {
                continue;
            }
            let (seen, group) = groups.entry(key).or_insert_with(Default::default);
            *seen += 1;
            if *seen <= skip || *seen - skip > take {
                continue;
            }
            group.rows += 1;
            group.values.extend(row.values.into_iter().next());
        }
        let groups = groups
            .into_iter()
            .map(|(key, (_, group))| (key, group))
            .collect();
        let kind = kind.clone();
        expression.kind = BoundExprKind::Keyed {
            kind,
            keys: outer,
            table: Arc::new(KeyedRows { groups, missing }),
        };
        Ok(())
    }

    fn scans_key_prefix(&self, body: &SelectBody, inner: &[(usize, BoundExpr)]) -> Result<bool> {
        for (relation, inner) in inner {
            let (RelationSource::Table(table), BoundExprKind::Column(column)) =
                (&body.relations[*relation].source, &inner.kind)
            else {
                continue;
            };
            let schema = self.resolve_table(table)?;
            let primary_key = &schema.primary_key_column_ids;
            if primary_key.len() > 1 && primary_key[0] == column.column_id {
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn scan_order(&self, body: &SelectBody, order: &[SortKey]) -> Result<Option<bool>> {
        let ([relation], None) = (body.relations.as_slice(), &body.grouping) else {
            return Ok(None);
        };
        let RelationSource::Table(table) = &relation.source else {
            return Ok(None);
        };
        if order.is_empty() {
            return Ok(None);
        }
        let schema = self.resolve_table(table)?;
        let mut fixed = BTreeMap::new();
        if let Some(filter) = &relation.filter {
            let ids = schema.primary_key_column_ids.iter().copied().collect();
            collect_primary_key_equalities(filter, &ids, &mut fixed);
        }
        let mut remaining = schema.primary_key_column_ids.iter().peekable();
        let mut reverse = None;
        for key in order {
            let BoundExprKind::Column(column) = &body.projection[key.ordinal].kind else {
                return Ok(None);
            };
            if fixed.contains_key(&column.column_id) {
                continue;
            }
            while remaining.next_if(|id| fixed.contains_key(id)).is_some() {}
            match remaining.next() {
                Some(id)
                    if *id == column.column_id
                        && *reverse.get_or_insert(key.descending) == key.descending => {}
                Some(_) => return Ok(None),
                None => break,
            }
        }
        Ok(Some(reverse.unwrap_or(false)))
    }

    fn index_scan_order(
        &self,
        body: &SelectBody,
        sorter: &Sorter,
        read_ts: Timestamp,
    ) -> Result<Option<(Arc<TableSchema>, bool)>> {
        let ([relation], None, None, true, false) = (
            body.relations.as_slice(),
            &body.grouping,
            &body.filter,
            body.windows.is_empty(),
            body.distinct,
        ) else {
            return Ok(None);
        };
        let RelationSource::Table(table) = &relation.source else {
            return Ok(None);
        };
        if sorter.order.is_empty()
            || sorter.needed.is_none_or(|needed| needed > MAX_LOOKUP_ROWS)
            || relation.filter.as_ref().is_some_and(|f| f.has_subquery())
        {
            return Ok(None);
        }
        let mut order = Vec::with_capacity(sorter.order.len());
        for key in sorter.order {
            let BoundExprKind::Column(column) = &body.projection[key.ordinal].kind else {
                return Ok(None);
            };
            order.push((column.column_id, key.descending, key.nulls_first));
        }
        let schema = self.resolve_table(table)?;
        self.index_order(&schema, relation.filter.as_ref(), &order, read_ts)
    }

    fn collect_relations(
        &self,
        relations: &[BoundRelation],
        width: usize,
        cap: Option<usize>,
        hint: ScanHint,
        env: &mut QueryEnv,
    ) -> Result<(Vec<Row>, bool)> {
        let mut buffer = Buffer::new(env.memory());
        let complete = self.run_relations(relations, width, hint, env, &mut |row| {
            if cap.is_some_and(|cap| buffer.rows.len() >= cap) {
                return Ok(false);
            }
            buffer.push(row)?;
            Ok(true)
        })?;
        Ok((buffer.rows, complete))
    }

    fn run_relations(
        &self,
        relations: &[BoundRelation],
        width: usize,
        hint: ScanHint,
        env: &mut QueryEnv,
        emit: &mut Emit,
    ) -> Result<bool> {
        let Some((relation, left)) = relations.split_last() else {
            return emit(Row { values: Vec::new() });
        };
        if left.is_empty() {
            return self.run_relation(relation, relation.filter.as_ref(), hint, env, &mut |row| {
                emit(place(relation, row, width))
            });
        }

        let mut left_rows = None;
        let mut fetched = None;
        if let Some(single_key) = self.lookup_shape(relation, env.transaction.start_ts())? {
            let cap = (left.len() == 1).then_some(MAX_LOOKUP_ROWS);
            let (rows, complete) =
                self.collect_relations(left, width, cap, ScanHint::default(), env)?;
            if complete {
                let mut keys = HashSet::new();
                for row in &rows {
                    keys.extend(join_key(relation.keys.iter().map(|(other, _)| other), row)?);
                }
                let allowed = if single_key {
                    MAX_LOOKUP_ROWS
                } else {
                    MAX_LOOKUP_RANGES
                };
                if keys.len() <= allowed {
                    fetched = Some(self.lookup_rows(relation, keys, single_key, env)?);
                }
                left_rows = Some(rows);
            }
        }
        let rows = match fetched {
            Some(rows) => rows,
            None => {
                let mut buffer = Buffer::new(env.memory());
                self.run_relation(
                    relation,
                    relation.filter.as_ref(),
                    ScanHint::default(),
                    env,
                    &mut |row| {
                        buffer.push(row)?;
                        Ok(true)
                    },
                )?;
                buffer.rows
            }
        };
        let mut built = Built::new(relation, rows)?;
        let finished = match left_rows {
            Some(rows) => {
                let mut finished = true;
                for row in rows {
                    if !built.probe(relation, row, emit)? {
                        finished = false;
                        break;
                    }
                }
                finished
            }
            None => self.run_relations(left, width, ScanHint::default(), env, &mut |row| {
                built.probe(relation, row, emit)
            })?,
        };
        Ok(finished && built.emit_unmatched(relation, width, emit)?)
    }

    fn lookup_shape(&self, relation: &BoundRelation, read_ts: Timestamp) -> Result<Option<bool>> {
        let RelationSource::Table(table) = &relation.source else {
            return Ok(None);
        };
        if !matches!(relation.join, JoinKind::Inner | JoinKind::Left) {
            return Ok(None);
        }
        let schema = self.resolve_table(table)?;
        let mut constrained = BTreeMap::new();
        if let Some(filter) = &relation.filter {
            let ids = schema.columns.iter().map(|column| column.id).collect();
            collect_primary_key_equalities(filter, &ids, &mut constrained);
        }
        let joined = relation
            .keys
            .iter()
            .filter_map(|(_, own)| match &own.kind {
                BoundExprKind::Column(column) => Some(column.column_id),
                _ => None,
            })
            .collect::<BTreeSet<_>>();
        let open = schema
            .primary_key_column_ids
            .iter()
            .find(|id| !constrained.contains_key(id));
        if !open.is_some_and(|id| joined.contains(id)) {
            let indexed = self.usable_indexes(schema.id, read_ts).iter().any(|index| {
                index
                    .columns
                    .iter()
                    .find(|column| !constrained.contains_key(&column.id))
                    .is_some_and(|column| joined.contains(&column.id))
            });
            return Ok(indexed.then_some(relation.keys.len() == 1));
        }
        let unlisted = schema
            .primary_key_column_ids
            .iter()
            .filter(|id| !constrained.contains_key(id))
            .count();
        Ok(Some(unlisted == 1 && relation.keys.len() == 1))
    }

    fn lookup_rows(
        &self,
        relation: &BoundRelation,
        keys: HashSet<Vec<Value>>,
        single_key: bool,
        env: &mut QueryEnv,
    ) -> Result<Vec<Row>> {
        let mut buffer = Buffer::new(env.memory());
        if keys.is_empty() {
            return Ok(buffer.rows);
        }
        let filters = if single_key {
            let values = keys.into_iter().flatten().collect();
            vec![vec![BoundExpr::new(
                BoundExprKind::InSet {
                    expression: Box::new(relation.keys[0].1.clone()),
                    values: Arc::new(values),
                },
                ExpressionType::Bool,
                false,
            )]]
        } else {
            keys.into_iter()
                .map(|key| {
                    relation
                        .keys
                        .iter()
                        .zip(key)
                        .map(|((_, own), value)| {
                            own.clone()
                                .binary(BoundBinaryOperator::Equal, BoundExpr::literal(value))
                        })
                        .collect()
                })
                .collect()
        };
        for conjuncts in filters {
            let filter = BoundExpr::all(relation.filter.iter().cloned().chain(conjuncts));
            self.run_relation(
                relation,
                filter.as_ref(),
                ScanHint::default(),
                env,
                &mut |row| {
                    buffer.push(row)?;
                    Ok(true)
                },
            )?;
        }
        Ok(buffer.rows)
    }

    fn run_relation(
        &self,
        relation: &BoundRelation,
        filter: Option<&BoundExpr>,
        hint: ScanHint,
        env: &mut QueryEnv,
        emit: &mut Emit,
    ) -> Result<bool> {
        let mut finished = true;
        match &relation.source {
            RelationSource::Table(table) => {
                let schema = self.resolve_table(table)?;
                self.for_each_match(
                    env.transaction,
                    schema.as_ref(),
                    filter,
                    env.context.as_deref_mut(),
                    hint,
                    &mut |matched| {
                        finished = emit(matched.row)?;
                        Ok(finished)
                    },
                )?;
            }
            RelationSource::Derived(query) => {
                for row in self.run_query((**query).clone(), env)? {
                    if let Some(filter) = filter
                        && !evaluate_filter(filter, &row)?
                    {
                        continue;
                    }
                    if !emit(row)? {
                        finished = false;
                        break;
                    }
                }
            }
        }
        Ok(finished)
    }

    pub(super) fn evaluate_correlated(
        &self,
        expression: &BoundExpr,
        row: &Row,
        env: &mut QueryEnv,
    ) -> Result<Value> {
        if !expression.has_subquery() {
            return evaluate(expression, row);
        }
        if let BoundExprKind::Binary {
            left,
            operator: BoundBinaryOperator::And,
            right,
        } = &expression.kind
        {
            let left = self.evaluate_correlated(left, row, env)?;
            if left == Value::Bool(false) {
                return Ok(left);
            }
            let right = self.evaluate_correlated(right, row, env)?;
            return Ok(if right == Value::Bool(true) {
                left
            } else if left == Value::Null && right != Value::Bool(false) {
                Value::Null
            } else {
                right
            });
        }
        let mut resolved = expression.clone();
        self.resolve_subqueries(&mut resolved, Some(row), env)?;
        evaluate(&resolved, row)
    }

    pub(super) fn resolve_subqueries(
        &self,
        expression: &mut BoundExpr,
        outer: Option<&Row>,
        env: &mut QueryEnv,
    ) -> Result<()> {
        for child in expression.children_mut() {
            self.resolve_subqueries(child, outer, env)?;
        }
        let BoundExprKind::Subquery { kind, query } = &expression.kind else {
            return Ok(());
        };
        if query.correlated && outer.is_none() {
            return Ok(());
        }
        let mut query = (**query).clone();
        if let Some(row) = outer {
            query.visit_outer(&mut |node| {
                if let BoundExprKind::Outer(column) = &node.kind {
                    node.kind = BoundExprKind::Literal(row.values[column.ordinal].clone());
                }
            });
        }
        let kind = kind.clone();
        let at_most = match kind {
            SubqueryKind::Exists => 1,
            SubqueryKind::Scalar => 2,
            SubqueryKind::In(_) => usize::MAX,
        };
        if at_most < usize::MAX {
            query.limit = Some(query.limit.map_or(at_most, |limit| limit.min(at_most)));
        }
        let rows = self.run_query(query, env)?;
        expression.kind = match kind {
            SubqueryKind::Exists => BoundExprKind::Literal(Value::Bool(!rows.is_empty())),
            SubqueryKind::Scalar if rows.len() > 1 => {
                return Err(Error::InvalidArgument(
                    "a subquery used as a value returned more than one row".to_string(),
                ));
            }
            SubqueryKind::Scalar => BoundExprKind::Literal(
                rows.into_iter()
                    .next()
                    .map_or(Value::Null, |mut row| row.values.swap_remove(0)),
            ),
            SubqueryKind::In(value) => BoundExprKind::InSet {
                expression: value,
                values: Arc::new(
                    rows.into_iter()
                        .map(|mut row| row.values.swap_remove(0))
                        .collect(),
                ),
            },
        };
        Ok(())
    }
}
