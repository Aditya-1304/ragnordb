use std::{
    cmp::Ordering,
    collections::{HashMap, HashSet},
};

use ragnordb_sql::{
    AggregateFunction, BoundAggregate, BoundGrouping, BoundQuery, BoundRelation, JoinKind,
    QueryBody, RelationSource, SelectBody, SetOperation, SortKey, SubqueryKind,
};

use super::{expression::evaluate_filter, *};

const MAX_LOOKUP_ROWS: usize = MAX_LISTED_KEYS;
const MAX_LOOKUP_RANGES: usize = 256;

type Emit<'a> = dyn FnMut(Row) -> Result<bool> + 'a;
type Evaluate<'a> = dyn FnMut(&BoundExpr, &Row) -> Result<Value> + 'a;

pub(super) struct QueryEnv<'a> {
    pub(super) transaction: &'a mut Transaction,
    pub(super) context: Option<&'a mut TabletRequestContext>,
}

impl QueryEnv<'_> {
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
                    .map(|key| compare(&left.values[key.ordinal], &right.values[key.ordinal], key))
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

fn compare(left: &Value, right: &Value, key: &SortKey) -> Ordering {
    match (left == &Value::Null, right == &Value::Null) {
        (true, true) => Ordering::Equal,
        (true, false) if key.nulls_first => Ordering::Less,
        (true, false) => Ordering::Greater,
        (false, true) if key.nulls_first => Ordering::Greater,
        (false, true) => Ordering::Less,
        _ if key.descending => right.cmp(left),
        _ => left.cmp(right),
    }
}

#[derive(Default)]
struct Accumulator {
    count: i64,
    sum: i128,
    best: Option<Value>,
    seen: HashSet<Value>,
}

impl Accumulator {
    fn add(&mut self, aggregate: &BoundAggregate, value: Value) -> Result<usize> {
        if value == Value::Null {
            return Ok(0);
        }
        let mut bytes = 0;
        if aggregate.distinct {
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
        match (aggregate.function, value) {
            (AggregateFunction::Sum | AggregateFunction::Avg, Value::Int(value)) => {
                self.sum += i128::from(value);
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

    fn finish(self, function: AggregateFunction) -> Result<Value> {
        let integer = |value: i128| {
            i64::try_from(value)
                .map(Value::Int)
                .map_err(|_| Error::InvalidArgument("integer overflow in SUM".to_string()))
        };
        match function {
            AggregateFunction::Count => Ok(Value::Int(self.count)),
            _ if self.count == 0 => Ok(Value::Null),
            AggregateFunction::Sum => integer(self.sum),
            AggregateFunction::Avg => integer(self.sum / i128::from(self.count)),
            AggregateFunction::Min | AggregateFunction::Max => Ok(self.best.unwrap_or(Value::Null)),
        }
    }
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
            let bytes = accumulator.add(aggregate, value)?;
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
    projection: &'a [BoundExpr],
    seen: Option<(HashSet<Vec<Value>>, Buffer)>,
    sorter: Sorter<'a>,
}

impl Output<'_> {
    fn accept(&mut self, row: &Row, eval: &mut Evaluate) -> Result<bool> {
        let values = self
            .projection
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

impl LocalExecutor {
    pub(super) fn execute_query(
        &self,
        query: BoundQuery,
        transaction: &mut Transaction,
        context: Option<&mut TabletRequestContext>,
        max_rows: usize,
    ) -> Result<ResultSet> {
        let columns = query
            .columns
            .iter()
            .map(|column| ResultColumn {
                name: column.name.clone(),
                data_type: column.data_type.into(),
                nullable: column.nullable,
            })
            .collect();
        let mut env = QueryEnv {
            transaction,
            context,
        };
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
        for row in &mut rows {
            row.values.truncate(columns.len());
        }
        Ok(rows)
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
        if self.scan_is_ordered(&body, sorter.order)? {
            sorter.order = &[];
        }
        let expected = sorter
            .needed
            .filter(|_| sorter.order.is_empty() && body.grouping.is_none() && !body.distinct);
        let SelectBody {
            relations,
            width,
            filter,
            grouping,
            having,
            projection,
            distinct,
        } = &body;

        let mut output = Output {
            projection,
            seen: distinct.then(|| (HashSet::new(), Buffer::new(env.memory()))),
            sorter,
        };
        let mut groups = grouping.as_ref().map(|_| Groups {
            index: HashMap::new(),
            accumulators: Vec::new(),
            buffer: Buffer::new(env.memory()),
        });
        let mut accept = |row: Row, eval: &mut Evaluate| -> Result<bool> {
            if let Some(filter) = filter
                && eval(filter, &row)? != Value::Bool(true)
            {
                return Ok(true);
            }
            match (&mut groups, grouping) {
                (Some(groups), Some(grouping)) => {
                    groups.add(grouping, &row, eval)?;
                    Ok(true)
                }
                _ => output.accept(&row, eval),
            }
        };

        let row_expressions = filter.iter().chain(match grouping {
            Some(grouping) => grouping
                .keys
                .iter()
                .chain(grouping.aggregates.iter().flat_map(|a| &a.argument))
                .collect::<Vec<_>>(),
            None => projection.iter().collect(),
        });
        if row_expressions.into_iter().any(BoundExpr::has_subquery) {
            let rows = self.collect_relations(relations, *width, None, env)?.0;
            for row in rows {
                if !accept(row, &mut |e, row| self.evaluate_correlated(e, row, env))? {
                    break;
                }
            }
        } else {
            self.run_relations(relations, *width, expected, env, &mut |row| {
                accept(row, &mut |e, row| evaluate(e, row))
            })?;
        }

        if let (Some(groups), Some(grouping)) = (groups, grouping) {
            let mut eval = |e: &BoundExpr, row: &Row| self.evaluate_correlated(e, row, env);
            for row in groups.finish(grouping)? {
                if let Some(having) = having
                    && eval(having, &row)? != Value::Bool(true)
                {
                    continue;
                }
                if !output.accept(&row, &mut eval)? {
                    break;
                }
            }
        }
        Ok(output.sorter.finish())
    }

    fn scan_is_ordered(&self, body: &SelectBody, order: &[SortKey]) -> Result<bool> {
        let ([relation], None) = (body.relations.as_slice(), &body.grouping) else {
            return Ok(false);
        };
        let RelationSource::Table(table) = &relation.source else {
            return Ok(false);
        };
        if order.is_empty() || order.iter().any(|key| key.descending) {
            return Ok(false);
        }
        let schema = self.resolve_table(table)?;
        let mut fixed = BTreeMap::new();
        if let Some(filter) = &relation.filter {
            let ids = schema.primary_key_column_ids.iter().copied().collect();
            collect_primary_key_equalities(filter, &ids, &mut fixed);
        }
        let mut remaining = schema.primary_key_column_ids.iter().peekable();
        for key in order {
            let BoundExprKind::Column(column) = &body.projection[key.ordinal].kind else {
                return Ok(false);
            };
            if fixed.contains_key(&column.column_id) {
                continue;
            }
            while remaining.next_if(|id| fixed.contains_key(id)).is_some() {}
            match remaining.next() {
                Some(id) if *id == column.column_id => {}
                Some(_) => return Ok(false),
                None => break,
            }
        }
        Ok(true)
    }

    fn collect_relations(
        &self,
        relations: &[BoundRelation],
        width: usize,
        cap: Option<usize>,
        env: &mut QueryEnv,
    ) -> Result<(Vec<Row>, bool)> {
        let mut buffer = Buffer::new(env.memory());
        let complete = self.run_relations(relations, width, None, env, &mut |row| {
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
        expected: Option<usize>,
        env: &mut QueryEnv,
        emit: &mut Emit,
    ) -> Result<bool> {
        let Some((relation, left)) = relations.split_last() else {
            return emit(Row { values: Vec::new() });
        };
        if left.is_empty() {
            return self.run_relation(
                relation,
                relation.filter.as_ref(),
                expected,
                env,
                &mut |row| emit(place(relation, row, width)),
            );
        }

        let mut left_rows = None;
        let mut fetched = None;
        if let Some(single_key) = self.lookup_shape(relation)? {
            let cap = (left.len() == 1).then_some(MAX_LOOKUP_ROWS);
            let (rows, complete) = self.collect_relations(left, width, cap, env)?;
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
                self.run_relation(relation, relation.filter.as_ref(), None, env, &mut |row| {
                    buffer.push(row)?;
                    Ok(true)
                })?;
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
            None => self.run_relations(left, width, None, env, &mut |row| {
                built.probe(relation, row, emit)
            })?,
        };
        Ok(finished && built.emit_unmatched(relation, width, emit)?)
    }

    fn lookup_shape(&self, relation: &BoundRelation) -> Result<Option<bool>> {
        let RelationSource::Table(table) = &relation.source else {
            return Ok(None);
        };
        if !matches!(relation.join, JoinKind::Inner | JoinKind::Left) {
            return Ok(None);
        }
        let schema = self.resolve_table(table)?;
        let mut constrained = BTreeMap::new();
        if let Some(filter) = &relation.filter {
            let ids = schema.primary_key_column_ids.iter().copied().collect();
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
            return Ok(None);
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
            self.run_relation(relation, filter.as_ref(), None, env, &mut |row| {
                buffer.push(row)?;
                Ok(true)
            })?;
        }
        Ok(buffer.rows)
    }

    fn run_relation(
        &self,
        relation: &BoundRelation,
        filter: Option<&BoundExpr>,
        expected: Option<usize>,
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
                    expected,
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

    fn evaluate_correlated(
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
