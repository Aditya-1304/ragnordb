use std::{
    cell::{Cell, RefCell},
    collections::BTreeSet,
};

use ragnordb_catalog::{Catalog, TableSchema};
use ragnordb_common::{
    Error, Result,
    codec::Value,
    ids::{ColumnId, TableId},
};
use sqlparser::ast::{
    BinaryOperator, CastKind, Distinct, DuplicateTreatment, Expr, Function, FunctionArg,
    FunctionArgExpr, FunctionArguments, GroupByExpr, JoinConstraint, JoinOperator, OrderByExpr,
    Query, Select, SelectItem, SetExpr, SetOperator, SetQuantifier, TableAlias, TableFactor,
    Value as SqlValue,
};

use crate::{
    analyzer::{
        analyze_data_type, bind_binary, bind_boolean_filter, bind_column_ref, bind_expression,
        bind_table_ref, normalize_identifier, simple_name, unsupported, wildcard_options_are_empty,
    },
    bound::*,
};

type Ctes = [(String, BoundQuery)];

struct ScopeRelation {
    name: String,
    columns: Vec<BoundColumnRef>,
    merged: BTreeSet<usize>,
    primary_key: Vec<usize>,
}

pub(crate) struct Scope<'a> {
    catalog: &'a dyn Catalog,
    ctes: &'a Ctes,
    parent: Option<&'a Scope<'a>>,
    relations: Vec<ScopeRelation>,
    correlated: Cell<bool>,
    aggregates: RefCell<Option<Vec<BoundAggregate>>>,
}

impl<'a> Scope<'a> {
    fn new(catalog: &'a dyn Catalog, ctes: &'a Ctes, parent: Option<&'a Scope<'a>>) -> Self {
        Self {
            catalog,
            ctes,
            parent,
            relations: Vec::new(),
            correlated: Cell::new(false),
            aggregates: RefCell::new(None),
        }
    }

    pub(crate) fn for_table(catalog: &'a dyn Catalog, table: &TableSchema) -> Result<Self> {
        let mut scope = Self::new(catalog, &[], None);
        scope.push_table(table.name.clone(), table)?;
        Ok(scope)
    }

    pub(crate) fn push_excluded(&mut self, table: &TableSchema) -> Result<()> {
        self.push_table("excluded".to_string(), table)?;
        let excluded = &mut self.relations[1];
        excluded.merged = excluded.columns.iter().map(|c| c.ordinal).collect();
        Ok(())
    }

    fn width(&self) -> usize {
        self.relations.iter().map(|r| r.columns.len()).sum()
    }

    fn push(
        &mut self,
        name: String,
        mut columns: Vec<BoundColumnRef>,
        primary_key: Vec<usize>,
    ) -> Result<()> {
        if self.relations.iter().any(|relation| relation.name == name) {
            return Err(Error::SchemaMismatch(format!(
                "table name {name} is used more than once; add an alias"
            )));
        }
        let offset = self.width();
        for column in &mut columns {
            column.ordinal += offset;
        }
        self.relations.push(ScopeRelation {
            name,
            columns,
            merged: BTreeSet::new(),
            primary_key: primary_key.into_iter().map(|o| o + offset).collect(),
        });
        Ok(())
    }

    fn push_table(&mut self, name: String, table: &TableSchema) -> Result<()> {
        let columns = table
            .columns
            .iter()
            .map(|column| bind_column_ref(table, column))
            .collect::<Result<Vec<_>>>()?;
        let primary_key = table
            .primary_key_column_ids
            .iter()
            .filter_map(|id| table.column_ordinal(*id))
            .collect();
        self.push(name, columns, primary_key)
    }

    fn find(&self, table: Option<&str>, name: &str) -> Result<Option<BoundColumnRef>> {
        let mut found = None;
        for relation in &self.relations {
            if table.is_some_and(|table| table != relation.name) {
                continue;
            }
            for column in relation.columns.iter().filter(|column| column.name == name) {
                if table.is_none() && relation.merged.contains(&column.ordinal) {
                    continue;
                }
                if found.replace(column.clone()).is_some() {
                    return Err(Error::SchemaMismatch(format!(
                        "column {name} is ambiguous; qualify it with a table name"
                    )));
                }
            }
        }
        Ok(found)
    }

    pub(crate) fn column(&self, table: Option<&str>, name: &str) -> Result<BoundExpr> {
        if let Some(column) = self.find(table, name)? {
            return Ok(BoundExpr::column(column));
        }
        if let Some(parent) = self.parent
            && let Some(column) = parent.find(table, name)?
        {
            self.correlated.set(true);
            return Ok(BoundExpr::new(
                BoundExprKind::Outer(column.clone()),
                column.data_type.into(),
                column.nullable,
            ));
        }
        let place = match (table, self.relations.as_slice()) {
            (Some(table), _) => format!(" on table {table}"),
            (None, [relation]) => format!(" on table {}", relation.name),
            _ => String::new(),
        };
        Err(Error::SchemaMismatch(format!(
            "unknown column {name}{place}"
        )))
    }

    fn relation_of(&self, ordinal: usize) -> usize {
        let mut end = 0;
        self.relations
            .iter()
            .position(|relation| {
                end += relation.columns.len();
                ordinal < end
            })
            .unwrap_or(0)
    }

    fn references(&self, expression: &BoundExpr) -> BTreeSet<usize> {
        let mut found = BTreeSet::new();
        collect_columns(expression, &mut |column| {
            found.insert(self.relation_of(column.ordinal));
        });
        found
    }
}

fn collect_columns(expression: &BoundExpr, visit: &mut dyn FnMut(&BoundColumnRef)) {
    if let BoundExprKind::Column(column) = &expression.kind {
        visit(column);
    }
    for child in expression.children() {
        collect_columns(child, visit);
    }
}

fn synthetic_column(
    name: String,
    ordinal: usize,
    data_type: ExpressionType,
    nullable: bool,
) -> BoundColumnRef {
    BoundColumnRef {
        table_id: TableId(0),
        column_id: ColumnId(0),
        ordinal,
        name,
        data_type: data_type.into(),
        nullable,
    }
}

pub(crate) fn lower_query(query: BoundQuery) -> BoundStatement {
    if let QueryBody::Select(body) = &query.body
        && query.order_by.is_empty()
        && query.limit.is_none()
        && query.offset == 0
        && !body.distinct
        && body.grouping.is_none()
        && body.having.is_none()
        && body.filter.is_none()
        && let [relation] = body.relations.as_slice()
        && let RelationSource::Table(table) = &relation.source
        && !relation
            .filter
            .as_ref()
            .is_some_and(BoundExpr::has_subquery)
    {
        let projection = body
            .projection
            .iter()
            .zip(&query.columns)
            .map(|(expression, output)| match &expression.kind {
                BoundExprKind::Column(column) if column.name == output.name => Some(column.clone()),
                _ => None,
            })
            .collect::<Option<Vec<_>>>();
        if let Some(projection) = projection {
            return BoundStatement::Select(BoundSelect {
                table: table.clone(),
                projection,
                filter: relation.filter.clone(),
            });
        }
    }
    BoundStatement::Query(Box::new(query))
}

pub(crate) fn bind_query(
    query: &Query,
    catalog: &dyn Catalog,
    ctes: &Ctes,
    parent: Option<&Scope>,
) -> Result<BoundQuery> {
    if !query.limit_by.is_empty()
        || !query.locks.is_empty()
        || query.for_clause.is_some()
        || query.settings.is_some()
        || query.format_clause.is_some()
        || query
            .fetch
            .as_ref()
            .is_some_and(|fetch| fetch.with_ties || fetch.percent)
        || (query.fetch.is_some() && query.limit.is_some())
    {
        return Err(unsupported(
            "LIMIT BY, WITH TIES, row locking, and format clauses are not supported yet",
        ));
    }

    let mut ctes = ctes.to_vec();
    if let Some(with) = &query.with {
        if with.recursive {
            return Err(unsupported("WITH RECURSIVE is not supported yet"));
        }
        for cte in &with.cte_tables {
            let mut bound = bind_query(&cte.query, catalog, &ctes, None)?;
            rename_columns(&mut bound.columns, &cte.alias)?;
            ctes.push((normalize_identifier(&cte.alias.name), bound));
        }
    }

    let order_by = query
        .order_by
        .as_ref()
        .map_or(&[][..], |order| &order.exprs);
    if order_by.iter().any(|key| key.with_fill.is_some()) {
        return Err(unsupported("WITH FILL is not supported"));
    }
    let mut bound = bind_body(&query.body, order_by, catalog, &ctes, parent)?;

    let fetch = query
        .fetch
        .as_ref()
        .map(|fetch| fetch.quantity.as_ref().map_or(Ok(Some(1)), row_count))
        .transpose()?
        .flatten();
    let limit = query.limit.as_ref().map(row_count).transpose()?.flatten();
    let offset = query
        .offset
        .as_ref()
        .map(|offset| row_count(&offset.value))
        .transpose()?
        .flatten();
    if limit.or(fetch).is_some() || offset.is_some() {
        if bound.limit.is_some() || bound.offset != 0 {
            return Err(unsupported("nested LIMIT needs a subquery in FROM"));
        }
        bound.limit = limit.or(fetch);
        bound.offset = offset.unwrap_or(0);
    }
    Ok(bound)
}

fn row_count(expression: &Expr) -> Result<Option<usize>> {
    match expression {
        Expr::Value(SqlValue::Null) => Ok(None),
        Expr::Value(SqlValue::Number(value, _)) => value.parse().map(Some).map_err(|_| {
            Error::InvalidArgument(format!("invalid LIMIT or OFFSET row count: {value}"))
        }),
        other => Err(unsupported(format!(
            "LIMIT and OFFSET require a non-negative number, found: {other}"
        ))),
    }
}

fn rename_columns(columns: &mut [QueryColumn], alias: &TableAlias) -> Result<()> {
    if alias.columns.len() > columns.len() {
        return Err(Error::SchemaMismatch(format!(
            "{} names {} columns but its query returns {}",
            alias.name,
            alias.columns.len(),
            columns.len()
        )));
    }
    for (column, name) in columns.iter_mut().zip(&alias.columns) {
        column.name = normalize_identifier(&name.name);
    }
    Ok(())
}

fn bind_body(
    body: &SetExpr,
    order_by: &[OrderByExpr],
    catalog: &dyn Catalog,
    ctes: &Ctes,
    parent: Option<&Scope>,
) -> Result<BoundQuery> {
    let mut bound = match body {
        SetExpr::Select(select) => return bind_select(select, order_by, catalog, ctes, parent),
        SetExpr::Query(query) => bind_query(query, catalog, ctes, parent)?,
        SetExpr::SetOperation {
            op,
            set_quantifier,
            left,
            right,
        } => {
            let all = match set_quantifier {
                SetQuantifier::All => true,
                SetQuantifier::None | SetQuantifier::Distinct => false,
                _ => return Err(unsupported("set operations BY NAME are not supported")),
            };
            let operation = match op {
                SetOperator::Union => SetOperation::Union,
                SetOperator::Intersect => SetOperation::Intersect,
                SetOperator::Except => SetOperation::Except,
            };
            if all && operation != SetOperation::Union {
                return Err(unsupported(
                    "INTERSECT ALL and EXCEPT ALL are not supported yet",
                ));
            }
            let left = bind_body(left, &[], catalog, ctes, parent)?;
            let right = bind_body(right, &[], catalog, ctes, parent)?;
            if left.columns.len() != right.columns.len() {
                return Err(Error::SchemaMismatch(format!(
                    "{op} requires the same number of columns, found {} and {}",
                    left.columns.len(),
                    right.columns.len()
                )));
            }
            let columns = left
                .columns
                .iter()
                .zip(&right.columns)
                .map(|(left, right)| {
                    Ok(QueryColumn {
                        name: left.name.clone(),
                        data_type: unify([left.data_type, right.data_type])?,
                        nullable: left.nullable || right.nullable,
                    })
                })
                .collect::<Result<_>>()?;
            BoundQuery {
                correlated: left.correlated || right.correlated,
                body: QueryBody::Set {
                    operation,
                    all,
                    left: Box::new(left),
                    right: Box::new(right),
                },
                columns,
                order_by: Vec::new(),
                limit: None,
                offset: 0,
            }
        }
        other => return Err(unsupported(format!("unsupported query: {other}"))),
    };
    if !order_by.is_empty() {
        if !bound.order_by.is_empty() || bound.limit.is_some() || bound.offset != 0 {
            return Err(unsupported("nested ORDER BY needs a subquery in FROM"));
        }
        for key in order_by {
            let ordinal = output_ordinal(&key.expr, &bound.columns)?.ok_or_else(|| {
                unsupported("ORDER BY on a set operation must name an output column")
            })?;
            bound.order_by.push(sort_key(key, ordinal));
        }
    }
    Ok(bound)
}

fn sort_key(key: &OrderByExpr, ordinal: usize) -> SortKey {
    let descending = key.asc == Some(false);
    SortKey {
        ordinal,
        descending,
        nulls_first: key.nulls_first.unwrap_or(descending),
    }
}

fn output_ordinal(expression: &Expr, columns: &[QueryColumn]) -> Result<Option<usize>> {
    match expression {
        Expr::Value(SqlValue::Number(value, _)) => value
            .parse::<usize>()
            .ok()
            .filter(|position| (1..=columns.len()).contains(position))
            .map(|position| Some(position - 1))
            .ok_or_else(|| {
                Error::InvalidArgument(format!("position {value} is not in the select list"))
            }),
        Expr::Identifier(identifier) => {
            let name = normalize_identifier(identifier);
            Ok(columns.iter().position(|column| column.name == name))
        }
        _ => Ok(None),
    }
}

fn reject_select_features(select: &Select) -> Result<()> {
    if select.top.is_some()
        || select.into.is_some()
        || !select.lateral_views.is_empty()
        || select.prewhere.is_some()
        || !select.cluster_by.is_empty()
        || !select.distribute_by.is_empty()
        || !select.sort_by.is_empty()
        || !select.named_window.is_empty()
        || select.qualify.is_some()
        || select.window_before_qualify
        || select.value_table_mode.is_some()
        || select.connect_by.is_some()
        || matches!(select.distinct, Some(Distinct::On(_)))
    {
        return Err(unsupported(
            "TOP, INTO, DISTINCT ON, window, QUALIFY, and dialect-specific SELECT clauses are not supported yet",
        ));
    }
    Ok(())
}

struct FromItem {
    source: RelationSource,
    join: JoinKind,
}

fn bind_relation(factor: &TableFactor, scope: &mut Scope) -> Result<RelationSource> {
    let query = match factor {
        TableFactor::Table {
            name,
            alias,
            args: None,
            with_hints,
            version: None,
            with_ordinality: false,
            partitions,
            json_path: None,
        } if with_hints.is_empty() && partitions.is_empty() => {
            let table_name = simple_name(name)?;
            let visible = alias.as_ref().map_or_else(
                || table_name.clone(),
                |alias| normalize_identifier(&alias.name),
            );
            if let Some((_, query)) = scope.ctes.iter().rev().find(|(cte, _)| *cte == table_name) {
                let mut query = query.clone();
                if let Some(alias) = alias {
                    rename_columns(&mut query.columns, alias)?;
                }
                (visible, query)
            } else {
                let table = scope
                    .catalog
                    .table_by_name(&table_name)
                    .ok_or_else(|| Error::SchemaMismatch(format!("unknown table: {table_name}")))?;
                if alias
                    .as_ref()
                    .is_some_and(|alias| !alias.columns.is_empty())
                {
                    return Err(unsupported("column aliases on a table are not supported"));
                }
                scope.push_table(visible, &table)?;
                return Ok(RelationSource::Table(bind_table_ref(&table)));
            }
        }
        TableFactor::Derived {
            lateral: false,
            subquery,
            alias: Some(alias),
        } => {
            let mut query = bind_query(subquery, scope.catalog, scope.ctes, None)?;
            rename_columns(&mut query.columns, alias)?;
            (normalize_identifier(&alias.name), query)
        }
        TableFactor::Derived { alias: None, .. } => {
            return Err(unsupported("a subquery in FROM needs an alias"));
        }
        other => return Err(unsupported(format!("unsupported FROM item: {other}"))),
    };
    let (name, query) = query;
    let columns = query
        .columns
        .iter()
        .enumerate()
        .map(|(ordinal, column)| {
            synthetic_column(
                column.name.clone(),
                ordinal,
                column.data_type,
                column.nullable,
            )
        })
        .collect();
    scope.push(name, columns, Vec::new())?;
    Ok(RelationSource::Derived(Box::new(query)))
}

fn bind_select(
    select: &Select,
    order_by: &[OrderByExpr],
    catalog: &dyn Catalog,
    ctes: &Ctes,
    parent: Option<&Scope>,
) -> Result<BoundQuery> {
    reject_select_features(select)?;

    let mut scope = Scope::new(catalog, ctes, parent);
    let mut items = Vec::new();
    let mut where_conjuncts = Vec::new();
    let mut on_conjuncts = Vec::<(usize, BoundExpr)>::new();

    for (position, from) in select.from.iter().enumerate() {
        items.push(FromItem {
            source: bind_relation(&from.relation, &mut scope)?,
            join: JoinKind::Inner,
        });
        for join in &from.joins {
            let (kind, constraint) = match &join.join_operator {
                JoinOperator::Inner(constraint) => (JoinKind::Inner, constraint),
                JoinOperator::LeftOuter(constraint) => (JoinKind::Left, constraint),
                JoinOperator::RightOuter(constraint) => (JoinKind::Right, constraint),
                JoinOperator::FullOuter(constraint) => (JoinKind::Full, constraint),
                JoinOperator::CrossJoin => (JoinKind::Inner, &JoinConstraint::None),
                _ => return Err(unsupported("this JOIN type is not supported")),
            };
            let preserves_right = matches!(kind, JoinKind::Right | JoinKind::Full);
            if preserves_right && position > 0 {
                return Err(unsupported(
                    "RIGHT and FULL JOIN cannot follow a comma in FROM; use CROSS JOIN",
                ));
            }
            let index = items.len();
            let source = bind_relation(&join.relation, &mut scope)?;
            items.push(FromItem { source, join: kind });
            let mut conjuncts = Vec::new();
            match constraint {
                JoinConstraint::On(condition) => {
                    bind_boolean_filter(condition, &scope)?.conjuncts(&mut conjuncts);
                }
                JoinConstraint::Using(names) => {
                    if preserves_right {
                        return Err(unsupported(
                            "use ON instead of USING in RIGHT and FULL JOIN",
                        ));
                    }
                    for name in names {
                        let name = normalize_identifier(name);
                        let right = scope.relations.pop().expect("a relation was just bound");
                        let left = scope.column(None, &name);
                        scope.relations.push(right);
                        let right_name = scope.relations[index].name.clone();
                        let right = scope.column(Some(&right_name), &name)?;
                        if let BoundExprKind::Column(column) = &right.kind {
                            scope.relations[index].merged.insert(column.ordinal);
                        }
                        conjuncts.push(bind_binary(left?, &BinaryOperator::Eq, right)?);
                    }
                }
                JoinConstraint::None if matches!(join.join_operator, JoinOperator::CrossJoin) => {}
                JoinConstraint::None => return Err(unsupported("JOIN requires ON or USING")),
                JoinConstraint::Natural => {
                    return Err(unsupported("NATURAL JOIN is not supported"));
                }
            }
            if kind != JoinKind::Inner && conjuncts.iter().any(BoundExpr::has_correlated_subquery) {
                return Err(unsupported(
                    "correlated subqueries are not supported in an outer JOIN condition",
                ));
            }
            on_conjuncts.extend(conjuncts.into_iter().map(|conjunct| (index, conjunct)));
            let nullable = match kind {
                JoinKind::Inner => 0..0,
                JoinKind::Left => index..index + 1,
                JoinKind::Right => 0..index,
                JoinKind::Full => 0..index + 1,
            };
            for relation in &mut scope.relations[nullable] {
                for column in &mut relation.columns {
                    column.nullable = true;
                }
            }
        }
    }

    if let Some(selection) = &select.selection {
        bind_boolean_filter(selection, &scope)?.conjuncts(&mut where_conjuncts);
    }

    *scope.aggregates.borrow_mut() = Some(Vec::new());
    let mut projection = Vec::new();
    let mut columns = Vec::new();
    for item in &select.projection {
        let wildcard = match item {
            SelectItem::Wildcard(options) if wildcard_options_are_empty(options) => None,
            SelectItem::QualifiedWildcard(name, options) if wildcard_options_are_empty(options) => {
                Some(simple_name(name)?)
            }
            SelectItem::UnnamedExpr(expression) => {
                push_output(
                    &mut projection,
                    &mut columns,
                    output_name(expression),
                    bind_expression(expression, &scope)?,
                );
                continue;
            }
            SelectItem::ExprWithAlias { expr, alias } => {
                push_output(
                    &mut projection,
                    &mut columns,
                    normalize_identifier(alias),
                    bind_expression(expr, &scope)?,
                );
                continue;
            }
            other => {
                return Err(unsupported(format!(
                    "unsupported SELECT projection: {other}"
                )));
            }
        };
        let before = projection.len();
        for relation in &scope.relations {
            if wildcard.as_ref().is_some_and(|name| *name != relation.name) {
                continue;
            }
            for column in &relation.columns {
                if wildcard.is_none() && relation.merged.contains(&column.ordinal) {
                    continue;
                }
                push_output(
                    &mut projection,
                    &mut columns,
                    column.name.clone(),
                    BoundExpr::column(column.clone()),
                );
            }
        }
        if projection.len() == before {
            return Err(Error::SchemaMismatch(format!(
                "{item} matches no table in FROM"
            )));
        }
    }

    let mut keys = Vec::new();
    match &select.group_by {
        GroupByExpr::Expressions(expressions, modifiers) if modifiers.is_empty() => {
            for expression in expressions {
                let ordinal = match expression {
                    Expr::Identifier(name)
                        if scope.find(None, &normalize_identifier(name))?.is_some() =>
                    {
                        None
                    }
                    other => output_ordinal(other, &columns)?,
                };
                let key = match ordinal {
                    Some(ordinal) => projection[ordinal].clone(),
                    None => bind_expression(expression, &scope)?,
                };
                if key.any(&|node| matches!(node.kind, BoundExprKind::Aggregate(_))) {
                    return Err(Error::InvalidArgument(
                        "GROUP BY cannot contain aggregate functions".to_string(),
                    ));
                }
                if !keys.contains(&key) {
                    keys.push(key);
                }
            }
        }
        _ => {
            return Err(unsupported(
                "GROUP BY ALL, ROLLUP, and CUBE are not supported yet",
            ));
        }
    }

    let mut having = select
        .having
        .as_ref()
        .map(|having| bind_boolean_filter(having, &scope))
        .transpose()?;

    let distinct = select.distinct.is_some();
    let mut sort_keys = Vec::new();
    for key in order_by {
        let ordinal = match output_ordinal(&key.expr, &columns)? {
            Some(ordinal) => ordinal,
            None => {
                let expression = bind_expression(&key.expr, &scope)?;
                match projection.iter().position(|output| *output == expression) {
                    Some(ordinal) => ordinal,
                    None if distinct => {
                        return Err(Error::InvalidArgument(
                            "with SELECT DISTINCT, ORDER BY expressions must be in the select list"
                                .to_string(),
                        ));
                    }
                    None => {
                        projection.push(expression);
                        projection.len() - 1
                    }
                }
            }
        };
        sort_keys.push(sort_key(key, ordinal));
    }

    let aggregates = scope.aggregates.take().unwrap_or_default();
    let grouping = if keys.is_empty() && aggregates.is_empty() && having.is_none() {
        None
    } else {
        for expression in projection.iter_mut().chain(&mut having) {
            regroup(expression, &mut keys, aggregates.len(), &scope)?;
        }
        Some(BoundGrouping { keys, aggregates })
    };

    let width = scope.width();
    let (relations, filter) = place_conjuncts(items, where_conjuncts, on_conjuncts, &scope);
    Ok(BoundQuery {
        body: QueryBody::Select(Box::new(SelectBody {
            relations,
            width,
            filter,
            grouping,
            having,
            projection,
            distinct,
        })),
        columns,
        order_by: sort_keys,
        limit: None,
        offset: 0,
        correlated: scope.correlated.get(),
    })
}

fn push_output(
    projection: &mut Vec<BoundExpr>,
    columns: &mut Vec<QueryColumn>,
    name: String,
    expression: BoundExpr,
) {
    columns.push(QueryColumn {
        name,
        data_type: expression.data_type,
        nullable: expression.nullable,
    });
    projection.push(expression);
}

fn output_name(expression: &Expr) -> String {
    match expression {
        Expr::Identifier(name) => normalize_identifier(name),
        Expr::CompoundIdentifier(parts) => {
            parts.last().map_or_else(String::new, normalize_identifier)
        }
        Expr::Function(function) => function.name.to_string().to_lowercase(),
        Expr::Nested(inner) | Expr::Cast { expr: inner, .. } => output_name(inner),
        Expr::Case { .. } => "case".to_string(),
        Expr::Exists { .. } => "exists".to_string(),
        _ => "?column?".to_string(),
    }
}

fn regroup(
    expression: &mut BoundExpr,
    keys: &mut Vec<BoundExpr>,
    aggregates: usize,
    scope: &Scope,
) -> Result<()> {
    let key_ordinal = |keys: &mut Vec<BoundExpr>, node: &BoundExpr| -> Result<Option<usize>> {
        if let Some(index) = keys.iter().position(|key| key == node) {
            return Ok(Some(aggregates + index));
        }
        let BoundExprKind::Column(column) = &node.kind else {
            return Ok(None);
        };
        let primary_key = &scope.relations[scope.relation_of(column.ordinal)].primary_key;
        let determined = !primary_key.is_empty()
            && primary_key.iter().all(|ordinal| {
                keys.iter().any(|key| {
                    matches!(&key.kind, BoundExprKind::Column(key) if key.ordinal == *ordinal)
                })
            });
        if !determined {
            return Err(Error::InvalidArgument(format!(
                "column {} must appear in GROUP BY or be used in an aggregate function",
                column.name
            )));
        }
        keys.push(node.clone());
        Ok(Some(aggregates + keys.len() - 1))
    };
    let grouped = |node: &BoundExpr, ordinal: usize| {
        let name = match &node.kind {
            BoundExprKind::Column(column) | BoundExprKind::Outer(column) => column.name.clone(),
            _ => String::new(),
        };
        synthetic_column(name, ordinal, node.data_type, node.nullable)
    };

    if let BoundExprKind::Aggregate(index) = expression.kind {
        expression.kind = BoundExprKind::Column(grouped(expression, index));
        return Ok(());
    }
    if let Some(ordinal) = key_ordinal(keys, expression)? {
        expression.kind = BoundExprKind::Column(grouped(expression, ordinal));
        return Ok(());
    }
    if let BoundExprKind::Subquery { query, .. } = &mut expression.kind {
        let mut outcome = Ok(());
        query.visit_outer(&mut |node| {
            let BoundExprKind::Outer(column) = &node.kind else {
                return;
            };
            match key_ordinal(keys, &BoundExpr::column(column.clone())) {
                Ok(Some(ordinal)) => node.kind = BoundExprKind::Outer(grouped(node, ordinal)),
                Ok(None) => {}
                Err(error) => outcome = Err(error),
            }
        });
        outcome?;
    }
    for child in expression.children_mut() {
        regroup(child, keys, aggregates, scope)?;
    }
    Ok(())
}

fn equality(expression: &BoundExpr) -> Option<(&BoundExpr, &BoundExpr)> {
    match &expression.kind {
        BoundExprKind::Binary {
            left,
            operator: BoundBinaryOperator::Equal,
            right,
        } => Some((left, right)),
        _ => None,
    }
}

fn is_column(expression: &BoundExpr, ordinal: usize) -> bool {
    matches!(&expression.kind, BoundExprKind::Column(column) if column.ordinal == ordinal)
}

fn access_cost(
    relation: usize,
    placed: &[usize],
    conjuncts: &[(BTreeSet<usize>, BoundExpr)],
    scope: &Scope,
) -> usize {
    let known = |expression: &BoundExpr| {
        scope
            .references(expression)
            .iter()
            .all(|other| placed.contains(other))
    };
    let usable = || {
        conjuncts.iter().filter(|(references, conjunct)| {
            references.contains(&relation)
                && !conjunct.has_correlated_subquery()
                && references
                    .iter()
                    .all(|r| *r == relation || placed.contains(r))
        })
    };
    let equal = |ordinal: usize| {
        usable().any(|(_, conjunct)| {
            equality(conjunct).is_some_and(|(left, right)| {
                (is_column(left, ordinal) && known(right))
                    || (is_column(right, ordinal) && known(left))
            })
        })
    };
    let primary_key = &scope.relations[relation].primary_key;
    let leading = |ordinal: &usize| {
        usable().any(|(references, conjunct)| {
            references.len() == 1
                && conjunct
                    .children()
                    .first()
                    .is_some_and(|c| is_column(c, *ordinal))
                && !matches!(conjunct.kind, BoundExprKind::IsNull { .. })
        })
    };
    if !primary_key.is_empty() && primary_key.iter().all(|ordinal| equal(*ordinal)) {
        0
    } else if primary_key
        .first()
        .is_some_and(|ordinal| equal(*ordinal) || leading(ordinal))
    {
        1
    } else if usable().any(|(references, _)| references.len() > 1) {
        2
    } else if usable().next().is_some() {
        3
    } else {
        4
    }
}

fn place_conjuncts(
    items: Vec<FromItem>,
    where_conjuncts: Vec<BoundExpr>,
    on_conjuncts: Vec<(usize, BoundExpr)>,
    scope: &Scope,
) -> (Vec<BoundRelation>, Option<BoundExpr>) {
    let preserves_right = |item: &FromItem| matches!(item.join, JoinKind::Right | JoinKind::Full);
    let last_preserving = items.iter().rposition(preserves_right);
    let mut free = where_conjuncts;
    let mut fixed = Vec::new();
    for (index, conjunct) in on_conjuncts {
        if items[index].join == JoinKind::Inner && last_preserving.is_none_or(|last| last <= index)
        {
            free.push(conjunct);
        } else {
            fixed.push((index, conjunct));
        }
    }
    let free = free
        .into_iter()
        .map(|conjunct| (scope.references(&conjunct), conjunct))
        .collect::<Vec<_>>();

    let reorderable = items
        .iter()
        .position(|item| item.join != JoinKind::Inner)
        .unwrap_or(items.len())
        * usize::from(last_preserving.is_none());
    let mut order = Vec::with_capacity(items.len());
    while order.len() < reorderable {
        let next = (0..reorderable)
            .filter(|relation| !order.contains(relation))
            .min_by_key(|relation| access_cost(*relation, &order, &free, scope))
            .expect("an unplaced relation remains");
        order.push(next);
    }
    order.extend(reorderable..items.len());

    let position = |relation: usize| order.iter().position(|r| *r == relation).unwrap_or(0);
    let offsets = scope
        .relations
        .iter()
        .scan(0, |end, relation| {
            let start = *end;
            *end += relation.columns.len();
            Some(start)
        })
        .collect::<Vec<_>>();
    let null_extended = |relation: usize| {
        items[relation].join == JoinKind::Left
            || items[relation].join == JoinKind::Full
            || last_preserving.is_some_and(|last| relation < last)
    };
    let local = |mut expression: BoundExpr, relation: usize| {
        expression.visit_mut(&mut |node| {
            if let BoundExprKind::Column(column) = &mut node.kind {
                column.ordinal -= offsets[relation];
            }
        });
        expression
    };

    let mut pushed = items.iter().map(|_| Vec::new()).collect::<Vec<_>>();
    let mut joined = items.iter().map(|_| Vec::new()).collect::<Vec<_>>();
    let mut remaining = Vec::new();
    for (references, conjunct) in free {
        let last = references.iter().copied().max_by_key(|r| position(*r));
        let correlated = conjunct.has_correlated_subquery();
        match last {
            Some(last) if !correlated && references.len() == 1 && !null_extended(last) => {
                pushed[last].push(local(conjunct, last));
            }
            Some(last)
                if !correlated
                    && position(last) > 0
                    && items[last].join == JoinKind::Inner
                    && last_preserving.is_none_or(|preserving| preserving < last) =>
            {
                joined[last].push((references, conjunct));
            }
            _ => remaining.push(conjunct),
        }
    }
    for (index, conjunct) in fixed {
        let references = scope.references(&conjunct);
        if items[index].join == JoinKind::Left && references.iter().eq([&index]) {
            pushed[index].push(local(conjunct, index));
        } else {
            joined[index].push((references, conjunct));
        }
    }

    let mut relations = items
        .into_iter()
        .zip(pushed)
        .zip(joined)
        .enumerate()
        .map(|(index, ((item, pushed), joined))| {
            let mut keys = Vec::new();
            let mut on = Vec::new();
            for (_, conjunct) in joined {
                let sides = equality(&conjunct).and_then(|(left, right)| {
                    let own = |e: &BoundExpr| scope.references(e).iter().eq([&index]);
                    let other = |e: &BoundExpr| {
                        let references = scope.references(e);
                        !references.is_empty() && !references.contains(&index)
                    };
                    if other(left) && own(right) {
                        Some((left.clone(), local(right.clone(), index)))
                    } else if own(left) && other(right) {
                        Some((right.clone(), local(left.clone(), index)))
                    } else {
                        None
                    }
                });
                match sides {
                    Some(sides) => keys.push(sides),
                    None => on.push(conjunct),
                }
            }
            Some(BoundRelation {
                source: item.source,
                offset: offsets[index],
                width: scope.relations[index].columns.len(),
                filter: BoundExpr::all(pushed),
                join: item.join,
                keys,
                on: BoundExpr::all(on),
            })
        })
        .collect::<Vec<_>>();
    let ordered = order
        .iter()
        .filter_map(|index| relations[*index].take())
        .collect();
    (ordered, BoundExpr::all(remaining))
}

fn unify(types: impl IntoIterator<Item = ExpressionType>) -> Result<ExpressionType> {
    let mut found = ExpressionType::Null;
    for data_type in types {
        if found == ExpressionType::Null {
            found = data_type;
        } else if data_type != ExpressionType::Null && data_type != found {
            return Err(Error::SchemaMismatch(format!(
                "values must have one type, found {found} and {data_type}"
            )));
        }
    }
    Ok(found)
}

fn negate(expression: BoundExpr, negated: bool) -> BoundExpr {
    if !negated {
        return expression;
    }
    let nullable = expression.nullable;
    BoundExpr::new(
        BoundExprKind::Unary {
            operator: BoundUnaryOperator::Not,
            expression: Box::new(expression),
        },
        ExpressionType::Bool,
        nullable,
    )
}

fn call(function: ScalarFunction, arguments: Vec<BoundExpr>) -> Result<BoundExpr> {
    use ExpressionType::{Bool, Int, Text};
    use ScalarFunction as F;

    let any_nullable = arguments.iter().any(|argument| argument.nullable);
    let same = || unify(arguments.iter().map(|argument| argument.data_type));
    let (expected, data_type, nullable): (&[&[ExpressionType]], _, _) = match function {
        F::Lower | F::Upper | F::Trim => (&[&[Text]], Text, any_nullable),
        F::Length => (&[&[Text]], Int, any_nullable),
        F::Abs => (&[&[Int]], Int, any_nullable),
        F::Substring => (&[&[Text, Int], &[Text, Int, Int]], Text, any_nullable),
        F::Replace => (&[&[Text, Text, Text]], Text, any_nullable),
        F::Like | F::ILike => (&[&[Text, Text]], Bool, any_nullable),
        F::Concat => (&[], Text, false),
        F::Append => (&[], Text, any_nullable),
        F::Coalesce => (&[], same()?, arguments.iter().all(|a| a.nullable)),
        F::Greatest | F::Least => (&[], same()?, arguments.iter().all(|a| a.nullable)),
        F::NullIf => (&[], same()?, true),
        F::NotDistinct => {
            same()?;
            (&[], Bool, false)
        }
        F::Cast(target) => (&[], target.into(), any_nullable),
    };
    let matches = |types: &&[ExpressionType]| {
        types.len() == arguments.len()
            && types.iter().zip(&arguments).all(|(expected, argument)| {
                argument.data_type == *expected || argument.data_type == ExpressionType::Null
            })
    };
    let count_ok = match function {
        F::NullIf | F::NotDistinct => arguments.len() == 2,
        _ => !arguments.is_empty(),
    };
    if !count_ok || (!expected.is_empty() && !expected.iter().any(matches)) {
        return Err(Error::SchemaMismatch(format!(
            "{function:?} does not accept these arguments"
        )));
    }
    Ok(BoundExpr::new(
        BoundExprKind::Function {
            function,
            arguments,
        },
        data_type,
        nullable,
    ))
}

fn bind_subquery(query: &Query, scope: &Scope) -> Result<BoundQuery> {
    bind_query(query, scope.catalog, scope.ctes, Some(scope))
}

fn require_one_column(query: &BoundQuery) -> Result<&QueryColumn> {
    match query.columns.as_slice() {
        [column] => Ok(column),
        columns => Err(Error::SchemaMismatch(format!(
            "a subquery used as a value must return one column, found {}",
            columns.len()
        ))),
    }
}

fn subquery(kind: SubqueryKind, query: BoundQuery, data_type: ExpressionType) -> BoundExpr {
    let nullable = !matches!(kind, SubqueryKind::Exists);
    BoundExpr::new(
        BoundExprKind::Subquery {
            kind,
            query: Box::new(query),
        },
        data_type,
        nullable,
    )
}

fn decorrelate_exists(query: &BoundQuery, scope: &Scope) -> Option<BoundExpr> {
    let mut query = query.clone();
    let mut outer_references = 0;
    query.visit_outer(&mut |_| outer_references += 1);
    let QueryBody::Select(body) = &mut query.body else {
        return None;
    };
    if outer_references != 1
        || body.grouping.is_some()
        || query.limit.is_some()
        || query.offset != 0
    {
        return None;
    }
    let (outer, inner) = body.relations.iter_mut().find_map(|relation| {
        let mut conjuncts = Vec::new();
        if relation.join != JoinKind::Inner {
            return None;
        }
        relation.filter.clone()?.conjuncts(&mut conjuncts);
        let found = conjuncts.iter().enumerate().find_map(|(index, conjunct)| {
            let (left, right) = equality(conjunct)?;
            let (outer, inner) = match (&left.kind, &right.kind) {
                (BoundExprKind::Outer(outer), BoundExprKind::Column(inner))
                | (BoundExprKind::Column(inner), BoundExprKind::Outer(outer)) => (outer, inner),
                _ => return None,
            };
            Some((index, outer.clone(), inner.clone()))
        });
        let (index, outer, mut inner) = found?;
        if let RelationSource::Table(table) = &relation.source
            && scope
                .catalog
                .table_by_id(table.table_id)?
                .primary_key_column_ids
                .first()
                == Some(&inner.column_id)
        {
            return None;
        }
        conjuncts.remove(index);
        relation.filter = BoundExpr::all(conjuncts);
        inner.ordinal += relation.offset;
        Some((outer, inner))
    })?;
    query.columns = vec![QueryColumn {
        name: inner.name.clone(),
        data_type: inner.data_type.into(),
        nullable: inner.nullable,
    }];
    body.projection = vec![BoundExpr::column(inner)];
    query.order_by.clear();
    query.correlated = false;
    let contained = subquery(
        SubqueryKind::In(Box::new(BoundExpr::column(outer))),
        query,
        ExpressionType::Bool,
    );
    call(
        ScalarFunction::NotDistinct,
        vec![contained, BoundExpr::literal(Value::Bool(true))],
    )
    .ok()
}

pub(crate) fn bind_extended_expression(expression: &Expr, scope: &Scope) -> Result<BoundExpr> {
    let bind = |expression: &Expr| bind_expression(expression, scope);
    let truth = |inner: &Expr, value: bool, negated: bool| -> Result<BoundExpr> {
        let test = vec![bind(inner)?, BoundExpr::literal(Value::Bool(value))];
        Ok(negate(call(ScalarFunction::NotDistinct, test)?, negated))
    };
    match expression {
        Expr::IsTrue(inner) => truth(inner, true, false),
        Expr::IsNotTrue(inner) => truth(inner, true, true),
        Expr::IsFalse(inner) => truth(inner, false, false),
        Expr::IsNotFalse(inner) => truth(inner, false, true),
        Expr::IsNotDistinctFrom(left, right) => {
            call(ScalarFunction::NotDistinct, vec![bind(left)?, bind(right)?])
        }
        Expr::IsDistinctFrom(left, right) => Ok(negate(
            call(ScalarFunction::NotDistinct, vec![bind(left)?, bind(right)?])?,
            true,
        )),
        Expr::Between {
            expr,
            negated,
            low,
            high,
        } => {
            let value = bind(expr)?;
            let low = bind_binary(value.clone(), &BinaryOperator::GtEq, bind(low)?)?;
            let high = bind_binary(value, &BinaryOperator::LtEq, bind(high)?)?;
            Ok(negate(low.binary(BoundBinaryOperator::And, high), *negated))
        }
        Expr::InList {
            expr,
            list,
            negated,
        } => {
            let value = bind(expr)?;
            let list = list.iter().map(bind).collect::<Result<Vec<_>>>()?;
            unify(std::iter::once(&value).chain(&list).map(|e| e.data_type))?;
            let nullable = value.nullable || list.iter().any(|item| item.nullable);
            let contained = BoundExpr::new(
                BoundExprKind::InList {
                    expression: Box::new(value),
                    list,
                },
                ExpressionType::Bool,
                nullable,
            );
            Ok(negate(contained, *negated))
        }
        Expr::InSubquery {
            expr,
            subquery: query,
            negated,
        } => {
            let value = bind(expr)?;
            let query = bind_subquery(query, scope)?;
            unify([value.data_type, require_one_column(&query)?.data_type])?;
            let kind = SubqueryKind::In(Box::new(value));
            Ok(negate(
                subquery(kind, query, ExpressionType::Bool),
                *negated,
            ))
        }
        Expr::Exists {
            subquery: query,
            negated,
        } => {
            let query = bind_subquery(query, scope)?;
            let exists = decorrelate_exists(&query, scope)
                .unwrap_or_else(|| subquery(SubqueryKind::Exists, query, ExpressionType::Bool));
            Ok(negate(exists, *negated))
        }
        Expr::Subquery(query) => {
            let query = bind_subquery(query, scope)?;
            let data_type = require_one_column(&query)?.data_type;
            Ok(subquery(SubqueryKind::Scalar, query, data_type))
        }
        Expr::Like {
            negated,
            any: false,
            expr,
            pattern,
            escape_char: None,
        } => Ok(negate(
            call(ScalarFunction::Like, vec![bind(expr)?, bind(pattern)?])?,
            *negated,
        )),
        Expr::ILike {
            negated,
            any: false,
            expr,
            pattern,
            escape_char: None,
        } => Ok(negate(
            call(ScalarFunction::ILike, vec![bind(expr)?, bind(pattern)?])?,
            *negated,
        )),
        Expr::BinaryOp {
            left,
            op: BinaryOperator::StringConcat,
            right,
        } => call(ScalarFunction::Append, vec![bind(left)?, bind(right)?]),
        Expr::Case {
            operand,
            conditions,
            results,
            else_result,
        } => {
            let operand = operand.as_deref().map(bind).transpose()?;
            let mut branches = Vec::with_capacity(conditions.len());
            for (condition, result) in conditions.iter().zip(results) {
                let condition = match &operand {
                    Some(operand) => {
                        bind_binary(operand.clone(), &BinaryOperator::Eq, bind(condition)?)?
                    }
                    None => bind_boolean_filter(condition, scope)?,
                };
                branches.push((condition, bind(result)?));
            }
            let otherwise = else_result.as_deref().map(bind).transpose()?;
            let results = || branches.iter().map(|(_, result)| result).chain(&otherwise);
            let data_type = unify(results().map(|result| result.data_type))?;
            let nullable = otherwise.is_none() || results().any(|result| result.nullable);
            Ok(BoundExpr::new(
                BoundExprKind::Case {
                    branches,
                    otherwise: otherwise.map(Box::new),
                },
                data_type,
                nullable,
            ))
        }
        Expr::Cast {
            kind: CastKind::Cast | CastKind::DoubleColon,
            expr,
            data_type,
            format: None,
        } => call(
            ScalarFunction::Cast(analyze_data_type(data_type)?),
            vec![bind(expr)?],
        ),
        Expr::Substring {
            expr,
            substring_from,
            substring_for,
            ..
        } => {
            let from = match substring_from {
                Some(from) => bind(from)?,
                None => BoundExpr::literal(Value::Int(1)),
            };
            let mut arguments = vec![bind(expr)?, from];
            if let Some(length) = substring_for {
                arguments.push(bind(length)?);
            }
            call(ScalarFunction::Substring, arguments)
        }
        Expr::Trim {
            expr,
            trim_where: None,
            trim_what: None,
            trim_characters: None,
        } => call(ScalarFunction::Trim, vec![bind(expr)?]),
        Expr::Function(function) => bind_function(function, scope),
        other => Err(unsupported(format!("unsupported expression: {other}"))),
    }
}

fn bind_function(function: &Function, scope: &Scope) -> Result<BoundExpr> {
    let name = simple_name(&function.name)?;
    let FunctionArguments::List(list) = &function.args else {
        return Err(unsupported(format!("unsupported function: {function}")));
    };
    if function.over.is_some() {
        return Err(unsupported("window functions are not supported yet"));
    }
    if function.uses_odbc_syntax
        || function.filter.is_some()
        || !matches!(function.parameters, FunctionArguments::None)
        || function.null_treatment.is_some()
        || !function.within_group.is_empty()
        || !list.clauses.is_empty()
    {
        return Err(unsupported(format!(
            "unsupported function call: {function}"
        )));
    }

    let aggregate = match name.as_str() {
        "count" => Some(AggregateFunction::Count),
        "sum" => Some(AggregateFunction::Sum),
        "avg" => Some(AggregateFunction::Avg),
        "min" => Some(AggregateFunction::Min),
        "max" => Some(AggregateFunction::Max),
        _ => None,
    };
    let distinct = matches!(list.duplicate_treatment, Some(DuplicateTreatment::Distinct));
    let star = matches!(
        list.args.as_slice(),
        [FunctionArg::Unnamed(FunctionArgExpr::Wildcard)]
    );
    let arguments = |scope: &Scope| {
        list.args
            .iter()
            .map(|argument| match argument {
                FunctionArg::Unnamed(FunctionArgExpr::Expr(expression)) => {
                    bind_expression(expression, scope)
                }
                _ => Err(unsupported(format!("unsupported argument in {function}"))),
            })
            .collect::<Result<Vec<_>>>()
    };

    if let Some(kind) = aggregate {
        let mut aggregates = scope.aggregates.take().ok_or_else(|| {
            Error::InvalidArgument(format!("aggregate function {name} is not allowed here"))
        })?;
        let mut arguments = if star && kind == AggregateFunction::Count && !distinct {
            Vec::new()
        } else {
            let arguments = arguments(scope)?;
            if arguments.len() != 1 {
                return Err(Error::SchemaMismatch(format!("{name} takes one argument")));
            }
            arguments
        };
        let argument = arguments.pop();
        let data_type = match (kind, &argument) {
            (AggregateFunction::Min | AggregateFunction::Max, Some(argument)) => argument.data_type,
            (AggregateFunction::Sum | AggregateFunction::Avg, Some(argument))
                if !matches!(
                    argument.data_type,
                    ExpressionType::Int | ExpressionType::Null
                ) =>
            {
                return Err(Error::SchemaMismatch(format!(
                    "{name} requires INT, found {}",
                    argument.data_type
                )));
            }
            _ => ExpressionType::Int,
        };
        let bound = BoundAggregate {
            function: kind,
            argument,
            distinct,
        };
        let index = aggregates
            .iter()
            .position(|existing| *existing == bound)
            .unwrap_or_else(|| {
                aggregates.push(bound);
                aggregates.len() - 1
            });
        *scope.aggregates.borrow_mut() = Some(aggregates);
        return Ok(BoundExpr::new(
            BoundExprKind::Aggregate(index),
            data_type,
            kind != AggregateFunction::Count,
        ));
    }

    if distinct {
        return Err(unsupported(format!("{name} is not an aggregate function")));
    }
    let scalar = match name.as_str() {
        "lower" => ScalarFunction::Lower,
        "upper" => ScalarFunction::Upper,
        "length" | "char_length" => ScalarFunction::Length,
        "abs" => ScalarFunction::Abs,
        "concat" => ScalarFunction::Concat,
        "coalesce" => ScalarFunction::Coalesce,
        "nullif" => ScalarFunction::NullIf,
        "greatest" => ScalarFunction::Greatest,
        "least" => ScalarFunction::Least,
        "substr" => ScalarFunction::Substring,
        "replace" => ScalarFunction::Replace,
        _ => return Err(unsupported(format!("unknown function: {name}"))),
    };
    call(scalar, arguments(scope)?)
}
