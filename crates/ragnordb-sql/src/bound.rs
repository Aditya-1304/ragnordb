//! fully resolved SQL statements and expressions.
//!
//! These types are entirely owned by RagnorDB. They deliberately expose no
//! `sqlparser` AST values, identifiers, values, or operators.

use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};

use ragnordb_catalog::ColumnSchema;
use ragnordb_common::catalog_codec::{DataType, TableDefinition};
use ragnordb_common::codec::Value;
use ragnordb_common::ids::{ColumnId, TableId};

/// bound immutable table identity
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BoundTableRef {
    pub table_id: TableId,
    pub name: String,
    pub schema_version: u64,
}

/// Bound column identity and row layout position
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BoundColumnRef {
    pub table_id: TableId,
    pub column_id: ColumnId,
    pub ordinal: usize,
    pub name: String,
    pub data_type: DataType,
    pub nullable: bool,
}

/// Result type of a bound scalar expression
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExpressionType {
    Int,
    Text,
    Bool,
    Decimal,
    Null,
}

impl std::fmt::Display for ExpressionType {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::Int => "INT",
            Self::Text => "TEXT",
            Self::Bool => "BOOL",
            Self::Decimal => "DECIMAL",
            Self::Null => "NULL",
        })
    }
}

/// Supported bound unary operators
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BoundUnaryOperator {
    Positive,
    Negative,
    Not,
}

/// Supported bound binary operators
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BoundBinaryOperator {
    Add,
    Subtract,
    Multiply,
    Divide,
    Modulo,

    Equal,
    NotEqual,
    GreaterThan,
    GreaterThanOrEqual,
    LessThan,
    LessThanOrEqual,

    And,
    Or,
}

/// Fully bound and typed scalar expression
#[derive(Debug, Clone, PartialEq)]
pub struct BoundExpr {
    pub kind: BoundExprKind,
    pub data_type: ExpressionType,

    /// Whether evaluation may produce SQL NULL.
    pub nullable: bool,
}

/// Bound scalar expression kind
#[derive(Debug, Clone, PartialEq)]
pub enum BoundExprKind {
    Column(BoundColumnRef),
    Literal(Value),

    Unary {
        operator: BoundUnaryOperator,
        expression: Box<BoundExpr>,
    },

    Binary {
        left: Box<BoundExpr>,
        operator: BoundBinaryOperator,
        right: Box<BoundExpr>,
    },

    IsNull {
        expression: Box<BoundExpr>,
        negated: bool,
    },

    InList {
        expression: Box<BoundExpr>,
        list: Vec<BoundExpr>,
    },

    InSet {
        expression: Box<BoundExpr>,
        values: Arc<HashSet<Value>>,
    },

    Case {
        branches: Vec<(BoundExpr, BoundExpr)>,
        otherwise: Option<Box<BoundExpr>>,
    },

    Function {
        function: ScalarFunction,
        arguments: Vec<BoundExpr>,
    },

    Outer(BoundColumnRef),

    Aggregate(usize),

    Window(usize),

    Keyed {
        kind: SubqueryKind,
        keys: Vec<BoundExpr>,
        table: Arc<KeyedRows>,
    },

    Subquery {
        kind: SubqueryKind,
        query: Box<BoundQuery>,
    },
}

pub const ANY_DECIMAL: DataType = DataType::Decimal {
    precision: 0,
    scale: 0,
};

#[derive(Debug, Clone, Default, PartialEq)]
pub struct KeyedValues {
    pub values: HashSet<Value>,
    pub rows: usize,
}

#[derive(Debug, Clone, PartialEq)]
pub struct KeyedRows {
    pub groups: HashMap<Vec<Value>, KeyedValues>,
    pub missing: KeyedValues,
}

#[derive(Debug, Clone, PartialEq)]
pub enum SubqueryKind {
    Scalar,
    Exists,
    In(Box<BoundExpr>),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScalarFunction {
    Lower,
    Upper,
    Length,
    Abs,
    Concat,
    Append,
    Coalesce,
    NullIf,
    Greatest,
    Least,
    Substring,
    Trim,
    Replace,
    Like,
    ILike,
    Round,
    Floor,
    Ceil,
    NotDistinct,
    Cast(DataType),
}

impl BoundExpr {
    pub fn new(kind: BoundExprKind, data_type: ExpressionType, nullable: bool) -> Self {
        Self {
            kind,
            data_type,
            nullable,
        }
    }

    pub fn literal(value: Value) -> Self {
        let data_type = match value {
            Value::Int(_) => ExpressionType::Int,
            Value::Text(_) => ExpressionType::Text,
            Value::Bool(_) => ExpressionType::Bool,
            Value::Decimal(_) => ExpressionType::Decimal,
            Value::Null => ExpressionType::Null,
        };
        let nullable = value == Value::Null;
        Self::new(BoundExprKind::Literal(value), data_type, nullable)
    }

    pub fn column(column: BoundColumnRef) -> Self {
        let (data_type, nullable) = (column.data_type.into(), column.nullable);
        Self::new(BoundExprKind::Column(column), data_type, nullable)
    }

    pub fn binary(self, operator: BoundBinaryOperator, right: Self) -> Self {
        let nullable = self.nullable || right.nullable;
        Self::new(
            BoundExprKind::Binary {
                left: Box::new(self),
                operator,
                right: Box::new(right),
            },
            ExpressionType::Bool,
            nullable,
        )
    }

    pub fn all(conjuncts: impl IntoIterator<Item = Self>) -> Option<Self> {
        conjuncts
            .into_iter()
            .reduce(|left, right| left.binary(BoundBinaryOperator::And, right))
    }

    pub fn conjuncts(self, into: &mut Vec<Self>) {
        match self.kind {
            BoundExprKind::Binary {
                left,
                operator: BoundBinaryOperator::And,
                right,
            } => {
                left.conjuncts(into);
                right.conjuncts(into);
            }
            _ => into.push(self),
        }
    }

    pub fn children(&self) -> Vec<&Self> {
        match &self.kind {
            BoundExprKind::Column(_)
            | BoundExprKind::Literal(_)
            | BoundExprKind::Outer(_)
            | BoundExprKind::Aggregate(_)
            | BoundExprKind::Window(_) => Vec::new(),
            BoundExprKind::Unary { expression, .. }
            | BoundExprKind::IsNull { expression, .. }
            | BoundExprKind::InSet { expression, .. } => vec![expression],
            BoundExprKind::Binary { left, right, .. } => vec![left, right],
            BoundExprKind::InList { expression, list } => {
                std::iter::once(&**expression).chain(list).collect()
            }
            BoundExprKind::Case {
                branches,
                otherwise,
            } => branches
                .iter()
                .flat_map(|(condition, result)| [condition, result])
                .chain(otherwise.as_deref())
                .collect(),
            BoundExprKind::Function { arguments, .. } => arguments.iter().collect(),
            BoundExprKind::Subquery { kind, .. } => match kind {
                SubqueryKind::In(expression) => vec![expression],
                _ => Vec::new(),
            },
            BoundExprKind::Keyed { kind, keys, .. } => match kind {
                SubqueryKind::In(expression) => {
                    std::iter::once(&**expression).chain(keys).collect()
                }
                _ => keys.iter().collect(),
            },
        }
    }

    pub fn children_mut(&mut self) -> Vec<&mut Self> {
        match &mut self.kind {
            BoundExprKind::Column(_)
            | BoundExprKind::Literal(_)
            | BoundExprKind::Outer(_)
            | BoundExprKind::Aggregate(_)
            | BoundExprKind::Window(_) => Vec::new(),
            BoundExprKind::Unary { expression, .. }
            | BoundExprKind::IsNull { expression, .. }
            | BoundExprKind::InSet { expression, .. } => vec![expression],
            BoundExprKind::Binary { left, right, .. } => vec![left, right],
            BoundExprKind::InList { expression, list } => {
                std::iter::once(&mut **expression).chain(list).collect()
            }
            BoundExprKind::Case {
                branches,
                otherwise,
            } => branches
                .iter_mut()
                .flat_map(|(condition, result)| [condition, result])
                .chain(otherwise.as_deref_mut())
                .collect(),
            BoundExprKind::Function { arguments, .. } => arguments.iter_mut().collect(),
            BoundExprKind::Subquery { kind, .. } => match kind {
                SubqueryKind::In(expression) => vec![expression],
                _ => Vec::new(),
            },
            BoundExprKind::Keyed { kind, keys, .. } => match kind {
                SubqueryKind::In(expression) => {
                    std::iter::once(&mut **expression).chain(keys).collect()
                }
                _ => keys.iter_mut().collect(),
            },
        }
    }

    pub fn any(&self, test: &dyn Fn(&Self) -> bool) -> bool {
        test(self) || self.children().into_iter().any(|child| child.any(test))
    }

    pub fn visit_mut(&mut self, visit: &mut dyn FnMut(&mut Self)) {
        visit(self);
        for child in self.children_mut() {
            child.visit_mut(visit);
        }
    }

    pub fn table_ids(&self, into: &mut Vec<TableId>) {
        if let BoundExprKind::Subquery { query, .. } = &self.kind {
            query.table_ids(into);
        }
        for child in self.children() {
            child.table_ids(into);
        }
    }

    pub fn has_subquery(&self) -> bool {
        self.any(&|node| matches!(node.kind, BoundExprKind::Subquery { .. }))
    }

    pub fn has_correlated_subquery(&self) -> bool {
        self.any(
            &|node| matches!(&node.kind, BoundExprKind::Subquery { query, .. } if query.correlated),
        )
    }
}

impl From<DataType> for ExpressionType {
    fn from(data_type: DataType) -> Self {
        match data_type {
            DataType::Int => Self::Int,
            DataType::Text => Self::Text,
            DataType::Bool => Self::Bool,
            DataType::Decimal { .. } => Self::Decimal,
        }
    }
}

impl From<ExpressionType> for DataType {
    fn from(data_type: ExpressionType) -> Self {
        match data_type {
            ExpressionType::Int => Self::Int,
            ExpressionType::Bool => Self::Bool,
            ExpressionType::Decimal => ANY_DECIMAL,
            ExpressionType::Text | ExpressionType::Null => Self::Text,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JoinKind {
    Inner,
    Left,
    Right,
    Full,
}

#[derive(Debug, Clone, PartialEq)]
pub enum RelationSource {
    Table(BoundTableRef),
    Derived(Box<BoundQuery>),
}

#[derive(Debug, Clone, PartialEq)]
pub struct BoundRelation {
    pub source: RelationSource,
    pub offset: usize,
    pub width: usize,
    pub filter: Option<BoundExpr>,
    pub join: JoinKind,
    pub keys: Vec<(BoundExpr, BoundExpr)>,
    pub on: Option<BoundExpr>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AggregateFunction {
    Count,
    Sum,
    Avg,
    Min,
    Max,
}

#[derive(Debug, Clone, PartialEq)]
pub struct BoundAggregate {
    pub function: AggregateFunction,
    pub argument: Option<BoundExpr>,
    pub distinct: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WindowFunction {
    RowNumber,
    Rank,
    DenseRank,
    Ntile,
    Lag,
    Lead,
    FirstValue,
    LastValue,
    Aggregate(AggregateFunction),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FrameBound {
    Unbounded,
    Offset(i64),
}

#[derive(Debug, Clone, PartialEq)]
pub struct WindowOrder {
    pub expression: BoundExpr,
    pub descending: bool,
    pub nulls_first: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct BoundWindow {
    pub function: WindowFunction,
    pub arguments: Vec<BoundExpr>,
    pub partition: Vec<BoundExpr>,
    pub order: Vec<WindowOrder>,
    pub by_row: bool,
    pub start: FrameBound,
    pub end: FrameBound,
}

impl BoundWindow {
    pub fn expressions_mut(&mut self) -> impl Iterator<Item = &mut BoundExpr> {
        self.arguments
            .iter_mut()
            .chain(&mut self.partition)
            .chain(self.order.iter_mut().map(|key| &mut key.expression))
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct BoundGrouping {
    pub keys: Vec<BoundExpr>,
    pub aggregates: Vec<BoundAggregate>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct SelectBody {
    pub relations: Vec<BoundRelation>,
    pub width: usize,
    pub filter: Option<BoundExpr>,
    pub grouping: Option<BoundGrouping>,
    pub having: Option<BoundExpr>,
    pub windows: Vec<BoundWindow>,
    pub projection: Vec<BoundExpr>,
    pub distinct: bool,
}

impl SelectBody {
    pub fn expressions_mut(&mut self) -> Vec<&mut BoundExpr> {
        let mut expressions = Vec::new();
        for relation in &mut self.relations {
            expressions.extend(&mut relation.filter);
            expressions.extend(&mut relation.on);
            for (left, right) in &mut relation.keys {
                expressions.extend([left, right]);
            }
        }
        expressions.extend(&mut self.filter);
        if let Some(grouping) = &mut self.grouping {
            expressions.extend(&mut grouping.keys);
            for aggregate in &mut grouping.aggregates {
                expressions.extend(&mut aggregate.argument);
            }
        }
        expressions.extend(&mut self.having);
        for window in &mut self.windows {
            expressions.extend(window.expressions_mut());
        }
        expressions.extend(&mut self.projection);
        expressions
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SetOperation {
    Union,
    Intersect,
    Except,
}

#[derive(Debug, Clone, PartialEq)]
pub enum QueryBody {
    Select(Box<SelectBody>),
    Set {
        operation: SetOperation,
        all: bool,
        left: Box<BoundQuery>,
        right: Box<BoundQuery>,
    },
    Recursive {
        id: usize,
        all: bool,
        base: Box<BoundQuery>,
        step: Box<BoundQuery>,
    },
    Working(usize),
}

#[derive(Debug, Clone, PartialEq)]
pub struct RowLock {
    pub table: BoundTableRef,
    pub start: usize,
    pub width: usize,
}

#[derive(Debug, Clone, PartialEq)]
pub struct SortKey {
    pub ordinal: usize,
    pub descending: bool,
    pub nulls_first: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct QueryColumn {
    pub name: String,
    pub data_type: ExpressionType,
    pub nullable: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct BoundQuery {
    pub body: QueryBody,
    pub columns: Vec<QueryColumn>,
    pub order_by: Vec<SortKey>,
    pub limit: Option<usize>,
    pub offset: usize,
    pub correlated: bool,
    pub locks: Vec<RowLock>,
}

impl BoundQuery {
    pub fn table_ids(&self, into: &mut Vec<TableId>) {
        match &self.body {
            QueryBody::Select(body) => {
                for relation in &body.relations {
                    match &relation.source {
                        RelationSource::Table(table) => into.push(table.table_id),
                        RelationSource::Derived(query) => query.table_ids(into),
                    }
                }
                for expression in body.clone().expressions_mut() {
                    expression.table_ids(into);
                }
            }
            QueryBody::Working(_) => {}
            QueryBody::Set { left, right, .. }
            | QueryBody::Recursive {
                base: left,
                step: right,
                ..
            } => {
                left.table_ids(into);
                right.table_ids(into);
            }
        }
    }

    pub fn visit_outer(&mut self, visit: &mut dyn FnMut(&mut BoundExpr)) {
        match &mut self.body {
            QueryBody::Select(body) => {
                for expression in body.expressions_mut() {
                    expression.visit_mut(&mut |node| {
                        if matches!(node.kind, BoundExprKind::Outer(_)) {
                            visit(node);
                        }
                    });
                }
            }
            QueryBody::Recursive { .. } | QueryBody::Working(_) => {}
            QueryBody::Set { left, right, .. } => {
                left.visit_outer(visit);
                right.visit_outer(visit);
            }
        }
    }
}

/// Validated CREATE TABLE definition before catalog publication
///
/// The catalog assigns `TableId`, schema version one, and local tablet count
/// one when the definition is published
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BoundCreateTable {
    pub table_name: String,
    pub columns: Vec<ColumnSchema>,
    pub primary_key_column_ids: Vec<ColumnId>,
    pub unique: Vec<(String, Vec<ColumnId>)>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BoundCreateIndex {
    pub name: String,
    pub table_id: TableId,
    pub column_ids: Vec<ColumnId>,
    pub unique: bool,
    pub if_not_exists: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConflictOn {
    Any,
    PrimaryKey,
    Index(TableId),
}

/// Fully bound INSERT statement.
#[derive(Debug, Clone, PartialEq)]
pub struct BoundInsert {
    pub table: BoundTableRef,
    pub target_columns: Vec<BoundColumnRef>,
    pub rows: Vec<Vec<Value>>,
    pub source: Option<Box<BoundQuery>>,
    pub on_conflict: Option<ConflictAction>,
    pub returning: Option<Returning>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Returning {
    pub projection: Vec<BoundExpr>,
    pub columns: Vec<QueryColumn>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ConflictAction {
    pub on: ConflictOn,
    pub assignments: Vec<BoundAssignment>,
    pub filter: Option<BoundExpr>,
}

/// Fully bound SELECT statement
///
/// Wildcards have already been expanded into concrete ordered columns
#[derive(Debug, Clone, PartialEq)]
pub struct BoundSelect {
    pub table: BoundTableRef,
    pub projection: Vec<BoundColumnRef>,
    pub filter: Option<BoundExpr>,
}

/// One fully bound UPDATE assignment
#[derive(Debug, Clone, PartialEq)]
pub struct BoundAssignment {
    pub column: BoundColumnRef,
    pub value: BoundExpr,
}

/// Fully bound UPDATE statement
#[derive(Debug, Clone, PartialEq)]
pub struct BoundUpdate {
    pub table: BoundTableRef,
    pub assignments: Vec<BoundAssignment>,
    pub filter: BoundExpr,
    pub returning: Option<Returning>,
}

/// Fully bound DELETE statement
#[derive(Debug, Clone, PartialEq)]
pub struct BoundDelete {
    pub table: BoundTableRef,
    pub filter: BoundExpr,
    pub returning: Option<Returning>,
}

/// Final output of semantic analysis and binding
#[derive(Debug, Clone, PartialEq)]
pub enum BoundStatement {
    CreateTable(BoundCreateTable),
    Insert(BoundInsert),
    Select(BoundSelect),
    Query(Box<BoundQuery>),
    Update(BoundUpdate),
    Delete(BoundDelete),
    Begin,
    Commit,
    Rollback,
    ShowTables,
    ShowTransactions,
    CreateIndex(BoundCreateIndex),
    DropIndex { name: String, if_exists: bool },
    DropTables(Vec<TableDefinition>),
    AlterTable(Option<TableDefinition>),
}
