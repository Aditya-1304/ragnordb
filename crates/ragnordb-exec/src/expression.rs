//! this file contains evaluation of fully bound scalar expressions.
//!
//! The analyzer has already resolved names and established expression types.
//! This module therefore evaluates only RagnorDB owned `BoundExpr` values and
//! never inspects parser AST nodes.
//!
//! SQL NULL behavior follows three-valued logic:
//!
//! - arithmetic involving NULL returns NULL,
//! - ordinary comparisons involving NULL return NULL,
//! - WHERE keeps only TRUE,
//! - FALSE AND NULL is FALSE,
//! - TRUE OR NULL is TRUE.

use std::{cmp::Ordering, collections::HashSet};

use ragnordb_common::{
    Error, Result,
    catalog_codec::DataType,
    codec::{Row, Value},
    decimal::{Decimal, MAX_DECIMAL_SCALE},
};
use ragnordb_sql::{
    BoundBinaryOperator, BoundExpr, BoundExprKind, BoundUnaryOperator, ScalarFunction, SubqueryKind,
};

/// Evaluate one bound expression against a complete stored row.
pub(crate) fn evaluate(expression: &BoundExpr, row: &Row) -> Result<Value> {
    match &expression.kind {
        BoundExprKind::Column(column) => row.values.get(column.ordinal).cloned().ok_or_else(|| {
            Error::CorruptData(format!(
                "row does not contain ordinal {} for column {}",
                column.ordinal, column.name
            ))
        }),

        BoundExprKind::Literal(value) => Ok(value.clone()),

        BoundExprKind::Unary {
            operator,
            expression,
        } => {
            let value = evaluate(expression, row)?;
            evaluate_unary(*operator, value)
        }

        BoundExprKind::Binary {
            left,
            operator,
            right,
        } => {
            let left = evaluate(left, row)?;
            let right = evaluate(right, row)?;

            evaluate_binary(*operator, left, right)
        }

        BoundExprKind::IsNull {
            expression,
            negated,
        } => {
            let is_null = matches!(evaluate(expression, row)?, Value::Null);

            Ok(Value::Bool(if *negated { !is_null } else { is_null }))
        }

        BoundExprKind::InList { expression, list } => {
            let value = evaluate(expression, row)?;
            if value == Value::Null {
                return Ok(Value::Null);
            }
            let mut has_null = false;
            for item in list {
                let item = evaluate(item, row)?;
                if item == value {
                    return Ok(Value::Bool(true));
                }
                has_null |= item == Value::Null;
            }
            Ok(if has_null {
                Value::Null
            } else {
                Value::Bool(false)
            })
        }

        BoundExprKind::InSet { expression, values } => {
            let value = evaluate(expression, row)?;
            Ok(contains(values, &value))
        }

        BoundExprKind::Case {
            branches,
            otherwise,
        } => {
            for (condition, result) in branches {
                if evaluate_filter(condition, row)? {
                    return evaluate(result, row);
                }
            }
            otherwise
                .as_ref()
                .map_or(Ok(Value::Null), |otherwise| evaluate(otherwise, row))
        }

        BoundExprKind::Function {
            function: ScalarFunction::Coalesce,
            arguments,
        } => {
            for argument in arguments {
                let value = evaluate(argument, row)?;
                if value != Value::Null {
                    return Ok(value);
                }
            }
            Ok(Value::Null)
        }

        BoundExprKind::Function {
            function,
            arguments,
        } => {
            let arguments = arguments
                .iter()
                .map(|argument| evaluate(argument, row))
                .collect::<Result<Vec<_>>>()?;
            evaluate_function(*function, arguments)
        }

        BoundExprKind::Keyed { kind, keys, table } => {
            let key = keys
                .iter()
                .map(|key| evaluate(key, row))
                .collect::<Result<Vec<_>>>()?;
            let found = table.groups.get(&key).unwrap_or(&table.missing);
            match kind {
                SubqueryKind::Exists => Ok(Value::Bool(found.rows > 0)),
                SubqueryKind::Scalar if found.rows > 1 => Err(Error::InvalidArgument(
                    "a subquery used as a value returned more than one row".to_string(),
                )),
                SubqueryKind::Scalar => {
                    Ok(found.values.iter().next().cloned().unwrap_or(Value::Null))
                }
                SubqueryKind::In(value) => {
                    let value = evaluate(value, row)?;
                    Ok(contains(&found.values, &value))
                }
            }
        }

        BoundExprKind::Outer(_)
        | BoundExprKind::Aggregate(_)
        | BoundExprKind::Window(_)
        | BoundExprKind::Subquery { .. } => Err(Error::SchemaMismatch(
            "an unresolved query expression reached the evaluator".to_string(),
        )),
    }
}

fn contains(values: &HashSet<Value>, value: &Value) -> Value {
    if values.is_empty() {
        Value::Bool(false)
    } else if value == &Value::Null {
        Value::Null
    } else if values.contains(value) {
        Value::Bool(true)
    } else if values.contains(&Value::Null) {
        Value::Null
    } else {
        Value::Bool(false)
    }
}

fn overflow(operation: &str) -> Error {
    Error::InvalidArgument(format!("numeric overflow while evaluating {operation}"))
}

fn evaluate_function(function: ScalarFunction, mut arguments: Vec<Value>) -> Result<Value> {
    use ScalarFunction as F;

    match function {
        F::Concat => {
            return Ok(Value::Text(arguments.iter().map(to_text).collect()));
        }
        F::Greatest | F::Least => {
            let present = arguments.into_iter().filter(|value| *value != Value::Null);
            let chosen = if function == F::Greatest {
                present.max()
            } else {
                present.min()
            };
            return Ok(chosen.unwrap_or(Value::Null));
        }
        F::NotDistinct => return Ok(Value::Bool(arguments[0] == arguments[1])),
        F::NullIf => {
            let equal = arguments[0] == arguments[1];
            return Ok(if equal {
                Value::Null
            } else {
                arguments.swap_remove(0)
            });
        }
        _ if arguments.contains(&Value::Null) => return Ok(Value::Null),
        _ => {}
    }
    let result = match (function, arguments.as_slice()) {
        (F::Append, values) => Value::Text(values.iter().map(to_text).collect()),
        (F::Lower, [Value::Text(text)]) => Value::Text(text.to_lowercase()),
        (F::Upper, [Value::Text(text)]) => Value::Text(text.to_uppercase()),
        (F::Trim, [Value::Text(text)]) => Value::Text(text.trim_matches(' ').to_string()),
        (F::Length, [Value::Text(text)]) => Value::Int(text.chars().count() as i64),
        (F::Abs, [Value::Int(value)]) => Value::Int(value.checked_abs().ok_or_else(|| {
            Error::InvalidArgument("integer overflow while evaluating ABS".to_string())
        })?),
        (F::Abs, [Value::Decimal(value)]) => {
            let negated = value.checked_neg().ok_or_else(|| overflow("ABS"))?;
            Value::Decimal(negated.max(*value))
        }
        (F::Round | F::Floor | F::Ceil, [Value::Int(value)]) => Value::Int(*value),
        (F::Round, [Value::Int(value), Value::Int(digits)]) if *digits >= 0 => Value::Int(*value),
        (F::Round, [Value::Decimal(value)]) => {
            Value::Decimal(value.round(0).ok_or_else(|| overflow("ROUND"))?)
        }
        (F::Round, [Value::Decimal(value), Value::Int(digits)]) if *digits >= 0 => Value::Decimal(
            value
                .round((*digits).min(i64::from(MAX_DECIMAL_SCALE)) as u8)
                .ok_or_else(|| overflow("ROUND"))?,
        ),
        (F::Round, _) => {
            return Err(Error::InvalidArgument(
                "ROUND requires a non-negative number of digits".to_string(),
            ));
        }
        (F::Floor, [Value::Decimal(value)]) => {
            Value::Decimal(value.floor().ok_or_else(|| overflow("FLOOR"))?)
        }
        (F::Ceil, [Value::Decimal(value)]) => Value::Decimal(
            value
                .checked_neg()
                .and_then(Decimal::floor)
                .and_then(Decimal::checked_neg)
                .ok_or_else(|| overflow("CEIL"))?,
        ),
        (F::Replace, [Value::Text(text), Value::Text(from), Value::Text(to)]) => {
            Value::Text(if from.is_empty() {
                text.clone()
            } else {
                text.replace(from.as_str(), to)
            })
        }
        (F::Substring, [Value::Text(text), Value::Int(start), length @ ..]) => {
            let end = match length {
                [Value::Int(length)] if *length < 0 => {
                    return Err(Error::InvalidArgument(
                        "SUBSTRING length cannot be negative".to_string(),
                    ));
                }
                [Value::Int(length)] => start.saturating_add(*length),
                _ => i64::MAX,
            };
            let start = (*start).max(1);
            Value::Text(
                text.chars()
                    .skip((start - 1) as usize)
                    .take(end.saturating_sub(start).max(0) as usize)
                    .collect(),
            )
        }
        (F::Like, [Value::Text(text), Value::Text(pattern)]) => {
            Value::Bool(matches_pattern(text, pattern))
        }
        (F::ILike, [Value::Text(text), Value::Text(pattern)]) => Value::Bool(matches_pattern(
            &text.to_lowercase(),
            &pattern.to_lowercase(),
        )),
        (F::Cast(target), [value]) => cast(value, target)?,
        _ => {
            return Err(Error::SchemaMismatch(format!(
                "{function:?} received unexpected argument types"
            )));
        }
    };
    Ok(result)
}

fn to_text(value: &Value) -> String {
    match value {
        Value::Int(value) => value.to_string(),
        Value::Text(value) => value.clone(),
        Value::Bool(value) => value.to_string(),
        Value::Decimal(value) => value.to_string(),
        Value::Null => String::new(),
    }
}

pub(crate) fn fit_decimal(value: Decimal, target: DataType) -> Option<Value> {
    let value = match target {
        DataType::Decimal { precision: 0, .. } => value,
        DataType::Decimal { precision, scale } => value
            .round(scale)
            .filter(|value| value.fits(precision, scale))?,
        _ => return None,
    };
    Some(Value::Decimal(value))
}

fn cast(value: &Value, target: DataType) -> Result<Value> {
    let invalid = || {
        Error::InvalidArgument(format!(
            "cannot cast {} to {target:?}",
            match value {
                Value::Text(text) => format!("'{text}'"),
                other => to_text(other),
            }
        ))
    };
    Ok(match (value, target) {
        (value, DataType::Text) => Value::Text(to_text(value)),
        (Value::Int(value), DataType::Int) => Value::Int(*value),
        (Value::Bool(value), DataType::Int) => Value::Int(i64::from(*value)),
        (Value::Text(text), DataType::Int) => {
            Value::Int(text.trim().parse().map_err(|_| invalid())?)
        }
        (Value::Bool(value), DataType::Bool) => Value::Bool(*value),
        (Value::Int(value), DataType::Bool) => Value::Bool(*value != 0),
        (Value::Text(text), DataType::Bool) => match text.trim().to_lowercase().as_str() {
            "true" | "t" | "yes" | "on" | "1" => Value::Bool(true),
            "false" | "f" | "no" | "off" | "0" => Value::Bool(false),
            _ => return Err(invalid()),
        },
        (Value::Decimal(value), DataType::Int) => Value::Int(value.to_int().ok_or_else(invalid)?),
        (Value::Decimal(value), DataType::Bool) => Value::Bool(*value != Decimal::ZERO),
        (Value::Int(value), DataType::Decimal { .. }) => {
            fit_decimal((*value).into(), target).ok_or_else(invalid)?
        }
        (Value::Decimal(value), DataType::Decimal { .. }) => {
            fit_decimal(*value, target).ok_or_else(invalid)?
        }
        (Value::Text(text), DataType::Decimal { .. }) => Decimal::parse(text.trim())
            .and_then(|value| fit_decimal(value, target))
            .ok_or_else(invalid)?,
        (Value::Bool(_), DataType::Decimal { .. }) => return Err(invalid()),
        (Value::Null, _) => Value::Null,
    })
}

fn matches_pattern(text: &str, pattern: &str) -> bool {
    let (mut text, mut pattern) = (text.chars(), pattern.chars());
    let mut retry = None;
    loop {
        let mut rest = pattern.clone();
        let step = match rest.next() {
            Some('%') => {
                retry = Some((text.clone(), rest.clone()));
                pattern = rest;
                continue;
            }
            Some('_') => text.next().is_some(),
            Some('\\') => {
                let literal = rest.next().unwrap_or('\\');
                text.next() == Some(literal)
            }
            Some(expected) => text.next() == Some(expected),
            None if text.as_str().is_empty() => return true,
            None => false,
        };
        if step {
            pattern = rest;
            continue;
        }
        let Some((from, after)) = &mut retry else {
            return false;
        };
        if from.next().is_none() {
            return false;
        }
        text = from.clone();
        pattern = after.clone();
    }
}

/// Evaluate a WHERE predicate.
///
/// SQL WHERE retains only rows for which the predicate is TRUE. FALSE and NULL
/// both reject the row.
pub(crate) fn evaluate_filter(expression: &BoundExpr, row: &Row) -> Result<bool> {
    match evaluate(expression, row)? {
        Value::Bool(value) => Ok(value),
        Value::Null => Ok(false),
        value => Err(Error::SchemaMismatch(format!(
            "WHERE expression returned {}, expected BOOL",
            value_type_name(&value)
        ))),
    }
}

fn evaluate_unary(operator: BoundUnaryOperator, value: Value) -> Result<Value> {
    if value == Value::Null {
        return Ok(Value::Null);
    }

    match (operator, value) {
        (BoundUnaryOperator::Positive, Value::Int(value)) => Ok(Value::Int(value)),

        (BoundUnaryOperator::Negative, Value::Int(value)) => {
            value.checked_neg().map(Value::Int).ok_or_else(|| {
                Error::InvalidArgument("integer overflow while evaluating unary minus".to_string())
            })
        }

        (BoundUnaryOperator::Positive, Value::Decimal(value)) => Ok(Value::Decimal(value)),

        (BoundUnaryOperator::Negative, Value::Decimal(value)) => value
            .checked_neg()
            .map(Value::Decimal)
            .ok_or_else(|| overflow("unary minus")),

        (BoundUnaryOperator::Not, Value::Bool(value)) => Ok(Value::Bool(!value)),

        (operator, value) => Err(Error::SchemaMismatch(format!(
            "bound unary operator {operator:?} cannot evaluate {}",
            value_type_name(&value)
        ))),
    }
}

fn evaluate_binary(operator: BoundBinaryOperator, left: Value, right: Value) -> Result<Value> {
    match operator {
        BoundBinaryOperator::Add
        | BoundBinaryOperator::Subtract
        | BoundBinaryOperator::Multiply
        | BoundBinaryOperator::Divide
        | BoundBinaryOperator::Modulo => evaluate_arithmetic(operator, left, right),

        BoundBinaryOperator::Equal
        | BoundBinaryOperator::NotEqual
        | BoundBinaryOperator::GreaterThan
        | BoundBinaryOperator::GreaterThanOrEqual
        | BoundBinaryOperator::LessThan
        | BoundBinaryOperator::LessThanOrEqual => evaluate_comparison(operator, left, right),

        BoundBinaryOperator::And => evaluate_and(left, right),
        BoundBinaryOperator::Or => evaluate_or(left, right),
    }
}

fn evaluate_arithmetic(operator: BoundBinaryOperator, left: Value, right: Value) -> Result<Value> {
    if left == Value::Null || right == Value::Null {
        return Ok(Value::Null);
    }

    if let (Value::Decimal(left), Value::Decimal(right)) = (&left, &right) {
        if *right == Decimal::ZERO
            && matches!(
                operator,
                BoundBinaryOperator::Divide | BoundBinaryOperator::Modulo
            )
        {
            return Err(Error::InvalidArgument("division by zero".to_string()));
        }
        return match operator {
            BoundBinaryOperator::Add => left.checked_add(*right),
            BoundBinaryOperator::Subtract => left.checked_sub(*right),
            BoundBinaryOperator::Multiply => left.checked_mul(*right),
            BoundBinaryOperator::Divide => left.checked_div(*right),
            BoundBinaryOperator::Modulo => left.checked_rem(*right),
            _ => None,
        }
        .map(Value::Decimal)
        .ok_or_else(|| overflow("a DECIMAL expression"));
    }

    let (Value::Int(left), Value::Int(right)) = (left, right) else {
        return Err(Error::SchemaMismatch(
            "bound arithmetic expression received non-INT values".to_string(),
        ));
    };

    let result = match operator {
        BoundBinaryOperator::Add => left.checked_add(right),

        BoundBinaryOperator::Subtract => left.checked_sub(right),

        BoundBinaryOperator::Multiply => left.checked_mul(right),

        BoundBinaryOperator::Divide => {
            if right == 0 {
                return Err(Error::InvalidArgument("division by zero".to_string()));
            }

            left.checked_div(right)
        }

        BoundBinaryOperator::Modulo => {
            if right == 0 {
                return Err(Error::InvalidArgument("modulo by zero".to_string()));
            }

            left.checked_rem(right)
        }

        _ => {
            return Err(Error::SchemaMismatch(
                "non-arithmetic operator reached arithmetic evaluator".to_string(),
            ));
        }
    };

    result.map(Value::Int).ok_or_else(|| {
        Error::InvalidArgument(format!("integer overflow while evaluating {operator:?}"))
    })
}

fn evaluate_comparison(operator: BoundBinaryOperator, left: Value, right: Value) -> Result<Value> {
    if left == Value::Null || right == Value::Null {
        return Ok(Value::Null);
    }

    match operator {
        BoundBinaryOperator::Equal | BoundBinaryOperator::NotEqual => {
            let equal = values_equal(&left, &right)?;

            Ok(Value::Bool(if operator == BoundBinaryOperator::Equal {
                equal
            } else {
                !equal
            }))
        }

        BoundBinaryOperator::GreaterThan
        | BoundBinaryOperator::GreaterThanOrEqual
        | BoundBinaryOperator::LessThan
        | BoundBinaryOperator::LessThanOrEqual => {
            let ordering = ordered_comparison(&left, &right)?;

            Ok(Value::Bool(match operator {
                BoundBinaryOperator::GreaterThan => ordering == Ordering::Greater,
                BoundBinaryOperator::GreaterThanOrEqual => ordering != Ordering::Less,
                BoundBinaryOperator::LessThan => ordering == Ordering::Less,
                BoundBinaryOperator::LessThanOrEqual => ordering != Ordering::Greater,
                _ => unreachable!("comparison operator was matched above"),
            }))
        }

        _ => Err(Error::SchemaMismatch(
            "non-comparison operator reached comparison evaluator".to_string(),
        )),
    }
}

fn values_equal(left: &Value, right: &Value) -> Result<bool> {
    match (left, right) {
        (Value::Int(left), Value::Int(right)) => Ok(left == right),

        (Value::Text(left), Value::Text(right)) => Ok(left == right),

        (Value::Bool(left), Value::Bool(right)) => Ok(left == right),

        (Value::Decimal(left), Value::Decimal(right)) => Ok(left == right),

        _ => Err(Error::SchemaMismatch(format!(
            "cannot compare {} with {}",
            value_type_name(left),
            value_type_name(right)
        ))),
    }
}

fn ordered_comparison(left: &Value, right: &Value) -> Result<Ordering> {
    match (left, right) {
        (Value::Int(left), Value::Int(right)) => Ok(left.cmp(right)),

        (Value::Text(left), Value::Text(right)) => Ok(left.cmp(right)),

        (Value::Decimal(left), Value::Decimal(right)) => Ok(left.cmp(right)),

        _ => Err(Error::SchemaMismatch(format!(
            "ordered comparison cannot compare {} with {}",
            value_type_name(left),
            value_type_name(right)
        ))),
    }
}

fn evaluate_and(left: Value, right: Value) -> Result<Value> {
    let left = nullable_boolean(left)?;
    let right = nullable_boolean(right)?;

    Ok(match (left, right) {
        (Some(false), _) | (_, Some(false)) => Value::Bool(false),

        (Some(true), Some(true)) => Value::Bool(true),

        _ => Value::Null,
    })
}

fn evaluate_or(left: Value, right: Value) -> Result<Value> {
    let left = nullable_boolean(left)?;
    let right = nullable_boolean(right)?;

    Ok(match (left, right) {
        (Some(true), _) | (_, Some(true)) => Value::Bool(true),

        (Some(false), Some(false)) => Value::Bool(false),

        _ => Value::Null,
    })
}

fn nullable_boolean(value: Value) -> Result<Option<bool>> {
    match value {
        Value::Bool(value) => Ok(Some(value)),
        Value::Null => Ok(None),
        value => Err(Error::SchemaMismatch(format!(
            "Boolean expression received {}",
            value_type_name(&value)
        ))),
    }
}

fn value_type_name(value: &Value) -> &'static str {
    match value {
        Value::Int(_) => "INT",
        Value::Text(_) => "TEXT",
        Value::Bool(_) => "BOOL",
        Value::Decimal(_) => "DECIMAL",
        Value::Null => "NULL",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ragnordb_sql::{BoundExpr, BoundExprKind, ExpressionType};

    fn literal(value: Value) -> BoundExpr {
        let data_type = match value {
            Value::Int(_) => ExpressionType::Int,
            Value::Text(_) => ExpressionType::Text,
            Value::Bool(_) => ExpressionType::Bool,
            Value::Decimal(_) => ExpressionType::Decimal,
            Value::Null => ExpressionType::Null,
        };

        BoundExpr {
            nullable: value == Value::Null,
            data_type,
            kind: BoundExprKind::Literal(value),
        }
    }

    fn binary(
        left: Value,
        operator: BoundBinaryOperator,
        right: Value,
        data_type: ExpressionType,
    ) -> BoundExpr {
        BoundExpr {
            kind: BoundExprKind::Binary {
                left: Box::new(literal(left)),
                operator,
                right: Box::new(literal(right)),
            },
            data_type,
            nullable: true,
        }
    }

    #[test]
    fn boolean_operators_use_three_valued_logic() {
        let row = Row { values: vec![] };

        assert_eq!(
            evaluate(
                &binary(
                    Value::Bool(false),
                    BoundBinaryOperator::And,
                    Value::Null,
                    ExpressionType::Bool,
                ),
                &row,
            )
            .unwrap(),
            Value::Bool(false)
        );

        assert_eq!(
            evaluate(
                &binary(
                    Value::Bool(true),
                    BoundBinaryOperator::And,
                    Value::Null,
                    ExpressionType::Bool,
                ),
                &row,
            )
            .unwrap(),
            Value::Null
        );

        assert_eq!(
            evaluate(
                &binary(
                    Value::Bool(true),
                    BoundBinaryOperator::Or,
                    Value::Null,
                    ExpressionType::Bool,
                ),
                &row,
            )
            .unwrap(),
            Value::Bool(true)
        );
    }

    #[test]
    fn null_comparison_is_unknown_and_where_rejects_it() {
        let expression = binary(
            Value::Int(1),
            BoundBinaryOperator::Equal,
            Value::Null,
            ExpressionType::Bool,
        );
        let row = Row { values: vec![] };

        assert_eq!(evaluate(&expression, &row).unwrap(), Value::Null);
        assert!(!evaluate_filter(&expression, &row).unwrap());
    }

    #[test]
    fn arithmetic_checks_division_by_zero_and_overflow() {
        let row = Row { values: vec![] };

        let divide_by_zero = binary(
            Value::Int(10),
            BoundBinaryOperator::Divide,
            Value::Int(0),
            ExpressionType::Int,
        );

        assert!(matches!(
            evaluate(&divide_by_zero, &row).unwrap_err(),
            Error::InvalidArgument(_)
        ));

        let overflow = binary(
            Value::Int(i64::MAX),
            BoundBinaryOperator::Add,
            Value::Int(1),
            ExpressionType::Int,
        );

        assert!(matches!(
            evaluate(&overflow, &row).unwrap_err(),
            Error::InvalidArgument(_)
        ));
    }
}
