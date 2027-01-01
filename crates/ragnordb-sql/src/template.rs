use ragnordb_common::codec::Value;

use crate::bound::{BoundExpr, BoundExprKind, Returning};
use crate::planner::Plan;

const MAX_SHAPE_BYTES: usize = 2048;
const INT_SLOT: char = '\u{1}';
const TEXT_SLOT: char = '\u{2}';

#[derive(Debug)]
pub struct PlanTemplate {
    plan: Plan,
    negated: Vec<bool>,
}

pub fn split_literals(sql: &str) -> Option<(String, Vec<Value>)> {
    let bytes = sql.as_bytes();
    let mut shape = String::with_capacity(sql.len().min(MAX_SHAPE_BYTES));
    let mut literals = Vec::new();
    let mut at = 0;
    while let Some(&byte) = bytes.get(at) {
        let start = at;
        at += 1;
        let next = bytes.get(at).copied();
        match byte {
            b'0'..=b'9' => {
                at += count(&bytes[at..], |byte| byte.is_ascii_digit());
                if bytes.get(at).is_some_and(|&byte| {
                    is_word(byte) || !byte.is_ascii() || matches!(byte, b'.' | b'\'')
                }) {
                    return None;
                }
                literals.push(Value::Int(sql[start..at].parse().ok()?));
                shape.push(INT_SLOT);
            }
            b'\'' => {
                let mut text = String::new();
                loop {
                    let run = count(&bytes[at..], |byte| !matches!(byte, b'\'' | b'\\'));
                    text.push_str(&sql[at..at + run]);
                    at += run + 1;
                    if bytes.get(at - 1) != Some(&b'\'') {
                        return None;
                    }
                    if bytes.get(at) != Some(&b'\'') {
                        break;
                    }
                    text.push('\'');
                    at += 1;
                }
                literals.push(Value::Text(text));
                shape.push(TEXT_SLOT);
            }
            _ if is_word(byte) => {
                at += count(&bytes[at..], is_word);
                if bytes.get(at) == Some(&b'\'') {
                    return None;
                }
                shape.push_str(&sql[start..at]);
            }
            b'-' if next == Some(b'-') => return None,
            b'/' if next == Some(b'*') => return None,
            b' ' | b'\t' | b'\r' | b'\n' | b'(' | b')' | b',' | b';' | b'*' | b'=' | b'<'
            | b'>' | b'!' | b'+' | b'-' | b'/' | b'%' => shape.push(char::from(byte)),
            _ => return None,
        }
        if shape.len() > MAX_SHAPE_BYTES {
            return None;
        }
    }
    Some((shape, literals))
}

fn is_word(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || byte == b'_'
}

fn count(bytes: &[u8], accept: impl Fn(u8) -> bool) -> usize {
    bytes
        .iter()
        .position(|&byte| !accept(byte))
        .unwrap_or(bytes.len())
}

impl PlanTemplate {
    pub fn new(plan: &Plan, shape: &str, literals: &[Value]) -> Option<Self> {
        match plan {
            Plan::CreateTable(_) | Plan::Query(_) => return None,
            Plan::Insert(insert) if insert.source.is_some() => return None,
            Plan::Update(update)
                if update.filter.has_subquery()
                    || update.assignments.iter().any(|a| a.value.has_subquery()) =>
            {
                return None;
            }
            Plan::Delete(delete) if delete.filter.has_subquery() => return None,
            _ => {}
        }
        let mut plan = plan.clone();
        let mut negated = Vec::with_capacity(literals.len());
        let mut remaining = literals.iter();
        let signed = shape.contains('-');
        let mut matched = true;
        visit_literals(&mut plan, &mut |slot| {
            matched &= match (&mut *slot, remaining.next()) {
                (Value::Int(0), Some(Value::Int(0))) if signed => false,
                (Value::Int(bound), Some(Value::Int(source))) => {
                    negated.push(*bound != *source);
                    *bound == *source || *bound == -*source
                }
                (Value::Text(bound), Some(Value::Text(source))) if bound == source => {
                    *bound = String::new();
                    negated.push(false);
                    true
                }
                _ => false,
            };
        });
        (matched && remaining.next().is_none()).then_some(Self { plan, negated })
    }

    pub fn bind(&self, literals: Vec<Value>) -> Plan {
        debug_assert_eq!(literals.len(), self.negated.len());
        let mut plan = self.plan.clone();
        let mut values = literals.into_iter().zip(&self.negated);
        visit_literals(&mut plan, &mut |slot| {
            if let Some((value, negated)) = values.next() {
                *slot = match value {
                    Value::Int(value) if *negated => Value::Int(-value),
                    value => value,
                };
            }
        });
        plan
    }
}

fn visit_literals(plan: &mut Plan, visit: &mut impl FnMut(&mut Value)) {
    match plan {
        Plan::Insert(insert) => {
            insert
                .rows
                .iter_mut()
                .flatten()
                .for_each(|value| visit_value(value, visit));
            if let Some(action) = &mut insert.on_conflict {
                for assignment in &mut action.assignments {
                    visit_expression(&mut assignment.value, visit);
                }
                if let Some(filter) = &mut action.filter {
                    visit_expression(filter, visit);
                }
            }
            visit_returning(&mut insert.returning, visit);
        }
        Plan::Select(select) => {
            if let Some(filter) = &mut select.filter {
                visit_expression(filter, visit);
            }
        }
        Plan::Update(update) => {
            for assignment in &mut update.assignments {
                visit_expression(&mut assignment.value, visit);
            }
            visit_expression(&mut update.filter, visit);
            visit_returning(&mut update.returning, visit);
        }
        Plan::Delete(delete) => {
            visit_expression(&mut delete.filter, visit);
            visit_returning(&mut delete.returning, visit);
        }
        Plan::CreateTable(_)
        | Plan::CreateIndex(_)
        | Plan::DropIndex { .. }
        | Plan::DropTables(_)
        | Plan::AlterTable(_)
        | Plan::Query(_)
        | Plan::Begin
        | Plan::Commit
        | Plan::Rollback
        | Plan::ShowTables
        | Plan::ShowTransactions => {}
    }
}

fn visit_returning(returning: &mut Option<Returning>, visit: &mut impl FnMut(&mut Value)) {
    for expression in returning.iter_mut().flat_map(|r| &mut r.projection) {
        visit_expression(expression, visit);
    }
}

fn visit_expression(expression: &mut BoundExpr, visit: &mut impl FnMut(&mut Value)) {
    if let BoundExprKind::Literal(value) = &mut expression.kind {
        visit_value(value, visit);
    }
    for child in expression.children_mut() {
        visit_expression(child, visit);
    }
}

fn visit_value(value: &mut Value, visit: &mut impl FnMut(&mut Value)) {
    if matches!(value, Value::Int(_) | Value::Text(_)) {
        visit(value);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{analyze, parse_one, plan};
    use ragnordb_catalog::{ColumnSchema, MemoryCatalog};
    use ragnordb_common::{catalog_codec::DataType, ids::ColumnId};

    #[test]
    fn bound_template_equals_fresh_plan() {
        let mut catalog = MemoryCatalog::new();
        let columns = [
            ("id", DataType::Int),
            ("v", DataType::Int),
            ("t", DataType::Text),
            ("b", DataType::Bool),
        ];
        let columns = columns
            .into_iter()
            .zip(1..)
            .map(|((name, ty), id)| ColumnSchema {
                id: ColumnId(id),
                name: name.into(),
                ty,
                nullable: id != 1,
            })
            .collect();
        catalog.add_table("r", columns, vec![ColumnId(1)]).unwrap();
        let fresh = |sql: &str| analyze(&parse_one(sql)?, &catalog).map(plan);

        for (first, second) in [
            (
                "SELECT * FROM r WHERE id = 7",
                "SELECT * FROM r WHERE id = 0",
            ),
            (
                "SELECT t FROM r WHERE id >= 1 AND id < 9",
                "SELECT t FROM r WHERE id >= 9 AND id < 1",
            ),
            (
                "SELECT t FROM r WHERE t = 'a''b' OR 5 = id",
                "SELECT t FROM r WHERE t = '-- 1 é' OR 6 = id",
            ),
            (
                "UPDATE r SET v = v - 1, t = 'x' WHERE id = -2",
                "UPDATE r SET v = v - 0, t = '' WHERE id = -0",
            ),
            (
                "UPDATE r SET v = v -1 WHERE id = - 3",
                "UPDATE r SET v = v -8 WHERE id = - 4",
            ),
            (
                "UPDATE r SET v = -(-3) + +4, b = TRUE WHERE NOT (id = 5)",
                "UPDATE r SET v = -(-6) + +7, b = TRUE WHERE NOT (id = 8)",
            ),
            (
                "INSERT INTO r (t, id, v, b) VALUES ('a', 1, -2, NULL), (NULL, 3, 4, FALSE);",
                "INSERT INTO r (t, id, v, b) VALUES ('''', 5, -6, NULL), (NULL, 7, 8, FALSE);",
            ),
            (
                "DELETE FROM r WHERE v IS NOT NULL AND id = 1",
                "DELETE FROM r WHERE v IS NOT NULL AND id = 9223372036854775807",
            ),
            ("COMMIT", "COMMIT"),
        ] {
            let (shape, literals) = split_literals(first).unwrap();
            let template = PlanTemplate::new(&fresh(first).unwrap(), &shape, &literals)
                .unwrap_or_else(|| panic!("not cached: {first}"));
            let (other, literals) = split_literals(second).unwrap();
            assert_eq!(shape, other);
            assert_eq!(template.bind(literals), fresh(second).unwrap(), "{second}");
        }

        for sql in [
            "SELECT * FROM r WHERE id = 1 -- 2",
            "SELECT * FROM r WHERE id = 1.5",
            "SELECT * FROM r WHERE id = 1e5",
            "SELECT * FROM r WHERE t = N'a'",
            "SELECT * FROM r WHERE t = 'a\\'",
            "SELECT * FROM r WHERE t = 'a",
            "SELECT * FROM \"r\" WHERE id = 1",
            "SELECT * FROM r WHERE id = 9223372036854775808",
            "SELECT * FROM r WHERE id = 1\u{1}",
        ] {
            assert!(split_literals(sql).is_none(), "{sql}");
        }
        let sql = "SELECT * FROM r WHERE id = -0";
        let (shape, literals) = split_literals(sql).unwrap();
        assert!(PlanTemplate::new(&fresh(sql).unwrap(), &shape, &literals).is_none());
    }
}
