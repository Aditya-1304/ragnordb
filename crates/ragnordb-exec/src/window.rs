use std::{cmp::Ordering, collections::HashMap};

use ragnordb_sql::{BoundWindow, FrameBound, WindowFunction};

use super::{
    query::{Accumulator, Evaluate, compare},
    *,
};

struct Entry {
    row: usize,
    order: Vec<Value>,
    arguments: Vec<Value>,
}

pub(super) fn evaluate_window(
    window: &BoundWindow,
    rows: &[Row],
    eval: &mut Evaluate,
) -> Result<Vec<Value>> {
    let mut partitions = HashMap::<Vec<Value>, Vec<Entry>>::new();
    for (row, values) in rows.iter().enumerate() {
        let mut list = |expressions: &mut dyn Iterator<Item = &BoundExpr>| {
            expressions
                .map(|expression| eval(expression, values))
                .collect::<Result<Vec<_>>>()
        };
        let partition = list(&mut window.partition.iter())?;
        let entry = Entry {
            row,
            order: list(&mut window.order.iter().map(|key| &key.expression))?,
            arguments: list(&mut window.arguments.iter())?,
        };
        partitions.entry(partition).or_default().push(entry);
    }

    let mut output = vec![Value::Null; rows.len()];
    for mut entries in partitions.into_values() {
        entries.sort_by(|left, right| {
            window
                .order
                .iter()
                .zip(left.order.iter().zip(&right.order))
                .map(|(key, (left, right))| compare(left, right, key.descending, key.nulls_first))
                .find(|ordering| ordering.is_ne())
                .unwrap_or(Ordering::Equal)
        });
        evaluate_partition(window, &entries, &mut output)?;
    }
    Ok(output)
}

fn evaluate_partition(window: &BoundWindow, entries: &[Entry], output: &mut [Value]) -> Result<()> {
    use WindowFunction as W;

    let count = entries.len();
    let mut peers = Vec::with_capacity(count);
    let mut start = 0;
    while start < count {
        let length = entries[start..]
            .iter()
            .take_while(|entry| entry.order == entries[start].order)
            .count();
        peers.extend(std::iter::repeat_n((start, start + length), length));
        start += length;
    }
    let frame = |index: usize| {
        let bound = |bound: FrameBound, unbounded: usize, peer: usize, after: i64| match bound {
            FrameBound::Unbounded => unbounded,
            FrameBound::Offset(offset) if window.by_row => (index as i64)
                .saturating_add(offset)
                .saturating_add(after)
                .clamp(0, count as i64)
                as usize,
            FrameBound::Offset(_) => peer,
        };
        let start = bound(window.start, 0, peers[index].0, 0);
        let end = bound(window.end, count, peers[index].1, 1);
        (start, end.max(start))
    };

    let mut running = Accumulator::default();
    let mut added = 0;
    let mut rank = 0;
    for (index, entry) in entries.iter().enumerate() {
        let first_peer = peers[index].0 == index;
        rank += i64::from(first_peer);
        output[entry.row] = match window.function {
            W::RowNumber => Value::Int(index as i64 + 1),
            W::Rank => Value::Int(peers[index].0 as i64 + 1),
            W::DenseRank => Value::Int(rank),
            W::Ntile => match entry.arguments[0] {
                Value::Int(buckets) if buckets > 0 => {
                    let (rows, index) = (count as i64, index as i64);
                    let (size, larger) = (rows / buckets, rows % buckets);
                    let boundary = larger * (size + 1);
                    Value::Int(if index < boundary {
                        index / (size + 1) + 1
                    } else {
                        larger + (index - boundary) / size + 1
                    })
                }
                Value::Null => Value::Null,
                _ => {
                    return Err(Error::InvalidArgument(
                        "ntile requires a positive number".to_string(),
                    ));
                }
            },
            W::Lag | W::Lead => {
                let distance = match entry.arguments.get(1) {
                    None => Some(1),
                    Some(Value::Int(distance)) => Some(*distance),
                    Some(_) => None,
                };
                let target = distance.and_then(|distance| {
                    if window.function == W::Lag {
                        (index as i64).checked_sub(distance)
                    } else {
                        (index as i64).checked_add(distance)
                    }
                });
                match target {
                    None => Value::Null,
                    Some(target) => usize::try_from(target)
                        .ok()
                        .and_then(|target| entries.get(target))
                        .map(|entry| &entry.arguments[0])
                        .or(entry.arguments.get(2))
                        .cloned()
                        .unwrap_or(Value::Null),
                }
            }
            W::FirstValue | W::LastValue => {
                let (start, end) = frame(index);
                let chosen = if window.function == W::FirstValue {
                    entries[start..end].first()
                } else {
                    entries[start..end].last()
                };
                chosen.map_or(Value::Null, |entry| entry.arguments[0].clone())
            }
            W::Aggregate(function) => {
                let (start, end) = frame(index);
                let value =
                    |entry: &Entry| entry.arguments.first().cloned().unwrap_or(Value::Int(1));
                if window.start == FrameBound::Unbounded {
                    for entry in &entries[added.min(end)..end] {
                        running.add(function, false, value(entry))?;
                    }
                    added = added.max(end);
                    running.finish(function)?
                } else {
                    let mut moving = Accumulator::default();
                    for entry in &entries[start..end] {
                        moving.add(function, false, value(entry))?;
                    }
                    moving.finish(function)?
                }
            }
        };
    }
    Ok(())
}
