use super::*;
use ragnordb_common::catalog_codec::IndexDefinition;

const INDEX_PROBE_ROWS: usize = 4_096;
const SAMPLE_ROWS: usize = 1_024;
const SMALL_SPAN_COUNT: usize = 8;
const INDEX_ORDER_PAGE: usize = 1_024;
const BACKFILL_BYTES: usize = 1024 * 1024;

type Candidates = (Vec<(RowKey, Row)>, bool);

pub(super) struct RowChange {
    pub(super) key: RowKey,
    pub(super) old: Option<Row>,
    pub(super) new: Option<Row>,
}

pub(super) enum IndexSpans {
    Keys(Vec<RowKey>),
    Spans(Vec<ScanSpan>),
}

fn definition(index: &TableSchema) -> Result<&IndexDefinition> {
    index
        .index
        .as_ref()
        .ok_or_else(|| Error::CorruptData(format!("table {} is not an index", index.name)))
}

fn project(from: &TableSchema, row: &Row, columns: &[ColumnId]) -> Result<Vec<Value>> {
    columns
        .iter()
        .map(|id| {
            from.column_ordinal(*id)
                .and_then(|ordinal| row.values.get(ordinal).cloned())
                .ok_or_else(|| {
                    Error::CorruptData(format!("row of {} has no column {}", from.name, id.0))
                })
        })
        .collect()
}

fn entry_row(base: &TableSchema, index: &TableSchema, row: &Row) -> Result<Row> {
    Ok(Row {
        values: project(base, row, &index.primary_key_column_ids)?,
    })
}

fn is_unique_entry(index: &TableSchema, entry: &Row) -> bool {
    index.index.as_ref().is_some_and(|definition| {
        definition.unique && !entry.values[..definition.column_ids.len()].contains(&Value::Null)
    })
}

pub(super) fn entry_key(index: &TableSchema, entry: &Row) -> Result<RowKey> {
    let values = if is_unique_entry(index, entry) {
        &entry.values[..index.key_column_ids().len()]
    } else {
        &entry.values[..]
    };
    make_row_key(index.id, values)
}

fn base_key(base: &TableSchema, index: &TableSchema, entry: &Row) -> Result<RowKey> {
    make_row_key(
        base.id,
        &project(index, entry, &base.primary_key_column_ids)?,
    )
}

fn widen(base: &TableSchema, index: &TableSchema, entry: &Row) -> Row {
    let values = base
        .columns
        .iter()
        .map(|column| {
            index
                .column_ordinal(column.id)
                .map_or(Value::Null, |ordinal| entry.values[ordinal].clone())
        })
        .collect();
    Row { values }
}

fn duplicate(index: &TableSchema) -> Error {
    Error::ConstraintViolation(format!("duplicate value for unique index {}", index.name))
}

pub(super) fn filter_columns(filter: &BoundExpr, columns: &mut BTreeSet<ColumnId>) {
    if let BoundExprKind::Column(column) = &filter.kind {
        columns.insert(column.column_id);
    }
    for child in filter.children() {
        filter_columns(child, columns);
    }
}

fn bound_prefix(
    schema: &TableSchema,
    key: &[ColumnId],
    filter: &BoundExpr,
) -> (usize, bool, Vec<Vec<Value>>) {
    let mut equal = BTreeMap::new();
    collect_primary_key_equalities(filter, &key.iter().copied().collect(), &mut equal);
    let mut lists = BTreeMap::new();
    collect_lists(filter, &mut lists);
    let mut prefixes = vec![Vec::new()];
    for (bound, id) in key.iter().enumerate() {
        let column = schema.column_by_id(*id);
        let values = equal
            .get(id)
            .map(|value| BTreeSet::from([value.clone()]))
            .or_else(|| lists.remove(id))
            .filter(|values| {
                column.is_some_and(|c| values.iter().all(|v| value_matches_type(v, c.ty)))
                    && prefixes.len() * values.len() <= MAX_LISTED_KEYS
            });
        let Some(values) = values else {
            let mut range = ColumnRange::default();
            if let Some(column) = column {
                range.collect(filter, column);
            }
            let ranged = range.lower.is_some() || range.upper.is_some();
            return (bound, ranged, prefixes);
        };
        prefixes = prefixes
            .iter()
            .flat_map(|prefix| {
                values.iter().map(move |value| {
                    let mut prefix = prefix.clone();
                    prefix.push(value.clone());
                    prefix
                })
            })
            .collect();
    }
    (key.len(), false, prefixes)
}

fn index_spans(
    index: &TableSchema,
    filter: Option<&BoundExpr>,
    prefixes: Vec<Vec<Value>>,
) -> Result<Option<IndexSpans>> {
    let definition = definition(index)?;
    let complete = prefixes
        .first()
        .is_some_and(|prefix| prefix.len() == definition.column_ids.len());
    if complete && (definition.unique || definition.column_ids.len() == index.columns.len()) {
        return prefixes
            .iter()
            .map(|prefix| make_row_key(index.id, prefix))
            .collect::<Result<_>>()
            .map(|keys| Some(IndexSpans::Keys(keys)));
    }
    if prefixes.len() > MAX_INDEX_SPANS {
        return Ok(None);
    }
    let Some(filter) = filter else {
        return Ok(Some(IndexSpans::Spans(vec![ScanSpan::unbounded()])));
    };
    let mut spans = Vec::with_capacity(prefixes.len());
    for prefix in prefixes {
        if let AccessPath::Scan(span) = primary_key_scan(index, filter, prefix)? {
            spans.push(span);
        }
    }
    Ok(Some(IndexSpans::Spans(spans)))
}

fn span_after(span: &ScanSpan, key: &RowKey, reverse: bool) -> Result<Option<ScanSpan>> {
    let (start_key, end_key) = if reverse {
        (span.start_key.clone(), Some(key.primary_key_bytes.clone()))
    } else {
        let values = ragnordb_storage::key::decode_primary_key(&key.primary_key_bytes)?;
        let Some(next) = key_after_prefix(&values)? else {
            return Ok(None);
        };
        (Some(next), span.end_key.clone())
    };
    if let (Some(start), Some(end)) = (&start_key, &end_key)
        && start >= end
    {
        return Ok(None);
    }
    ScanSpan::new(start_key, end_key).map(Some)
}

impl LocalExecutor {
    pub(super) fn usable_indexes(
        &self,
        table_id: TableId,
        read_ts: Timestamp,
    ) -> Vec<Arc<TableSchema>> {
        let mut indexes = self.schema_snapshot().indexes_of(table_id);
        indexes.retain(|index| index.index.as_ref().is_some_and(|i| i.usable_at(read_ts)));
        indexes
    }

    pub(super) fn point_rows(
        &self,
        transaction: &mut Transaction,
        keys: &[&RowKey],
        request_context: &mut Option<&mut TabletRequestContext>,
        track: bool,
    ) -> Result<Vec<Option<Row>>> {
        let Some(first) = keys.first() else {
            return Ok(Vec::new());
        };
        let tablet_id = self.route_row_key(first)?;
        let fetched = self.fetch_points(
            transaction,
            keys,
            tablet_id,
            request_context.as_deref(),
            track,
        )?;
        keys.iter()
            .zip(fetched)
            .map(|(key, fetched)| match fetched {
                Some(row) => row.map(|row| decode_row(&row)).transpose(),
                None if track => self.point_row(transaction, key, request_context),
                None => self.untracked_point_row(transaction, key, request_context),
            })
            .collect()
    }

    fn unique_entries(
        &self,
        transaction: &mut Transaction,
        keys: &[&RowKey],
        request_context: &mut Option<&mut TabletRequestContext>,
    ) -> Result<BTreeMap<RowKey, Row>> {
        let rows = self.point_rows(transaction, keys, request_context, false)?;
        Ok(keys
            .iter()
            .zip(rows)
            .filter_map(|(key, row)| Some(((*key).clone(), row?)))
            .collect())
    }

    pub(super) fn buffer_changes(
        &self,
        schema: &TableSchema,
        changes: Vec<RowChange>,
        transaction: &mut Transaction,
        request_context: &mut Option<&mut TabletRequestContext>,
    ) -> Result<()> {
        let mut entries = BTreeMap::new();
        for index in self.schema_snapshot().indexes_of(schema.id) {
            let mut removed = BTreeMap::new();
            let mut added = BTreeMap::new();
            for change in &changes {
                let entry = |row: &Option<Row>| {
                    row.as_ref()
                        .map(|row| entry_row(schema, &index, row))
                        .transpose()
                };
                let (old, new) = (entry(&change.old)?, entry(&change.new)?);
                if old == new {
                    continue;
                }
                if let Some(old) = old {
                    removed.insert(entry_key(&index, &old)?, old);
                }
                if let Some(new) = new
                    && added.insert(entry_key(&index, &new)?, new).is_some()
                {
                    return Err(duplicate(&index));
                }
            }
            let settled = definition(&index)?.usable_at(transaction.start_ts());
            let checked = added
                .iter()
                .chain(removed.iter().filter(|_| !settled))
                .filter(|(_, entry)| is_unique_entry(&index, entry))
                .map(|(key, _)| key)
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect::<Vec<_>>();
            let stored = self.unique_entries(transaction, &checked, request_context)?;
            for key in added.keys() {
                if let Some(owner) = stored.get(key)
                    && removed.get(key) != Some(owner)
                {
                    return Err(duplicate(&index));
                }
            }
            for (key, entry) in &removed {
                let mutation = match stored.get(key) {
                    Some(owner) if owner != entry => Mutation::Put(encode_row(owner)?),
                    _ => Mutation::Delete,
                };
                entries.insert(ragnordb_storage::key::encode_row_key(key)?, mutation);
            }
            for (key, entry) in &added {
                entries.insert(
                    ragnordb_storage::key::encode_row_key(key)?,
                    Mutation::Put(encode_row(entry)?),
                );
            }
        }
        let mutations = changes
            .into_iter()
            .map(|change| match change.new {
                Some(row) => RowMutation::Put {
                    key: change.key,
                    row,
                },
                None => RowMutation::Delete { key: change.key },
            })
            .collect();
        self.buffer_mutations(schema.id, mutations, entries, transaction)
    }

    pub(super) fn drop_unique_conflicts(
        &self,
        schema: &TableSchema,
        changes: &mut Vec<RowChange>,
        transaction: &mut Transaction,
        request_context: &mut Option<&mut TabletRequestContext>,
    ) -> Result<()> {
        let mut indexes = self.schema_snapshot().indexes_of(schema.id);
        indexes.retain(|index| index.index.as_ref().is_some_and(|i| i.unique));
        let mut claims = vec![Vec::new(); changes.len()];
        for index in &indexes {
            for (claims, change) in claims.iter_mut().zip(changes.iter()) {
                if let Some(row) = &change.new {
                    let entry = entry_row(schema, index, row)?;
                    if is_unique_entry(index, &entry) {
                        claims.push(entry_key(index, &entry)?);
                    }
                }
            }
        }
        let mut taken = BTreeSet::new();
        for index in &indexes {
            let keys = claims
                .iter()
                .flatten()
                .filter(|key| key.table_id == index.id)
                .collect::<Vec<_>>();
            taken.extend(
                self.unique_entries(transaction, &keys, request_context)?
                    .into_keys(),
            );
        }
        let mut claims = claims.into_iter();
        changes.retain(|_| {
            let claims = claims.next().unwrap_or_default();
            let free = claims.iter().all(|key| !taken.contains(key));
            if free {
                taken.extend(claims);
            }
            free
        });
        Ok(())
    }

    pub(super) fn conflicting_rows(
        &self,
        schema: &TableSchema,
        index_id: TableId,
        rows: &mut Vec<(RowKey, Row)>,
        keep_first: bool,
        transaction: &mut Transaction,
        request_context: &mut Option<&mut TabletRequestContext>,
    ) -> Result<Vec<Option<KeyedRow>>> {
        let index = self
            .usable_indexes(schema.id, transaction.start_ts())
            .into_iter()
            .find(|index| index.id == index_id)
            .ok_or_else(|| {
                Error::SchemaMismatch(
                    "the unique index named by ON CONFLICT is not ready".to_string(),
                )
            })?;
        let mut seen = BTreeSet::new();
        let mut keys = Vec::with_capacity(rows.len());
        let mut kept = Vec::with_capacity(rows.len());
        for (row_key, row) in rows.drain(..) {
            let key = entry_key(&index, &entry_row(schema, &index, &row)?)?;
            if !seen.insert(key.clone()) {
                if keep_first {
                    continue;
                }
                return Err(duplicate(&index));
            }
            kept.push((row_key, row));
            keys.push(key);
        }
        *rows = kept;
        let entries = self.point_rows(
            transaction,
            &keys.iter().collect::<Vec<_>>(),
            request_context,
            false,
        )?;
        let owners = entries
            .iter()
            .map(|entry| {
                entry
                    .as_ref()
                    .map(|entry| base_key(schema, &index, entry))
                    .transpose()
            })
            .collect::<Result<Vec<_>>>()?;
        let found = owners.iter().flatten().collect::<Vec<_>>();
        let mut found = self
            .point_rows(transaction, &found, request_context, false)?
            .into_iter();
        let mut existing = Vec::with_capacity(rows.len());
        for owner in owners {
            existing.push(match owner {
                Some(key) => {
                    let row = found.next().flatten().ok_or_else(|| {
                        Error::CorruptData(format!("index {} names a missing row", index.name))
                    })?;
                    Some(KeyedRow { key, row })
                }
                None => None,
            });
        }
        Ok(existing)
    }

    pub(super) fn index_candidates(
        &self,
        transaction: &mut Transaction,
        schema: &TableSchema,
        filter: Option<&BoundExpr>,
        span: &ScanSpan,
        hint: &ScanHint,
        request_context: &mut Option<&mut TabletRequestContext>,
    ) -> Result<Option<Candidates>> {
        let Some(filter) = filter else {
            return Ok(None);
        };
        let (bound, ranged, _) = bound_prefix(schema, &schema.primary_key_column_ids, filter);
        let mut best = (false, bound, ranged);
        let mut chosen = None;
        for index in self.usable_indexes(schema.id, transaction.start_ts()) {
            let (bound, ranged, prefixes) =
                bound_prefix(&index, &definition(&index)?.column_ids, filter);
            let exact = definition(&index)?.unique && bound == index.key_column_ids().len();
            if (exact, bound, ranged) > best
                && let Some(spans) = index_spans(&index, Some(filter), prefixes)?
            {
                best = (exact, bound, ranged);
                chosen = Some((index, spans));
            }
        }
        let Some((index, spans)) = chosen else {
            return Ok(None);
        };
        let covered = hint.covers(&index);
        let memory = request_context
            .as_deref()
            .map(|context| context.memory.clone());
        let mut found = Vec::new();
        match spans {
            IndexSpans::Keys(keys) => {
                let keys = keys.iter().collect::<Vec<_>>();
                let entries = self.point_rows(transaction, &keys, request_context, false)?;
                for entry in entries.into_iter().flatten() {
                    found.push((
                        base_key(schema, &index, &entry)?,
                        widen(schema, &index, &entry),
                    ));
                }
            }
            IndexSpans::Spans(spans) => {
                let mut limit = match hint.expected {
                    _ if covered => usize::MAX,
                    Some(rows) => rows.saturating_mul(4).clamp(256, INDEX_PROBE_ROWS),
                    None => INDEX_PROBE_ROWS,
                };
                if spans.len() > SMALL_SPAN_COUNT {
                    if !self.is_selective(transaction, schema, filter, span, request_context)? {
                        return Ok(None);
                    }
                    limit = usize::MAX;
                }
                loop {
                    let mut complete = true;
                    for span in &spans {
                        self.distributed_scan_each_row(
                            transaction,
                            index.id,
                            span,
                            request_context.as_deref_mut(),
                            TABLET_SCAN_PAGE_ROWS,
                            false,
                            &mut |_, entry| {
                                let key = base_key(schema, &index, &entry)?;
                                let row = if covered {
                                    widen(schema, &index, &entry)
                                } else {
                                    Row { values: Vec::new() }
                                };
                                charge_row(memory.as_ref(), &key, &row)?;
                                found.push((key, row));
                                complete = found.len() <= limit;
                                Ok(complete)
                            },
                        )?;
                        if !complete {
                            break;
                        }
                    }
                    if complete {
                        break;
                    }
                    if !self.is_selective(transaction, schema, filter, span, request_context)? {
                        return Ok(None);
                    }
                    found.clear();
                    limit = usize::MAX;
                }
            }
        }
        found.sort_by(|left, right| left.0.cmp(&right.0));
        Ok(Some((found, covered)))
    }

    fn is_selective(
        &self,
        transaction: &Transaction,
        schema: &TableSchema,
        filter: &BoundExpr,
        span: &ScanSpan,
        request_context: &mut Option<&mut TabletRequestContext>,
    ) -> Result<bool> {
        let (mut seen, mut matched) = (0, 0);
        self.distributed_scan_each_row(
            transaction,
            schema.id,
            span,
            request_context.as_deref_mut(),
            SAMPLE_ROWS as u32,
            false,
            &mut |_, row| {
                seen += 1;
                matched += usize::from(expression::evaluate_filter(filter, &row)?);
                Ok(seen < SAMPLE_ROWS)
            },
        )?;
        Ok(seen == SAMPLE_ROWS && matched * 8 <= seen)
    }

    pub(super) fn index_order(
        &self,
        schema: &TableSchema,
        filter: Option<&BoundExpr>,
        order: &[(ColumnId, bool, bool)],
        read_ts: Timestamp,
    ) -> Result<Option<(Arc<TableSchema>, bool)>> {
        let mut filtered = BTreeSet::new();
        if let Some(filter) = filter {
            filter_columns(filter, &mut filtered);
        }
        'indexes: for index in self.usable_indexes(schema.id, read_ts) {
            if !filtered.iter().all(|id| index.column_by_id(*id).is_some()) {
                continue;
            }
            let mut fixed = BTreeMap::new();
            if let Some(filter) = filter {
                let ids = definition(&index)?.column_ids.iter().copied().collect();
                collect_primary_key_equalities(filter, &ids, &mut fixed);
            }
            let mut remaining = index
                .columns
                .iter()
                .filter(|column| !fixed.contains_key(&column.id));
            let mut reverse = None;
            for (id, descending, nulls_first) in order {
                if fixed.contains_key(id) {
                    continue;
                }
                match remaining.next() {
                    Some(column)
                        if column.id == *id
                            && *reverse.get_or_insert(*descending) == *descending
                            && (!column.nullable || nulls_first == descending) => {}
                    Some(_) => continue 'indexes,
                    None => break,
                }
            }
            if let Some(reverse) = reverse
                && self.ordered_span(&index, filter)?.is_some()
            {
                return Ok(Some((index, reverse)));
            }
        }
        Ok(None)
    }

    fn ordered_span(
        &self,
        index: &TableSchema,
        filter: Option<&BoundExpr>,
    ) -> Result<Option<Option<ScanSpan>>> {
        let prefixes = filter.map_or_else(
            || vec![Vec::new()],
            |filter| {
                let mut fixed = BTreeMap::new();
                let ids = index.key_column_ids();
                collect_primary_key_equalities(filter, &ids.iter().copied().collect(), &mut fixed);
                vec![ids.iter().map_while(|id| fixed.remove(id)).collect()]
            },
        );
        if prefixes[0]
            .iter()
            .zip(&index.columns)
            .any(|(value, column)| !value_matches_type(value, column.ty))
            || prefixes[0].len() == index.columns.len()
        {
            return Ok(None);
        }
        Ok(match index_spans(index, filter, prefixes)? {
            Some(IndexSpans::Spans(mut spans)) => Some(spans.pop()),
            _ => None,
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn for_each_in_index_order(
        &self,
        transaction: &mut Transaction,
        schema: &TableSchema,
        index: &TableSchema,
        filter: Option<&BoundExpr>,
        hint: &ScanHint,
        request_context: &mut Option<&mut TabletRequestContext>,
        emit: &mut dyn FnMut(RowKey, Row) -> Result<bool>,
    ) -> Result<()> {
        let covered = hint.covers(index);
        let mut span = self.ordered_span(index, filter)?.flatten();
        let mut page = hint
            .expected
            .unwrap_or(INDEX_ORDER_PAGE)
            .clamp(16, INDEX_ORDER_PAGE);
        while let Some(current) = span {
            let mut last = None;
            let mut seen = 0;
            let mut batch = Vec::new();
            self.distributed_scan_each_row(
                transaction,
                index.id,
                &current,
                request_context.as_deref_mut(),
                page as u32,
                hint.reverse,
                &mut |key, entry| {
                    last = Some(key);
                    seen += 1;
                    let row = widen(schema, index, &entry);
                    if match filter {
                        Some(filter) => expression::evaluate_filter(filter, &row)?,
                        None => true,
                    } {
                        batch.push((base_key(schema, index, &entry)?, row));
                    }
                    Ok(seen < page)
                },
            )?;
            if !self.emit_candidates(transaction, schema, batch, covered, request_context, emit)? {
                return Ok(());
            }
            span = match last {
                Some(last) if seen == page => span_after(&current, &last, hint.reverse)?,
                _ => None,
            };
            page = (page * 4).min(INDEX_ORDER_PAGE);
        }
        Ok(())
    }

    pub(super) fn emit_candidates(
        &self,
        transaction: &mut Transaction,
        schema: &TableSchema,
        batch: Vec<(RowKey, Row)>,
        covered: bool,
        request_context: &mut Option<&mut TabletRequestContext>,
        emit: &mut dyn FnMut(RowKey, Row) -> Result<bool>,
    ) -> Result<bool> {
        if covered {
            for (key, row) in batch {
                if !emit(key, row)? {
                    return Ok(false);
                }
            }
            return Ok(true);
        }
        let keys = batch.iter().map(|(key, _)| key).collect::<Vec<_>>();
        let rows = self.point_rows(transaction, &keys, request_context, false)?;
        for ((key, _), row) in batch.into_iter().zip(rows) {
            let row = row.ok_or_else(|| {
                Error::CorruptData(format!("an index of {} names a missing row", schema.name))
            })?;
            if !emit(key, row)? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    pub fn create_index(
        &self,
        index: &ragnordb_sql::BoundCreateIndex,
        timeout: Duration,
    ) -> Result<MetadataTableTopology> {
        let base = self
            .schema_snapshot()
            .table_by_id(index.table_id)
            .filter(|table| self.is_metadata_table(table.id))
            .ok_or(Error::NotImplemented(
                "indexes need a metadata-backed table",
            ))?;
        let creator = self
            .metadata_table_creator
            .as_ref()
            .ok_or(Error::NotImplemented(
                "indexes need a metadata-backed table",
            ))?;
        let columns = index
            .column_ids
            .iter()
            .chain(
                base.primary_key_column_ids
                    .iter()
                    .filter(|id| !index.column_ids.contains(id)),
            )
            .map(|id| {
                base.to_definition()
                    .columns
                    .into_iter()
                    .find(|column| column.column_id == *id)
                    .ok_or_else(|| {
                        Error::SchemaMismatch(format!("unknown index column ID {}", id.0))
                    })
            })
            .collect::<Result<Vec<_>>>()?;
        creator.create_index(
            CreateTableRequest {
                table_name: index.name.clone(),
                primary_key_column_ids: columns.iter().map(|column| column.column_id).collect(),
                columns,
                index: Some(IndexDefinition {
                    table_id: index.table_id,
                    column_ids: index.column_ids.clone(),
                    unique: index.unique,
                    ready_ts: IndexDefinition::BUILDING,
                }),
            },
            timeout,
        )
    }

    pub fn set_index_state(
        &self,
        index: &TableSchema,
        ready_ts: Timestamp,
        timeout: Duration,
    ) -> Result<()> {
        let mut updated = index.to_definition();
        updated.schema_version += 1;
        if ready_ts == IndexDefinition::DROPPED {
            updated.name = format!("{}\0{}", index.name, index.id.0);
        }
        if let Some(definition) = &mut updated.index {
            definition.ready_ts = ready_ts;
        }
        self.metadata_table_creator
            .as_ref()
            .ok_or(Error::NotImplemented(
                "indexes need a metadata-backed table",
            ))?
            .update_index(updated, timeout)
    }

    pub fn backfill_index(
        &self,
        index: &TableSchema,
        after: Option<&RowKey>,
        max_rows: usize,
        transaction: &mut Transaction,
        request_context: &mut TabletRequestContext,
    ) -> Result<Option<RowKey>> {
        let base = self
            .schema_snapshot()
            .table_by_id(definition(index)?.table_id)
            .ok_or_else(|| Error::SchemaMismatch("the indexed table is missing".to_string()))?;
        let span = match after {
            Some(key) => span_after(&ScanSpan::unbounded(), key, false)?,
            None => Some(ScanSpan::unbounded()),
        };
        let Some(span) = span else {
            return Ok(None);
        };
        let mut last = None;
        let (mut rows, mut bytes) = (0, 0);
        let mut entries = BTreeMap::new();
        let mut more = false;
        self.distributed_scan_each_row(
            transaction,
            base.id,
            &span,
            Some(request_context),
            max_rows as u32,
            false,
            &mut |key, row| {
                let entry = entry_row(&base, index, &row)?;
                rows += 1;
                bytes += row_bytes(&entry);
                if entries.insert(entry_key(index, &entry)?, entry).is_some() {
                    return Err(duplicate(index));
                }
                last = Some(key);
                more = rows == max_rows || bytes >= BACKFILL_BYTES;
                Ok(!more)
            },
        )?;
        let unique = entries
            .iter()
            .filter(|(_, entry)| is_unique_entry(index, entry))
            .map(|(key, _)| key)
            .collect::<Vec<_>>();
        let stored = self.unique_entries(transaction, &unique, &mut Some(request_context))?;
        let mut writes = BTreeMap::new();
        for (key, entry) in &entries {
            match stored.get(key) {
                Some(owner) if owner != entry => return Err(duplicate(index)),
                Some(_) => {}
                None => {
                    writes.insert(
                        ragnordb_storage::key::encode_row_key(key)?,
                        Mutation::Put(encode_row(entry)?),
                    );
                }
            }
        }
        transaction.buffer_batch(writes)?;
        Ok(last.filter(|_| more))
    }
}
