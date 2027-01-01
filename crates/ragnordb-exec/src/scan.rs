use super::*;

pub(super) const TABLET_SCAN_PAGE_ROWS: u32 = 1_024;

pub(super) const MATERIALIZED_ROW_COPIES: usize = 3;

const TABLET_SCAN_PAGE_BYTES: u32 = 256 * 1_024;

const MAX_SCAN_TOPOLOGY_REFRESHES: u32 = 3;
const SCAN_ROUTE_WAIT: Duration = Duration::from_secs(2);
const SCAN_ROUTE_RETRY: Duration = Duration::from_millis(2);

#[derive(Debug, Clone)]
pub(super) struct PendingScanFragment {
    pub(super) route: TabletScanRoute,
    pub(super) resume_after: Option<Vec<u8>>,
    topology_refreshes: u32,
}

#[derive(Debug, Clone, Default)]
pub(super) struct ScanHint {
    pub(super) expected: Option<usize>,
    pub(super) reverse: bool,
    pub(super) columns: Option<BTreeSet<ColumnId>>,
    pub(super) index: Option<Arc<TableSchema>>,
}

impl ScanHint {
    pub(super) fn covers(&self, index: &TableSchema) -> bool {
        self.columns
            .as_ref()
            .is_some_and(|columns| columns.iter().all(|id| index.column_by_id(*id).is_some()))
    }
}

const MAX_CONCURRENT_POINT_READS: usize = 128;
const POINT_READ_BATCH_TIMEOUT: Duration = Duration::from_secs(1);

impl LocalExecutor {
    pub(super) fn matching_rows(
        &self,
        transaction: &mut Transaction,
        schema: &TableSchema,
        filter: Option<&BoundExpr>,
        request_context: Option<&mut TabletRequestContext>,
    ) -> Result<Vec<KeyedRow>> {
        let memory = request_context
            .as_deref()
            .map(|context| context.memory.clone());
        let mut rows = Vec::new();
        self.for_each_match(
            transaction,
            schema,
            filter,
            request_context,
            ScanHint::default(),
            &mut |matched: KeyedRow| {
                ensure_result_row_limit(rows.len() + 1)?;
                charge_row(memory.as_ref(), &matched.key, &matched.row)?;
                rows.push(matched);
                Ok(true)
            },
        )?;
        Ok(rows)
    }

    pub(super) fn for_each_match(
        &self,
        transaction: &mut Transaction,
        schema: &TableSchema,
        filter: Option<&BoundExpr>,
        mut request_context: Option<&mut TabletRequestContext>,
        hint: ScanHint,
        visit: &mut dyn FnMut(KeyedRow) -> Result<bool>,
    ) -> Result<()> {
        let first_page = hint.expected.map_or(TABLET_SCAN_PAGE_ROWS, |rows| {
            rows.clamp(16, TABLET_SCAN_PAGE_ROWS as usize) as u32
        });
        let covered = std::cell::Cell::new(false);
        let mut emit = |key: RowKey, row: Row| -> Result<bool> {
            let row = KeyedRow { key, row };
            if !covered.get() {
                validate_stored_keyed_row(schema, &row)?;
            }
            if let Some(filter) = filter
                && !expression::evaluate_filter(filter, &row.row)?
            {
                return Ok(true);
            }
            visit(row)
        };

        if let Some(index) = &hint.index {
            covered.set(hint.covers(index));
            return self.for_each_in_index_order(
                transaction,
                schema,
                index,
                filter,
                &hint,
                &mut request_context,
                &mut emit,
            );
        }

        match choose_access_path(schema, filter)? {
            AccessPath::Empty => Ok(()),
            AccessPath::Point(key) => {
                let Some(row) = self.point_row(transaction, &key, &mut request_context)? else {
                    return Ok(());
                };
                if let Some(context) = request_context.as_deref() {
                    context.check_active()?;
                }
                emit(key, row).map(drop)
            }
            AccessPath::Points(mut keys) => {
                if hint.reverse {
                    keys.reverse();
                }
                let references = keys.iter().collect::<Vec<_>>();
                let rows = self.point_rows(transaction, &references, &mut request_context, true)?;
                for (key, row) in keys.into_iter().zip(rows) {
                    if let Some(row) = row
                        && !emit(key, row)?
                    {
                        break;
                    }
                }
                Ok(())
            }
            AccessPath::Scan(span) => {
                transaction.record_read_span(transaction_read_span(schema.id, &span)?)?;
                if let Some((mut rows, covers)) = self.index_candidates(
                    transaction,
                    schema,
                    filter,
                    &span,
                    &hint,
                    &mut request_context,
                )? {
                    covered.set(covers);
                    if hint.reverse {
                        rows.reverse();
                    }
                    let mut size = hint.expected.unwrap_or(MAX_LISTED_KEYS).max(16);
                    let mut rows = rows.into_iter();
                    loop {
                        size = size.min(MAX_LISTED_KEYS);
                        let batch = rows.by_ref().take(size).collect::<Vec<_>>();
                        if batch.is_empty()
                            || !self.emit_candidates(
                                transaction,
                                schema,
                                batch,
                                covers,
                                &mut request_context,
                                &mut emit,
                            )?
                        {
                            return Ok(());
                        }
                        size *= 4;
                    }
                }
                if self.is_local_compatibility_table(schema.id) {
                    self.local_scan_each_row(
                        transaction,
                        schema.id,
                        &span,
                        request_context.as_deref(),
                        first_page,
                        hint.reverse,
                        &mut emit,
                    )
                } else {
                    self.distributed_scan_each_row(
                        transaction,
                        schema.id,
                        &span,
                        request_context,
                        first_page,
                        hint.reverse,
                        &mut emit,
                    )
                }
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn local_scan_each_row(
        &self,
        transaction: &Transaction,
        table_id: TableId,
        span: &ScanSpan,
        request_context: Option<&TabletRequestContext>,
        mut page_rows: u32,
        reverse: bool,
        emit: &mut dyn FnMut(RowKey, Row) -> Result<bool>,
    ) -> Result<()> {
        let check_active = || request_context.map_or(Ok(()), TabletRequestContext::check_active);
        let bound = |key: &Option<Vec<u8>>| {
            key.clone().map(|primary_key_bytes| RowKey {
                table_id,
                primary_key_bytes,
            })
        };
        let (start, end) = (bound(&span.start_key), bound(&span.end_key));
        for tablet_id in self.router_for(table_id)?.route_scan() {
            check_active()?;
            let tablet = self.local_tablet_for_route(table_id, tablet_id)?;
            let mut resume_after = None;
            let mut end = end.clone();
            loop {
                check_active()?;
                let (rows, bytes) = (page_rows as usize, TABLET_SCAN_PAGE_BYTES as usize);
                let (from, to) = (start.as_ref(), end.as_ref());
                let page = if reverse {
                    tablet.scan_page_reverse(transaction, from, to, rows, bytes)?
                } else {
                    tablet.scan_page(transaction, from, to, resume_after.as_ref(), rows, bytes)?
                };
                page_rows = (page_rows * 4).min(TABLET_SCAN_PAGE_ROWS);
                check_active()?;
                for (key, row) in page.rows {
                    check_active()?;
                    if self.route_row_key(&key)? != tablet_id {
                        return Err(Error::CorruptData(format!(
                            "tablet {} returned row key routed to another tablet for table {}",
                            tablet_id.0, table_id.0
                        )));
                    }
                    if !emit(key, row)? {
                        return Ok(());
                    }
                }
                resume_after = page.resume_after;
                if resume_after.is_none() {
                    break;
                }
                if reverse {
                    end = resume_after.clone();
                }
            }
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn local_scan_batch(
        &self,
        transaction: &Transaction,
        table_id: TableId,
        span: &ScanSpan,
        resume_after: Option<&[u8]>,
        max_rows: u32,
        max_bytes: u32,
        reverse: bool,
    ) -> Result<TabletScanBatch> {
        let tablet_id = TabletId(table_id.0);
        let tablet = self.local_tablet_for_route(table_id, tablet_id)?;
        let start = span.start_key.as_ref().map(|key| RowKey {
            table_id,
            primary_key_bytes: key.clone(),
        });
        let end = span.end_key.as_ref().map(|key| RowKey {
            table_id,
            primary_key_bytes: key.clone(),
        });
        let resume = resume_after.map(|key| RowKey {
            table_id,
            primary_key_bytes: key.to_vec(),
        });
        let (max_rows, max_bytes) = (max_rows as usize, max_bytes as usize);
        let (start, end) = (start.as_ref(), end.as_ref());
        let page = if reverse {
            tablet.scan_page_reverse(transaction, start, end, max_rows, max_bytes)?
        } else {
            tablet.scan_page(
                transaction,
                start,
                end,
                resume.as_ref(),
                max_rows,
                max_bytes,
            )?
        };
        let rows = page
            .rows
            .into_iter()
            .map(|(key, row)| {
                Ok(ragnordb_common::rpc_codec::TabletScanRow {
                    key: key.primary_key_bytes,
                    row: encode_row(&row)?,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let next_resume_after = page.resume_after.map(|key| key.primary_key_bytes);
        Ok(TabletScanBatch {
            rows,
            intents: Vec::new(),
            exhausted: next_resume_after.is_none(),
            reverse,
            next_resume_after,
        })
    }

    fn distributed_scan_rows(
        &self,
        transaction: &Transaction,
        table_id: TableId,
        logical_span: &ScanSpan,
        context: &mut TabletRequestContext,
    ) -> Result<Vec<(RowKey, Row)>> {
        let gateway = self.tablet_gateway.clone().ok_or_else(|| {
            Error::UnsupportedSql(format!(
                "metadata table {} has no installed tablet gateway",
                table_id.0
            ))
        })?;
        context.check_active()?;
        let initial_routes = gateway.lookup_scan_routes(table_id, logical_span)?;
        context.check_active()?;
        validate_scan_route_cover(logical_span, &initial_routes)?;
        let identical_hash_spans = initial_routes.len() > 1
            && initial_routes
                .iter()
                .all(|route| route.span == *logical_span);
        let mut work = initial_routes
            .into_iter()
            .map(|route| PendingScanFragment {
                route,
                resume_after: None,
                topology_refreshes: 0,
            })
            .collect::<VecDeque<_>>();
        let mut progress = ScanProgress::new(transaction.start_ts(), logical_span.clone());
        let mut committed_rows = BTreeMap::<Vec<u8>, Row>::new();
        let mut resolved_intents = 0usize;

        while let Some(mut pending) = work.pop_front() {
            context.check_active()?;
            let request_id = context.next_read_request_id(pending.route.route.raft_group_id)?;
            let response =
                if self.is_local_compatibility_route(table_id, pending.route.route.tablet_id) {
                    self.local_scan_batch(
                        transaction,
                        table_id,
                        &pending.route.span,
                        pending.resume_after.as_deref(),
                        TABLET_SCAN_PAGE_ROWS,
                        TABLET_SCAN_PAGE_BYTES,
                        false,
                    )
                } else {
                    gateway.scan_page(
                        &pending.route.route,
                        request_id.clone(),
                        &pending.route.span,
                        pending.resume_after.as_deref(),
                        progress.read_ts,
                        TABLET_SCAN_PAGE_ROWS,
                        TABLET_SCAN_PAGE_BYTES,
                        context.remaining_timeout()?,
                        false,
                    )
                };

            let batch = match response {
                Ok(batch) => batch,
                Err(Error::StaleTabletEpoch { .. })
                    if pending.topology_refreshes < MAX_SCAN_TOPOLOGY_REFRESHES =>
                {
                    context.check_active()?;
                    let refreshed = changed_scan_routes(gateway.as_ref(), table_id, &pending.route)
                        .map_err(|error| scan_failure(pending.route.route.tablet_id, error))?;
                    context.check_active()?;
                    validate_scan_route_cover(&pending.route.span, &refreshed)
                        .map_err(|error| scan_failure(pending.route.route.tablet_id, error))?;
                    let refreshed = resume_scan_routes(
                        refreshed,
                        pending.resume_after.as_deref(),
                        pending.topology_refreshes + 1,
                        &mut progress,
                    )?;
                    for route in refreshed.into_iter().rev() {
                        work.push_front(route);
                    }
                    continue;
                }
                Err(error) => {
                    return Err(scan_failure(pending.route.route.tablet_id, error));
                }
            };

            context.check_active()?;
            let validation_request = ragnordb_common::rpc_codec::TabletScanRequest {
                request_id,
                tablet_id: pending.route.route.tablet_id,
                tablet_epoch: pending.route.route.tablet_epoch,
                start_key: pending.route.span.start_key.clone(),
                end_key: pending.route.span.end_key.clone(),
                resume_after: pending.resume_after.clone(),
                read_timestamp: progress.read_ts,
                max_rows: TABLET_SCAN_PAGE_ROWS,
                max_bytes: TABLET_SCAN_PAGE_BYTES,
                intent_only: false,
                reverse: false,
                rpc_attempt_id: None,
                deadline_remaining_ms: None,
            };
            batch.validate_for(&validation_request).map_err(|error| {
                scan_failure(
                    pending.route.route.tablet_id,
                    Error::CorruptData(error.to_string()),
                )
            })?;
            if !batch.intents.is_empty() {
                resolved_intents = resolved_intents.saturating_add(batch.intents.len());
                if resolved_intents > MAX_FOREGROUND_SCAN_INTENT_RESOLUTIONS {
                    return Err(scan_failure(
                        pending.route.route.tablet_id,
                        Error::TabletUnavailable {
                            reason: "foreground scan exceeded its bounded intent-resolution budget"
                                .to_string(),
                        },
                    ));
                }
                for intent in &batch.intents {
                    let row_key = RowKey {
                        table_id,
                        primary_key_bytes: intent.key.clone(),
                    };
                    let encoded_key = ragnordb_storage::key::encode_row_key(&row_key)?;
                    resolve_foreground_intent(
                        gateway.as_ref(),
                        &row_key,
                        &encoded_key,
                        &intent.lock,
                        context,
                    )
                    .map_err(|error| scan_failure(pending.route.route.tablet_id, error))?;
                }
                // Intent-only responses deliberately carry no cursor. Re-read
                // the same fragment after replicated resolution so newly
                // committed rows cannot be skipped by advancing past a lock.
                work.push_front(pending);
                continue;
            }

            for scan_row in batch.rows {
                let row_key = RowKey {
                    table_id,
                    primary_key_bytes: scan_row.key,
                };
                let encoded_key = ragnordb_storage::key::encode_row_key(&row_key)?;
                let row = decode_row(&scan_row.row)?;
                charge_row(Some(&context.memory), &row_key, &row)?;
                if committed_rows.insert(encoded_key, row).is_some() {
                    return Err(scan_failure(
                        pending.route.route.tablet_id,
                        Error::CorruptData(
                            "distributed scan returned the same logical row more than once"
                                .to_string(),
                        ),
                    ));
                }
            }

            if batch.exhausted && !identical_hash_spans {
                progress.mark_completed(pending.route.span)?;
            } else {
                if !batch.exhausted {
                    pending.resume_after = batch.next_resume_after;
                    work.push_front(pending);
                }
            }
        }

        if identical_hash_spans {
            progress.mark_completed(logical_span.clone())?;
        }

        if !progress.remaining.is_empty() {
            return Err(Error::CorruptData(
                "distributed scan exhausted its route work with logical spans remaining"
                    .to_string(),
            ));
        }

        // Remote tablet reads contain committed state only. Overlay the
        // transaction's deterministic write set after every required span has
        // succeeded so V1 still publishes an all-or-nothing result while
        // preserving read-your-writes for inserts, updates, and deletes.
        for (encoded_key, mutation) in transaction.write_set() {
            let row_key = decode_row_key(encoded_key)?;
            if row_key.table_id != table_id
                || !span_contains(logical_span, &row_key.primary_key_bytes)
            {
                continue;
            }
            match mutation {
                Mutation::Put(encoded_row) => {
                    committed_rows.insert(encoded_key.clone(), decode_row(encoded_row)?);
                }
                Mutation::Delete => {
                    committed_rows.remove(encoded_key);
                }
            }
        }

        committed_rows
            .into_iter()
            .map(|(encoded_key, row)| decode_row_key(&encoded_key).map(|key| (key, row)))
            .collect()
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn distributed_scan_each_row(
        &self,
        transaction: &Transaction,
        table_id: TableId,
        logical_span: &ScanSpan,
        request_context: Option<&mut TabletRequestContext>,
        mut page_rows: u32,
        reverse: bool,
        emit: &mut dyn FnMut(RowKey, Row) -> Result<bool>,
    ) -> Result<()> {
        let gateway = self.tablet_gateway.clone().ok_or_else(|| {
            Error::UnsupportedSql(format!(
                "metadata table {} has no installed tablet gateway",
                table_id.0
            ))
        })?;
        let request_context = request_context.ok_or_else(|| {
            Error::InvalidArgument("distributed scans require a tablet request context".to_string())
        })?;
        let width = self.row_width(table_id)?;
        let emit = &mut |key: RowKey, mut row: Row| {
            row.values.resize(width, Value::Null);
            emit(key, row)
        };
        request_context.check_active()?;
        let mut initial_routes = gateway.lookup_scan_routes(table_id, logical_span)?;
        request_context.check_active()?;
        validate_scan_route_cover(logical_span, &initial_routes)?;
        if initial_routes.len() > 1
            && initial_routes
                .iter()
                .all(|route| route.span == *logical_span)
        {
            let mut rows =
                self.distributed_scan_rows(transaction, table_id, logical_span, request_context)?;
            if reverse {
                rows.reverse();
            }
            for (key, row) in rows {
                request_context.check_active()?;
                if !emit(key, row)? {
                    break;
                }
            }
            return Ok(());
        }
        let mut overlay = Vec::new();
        for (encoded_key, mutation) in transaction.write_set() {
            let key = decode_row_key(encoded_key)?;
            if key.table_id == table_id && span_contains(logical_span, &key.primary_key_bytes) {
                overlay.push((key, mutation));
            }
        }
        if reverse {
            initial_routes.reverse();
            overlay.reverse();
        }
        let before = |left: &[u8], right: &[u8]| {
            if reverse { left > right } else { left < right }
        };
        let mut overlay = overlay.into_iter().peekable();
        let mut work = initial_routes
            .into_iter()
            .map(|route| PendingScanFragment {
                route,
                resume_after: None,
                topology_refreshes: 0,
            })
            .collect::<VecDeque<_>>();
        let mut progress = ScanProgress::new(transaction.start_ts(), logical_span.clone());
        let mut last_key = None::<Vec<u8>>;
        let mut resolved_intents = 0usize;

        while let Some(mut pending) = work.pop_front() {
            request_context.check_active()?;
            let request_id =
                request_context.next_read_request_id(pending.route.route.raft_group_id)?;
            let response =
                if self.is_local_compatibility_route(table_id, pending.route.route.tablet_id) {
                    self.local_scan_batch(
                        transaction,
                        table_id,
                        &pending.route.span,
                        pending.resume_after.as_deref(),
                        page_rows,
                        TABLET_SCAN_PAGE_BYTES,
                        reverse,
                    )
                } else {
                    gateway.scan_page(
                        &pending.route.route,
                        request_id.clone(),
                        &pending.route.span,
                        pending.resume_after.as_deref(),
                        progress.read_ts,
                        page_rows,
                        TABLET_SCAN_PAGE_BYTES,
                        request_context.remaining_timeout()?,
                        reverse,
                    )
                };
            let batch = match response {
                Ok(batch) => batch,
                Err(Error::StaleTabletEpoch { .. })
                    if pending.topology_refreshes < MAX_SCAN_TOPOLOGY_REFRESHES =>
                {
                    request_context.check_active()?;
                    let refreshed = changed_scan_routes(gateway.as_ref(), table_id, &pending.route)
                        .map_err(|error| scan_failure(pending.route.route.tablet_id, error))?;
                    request_context.check_active()?;
                    validate_scan_route_cover(&pending.route.span, &refreshed)
                        .map_err(|error| scan_failure(pending.route.route.tablet_id, error))?;
                    let mut routes = resume_scan_routes(
                        refreshed,
                        pending.resume_after.as_deref(),
                        pending.topology_refreshes + 1,
                        &mut progress,
                    )?;
                    if !reverse {
                        routes.reverse();
                    }
                    for route in routes {
                        work.push_front(route);
                    }
                    continue;
                }
                Err(error) => return Err(scan_failure(pending.route.route.tablet_id, error)),
            };
            request_context.check_active()?;
            let validation_request = ragnordb_common::rpc_codec::TabletScanRequest {
                request_id,
                tablet_id: pending.route.route.tablet_id,
                tablet_epoch: pending.route.route.tablet_epoch,
                start_key: pending.route.span.start_key.clone(),
                end_key: pending.route.span.end_key.clone(),
                resume_after: pending.resume_after.clone(),
                read_timestamp: progress.read_ts,
                max_rows: page_rows,
                max_bytes: TABLET_SCAN_PAGE_BYTES,
                intent_only: false,
                reverse,
                rpc_attempt_id: None,
                deadline_remaining_ms: None,
            };
            batch.validate_for(&validation_request).map_err(|error| {
                scan_failure(
                    pending.route.route.tablet_id,
                    Error::CorruptData(error.to_string()),
                )
            })?;
            page_rows = (page_rows * 4).min(TABLET_SCAN_PAGE_ROWS);
            if !batch.intents.is_empty() {
                resolved_intents = resolved_intents.saturating_add(batch.intents.len());
                if resolved_intents > MAX_FOREGROUND_SCAN_INTENT_RESOLUTIONS {
                    return Err(scan_failure(
                        pending.route.route.tablet_id,
                        Error::TabletUnavailable {
                            reason: "foreground scan exceeded its bounded intent-resolution budget"
                                .to_string(),
                        },
                    ));
                }
                for intent in &batch.intents {
                    let row_key = RowKey {
                        table_id,
                        primary_key_bytes: intent.key.clone(),
                    };
                    let encoded_key = ragnordb_storage::key::encode_row_key(&row_key)?;
                    resolve_foreground_intent(
                        gateway.as_ref(),
                        &row_key,
                        &encoded_key,
                        &intent.lock,
                        request_context,
                    )
                    .map_err(|error| scan_failure(pending.route.route.tablet_id, error))?;
                }
                work.push_front(pending);
                continue;
            }
            if reverse && !batch.reverse {
                let span = ScanSpan {
                    start_key: logical_span.start_key.clone(),
                    end_key: pending.route.span.end_key,
                };
                let rows =
                    self.distributed_scan_rows(transaction, table_id, &span, request_context)?;
                while let Some((key, mutation)) =
                    overlay.next_if(|(key, _)| !span_contains(&span, &key.primary_key_bytes))
                {
                    if !emit_pending(key, mutation, emit)? {
                        return Ok(());
                    }
                }
                for (key, row) in rows.into_iter().rev() {
                    request_context.check_active()?;
                    if !emit(key, row)? {
                        break;
                    }
                }
                return Ok(());
            }
            for scan_row in &batch.rows {
                request_context.check_active()?;
                if last_key
                    .as_deref()
                    .is_some_and(|last_key| !before(last_key, &scan_row.key))
                {
                    return Err(scan_failure(
                        pending.route.route.tablet_id,
                        Error::CorruptData(
                            "ordered distributed scan returned a duplicate or regressing key"
                                .to_string(),
                        ),
                    ));
                }
                last_key = Some(scan_row.key.clone());
                while let Some((key, mutation)) =
                    overlay.next_if(|(key, _)| before(&key.primary_key_bytes, &scan_row.key))
                {
                    if !emit_pending(key, mutation, emit)? {
                        return Ok(());
                    }
                }
                if let Some((key, mutation)) =
                    overlay.next_if(|(key, _)| key.primary_key_bytes == scan_row.key)
                {
                    if !emit_pending(key, mutation, emit)? {
                        return Ok(());
                    }
                    continue;
                }
                let row_key = RowKey {
                    table_id,
                    primary_key_bytes: scan_row.key.clone(),
                };
                if !emit(row_key, decode_row(&scan_row.row)?)? {
                    return Ok(());
                }
            }
            if batch.exhausted {
                progress.mark_completed(pending.route.span)?;
            } else {
                if reverse {
                    let start_key = batch.next_resume_after;
                    let end_key =
                        std::mem::replace(&mut pending.route.span.end_key, start_key.clone());
                    progress.mark_completed(ScanSpan { start_key, end_key })?;
                } else {
                    pending.resume_after = batch.next_resume_after;
                }
                work.push_front(pending);
            }
        }
        if !progress.remaining.is_empty() {
            return Err(Error::CorruptData(
                "streaming distributed scan left logical spans unfinished".to_string(),
            ));
        }
        for (key, mutation) in overlay {
            request_context.check_active()?;
            if !emit_pending(key, mutation, emit)? {
                break;
            }
        }
        Ok(())
    }

    pub(super) fn fetch_points(
        &self,
        transaction: &mut Transaction,
        keys: &[&RowKey],
        tablet_id: TabletId,
        request_context: Option<&TabletRequestContext>,
        track: bool,
    ) -> Result<Vec<Option<Option<Vec<u8>>>>> {
        let mut fetched = vec![None; keys.len()];
        let (Some(gateway), Some(context), [first, _, ..]) =
            (&self.tablet_gateway, request_context, keys)
        else {
            return Ok(fetched);
        };
        if self.is_local_compatibility_route(first.table_id, tablet_id) {
            return Ok(fetched);
        }
        for (batch, keys) in keys.chunks(MAX_CONCURRENT_POINT_READS).enumerate() {
            let timeout = context.remaining_timeout()?.min(POINT_READ_BATCH_TIMEOUT);
            let deadline = Instant::now() + timeout;
            let (sender, results) = std::sync::mpsc::channel();
            let mut tickets = Vec::with_capacity(keys.len());
            for (offset, key) in keys.iter().enumerate() {
                let encoded_key = ragnordb_storage::key::encode_row_key(key)?;
                let own = pending_point(transaction, &encoded_key);
                if track {
                    transaction.record_read(encoded_key)?;
                }
                if own.is_some() {
                    fetched[batch * MAX_CONCURRENT_POINT_READS + offset] = own;
                    continue;
                }
                let sender = sender.clone();
                let started = gateway.start_point_read(
                    (*key).clone(),
                    context.client_id,
                    transaction.start_ts(),
                    timeout,
                    Box::new(move |result| {
                        let _ = sender.send((offset, result));
                    }),
                );
                let Ok(ticket) = started else {
                    break;
                };
                tickets.push(ticket);
            }
            drop(sender);
            for _ in 0..tickets.len() {
                let remaining = deadline.saturating_duration_since(Instant::now());
                let Ok((offset, result)) = results.recv_timeout(remaining) else {
                    return Ok(fetched);
                };
                if let Ok(read) = result
                    && read.intent.is_none()
                {
                    fetched[batch * MAX_CONCURRENT_POINT_READS + offset] = Some(read.visible_row);
                }
            }
            context.check_active()?;
        }
        Ok(fetched)
    }

    fn row_width(&self, table_id: TableId) -> Result<usize> {
        self.schema_snapshot()
            .table_by_id(table_id)
            .map(|schema| schema.columns.len())
            .ok_or_else(|| Error::SchemaMismatch(format!("unknown table ID {}", table_id.0)))
    }

    pub(super) fn decode_stored_row(&self, table_id: TableId, bytes: &[u8]) -> Result<Row> {
        let mut row = decode_row(bytes)?;
        row.values.resize(self.row_width(table_id)?, Value::Null);
        Ok(row)
    }

    /// Read one row from the local compatibility tablet or the server gateway,
    /// overlaying a transaction's own pending mutation before consulting
    /// committed remote state.
    pub(super) fn point_row(
        &self,
        transaction: &mut Transaction,
        row_key: &RowKey,
        request_context: &mut Option<&mut TabletRequestContext>,
    ) -> Result<Option<Row>> {
        if let Some(context) = request_context.as_deref_mut() {
            context.check_active()?;
        }
        transaction.record_read(ragnordb_storage::key::encode_row_key(row_key)?)?;
        self.untracked_point_row(transaction, row_key, request_context)
    }

    pub(super) fn untracked_point_row(
        &self,
        transaction: &Transaction,
        row_key: &RowKey,
        request_context: &mut Option<&mut TabletRequestContext>,
    ) -> Result<Option<Row>> {
        let encoded_key = ragnordb_storage::key::encode_row_key(row_key)?;
        if let Some(mutation) = transaction.pending_write(&encoded_key) {
            return match mutation {
                Mutation::Put(encoded_row) => self
                    .decode_stored_row(row_key.table_id, encoded_row)
                    .map(Some),
                Mutation::Delete => Ok(None),
            };
        }

        let tablet_id = self.route_row_key(row_key)?;
        if self.is_local_compatibility_route(row_key.table_id, tablet_id) {
            let row = self
                .local_tablet_for_route(row_key.table_id, tablet_id)?
                .get(transaction, row_key);
            if let Some(context) = request_context.as_deref_mut() {
                context.check_active()?;
            }
            return row;
        }

        let gateway = self.tablet_gateway.clone().ok_or_else(|| {
            Error::UnsupportedSql(format!(
                "tablet {} for table {} is not installed on this SQL gateway",
                tablet_id.0, row_key.table_id.0
            ))
        })?;
        let request_context = match request_context {
            Some(context) => &mut **context,
            None => {
                return Err(Error::InvalidArgument(
                    "metadata-routed tablet access requires a request identity".to_string(),
                ));
            }
        };
        let encoded_key = ragnordb_storage::key::encode_row_key(row_key)?;
        for resolution_attempt in 0..=MAX_FOREGROUND_INTENT_RESOLUTIONS {
            let route =
                gateway.lookup_tablet_route(row_key.table_id, &row_key.primary_key_bytes)?;
            route
                .validate()
                .map_err(|error| Error::CorruptData(error.to_string()))?;
            let inspection = gateway.inspect_point(
                &route,
                request_context.next_read_request_id(route.raft_group_id)?,
                row_key.clone(),
                transaction.start_ts(),
                request_context.remaining_timeout()?,
            )?;
            request_context.check_active()?;

            let Some(lock) = inspection.intent else {
                return inspection
                    .visible_row
                    .map(|encoded_row| self.decode_stored_row(row_key.table_id, &encoded_row))
                    .transpose();
            };

            if resolution_attempt == MAX_FOREGROUND_INTENT_RESOLUTIONS {
                return Err(Error::TabletUnavailable {
                    reason: format!(
                        "row {} repeatedly acquired a new intent during foreground resolution",
                        lock.txn_id.0
                    ),
                });
            }
            resolve_foreground_intent(
                gateway.as_ref(),
                row_key,
                &encoded_key,
                &lock,
                request_context,
            )?;
        }

        Err(Error::TabletUnavailable {
            reason: "foreground intent resolution exceeded its bounded attempt count".to_string(),
        })
    }
}

fn validate_scan_route_cover(span: &ScanSpan, routes: &[TabletScanRoute]) -> Result<()> {
    if routes.is_empty() {
        return Err(Error::CorruptData(
            "metadata returned no owners for a non-empty logical scan span".to_string(),
        ));
    }

    let mut tablet_ids = BTreeSet::new();
    for route in routes {
        route
            .route
            .validate()
            .map_err(|error| Error::CorruptData(error.to_string()))?;
        route.span.validate()?;
        if !tablet_ids.insert(route.route.tablet_id) {
            return Err(Error::CorruptData(format!(
                "metadata returned tablet {} more than once for one scan span",
                route.route.tablet_id.0
            )));
        }
    }

    // Legacy hash metadata cannot express ordered ownership intervals. Every
    // bucket therefore receives the complete logical span and the executor
    // performs a final ordered merge. Authoritative range metadata instead
    // must form one exact adjacent cover.
    if routes.iter().all(|route| route.span == *span) {
        return Ok(());
    }

    let mut next_start = span.start_key.clone();
    for (index, route) in routes.iter().enumerate() {
        if route.span.start_key != next_start {
            return Err(Error::CorruptData(
                "metadata scan routes contain a gap, overlap, or are out of order".to_string(),
            ));
        }
        if route.span.end_key.is_none() && index + 1 != routes.len() {
            return Err(Error::CorruptData(
                "an unbounded scan fragment was followed by another route".to_string(),
            ));
        }
        next_start = route.span.end_key.clone();
    }
    if next_start != span.end_key {
        return Err(Error::CorruptData(
            "metadata scan routes do not cover the complete requested span".to_string(),
        ));
    }
    Ok(())
}

fn changed_scan_routes(
    gateway: &dyn TabletGateway,
    table_id: TableId,
    stale: &TabletScanRoute,
) -> Result<Vec<TabletScanRoute>> {
    let deadline = Instant::now() + SCAN_ROUTE_WAIT;
    loop {
        let routes = gateway.lookup_scan_routes(table_id, &stale.span)?;
        let unchanged = routes.iter().any(|next| {
            next.route.tablet_id == stale.route.tablet_id
                && next.route.tablet_epoch == stale.route.tablet_epoch
        });
        if !unchanged || Instant::now() >= deadline {
            return Ok(routes);
        }
        std::thread::sleep(SCAN_ROUTE_RETRY);
    }
}

fn resume_scan_routes(
    routes: Vec<TabletScanRoute>,
    resume_after: Option<&[u8]>,
    topology_refreshes: u32,
    progress: &mut ScanProgress,
) -> Result<Vec<PendingScanFragment>> {
    let mut fragments = Vec::with_capacity(routes.len());
    for route in routes {
        let route_is_finished = resume_after.is_some_and(|resume_after| {
            route
                .span
                .end_key
                .as_deref()
                .is_some_and(|end_key| end_key <= resume_after)
        });
        if route_is_finished {
            progress.mark_completed(route.span)?;
            continue;
        }
        let resume_for_route = resume_after
            .filter(|resume_after| {
                route
                    .span
                    .start_key
                    .as_deref()
                    .is_none_or(|start_key| start_key <= *resume_after)
            })
            .map(ToOwned::to_owned);
        fragments.push(PendingScanFragment {
            route,
            resume_after: resume_for_route,
            topology_refreshes,
        });
    }
    Ok(fragments)
}

fn scan_failure(tablet_id: TabletId, error: Error) -> Error {
    if matches!(
        error,
        Error::DistributedScanFailed { .. } | Error::WriteConflict(_)
    ) {
        // A transaction conflict carries restart-transaction semantics and
        // must not be flattened into the scan transport retry contract.
        return error;
    }
    let retryable = error.retry_action() == ragnordb_common::RetryAction::RetrySameRequest;
    Error::DistributedScanFailed {
        tablet_id,
        retryable,
        reason: error.to_string(),
    }
}

/// One row and its stable primary-key identity.
#[derive(Debug)]
pub(super) struct KeyedRow {
    pub(super) key: RowKey,
    pub(super) row: Row,
}

fn emit_pending(
    key: RowKey,
    mutation: &Mutation,
    emit: &mut dyn FnMut(RowKey, Row) -> Result<bool>,
) -> Result<bool> {
    match mutation {
        Mutation::Put(row) => emit(key, decode_row(row)?),
        Mutation::Delete => Ok(true),
    }
}

pub(super) fn span_contains(span: &ScanSpan, key: &[u8]) -> bool {
    span.start_key.as_deref().is_none_or(|start| start <= key)
        && span.end_key.as_deref().is_none_or(|end| key < end)
}

fn transaction_read_span(table_id: TableId, span: &ScanSpan) -> Result<TransactionReadSpan> {
    let encode = |key: &Option<Vec<u8>>| {
        key.clone()
            .map(|primary_key_bytes| {
                ragnordb_storage::key::encode_row_key(&RowKey {
                    table_id,
                    primary_key_bytes,
                })
            })
            .transpose()
    };
    TransactionReadSpan::new(table_id, encode(&span.start_key)?, encode(&span.end_key)?)
}
