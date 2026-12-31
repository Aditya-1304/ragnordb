use super::*;

/// SQL-facing TabletGateway wrapper that installs the initial lease atomically
/// with primary prewrite apply and observes terminal status apply.
#[derive(Clone)]
pub struct LifecycleTabletGateway {
    inner: TabletRpcClient,
    pub(super) registry: TransactionLifecycleRegistry,
}

impl LifecycleTabletGateway {
    pub fn new(inner: TabletRpcClient, registry: TransactionLifecycleRegistry) -> Self {
        Self { inner, registry }
    }

    fn submit(
        &self,
        route: &TabletRoute,
        request_id: RequestId,
        logical_command_id: Option<LogicalCommandId>,
        acknowledged_through: Option<u64>,
        mut command: TabletCommand,
        timeout: Duration,
    ) -> Result<TabletCommandApplyOutcome> {
        let mut initial_status = None;
        if let TabletCommand::Prewrite(prewrite) = &mut command
            && let Some(status) = prewrite.pending_status.as_ref()
        {
            let prepared = self
                .registry
                .prepare_primary_status(status, unix_time_millis())?;
            prewrite.pending_status = Some(prepared.clone());
            prewrite.ttl_ms = self.registry.lock_ttl_ms;
            initial_status = Some(prepared);
        }

        let encoded_command_bytes = measure_command_envelope(
            route,
            &request_id,
            logical_command_id,
            acknowledged_through,
            &command,
        );
        let encoded_command_bytes = match encoded_command_bytes {
            Ok(bytes) => bytes,
            Err(error) => {
                if let Some(status) = initial_status {
                    self.registry.release_reservation(status.txn_id);
                }
                return Err(error);
            }
        };
        let result = self.inner.submit_command_with_identity_and_ack(
            route,
            request_id,
            logical_command_id,
            acknowledged_through,
            command.clone(),
            timeout,
        );

        match result {
            Ok(outcome) => {
                if let TabletCommand::Prewrite(prewrite) = &command {
                    if let Some(status) = initial_status {
                        self.registry.activate(status, Instant::now());
                    }
                    self.registry.record_prewrite(
                        prewrite.txn_id,
                        route,
                        prewrite,
                        encoded_command_bytes,
                        !outcome.deduplicated,
                    );
                }
                match &command {
                    TabletCommand::Commit(command) if command.committed_status.is_some() => {
                        self.registry.unregister(command.txn_id);
                        metrics::counter_inc("ragnordb_txn_commits_total");
                    }
                    TabletCommand::PublishAbortedTransactionStatus(command) => {
                        self.registry.unregister(command.status_record.txn_id);
                        metrics::counter_inc("ragnordb_txn_aborts_total");
                    }
                    TabletCommand::ExpirePendingTransactionStatus(command) => {
                        self.registry.unregister(command.expected_status.txn_id);
                        metrics::counter_inc("ragnordb_txn_aborts_total");
                    }
                    TabletCommand::HeartbeatTransactionStatus(command) => {
                        self.registry.update_status(command.next_status.clone());
                    }
                    TabletCommand::ResolveIntent(_) => {
                        metrics::record_reader_intent_resolution();
                    }
                    _ => {}
                }
                Ok(outcome)
            }
            Err(error) => {
                if let Some(status) = initial_status {
                    if matches!(
                        error,
                        Error::ProposalUnavailable { .. }
                            | Error::TabletUnavailable { .. }
                            | Error::RequestOutcomeUnknown { .. }
                    ) {
                        // The proposal may have crossed Raft apply even though
                        // the caller lost its response. Heartbeats still read
                        // the authoritative record first and remove this
                        // provisional registration if it is absent.
                        self.registry.activate(status, Instant::now());
                        if let TabletCommand::Prewrite(prewrite) = &command {
                            self.registry.record_prewrite(
                                prewrite.txn_id,
                                route,
                                prewrite,
                                encoded_command_bytes,
                                true,
                            );
                        }
                    } else {
                        self.registry.release_reservation(status.txn_id);
                    }
                }
                Err(error)
            }
        }
    }
}

fn measure_command_envelope(
    route: &TabletRoute,
    request_id: &RequestId,
    logical_command_id: Option<LogicalCommandId>,
    acknowledged_through: Option<u64>,
    command: &TabletCommand,
) -> Result<usize> {
    let envelope = match logical_command_id {
        Some(identity) => TabletCommandEnvelope::new_with_logical_command_id_and_ack(
            request_id.clone(),
            identity,
            route.tablet_id,
            route.tablet_epoch,
            acknowledged_through,
            command.clone(),
        ),
        None => TabletCommandEnvelope::new(
            request_id.clone(),
            route.tablet_id,
            route.tablet_epoch,
            command.clone(),
        ),
    }
    .map_err(|error| Error::InvalidArgument(error.to_string()))?;
    envelope
        .encode()
        .map(|bytes| bytes.len())
        .map_err(|error| Error::InvalidArgument(error.to_string()))
}

impl TabletGateway for LifecycleTabletGateway {
    fn lookup_tablet_route(&self, table_id: TableId, key: &[u8]) -> Result<TabletRoute> {
        TabletGateway::lookup_tablet_route(&self.inner, table_id, key)
    }

    fn start_point_read(
        &self,
        row_key: RowKey,
        client_id: u128,
        read_timestamp: Timestamp,
        timeout: Duration,
        done: ragnordb_exec::PointReadCallback,
    ) -> Result<ragnordb_exec::PointReadTicket> {
        TabletGateway::start_point_read(
            &self.inner,
            row_key,
            client_id,
            read_timestamp,
            timeout,
            done,
        )
    }

    fn inspect_point(
        &self,
        route: &TabletRoute,
        request_id: RequestId,
        row_key: RowKey,
        read_timestamp: Timestamp,
        timeout: Duration,
    ) -> Result<TabletPointReadInspection> {
        TabletGateway::inspect_point(
            &self.inner,
            route,
            request_id,
            row_key,
            read_timestamp,
            timeout,
        )
    }

    fn transaction_status(
        &self,
        route: &TabletRoute,
        request_id: RequestId,
        txn_id: TxnId,
        timeout: Duration,
    ) -> Result<Option<TxnStatusRecord>> {
        TabletGateway::transaction_status(&self.inner, route, request_id, txn_id, timeout)
    }

    fn read_point(
        &self,
        route: &TabletRoute,
        request_id: RequestId,
        row_key: RowKey,
        read_timestamp: Timestamp,
        timeout: Duration,
    ) -> Result<Option<Vec<u8>>> {
        TabletGateway::read_point(
            &self.inner,
            route,
            request_id,
            row_key,
            read_timestamp,
            timeout,
        )
    }

    fn lookup_scan_routes(
        &self,
        table_id: TableId,
        span: &ScanSpan,
    ) -> Result<Vec<TabletScanRoute>> {
        TabletGateway::lookup_scan_routes(&self.inner, table_id, span)
    }

    fn scan_page(
        &self,
        route: &TabletRoute,
        request_id: RequestId,
        span: &ScanSpan,
        resume_after: Option<&[u8]>,
        read_timestamp: Timestamp,
        max_rows: u32,
        max_bytes: u32,
        timeout: Duration,
        reverse: bool,
    ) -> Result<TabletScanBatch> {
        TabletGateway::scan_page(
            &self.inner,
            route,
            request_id,
            span,
            resume_after,
            read_timestamp,
            max_rows,
            max_bytes,
            timeout,
            reverse,
        )
    }

    fn submit_command(
        &self,
        route: &TabletRoute,
        request_id: RequestId,
        command: TabletCommand,
        timeout: Duration,
    ) -> Result<TabletCommandApplyOutcome> {
        self.submit(route, request_id, None, None, command, timeout)
    }

    fn submit_command_with_identity(
        &self,
        route: &TabletRoute,
        request_id: RequestId,
        logical_command_id: LogicalCommandId,
        command: TabletCommand,
        timeout: Duration,
    ) -> Result<TabletCommandApplyOutcome> {
        self.submit(
            route,
            request_id,
            Some(logical_command_id),
            None,
            command,
            timeout,
        )
    }

    fn submit_command_with_identity_and_ack(
        &self,
        route: &TabletRoute,
        request_id: RequestId,
        logical_command_id: LogicalCommandId,
        acknowledged_through: Option<u64>,
        command: TabletCommand,
        timeout: Duration,
    ) -> Result<TabletCommandApplyOutcome> {
        self.submit(
            route,
            request_id,
            Some(logical_command_id),
            acknowledged_through,
            command,
            timeout,
        )
    }

    fn query_original_outcome(
        &self,
        route: &TabletRoute,
        request_id: RequestId,
        logical_command_id: LogicalCommandId,
        timeout: Duration,
    ) -> Result<Option<CachedTabletCommandOutcome>> {
        TabletGateway::query_original_outcome(
            &self.inner,
            route,
            request_id,
            logical_command_id,
            timeout,
        )
    }
}
