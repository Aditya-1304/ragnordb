use super::*;
use ragnordb_common::{
    catalog_codec::{ColumnDefinition, TableDefinition},
    command_codec::{CachedTabletCommandResult, TabletCommand},
    ids::{NodeId, RaftGroupId, ReplicaId, RequestId, TxnId},
    metadata_codec::PartitionSpec,
    rpc_codec::{ReplicaRoute, TabletRoute, TabletScanRow},
};
use ragnordb_sql::{analyze, parse_one, plan};
use ragnordb_tablet::command::TabletCommandApplyResult;
use ragnordb_txn::{LocalTransactionManager, TransactionFootprintPolicy, TransactionManager};

#[test]
fn root_identity_reset_does_not_restart_statement_deadline() {
    let mut context = TabletRequestContext::new_with_session_epoch(91, 4).unwrap();
    let cancelled = Arc::new(AtomicBool::new(false));
    let deadline = Instant::now() + Duration::from_secs(5);

    context
        .set_statement_deadline(deadline, cancelled, 5_000)
        .unwrap();
    context
        .reset_for_root_request_with_ack(91, 4, 37, Some(36))
        .unwrap();

    assert_eq!(context.deadline, deadline);
    assert_eq!(context.configured_timeout_ms, 5_000);
}

#[test]
fn cancelled_request_context_rejects_further_foreground_work() {
    let mut context = TabletRequestContext::new(91).unwrap();
    let cancelled = Arc::new(AtomicBool::new(false));

    context
        .set_statement_deadline(
            Instant::now() + Duration::from_secs(5),
            Arc::clone(&cancelled),
            5_000,
        )
        .unwrap();

    assert!(context.remaining_timeout().is_ok());
    cancelled.store(true, Ordering::Release);

    assert!(matches!(
        context.remaining_timeout(),
        Err(Error::ProposalUnavailable { .. })
    ));
}

#[test]
fn unsafe_gc_lease_fences_history_work_but_keeps_cleanup_available() {
    let mut context = TabletRequestContext::new(91).unwrap();
    let lease_healthy = Arc::new(AtomicBool::new(true));
    let lease_deadline = Arc::new(AtomicU64::new(wall_clock_millis() + 60_000));
    context.set_gc_protection_lease_health(
        Some(Arc::clone(&lease_healthy)),
        Some(Arc::clone(&lease_deadline)),
        0,
        true,
    );

    assert!(context.remaining_timeout().is_ok());
    lease_healthy.store(false, Ordering::Release);

    assert!(matches!(
        context.remaining_timeout(),
        Err(Error::ProposalUnavailable { reason })
            if reason.contains("history protection lease")
    ));

    context.set_gc_protection_lease_health(Some(lease_healthy), Some(lease_deadline), 0, false);
    assert!(context.remaining_timeout().is_ok());
}

/// Realistic bug caught: after process suspension, the renewal task and
/// health bit may still look successful even though the replicated lease
/// expired while the process was stopped.
#[test]
fn resumed_request_context_rejects_a_passively_expired_gc_lease() {
    let mut context = TabletRequestContext::new(91).unwrap();
    let lease_healthy = Arc::new(AtomicBool::new(true));
    let lease_deadline = Arc::new(AtomicU64::new(wall_clock_millis() + 60_000));
    context.set_gc_protection_lease_health(
        Some(lease_healthy),
        Some(Arc::clone(&lease_deadline)),
        0,
        true,
    );
    assert!(context.remaining_timeout().is_ok());

    // Model a scheduler pause that resumes after the shared wall-clock
    // deadline without relying on a sleep or changing the process clock.
    lease_deadline.store(wall_clock_millis().saturating_sub(1), Ordering::Release);

    assert!(matches!(
        context.remaining_timeout(),
        Err(Error::ProposalUnavailable { reason })
            if reason.contains("expired")
    ));
}

#[test]
fn foreground_rpc_budget_ends_before_the_skew_adjusted_lease_deadline() {
    let mut context = TabletRequestContext::new(91).unwrap();
    let lease_healthy = Arc::new(AtomicBool::new(true));
    let lease_deadline = Arc::new(AtomicU64::new(wall_clock_millis() + 10_000));
    context.set_gc_protection_lease_health(Some(lease_healthy), Some(lease_deadline), 2_000, true);

    let remaining = context.remaining_timeout().unwrap();
    assert!(remaining <= Duration::from_secs(8));
}

#[test]
fn statement_remaining_budget_only_decreases() {
    let mut context = TabletRequestContext::new(91).unwrap();

    context
        .set_statement_deadline(
            Instant::now() + Duration::from_secs(5),
            Arc::new(AtomicBool::new(false)),
            5_000,
        )
        .unwrap();

    let first = context.remaining_timeout().unwrap();
    std::thread::sleep(Duration::from_millis(5));
    let second = context.remaining_timeout().unwrap();

    assert!(second < first);
}

#[test]
fn ddl_publishes_coherent_schema_and_routing_snapshots() {
    let mut executor = LocalExecutor::new();
    let before = executor.published_view();
    let parsed = parse_one("CREATE TABLE users (id INT PRIMARY KEY, name TEXT)").unwrap();
    let plan = plan(analyze(&parsed, executor.catalog()).unwrap());

    executor.execute(plan, None).unwrap();

    let after = executor.published_view();
    assert!(after.generation() > before.generation());
    assert_eq!(after.schema().generation(), after.generation());
    assert_eq!(after.routing().generation(), after.generation());
    assert!(after.schema().table_by_name("users").is_some());
    assert!(after.routing().router(TableId(1)).is_some());
    assert!(before.schema().table_by_name("users").is_none());
}

struct StaticMetadata {
    definition: TableDefinition,
    descriptor: TabletDescriptor,
}

struct RefreshingMetadata {
    definition: TableDefinition,
    descriptors: Mutex<Vec<TabletDescriptor>>,
}

impl MetadataTableCreator for StaticMetadata {
    fn create_table(
        &self,
        _request: CreateTableRequest,
        _request_id: RequestId,
        _timeout: Duration,
    ) -> Result<TableDefinition> {
        Err(Error::NotImplemented("static test metadata is read-only"))
    }

    fn table_descriptors(&self, table_id: TableId) -> Result<Vec<TabletDescriptor>> {
        if table_id != TableId(self.definition.table_id) {
            return Err(Error::SchemaMismatch("unknown test table".to_string()));
        }
        Ok(vec![self.descriptor.clone()])
    }

    fn list_tables(&self) -> Vec<TableDefinition> {
        vec![self.definition.clone()]
    }
}

impl MetadataTableCreator for RefreshingMetadata {
    fn create_table(
        &self,
        _request: CreateTableRequest,
        _request_id: RequestId,
        _timeout: Duration,
    ) -> Result<TableDefinition> {
        Err(Error::NotImplemented(
            "refreshing test metadata is read-only",
        ))
    }

    fn table_descriptors(&self, table_id: TableId) -> Result<Vec<TabletDescriptor>> {
        if table_id != TableId(self.definition.table_id) {
            return Err(Error::SchemaMismatch("unknown test table".to_string()));
        }
        Ok(self.descriptors.lock().unwrap().clone())
    }

    fn list_tables(&self) -> Vec<TableDefinition> {
        vec![self.definition.clone()]
    }
}

struct RecordingGateway {
    route: TabletRoute,
    row_key: Vec<u8>,
    row: Vec<u8>,
    read_requests: Mutex<Vec<RequestId>>,
    commands: Mutex<Vec<(RequestId, TabletCommand)>>,
    unknown_outcome_once: Mutex<bool>,
    outcome_queries: Mutex<Vec<LogicalCommandId>>,
}

struct RecordingScanGateway {
    routes: Vec<TabletScanRoute>,
    rows: BTreeMap<TabletId, TabletScanRow>,
    failed_tablet: Option<TabletId>,
    stale_tablet_once: Mutex<Option<TabletId>>,
    replacement_routes: Mutex<Option<Vec<TabletScanRoute>>>,
    read_timestamps: Mutex<Vec<Timestamp>>,
    scan_tablets: Mutex<Vec<TabletId>>,
}

struct MovingRouteGateway {
    route: Mutex<TabletRoute>,
}

impl TabletGateway for MovingRouteGateway {
    fn lookup_tablet_route(&self, _table_id: TableId, _key: &[u8]) -> Result<TabletRoute> {
        Ok(self.route.lock().unwrap().clone())
    }

    fn read_point(
        &self,
        _route: &TabletRoute,
        _request_id: RequestId,
        _row_key: RowKey,
        _read_timestamp: Timestamp,
        _timeout: Duration,
    ) -> Result<Option<Vec<u8>>> {
        Ok(None)
    }

    fn submit_command(
        &self,
        _route: &TabletRoute,
        _request_id: RequestId,
        _command: TabletCommand,
        _timeout: Duration,
    ) -> Result<TabletCommandApplyOutcome> {
        Ok(TabletCommandApplyOutcome {
            result: TabletCommandApplyResult::SingleShardCommit,
            deduplicated: false,
            read_floor: ragnordb_common::ids::Timestamp(0),
        })
    }
}

impl TabletGateway for RecordingScanGateway {
    fn lookup_tablet_route(&self, _table_id: TableId, _key: &[u8]) -> Result<TabletRoute> {
        Err(Error::NotImplemented(
            "point reads are unused by this scan test",
        ))
    }

    fn read_point(
        &self,
        _route: &TabletRoute,
        _request_id: RequestId,
        _row_key: RowKey,
        _read_timestamp: Timestamp,
        _timeout: Duration,
    ) -> Result<Option<Vec<u8>>> {
        Err(Error::NotImplemented(
            "point reads are unused by this scan test",
        ))
    }

    fn lookup_scan_routes(
        &self,
        _table_id: TableId,
        span: &ScanSpan,
    ) -> Result<Vec<TabletScanRoute>> {
        let replacement_active = self.stale_tablet_once.lock().unwrap().is_none();
        let routes = replacement_active
            .then(|| self.replacement_routes.lock().unwrap().clone())
            .flatten()
            .unwrap_or_else(|| self.routes.clone());
        Ok(routes
            .into_iter()
            .filter(|route| {
                span.end_key.as_ref().is_none_or(|end| {
                    route
                        .span
                        .start_key
                        .as_ref()
                        .is_none_or(|start| start < end)
                }) && span
                    .start_key
                    .as_ref()
                    .is_none_or(|start| route.span.end_key.as_ref().is_none_or(|end| end > start))
            })
            .map(|mut route| {
                let owned = &mut route.span;
                owned.start_key = owned.start_key.take().max(span.start_key.clone());
                owned.end_key = [owned.end_key.take(), span.end_key.clone()]
                    .into_iter()
                    .flatten()
                    .min();
                route
            })
            .collect())
    }

    fn scan_page(
        &self,
        route: &TabletRoute,
        _request_id: RequestId,
        span: &ScanSpan,
        resume_after: Option<&[u8]>,
        read_timestamp: Timestamp,
        _max_rows: u32,
        _max_bytes: u32,
        _timeout: Duration,
        _reverse: bool,
    ) -> Result<TabletScanBatch> {
        self.read_timestamps.lock().unwrap().push(read_timestamp);
        self.scan_tablets.lock().unwrap().push(route.tablet_id);
        if self.failed_tablet == Some(route.tablet_id) {
            return Err(Error::TabletUnavailable {
                reason: "test tablet remains unavailable".to_string(),
            });
        }
        let stale_once = self
            .stale_tablet_once
            .lock()
            .unwrap()
            .is_some_and(|tablet| tablet == route.tablet_id);
        if stale_once && resume_after.is_some() {
            self.stale_tablet_once.lock().unwrap().take();
            return Err(Error::StaleTabletEpoch {
                current_epoch: route.tablet_epoch + 1,
                expected_epoch: route.tablet_epoch,
            });
        }
        let rows = if resume_after.is_none() {
            self.rows
                .get(&route.tablet_id)
                .filter(|row| span_contains(span, &row.key))
                .cloned()
                .into_iter()
                .collect()
        } else {
            Vec::new()
        };
        Ok(if stale_once {
            let next_resume_after = rows.last().map(|row| row.key.clone());
            TabletScanBatch {
                rows,
                intents: Vec::new(),
                next_resume_after,
                exhausted: false,
                reverse: false,
            }
        } else {
            TabletScanBatch {
                rows,
                intents: Vec::new(),
                next_resume_after: None,
                exhausted: true,
                reverse: false,
            }
        })
    }

    fn submit_command(
        &self,
        _route: &TabletRoute,
        _request_id: RequestId,
        _command: TabletCommand,
        _timeout: Duration,
    ) -> Result<TabletCommandApplyOutcome> {
        Err(Error::NotImplemented(
            "commands are unused by this scan test",
        ))
    }
}

impl TabletGateway for RecordingGateway {
    fn lookup_tablet_route(&self, _table_id: TableId, _key: &[u8]) -> Result<TabletRoute> {
        Ok(self.route.clone())
    }

    fn read_point(
        &self,
        _route: &TabletRoute,
        request_id: RequestId,
        row_key: RowKey,
        _read_timestamp: Timestamp,
        _timeout: Duration,
    ) -> Result<Option<Vec<u8>>> {
        self.read_requests.lock().unwrap().push(request_id);
        let encoded = ragnordb_storage::key::encode_row_key(&row_key)?;
        Ok((encoded == self.row_key).then(|| self.row.clone()))
    }

    fn submit_command(
        &self,
        _route: &TabletRoute,
        request_id: RequestId,
        command: TabletCommand,
        _timeout: Duration,
    ) -> Result<TabletCommandApplyOutcome> {
        self.commands.lock().unwrap().push((request_id, command));
        Ok(TabletCommandApplyOutcome {
            result: TabletCommandApplyResult::SingleShardCommit,
            deduplicated: false,
            read_floor: ragnordb_common::ids::Timestamp(0),
        })
    }

    fn submit_command_with_identity_and_ack(
        &self,
        route: &TabletRoute,
        request_id: RequestId,
        _logical_command_id: LogicalCommandId,
        _acknowledged_through: Option<u64>,
        command: TabletCommand,
        timeout: Duration,
    ) -> Result<TabletCommandApplyOutcome> {
        let mut unknown_outcome_once = self.unknown_outcome_once.lock().unwrap();
        if *unknown_outcome_once {
            *unknown_outcome_once = false;
            return Err(Error::RequestOutcomeUnknown {
                identity: "recording-gateway-test-command".to_string(),
            });
        }
        drop(unknown_outcome_once);
        self.submit_command(route, request_id, command, timeout)
    }

    fn query_original_outcome(
        &self,
        _route: &TabletRoute,
        _request_id: RequestId,
        logical_command_id: LogicalCommandId,
        _timeout: Duration,
    ) -> Result<Option<CachedTabletCommandOutcome>> {
        self.outcome_queries
            .lock()
            .unwrap()
            .push(logical_command_id);
        Ok(Some(CachedTabletCommandOutcome::Applied(
            CachedTabletCommandResult::SingleShardCommit,
        )))
    }
}

fn tablet_route(tablet_id: TabletId, raft_group_id: RaftGroupId) -> TabletRoute {
    TabletRoute {
        raft_group_id,
        tablet_id,
        tablet_epoch: 1,
        leader_replica_id: ReplicaId(1),
        replicas: vec![ReplicaRoute {
            replica_id: ReplicaId(1),
            node_id: NodeId(1),
        }]
        .into(),
    }
}

#[test]
fn participant_owner_move_after_pending_fails_closed_before_dispatch() {
    let table_id = TableId(42);
    let key =
        ragnordb_storage::key::encode_row_key(&make_row_key(table_id, &[Value::Int(5)]).unwrap())
            .unwrap();
    let old_route = tablet_route(TabletId(142), RaftGroupId(242));
    let new_route = tablet_route(TabletId(143), RaftGroupId(243));
    let gateway: SharedTabletGateway = Arc::new(MovingRouteGateway {
        route: Mutex::new(new_route),
    });
    let mut transaction = Transaction::new(TxnId(700), Timestamp(10)).unwrap();
    transaction
        .buffer_put(
            key.clone(),
            encode_row(&Row {
                values: vec![Value::Int(5), Value::Text("five".to_string())],
            })
            .unwrap(),
        )
        .unwrap();
    let mut coordinator = DistributedTransactionCoordinator::new(
        transaction,
        ClientRequestId {
            client_id: 700,
            session_epoch: 1,
            request_sequence: 1,
        },
        key.clone(),
    )
    .unwrap();
    let old_participant = participant_route(&old_route).unwrap();
    coordinator
        .set_participant_route(key.clone(), old_participant)
        .unwrap();
    coordinator.set_status_route(old_participant).unwrap();
    let plan = coordinator
        .participant_command_plan(ParticipantCommandPhase::Prewrite, &key)
        .unwrap();
    let request_context = TabletRequestContext::new(700).unwrap();
    let dispatcher = GatewayTransactionDispatcher::new(gateway, &request_context, true);

    let error = dispatcher.tablet_route_for_plan(&plan).unwrap_err();

    assert!(matches!(
        error,
        ParticipantDispatchError::Unavailable { .. }
    ));
    assert!(
        dispatcher
            .owner_change_after_pending
            .load(Ordering::Acquire)
    );
}

fn remote_executor() -> (LocalExecutor, Arc<RecordingGateway>, RowKey) {
    let table_id = TableId(42);
    let tablet_id = TabletId(142);
    let row_key = RowKey {
        table_id,
        primary_key_bytes: make_row_key(table_id, &[Value::Int(7)])
            .unwrap()
            .primary_key_bytes,
    };
    let descriptor = TabletDescriptor {
        tablet_id,
        table_id,
        raft_group_id: RaftGroupId(242),
        tablet_epoch: 1,
        partition: PartitionSpec::Hash {
            bucket: 0,
            bucket_count: 1,
        },
    };
    let definition = TableDefinition {
        table_id: table_id.0,
        name: "remote_users".to_string(),
        columns: vec![
            ColumnDefinition {
                column_id: ColumnId(1),
                name: "id".to_string(),
                ty: DataType::Int,
                nullable: false,
            },
            ColumnDefinition {
                column_id: ColumnId(2),
                name: "name".to_string(),
                ty: DataType::Text,
                nullable: false,
            },
        ],
        primary_key_column_ids: vec![ColumnId(1)],
        schema_version: 1,
        tablet_count: 1,
        index: None,
    };
    let route = TabletRoute {
        raft_group_id: descriptor.raft_group_id,
        tablet_id,
        tablet_epoch: descriptor.tablet_epoch,
        leader_replica_id: ReplicaId(1),
        replicas: vec![ReplicaRoute {
            replica_id: ReplicaId(1),
            node_id: NodeId(9),
        }]
        .into(),
    };
    let row = Row {
        values: vec![Value::Int(7), Value::Text("alice".to_string())],
    };
    let gateway = Arc::new(RecordingGateway {
        route,
        row_key: ragnordb_storage::key::encode_row_key(&row_key).unwrap(),
        row: encode_row(&row).unwrap(),
        read_requests: Mutex::new(Vec::new()),
        commands: Mutex::new(Vec::new()),
        unknown_outcome_once: Mutex::new(false),
        outcome_queries: Mutex::new(Vec::new()),
    });
    let mut executor = LocalExecutor::new();
    executor.replace_metadata_table_creator(Arc::new(StaticMetadata {
        definition,
        descriptor,
    }));
    executor.refresh_metadata_catalog().unwrap();
    executor.replace_tablet_gateway(gateway.clone());
    (executor, gateway, row_key)
}

#[test]
fn oversized_participant_command_is_rejected_before_any_proposal() {
    // This catches partial transaction durability when a later participant
    // command exceeds its serialized size cap after the primary was sent.
    let (executor, gateway, row_key) = remote_executor();
    let key = ragnordb_storage::key::encode_row_key(&row_key).unwrap();
    let row = encode_row(&Row {
        values: vec![Value::Int(7), Value::Text("command-size-check".to_string())],
    })
    .unwrap();
    let mut transaction = Transaction::new_with_policy(
        TxnId(701),
        Timestamp(10),
        TransactionFootprintPolicy {
            max_participant_command_bytes: 1,
            ..TransactionFootprintPolicy::default()
        },
    )
    .unwrap();
    transaction.buffer_put(key, row).unwrap();
    let request_context = TabletRequestContext::new(701).unwrap();

    let error = executor
        .prepare_distributed_transaction(transaction, &request_context)
        .unwrap_err();

    assert!(matches!(error, Error::InvalidArgument(_)));
    assert!(gateway.commands.lock().unwrap().is_empty());
}

fn remote_scan_executor(
    failed_tablet: Option<TabletId>,
) -> (LocalExecutor, Arc<RecordingScanGateway>) {
    let table_id = TableId(52);
    let first_key = make_row_key(table_id, &[Value::Int(1)]).unwrap();
    let second_key = make_row_key(table_id, &[Value::Int(2)]).unwrap();
    let boundary = second_key.primary_key_bytes.clone();
    let descriptors = vec![
        TabletDescriptor {
            tablet_id: TabletId(152),
            table_id,
            raft_group_id: RaftGroupId(252),
            tablet_epoch: 1,
            partition: PartitionSpec::Range {
                start_key: Vec::new(),
                end_key: boundary.clone(),
            },
        },
        TabletDescriptor {
            tablet_id: TabletId(153),
            table_id,
            raft_group_id: RaftGroupId(253),
            tablet_epoch: 1,
            partition: PartitionSpec::Range {
                start_key: boundary.clone(),
                end_key: Vec::new(),
            },
        },
    ];
    let definition = TableDefinition {
        table_id: table_id.0,
        name: "remote_scan".to_string(),
        columns: vec![
            ColumnDefinition {
                column_id: ColumnId(1),
                name: "id".to_string(),
                ty: DataType::Int,
                nullable: false,
            },
            ColumnDefinition {
                column_id: ColumnId(2),
                name: "name".to_string(),
                ty: DataType::Text,
                nullable: false,
            },
        ],
        primary_key_column_ids: vec![ColumnId(1)],
        schema_version: 1,
        tablet_count: 1,
        index: None,
    };
    let routes = descriptors
        .iter()
        .map(|descriptor| TabletScanRoute {
            route: TabletRoute {
                raft_group_id: descriptor.raft_group_id,
                tablet_id: descriptor.tablet_id,
                tablet_epoch: descriptor.tablet_epoch,
                leader_replica_id: ReplicaId(1),
                replicas: vec![ReplicaRoute {
                    replica_id: ReplicaId(1),
                    node_id: NodeId(9),
                }]
                .into(),
            },
            span: match &descriptor.partition {
                PartitionSpec::Range { start_key, end_key } => ScanSpan::new(
                    (!start_key.is_empty()).then(|| start_key.clone()),
                    (!end_key.is_empty()).then(|| end_key.clone()),
                )
                .unwrap(),
                PartitionSpec::Hash { .. } => unreachable!(),
            },
        })
        .collect::<Vec<_>>();
    let rows = BTreeMap::from([
        (
            TabletId(152),
            TabletScanRow {
                key: first_key.primary_key_bytes,
                row: encode_row(&Row {
                    values: vec![Value::Int(1), Value::Text("first".to_string())],
                })
                .unwrap(),
            },
        ),
        (
            TabletId(153),
            TabletScanRow {
                key: second_key.primary_key_bytes,
                row: encode_row(&Row {
                    values: vec![Value::Int(2), Value::Text("second".to_string())],
                })
                .unwrap(),
            },
        ),
        (
            TabletId(154),
            TabletScanRow {
                key: make_row_key(table_id, &[Value::Int(1)])
                    .unwrap()
                    .primary_key_bytes,
                row: encode_row(&Row {
                    values: vec![Value::Int(1), Value::Text("first".to_string())],
                })
                .unwrap(),
            },
        ),
    ]);
    let gateway = Arc::new(RecordingScanGateway {
        routes,
        rows,
        failed_tablet,
        stale_tablet_once: Mutex::new(None),
        replacement_routes: Mutex::new(None),
        read_timestamps: Mutex::new(Vec::new()),
        scan_tablets: Mutex::new(Vec::new()),
    });
    let mut executor = LocalExecutor::new();
    executor.replace_metadata_table_creator(Arc::new(RefreshingMetadata {
        definition,
        descriptors: Mutex::new(descriptors),
    }));
    executor.refresh_metadata_catalog().unwrap();
    executor.replace_tablet_gateway(gateway.clone());
    (executor, gateway)
}

/// Realistic bug caught: metadata tables previously rejected every scan,
/// so rows owned by multiple range tablets could never be returned through
/// an arbitrary SQL gateway at one snapshot timestamp.
#[test]
fn metadata_scan_fans_out_in_key_order_at_one_read_timestamp() {
    let (mut executor, gateway) = remote_scan_executor(None);
    let plan = build(&executor, "SELECT id, name FROM remote_scan");
    let mut transaction = Transaction::new(TxnId(1), Timestamp(77)).unwrap();
    let mut context = TabletRequestContext::new(900).unwrap();

    let result = executor
        .execute_with_request_context(plan, Some(&mut transaction), &mut context)
        .unwrap();
    let ExecutionResult::Query(result) = result else {
        panic!("expected query result");
    };
    assert_eq!(
        result.rows,
        vec![
            Row {
                values: vec![Value::Int(1), Value::Text("first".to_string())]
            },
            Row {
                values: vec![Value::Int(2), Value::Text("second".to_string())]
            },
        ]
    );
    assert_eq!(
        gateway.read_timestamps.lock().unwrap().as_slice(),
        &[Timestamp(77), Timestamp(77)]
    );
}

#[test]
fn metadata_scan_merges_buffered_writes_in_key_order() {
    let (mut executor, _) = remote_scan_executor(None);
    let mut transaction = Transaction::new(TxnId(1), Timestamp(77)).unwrap();
    let mut context = TabletRequestContext::new(903).unwrap();
    let key = |id| {
        ragnordb_storage::key::encode_row_key(
            &make_row_key(TableId(52), &[Value::Int(id)]).unwrap(),
        )
        .unwrap()
    };
    let row = |id, name: &str| Row {
        values: vec![Value::Int(id), Value::Text(name.to_string())],
    };
    for (id, name) in [(0, "before"), (1, "updated"), (3, "after")] {
        transaction
            .buffer_put(key(id), encode_row(&row(id, name)).unwrap())
            .unwrap();
    }
    transaction.buffer_delete(key(2)).unwrap();

    let mut run = |sql: &str| {
        let plan = build(&executor, sql);
        executor
            .execute_with_request_context(plan, Some(&mut transaction), &mut context)
            .unwrap()
    };
    let mut rows = |sql: &str| match run(sql) {
        ExecutionResult::Query(result) => result.rows,
        other => panic!("expected query result, got {other:?}"),
    };
    assert_eq!(
        rows("SELECT id, name FROM remote_scan"),
        vec![row(0, "before"), row(1, "updated"), row(3, "after")]
    );
    assert_eq!(
        rows("SELECT id, name FROM remote_scan WHERE id > 0 AND id < 3"),
        vec![row(1, "updated")]
    );
    assert_eq!(
        rows("SELECT id, name FROM remote_scan WHERE id >= 2"),
        vec![row(3, "after")]
    );
    run("UPDATE remote_scan SET name = 'changed' WHERE id >= 2");
    run("DELETE FROM remote_scan WHERE id < 1");
    let mut rows = |sql: &str| match run(sql) {
        ExecutionResult::Query(result) => result.rows,
        other => panic!("expected query result, got {other:?}"),
    };
    assert_eq!(
        rows("SELECT id, name FROM remote_scan"),
        vec![row(1, "updated"), row(3, "changed")]
    );
}

/// Realistic bug caught: a stale epoch during a partially consumed tablet
/// range could restart the whole scan or keep the stale tablet ID, causing
/// duplicate rows or an omitted split successor.
#[test]
fn metadata_scan_reroutes_only_the_unfinished_span_after_stale_epoch() {
    let (mut executor, gateway) = remote_scan_executor(None);
    *gateway.stale_tablet_once.lock().unwrap() = Some(TabletId(152));
    let mut replacement = gateway.routes[0].clone();
    replacement.route.tablet_id = TabletId(154);
    replacement.route.raft_group_id = RaftGroupId(254);
    *gateway.replacement_routes.lock().unwrap() =
        Some(vec![replacement, gateway.routes[1].clone()]);

    let plan = build(&executor, "SELECT id, name FROM remote_scan");
    let mut transaction = Transaction::new(TxnId(1), Timestamp(77)).unwrap();
    let mut context = TabletRequestContext::new(902).unwrap();
    let result = executor
        .execute_with_request_context(plan, Some(&mut transaction), &mut context)
        .unwrap();
    let ExecutionResult::Query(result) = result else {
        panic!("expected query result");
    };
    assert_eq!(result.rows.len(), 2);
    assert_eq!(
        gateway.scan_tablets.lock().unwrap().as_slice(),
        &[TabletId(152), TabletId(152), TabletId(154), TabletId(153)]
    );
}

/// Realistic bug caught: returning rows from healthy tablets before a
/// failed tablet was discovered would turn an incomplete distributed scan
/// into an apparently successful V1 result.
#[test]
fn metadata_scan_fails_whole_result_and_identifies_unavailable_tablet() {
    let (mut executor, _) = remote_scan_executor(Some(TabletId(153)));
    let plan = build(&executor, "SELECT id, name FROM remote_scan");
    let mut transaction = Transaction::new(TxnId(1), Timestamp(77)).unwrap();
    let mut context = TabletRequestContext::new(901).unwrap();

    assert!(matches!(
        executor.execute_with_request_context(plan, Some(&mut transaction), &mut context),
        Err(Error::DistributedScanFailed {
            tablet_id: TabletId(153),
            retryable: true,
            ..
        })
    ));
}

/// Realistic bug caught: a committed tablet epoch change previously made
/// every later metadata refresh fail as corruption, permanently pinning
/// the SQL gateway to a stale route after a split, merge, or reassignment.
#[test]
fn metadata_refresh_replaces_a_complete_changed_route() {
    let table_id = TableId(42);
    let metadata = Arc::new(RefreshingMetadata {
        definition: TableDefinition {
            table_id: table_id.0,
            name: "refreshable".to_string(),
            columns: vec![ColumnDefinition {
                column_id: ColumnId(1),
                name: "id".to_string(),
                ty: DataType::Int,
                nullable: false,
            }],
            primary_key_column_ids: vec![ColumnId(1)],
            schema_version: 1,
            tablet_count: 1,
            index: None,
        },
        descriptors: Mutex::new(vec![TabletDescriptor {
            tablet_id: TabletId(142),
            table_id,
            raft_group_id: RaftGroupId(242),
            tablet_epoch: 1,
            partition: PartitionSpec::Range {
                start_key: Vec::new(),
                end_key: Vec::new(),
            },
        }]),
    });
    let mut executor = LocalExecutor::new();
    executor.replace_metadata_table_creator(metadata.clone());
    executor.refresh_metadata_catalog().unwrap();

    *metadata.descriptors.lock().unwrap() = vec![
        TabletDescriptor {
            tablet_id: TabletId(143),
            table_id,
            raft_group_id: RaftGroupId(243),
            tablet_epoch: 2,
            partition: PartitionSpec::Range {
                start_key: Vec::new(),
                end_key: vec![0x80],
            },
        },
        TabletDescriptor {
            tablet_id: TabletId(144),
            table_id,
            raft_group_id: RaftGroupId(244),
            tablet_epoch: 2,
            partition: PartitionSpec::Range {
                start_key: vec![0x80],
                end_key: Vec::new(),
            },
        },
    ];
    executor.refresh_metadata_catalog().unwrap();

    let route = executor.tablet_routers.get(&table_id).unwrap();
    assert_eq!(route.route_scan(), vec![TabletId(143), TabletId(144)]);
}

fn build(executor: &LocalExecutor, sql: &str) -> Plan {
    let parsed = parse_one(sql).unwrap();
    let bound = analyze(&parsed, executor.catalog()).unwrap();

    plan(bound)
}

fn create_memberships(executor: &mut LocalExecutor) {
    let create = build(
        executor,
        "CREATE TABLE memberships (
                user_id INT,
                group_id INT,
                role TEXT NOT NULL,
                PRIMARY KEY (user_id, group_id)
            )",
    );

    executor.execute(create, None).unwrap();
}

fn select_access_path(executor: &LocalExecutor, sql: &str) -> AccessPath {
    let Plan::Select(select) = build(executor, sql) else {
        panic!("expected SELECT plan");
    };

    let schema = executor.resolve_table(&select.table).unwrap();

    choose_access_path(schema.as_ref(), select.filter.as_ref()).unwrap()
}

#[test]
fn access_path_selection_requires_the_complete_primary_key() {
    let mut executor = LocalExecutor::new();
    create_memberships(&mut executor);
    let span = |start: &[Value], end: &[Value]| {
        let encode =
            |values: &[Value]| Some(ragnordb_storage::key::encode_primary_key(values).unwrap());
        ScanSpan::new(encode(start), encode(end)).unwrap()
    };

    assert_eq!(
        select_access_path(
            &executor,
            "SELECT role FROM memberships
                 WHERE group_id = 20 AND user_id = 1",
        ),
        AccessPath::Point(make_row_key(TableId(1), &[Value::Int(1), Value::Int(20)]).unwrap())
    );

    assert_eq!(
        select_access_path(&executor, "SELECT role FROM memberships WHERE user_id = 1",),
        AccessPath::Scan(span(&[Value::Int(1)], &[Value::Int(2)]))
    );

    assert_eq!(
        select_access_path(
            &executor,
            "SELECT role FROM memberships
                 WHERE user_id = 1 AND group_id > 5 AND 9 >= group_id AND group_id > 2",
        ),
        AccessPath::Scan(span(
            &[Value::Int(1), Value::Int(6)],
            &[Value::Int(1), Value::Int(10)]
        ))
    );

    assert_eq!(
        select_access_path(
            &executor,
            "SELECT role FROM memberships WHERE user_id > 5 AND user_id < 6",
        ),
        AccessPath::Empty
    );

    assert_eq!(
        select_access_path(
            &executor,
            "SELECT role FROM memberships WHERE user_id > 5 OR group_id = 1",
        ),
        AccessPath::Scan(ScanSpan::unbounded())
    );

    assert_eq!(
        select_access_path(
            &executor,
            "SELECT role FROM memberships
                 WHERE user_id = 1 AND user_id = 2 AND group_id = 20",
        ),
        AccessPath::Empty
    );
}

/// Realistic bug caught: metadata-backed tables were visible to SQL
/// analysis but a point read still attempted to access a missing local
/// coordinator instead of using the gateway route.
#[test]
fn metadata_point_select_reads_through_tablet_gateway() {
    let (mut executor, gateway, _) = remote_executor();
    let plan = build(&executor, "SELECT name FROM remote_users WHERE id = 7");
    let mut transaction = Transaction::new(TxnId(1), Timestamp(10)).unwrap();
    let mut context = TabletRequestContext::new(77).unwrap();

    let result = executor
        .execute_with_request_context(plan, Some(&mut transaction), &mut context)
        .unwrap();

    let ExecutionResult::Query(result) = result else {
        panic!("expected a query result");
    };
    assert_eq!(
        result.rows,
        vec![Row {
            values: vec![Value::Text("alice".to_string())],
        }]
    );
    assert_eq!(gateway.read_requests.lock().unwrap().len(), 1);
    assert_eq!(gateway.read_requests.lock().unwrap()[0].client_id, 77);
}

/// Realistic bug caught: a single-tablet mutation on a remote metadata
/// route could be buffered locally but had no commit path, causing the
/// gateway to reject the transaction after SQL had accepted the write.
#[test]
fn metadata_single_table_insert_submits_one_replicated_command() {
    let (mut executor, gateway, _) = remote_executor();
    let plan = build(
        &executor,
        "INSERT INTO remote_users (id, name) VALUES (8, 'alice')",
    );
    let mut manager = LocalTransactionManager::new();
    let mut transaction = manager.begin_transaction().unwrap();
    let txn_id = transaction.id();
    let mut context = TabletRequestContext::new(88).unwrap();

    let result = executor
        .execute_with_request_context(plan, Some(&mut transaction), &mut context)
        .unwrap();
    assert_eq!(
        result,
        ExecutionResult::Mutation {
            operation: DmlOperation::Insert,
            affected_rows: 1,
            returning: None,
        }
    );

    let outcome = executor
        .commit_transaction_outcome_with_request_context(transaction, &mut manager, &mut context)
        .unwrap();
    assert_eq!(outcome.committed_writes, 1);
    assert_eq!(gateway.commands.lock().unwrap().len(), 1);
    let (request_id, command) = &gateway.commands.lock().unwrap()[0];
    assert_eq!((request_id.client_id >> 64) as u64, txn_id.0);
    assert_eq!(request_id.raft_group_id, RaftGroupId(242));
    assert!(matches!(command, TabletCommand::SingleShardCommit(_)));
}

/// Realistic bug caught: two logical tablet commands emitted by one SQL
/// request reused the transport sequence as their durable identity,
/// allowing a retry of the second command to collide with the first.
#[test]
fn logical_command_ordinals_share_one_root_request_identity() {
    let mut context = TabletRequestContext::new_with_session_epoch(91, 4).unwrap();
    context.reset_for_root_request(91, 4, 37).unwrap();

    let first = context
        .next_logical_command_id(CommandKind::SingleShardCommit)
        .unwrap();
    let second = context
        .next_logical_command_id(CommandKind::SingleShardCommit)
        .unwrap();

    assert_eq!(first.client_request_id, second.client_request_id);
    assert_eq!(first.client_request_id.request_sequence, 37);
    assert_eq!(first.command_ordinal, 1);
    assert_eq!(second.command_ordinal, 2);
}

/// Realistic bug caught: a metadata-owned tablet has no local SQL mirror,
/// so follower-side derived-state publication must not reject a committed
/// Raft command merely because there is no local coordinator to update.
#[test]
fn metadata_replicated_commit_does_not_require_a_local_sql_mirror() {
    let (mut executor, _, row_key) = remote_executor();
    let encoded_key = ragnordb_storage::key::encode_row_key(&row_key).unwrap();
    let command = SingleShardCommitCommand {
        txn_id: TxnId(1),
        start_timestamp: Timestamp(1),
        commit_timestamp: Timestamp(2),
        writes: vec![WriteEntry {
            key: encoded_key,
            row: Some(Row {
                values: vec![Value::Int(7), Value::Text("alice".to_string())],
            }),
            op: WriteKind::Put,
        }],
    };

    assert_eq!(executor.apply_replicated_commit(&command).unwrap(), 0);
}

/// Realistic bug caught: a point-read sequence was previously counted as a
/// command sequence, so implicit autocommit sent its first commit with
/// sequence two and the tablet rejected it as a gap.
#[test]
fn implicit_remote_commit_uses_its_transaction_identity() {
    let (mut executor, gateway, _) = remote_executor();
    let mut session = SqlSession::with_client_id(99);
    let mut manager = LocalTransactionManager::new();

    let result = session
        .execute_sql(
            "INSERT INTO remote_users (id, name) VALUES (8, 'alice')",
            &mut executor,
            &mut manager,
        )
        .unwrap();

    assert!(matches!(
        result,
        ExecutionResult::Mutation {
            affected_rows: 1,
            ..
        }
    ));
    let reads = gateway.read_requests.lock().unwrap();
    let commands = gateway.commands.lock().unwrap();
    assert_eq!(reads.len(), 1);
    assert_eq!(commands.len(), 1);
    assert_eq!(reads[0].client_id, 99);
    assert_eq!(reads[0].sequence, 1);
    let TabletCommand::SingleShardCommit(commit) = &commands[0].1 else {
        panic!("expected a single-shard commit");
    };
    assert_eq!((commands[0].0.client_id >> 64) as u64, commit.txn_id.0);
}

/// Realistic bug caught: a command response can be lost after the tablet
/// has durably applied the mutation. The executor must query the original
/// logical identity and accept its retained outcome without submitting a
/// second command that could duplicate the write.
#[test]
fn unknown_remote_commit_queries_original_outcome_without_resubmission() {
    let (mut executor, gateway, _) = remote_executor();
    *gateway.unknown_outcome_once.lock().unwrap() = true;
    let mut session = SqlSession::with_client_id(100);
    let mut manager = LocalTransactionManager::new();

    let result = session
        .execute_sql(
            "INSERT INTO remote_users (id, name) VALUES (8, 'alice')",
            &mut executor,
            &mut manager,
        )
        .unwrap();

    assert!(matches!(
        result,
        ExecutionResult::Mutation {
            affected_rows: 1,
            ..
        }
    ));
    assert!(gateway.commands.lock().unwrap().is_empty());
    assert_eq!(gateway.outcome_queries.lock().unwrap().len(), 1);
}

struct PagedScanGateway {
    routes: Mutex<Vec<TabletScanRoute>>,
    split: Vec<TabletScanRoute>,
    rows: BTreeMap<Vec<u8>, Vec<u8>>,
    honors_reverse: bool,
    calls: Mutex<usize>,
    stale_call: usize,
}

impl TabletGateway for PagedScanGateway {
    fn lookup_tablet_route(&self, _table_id: TableId, _key: &[u8]) -> Result<TabletRoute> {
        Err(Error::NotImplemented("unused"))
    }

    fn read_point(
        &self,
        _route: &TabletRoute,
        _request_id: RequestId,
        _row_key: RowKey,
        _read_timestamp: Timestamp,
        _timeout: Duration,
    ) -> Result<Option<Vec<u8>>> {
        Err(Error::NotImplemented("unused"))
    }

    fn submit_command(
        &self,
        _route: &TabletRoute,
        _request_id: RequestId,
        _command: TabletCommand,
        _timeout: Duration,
    ) -> Result<TabletCommandApplyOutcome> {
        Err(Error::NotImplemented("unused"))
    }

    fn lookup_scan_routes(
        &self,
        _table_id: TableId,
        span: &ScanSpan,
    ) -> Result<Vec<TabletScanRoute>> {
        let mut routes = self.routes.lock().unwrap().clone();
        for route in &mut routes {
            let owned = &mut route.span;
            owned.start_key = owned.start_key.take().max(span.start_key.clone());
            owned.end_key = [owned.end_key.take(), span.end_key.clone()]
                .into_iter()
                .flatten()
                .min();
        }
        routes.retain(|route| {
            let ScanSpan { start_key, end_key } = &route.span;
            start_key.is_none() || end_key.is_none() || start_key < end_key
        });
        Ok(routes)
    }

    fn scan_page(
        &self,
        route: &TabletRoute,
        _request_id: RequestId,
        span: &ScanSpan,
        resume_after: Option<&[u8]>,
        _read_timestamp: Timestamp,
        _max_rows: u32,
        _max_bytes: u32,
        _timeout: Duration,
        reverse: bool,
    ) -> Result<TabletScanBatch> {
        let mut calls = self.calls.lock().unwrap();
        *calls += 1;
        if *calls == self.stale_call {
            *self.routes.lock().unwrap() = self.split.clone();
            return Err(Error::StaleTabletEpoch {
                current_epoch: route.tablet_epoch + 1,
                expected_epoch: route.tablet_epoch,
            });
        }
        let reverse = reverse && self.honors_reverse;
        let mut rows = self
            .rows
            .iter()
            .filter(|(key, _)| {
                span_contains(span, key) && resume_after.is_none_or(|after| key.as_slice() > after)
            })
            .map(|(key, row)| TabletScanRow {
                key: key.clone(),
                row: row.clone(),
            })
            .collect::<Vec<_>>();
        if reverse {
            rows.reverse();
        }
        let exhausted = rows.len() <= 2;
        rows.truncate(2);
        Ok(TabletScanBatch {
            next_resume_after: rows
                .last()
                .filter(|_| !exhausted)
                .map(|row| row.key.clone()),
            rows,
            intents: Vec::new(),
            exhausted,
            reverse,
        })
    }
}

#[test]
fn ordered_scan_crosses_range_tablets_splits_and_older_nodes() {
    let table_id = TableId(52);
    let key = |id| make_row_key(table_id, &[Value::Int(id)]).unwrap();
    let row = |id, name: &str| Row {
        values: vec![Value::Int(id), Value::Text(name.to_string())],
    };
    for (honors_reverse, stale_call) in [true, false]
        .into_iter()
        .flat_map(|h| (0..9).map(move |call| (h, call)))
    {
        let (mut executor, recorded) = remote_scan_executor(None);
        let routes = recorded.routes.clone();
        let mut split = vec![routes[0].clone(), routes[0].clone(), routes[1].clone()];
        split[0].span.end_key = Some(key(-2).primary_key_bytes);
        split[1].span.start_key = Some(key(-2).primary_key_bytes);
        split[1].route.tablet_id = TabletId(154);
        let gateway = Arc::new(PagedScanGateway {
            routes: Mutex::new(routes.clone()),
            split,
            rows: (-6..=7)
                .map(|id| {
                    (
                        key(id).primary_key_bytes,
                        encode_row(&row(id, "stored")).unwrap(),
                    )
                })
                .collect(),
            honors_reverse,
            calls: Mutex::new(0),
            stale_call,
        });
        executor.replace_tablet_gateway(gateway.clone());
        let mut transaction = Transaction::new(TxnId(1), Timestamp(77)).unwrap();
        for id in [-9, -3, 4, 9] {
            let encoded = ragnordb_storage::key::encode_row_key(&key(id)).unwrap();
            transaction
                .buffer_put(encoded, encode_row(&row(id, "mine")).unwrap())
                .unwrap();
        }
        for id in [-6, 2, 7] {
            let encoded = ragnordb_storage::key::encode_row_key(&key(id)).unwrap();
            transaction.buffer_delete(encoded).unwrap();
        }
        let mut context = TabletRequestContext::new(904).unwrap();
        let all = [9, 6, 5, 4, 3, 1, 0, -1, -2, -3, -4, -5, -9];
        let ascending = all.into_iter().rev().collect::<Vec<_>>();
        for (sql, ids) in [
            (
                "SELECT id, name FROM remote_scan ORDER BY id",
                &ascending[..],
            ),
            (
                "SELECT id, name FROM remote_scan ORDER BY id DESC",
                &all[..],
            ),
            (
                "SELECT id, name FROM remote_scan ORDER BY id DESC LIMIT 7",
                &all[..7],
            ),
            (
                "SELECT id, name FROM remote_scan WHERE id > -5 AND id < 6 ORDER BY id DESC",
                &all[2..11],
            ),
        ] {
            *gateway.calls.lock().unwrap() = 0;
            *gateway.routes.lock().unwrap() = routes.clone();
            let plan = build(&executor, sql);
            let result = executor
                .execute_with_request_context(plan, Some(&mut transaction), &mut context)
                .unwrap();
            let ExecutionResult::Query(result) = result else {
                panic!("expected query result");
            };
            let expected = ids
                .iter()
                .map(|id| {
                    row(
                        *id,
                        if [-9, -3, 4, 9].contains(id) {
                            "mine"
                        } else {
                            "stored"
                        },
                    )
                })
                .collect::<Vec<_>>();
            assert_eq!(result.rows, expected, "{sql} {honors_reverse} {stale_call}");
        }
    }
}
