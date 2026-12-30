use super::*;

impl LocalExecutor {
    /// Return whether a transaction targets a locally materialized compatibility
    /// tablet. Distributed sessions use this only to select the deliberately
    /// serialized compatibility commit path; metadata-owned transactions use
    /// the remote method below.
    pub fn transaction_targets_local_table(&self, transaction: &Transaction) -> Result<bool> {
        let mut targets_local_table = false;
        let mut targets_metadata_table = false;

        for encoded_key in transaction.write_set().keys() {
            let row_key = decode_row_key(encoded_key)?;
            let tablet_id = self.route_row_key(&row_key)?;
            if self.is_local_compatibility_route(row_key.table_id, tablet_id) {
                targets_local_table = true;
            } else if self.metadata_table_ids.contains(&row_key.table_id) {
                targets_metadata_table = true;
            } else if self.tablets.contains_key(&row_key.table_id) {
                targets_local_table = true;
            }
        }
        if targets_local_table && targets_metadata_table {
            return Err(Error::UnsupportedSql(
                "a transaction cannot mix compatibility-local and metadata-owned tables"
                    .to_string(),
            ));
        }

        Ok(targets_local_table)
    }

    /// Return whether one metadata-owned SQL write set spans more than one
    /// tablet. This is a routing decision only; the full route set is rebuilt
    /// again when the coordinator is created so it cannot authorize a stale
    /// write destination.
    pub fn transaction_requires_distributed_coordination(
        &self,
        transaction: &Transaction,
    ) -> Result<bool> {
        if transaction.is_empty() {
            return Ok(false);
        }

        let mut tablets = BTreeSet::new();
        for encoded_key in transaction.write_set().keys() {
            let row_key = decode_row_key(encoded_key)?;
            let tablet_id = self.route_row_key(&row_key)?;
            if self.metadata_table_ids.contains(&row_key.table_id)
                && !self.is_local_compatibility_route(row_key.table_id, tablet_id)
            {
                tablets.insert(tablet_id);
            }
        }
        Ok(tablets.len() > 1)
    }

    /// Install every current logical write-key route and durably prewrite a
    /// metadata-owned transaction. The primary prewrite publishes Pending in
    /// the same Raft apply as its first intent, then every later error either
    /// leaves an explicitly unknown outcome for recovery or rolls all known
    /// intents back before publishing Aborted.
    pub fn prepare_distributed_transaction(
        &self,
        transaction: Transaction,
        request_context: &TabletRequestContext,
    ) -> Result<DistributedTransactionCoordinator> {
        if transaction.is_empty() {
            return Err(Error::InvalidArgument(
                "distributed commit requires at least one write".to_string(),
            ));
        }

        let gateway = self.tablet_gateway.clone().ok_or_else(|| {
            Error::UnsupportedSql("metadata tablet gateway is not installed".to_string())
        })?;
        let primary_key = transaction
            .write_set()
            .keys()
            .next()
            .expect("non-empty transaction has a first key")
            .clone();
        let mut coordinator = DistributedTransactionCoordinator::new(
            transaction,
            request_context.root_request_id(),
            primary_key.clone(),
        )?;

        let keys = coordinator.write_set().keys().cloned().collect::<Vec<_>>();
        for encoded_key in keys {
            let row_key = decode_row_key(&encoded_key)?;
            if !self.metadata_table_ids.contains(&row_key.table_id) {
                return Err(Error::UnsupportedSql(
                    "distributed transactions may write only metadata-owned tables".to_string(),
                ));
            }
            if self
                .schema_snapshot()
                .table_by_id(row_key.table_id)
                .is_none()
            {
                return Err(Error::SchemaMismatch(format!(
                    "transaction references unknown table ID {}",
                    row_key.table_id.0
                )));
            }

            let route =
                gateway.lookup_tablet_route(row_key.table_id, &row_key.primary_key_bytes)?;
            route
                .validate()
                .map_err(|error| Error::CorruptData(error.to_string()))?;
            if route.tablet_id != self.route_row_key(&row_key)? {
                return Err(Error::CorruptData(format!(
                    "gateway route selected tablet {}, but SQL plan selected tablet {}",
                    route.tablet_id.0,
                    self.route_row_key(&row_key)?.0
                )));
            }
            coordinator.set_participant_route(encoded_key.clone(), participant_route(&route)?)?;
            if encoded_key == primary_key {
                coordinator.set_status_route(participant_route(&route)?)?;
            }
        }

        let mut dispatcher =
            GatewayTransactionDispatcher::new(Arc::clone(&gateway), request_context, false);
        let mut refresher =
            GatewayParticipantRouteRefresher::new(Arc::clone(&gateway), request_context);
        if let Err(prewrite_error) = coordinator.execute_prewrite_with_retry_and_ack(
            30_000,
            request_context.acknowledged_through(),
            &mut refresher,
            &mut dispatcher,
            3,
        ) {
            if dispatcher
                .owner_change_after_pending
                .load(Ordering::Acquire)
            {
                return Err(Error::RecoveryRequired {
                    reason: format!(
                        "transaction {} cannot be safely rolled back after participant ownership changed following Pending: {prewrite_error}",
                        coordinator.transaction_id().0
                    ),
                });
            }
            let outcome_unknown = matches!(prewrite_error, Error::RequestOutcomeUnknown { .. });
            if dispatcher.primary_prewrite_applied || outcome_unknown {
                let mut cleanup_context = request_context.clone();
                cleanup_context.set_timeout(
                    request_context
                        .remaining_timeout()
                        .unwrap_or_default()
                        .max(PREWRITE_CLEANUP_TIMEOUT),
                );
                let mut dispatcher =
                    GatewayTransactionDispatcher::new(Arc::clone(&gateway), &cleanup_context, true);
                let mut refresher =
                    GatewayParticipantRouteRefresher::new(gateway, &cleanup_context);
                match coordinator.execute_rollback_with_retry(&mut refresher, &mut dispatcher, 3) {
                    Ok(_) if outcome_unknown => {
                        return Err(Error::WriteConflict(format!(
                            "transaction was rolled back: {prewrite_error}"
                        )));
                    }
                    Ok(_) => {}
                    Err(_) => metrics::counter!("ragnordb_txn_prewrite_cleanup_failures_total")
                        .increment(1),
                }
            }
            return Err(prewrite_error);
        }

        coordinator.raise_commit_floor(dispatcher.read_floor);
        Ok(coordinator)
    }

    /// Publish a previously prepared distributed transaction. The timestamp
    /// is allocated by the caller only after all prewrites have applied. Once
    /// the primary commit/status transition applies, secondary failures cannot
    /// change the committed decision; their intents remain resolvable by SQL
    /// reads from that authoritative status record.
    pub fn commit_prepared_distributed_transaction(
        &self,
        mut coordinator: DistributedTransactionCoordinator,
        commit_timestamp: Timestamp,
        request_context: &TabletRequestContext,
    ) -> Result<SingleNodeCommitOutcome> {
        if let Err(error) = coordinator.transaction().validate_age() {
            self.rollback_prepared_distributed_transaction(coordinator, request_context)?;
            return Err(error);
        }
        let transaction_id = coordinator.transaction_id();
        let committed_writes = coordinator.transaction().len();
        let mut timestamp_allocator = commit_timestamp;
        let gateway = self.tablet_gateway.clone().ok_or_else(|| {
            Error::UnsupportedSql("metadata tablet gateway is not installed".to_string())
        })?;
        let mut dispatcher =
            GatewayTransactionDispatcher::new(Arc::clone(&gateway), request_context, true);
        let mut refresher = GatewayParticipantRouteRefresher::new(gateway, request_context);
        let result = coordinator.execute_commit_with_retry(
            &mut timestamp_allocator,
            &mut refresher,
            &mut dispatcher,
            3,
        );

        match result {
            Ok(outcome) => Ok(SingleNodeCommitOutcome {
                transaction_id,
                commit_timestamp: Some(outcome.commit_timestamp),
                committed_writes,
                wal_extent: None,
            }),
            Err(_error) if dispatcher.primary_commit_applied => Ok(SingleNodeCommitOutcome {
                transaction_id,
                commit_timestamp: Some(commit_timestamp),
                committed_writes,
                wal_extent: None,
            }),
            Err(error)
                if dispatcher
                    .owner_change_after_pending
                    .load(Ordering::Acquire) =>
            {
                Err(Error::RecoveryRequired {
                    reason: format!(
                        "transaction {} cannot continue because a participant moved after Pending became durable: {error}",
                        transaction_id.0
                    ),
                })
            }
            Err(error) if matches!(error, Error::RequestOutcomeUnknown { .. }) => Err(error),
            Err(commit_error) => {
                coordinator.execute_rollback_with_retry(&mut refresher, &mut dispatcher, 3)?;
                Err(commit_error)
            }
        }
    }

    /// Abort a transaction whose participants are prepared but which has not
    /// crossed the primary commit/status point. This is used when timestamp
    /// allocation fails after prewrite; the abort status is published only
    /// after every participant rollback has reached exact apply.
    pub fn rollback_prepared_distributed_transaction(
        &self,
        mut coordinator: DistributedTransactionCoordinator,
        request_context: &TabletRequestContext,
    ) -> Result<()> {
        let gateway = self.tablet_gateway.clone().ok_or_else(|| {
            Error::UnsupportedSql("metadata tablet gateway is not installed".to_string())
        })?;
        let mut dispatcher =
            GatewayTransactionDispatcher::new(Arc::clone(&gateway), request_context, true);
        let mut refresher = GatewayParticipantRouteRefresher::new(gateway, request_context);
        match coordinator.execute_rollback_with_retry(&mut refresher, &mut dispatcher, 3) {
            Ok(_) => Ok(()),
            Err(error)
                if dispatcher
                    .owner_change_after_pending
                    .load(Ordering::Acquire) =>
            {
                Err(Error::RecoveryRequired {
                    reason: format!(
                        "transaction {} cannot be rolled back because a participant moved after Pending became durable: {error}",
                        coordinator.transaction_id().0
                    ),
                })
            }
            Err(error) => Err(error),
        }
    }

    /// Commit a SQL transaction through the local one-tablet path or the
    /// metadata-backed distributed coordinator. Distributed timestamps are
    /// allocated strictly after every participant has durably prewritten.
    pub fn commit_sql_transaction_outcome_with_request_context<M: TransactionManager + ?Sized>(
        &mut self,
        transaction: Transaction,
        transaction_manager: &mut M,
        request_context: &mut TabletRequestContext,
    ) -> Result<SingleNodeCommitOutcome> {
        if transaction.is_empty() {
            return self.commit_transaction_outcome_with_request_context(
                transaction,
                transaction_manager,
                request_context,
            );
        }

        if self.transaction_targets_local_table(&transaction)?
            || !self.transaction_requires_distributed_coordination(&transaction)?
        {
            return self.commit_transaction_outcome_with_request_context(
                transaction,
                transaction_manager,
                request_context,
            );
        }

        let coordinator = self.prepare_distributed_transaction(transaction, request_context)?;
        let commit_timestamp =
            match transaction_manager.allocate_commit_timestamp(coordinator.commit_floor()) {
                Ok(timestamp) => timestamp,
                Err(error) => {
                    self.rollback_prepared_distributed_transaction(coordinator, request_context)?;
                    return Err(error);
                }
            };
        self.commit_prepared_distributed_transaction(coordinator, commit_timestamp, request_context)
    }

    /// Commit a transaction whose destination is metadata-owned without taking
    /// mutable ownership of the executor. All mutable tablet state remains at
    /// the gateway/replicated tablet owner; this method only prepares and
    /// submits the typed command using the session's stable request identity.
    pub fn commit_remote_transaction_outcome_with_timestamp(
        &self,
        transaction: &Transaction,
        commit_timestamp: Timestamp,
        request_context: &mut TabletRequestContext,
    ) -> Result<SingleNodeCommitOutcome> {
        if transaction.is_empty() {
            return Ok(SingleNodeCommitOutcome {
                transaction_id: transaction.id(),
                commit_timestamp: None,
                committed_writes: 0,
                wal_extent: None,
            });
        }

        transaction.validate_age()?;

        let mut table_ids = BTreeSet::new();
        let mut tablet_ids = BTreeSet::new();
        for encoded_key in transaction.write_set().keys() {
            let row_key = decode_row_key(encoded_key)?;
            if self
                .schema_snapshot()
                .table_by_id(row_key.table_id)
                .is_none()
            {
                return Err(Error::SchemaMismatch(format!(
                    "transaction references unknown table ID {}",
                    row_key.table_id.0
                )));
            }
            table_ids.insert(row_key.table_id);
            tablet_ids.insert(self.route_row_key(&row_key)?);
        }

        if table_ids.len() != 1 || tablet_ids.len() != 1 {
            return Err(Error::UnsupportedSql(
                "a distributed local transaction may write only one routed tablet".to_string(),
            ));
        }

        let table_id = *table_ids
            .first()
            .expect("non-empty table-ID set was checked above");
        let tablet_id = *tablet_ids
            .first()
            .expect("non-empty tablet-ID set was checked above");
        if self.is_local_compatibility_route(table_id, tablet_id) {
            return Err(Error::UnsupportedSql(
                "compatibility tablet commits require the serialized local path".to_string(),
            ));
        }

        let gateway = self.tablet_gateway.clone().ok_or_else(|| {
            Error::UnsupportedSql(format!(
                "tablet {} for table {} is not installed on this SQL gateway",
                tablet_id.0, table_id.0
            ))
        })?;
        let first_key = transaction
            .write_set()
            .keys()
            .next()
            .expect("non-empty transaction has a first write key");
        let first_row_key = decode_row_key(first_key)?;
        let route = gateway
            .lookup_tablet_route(first_row_key.table_id, &first_row_key.primary_key_bytes)?;
        route
            .validate()
            .map_err(|error| Error::CorruptData(error.to_string()))?;
        if route.tablet_id != tablet_id {
            return Err(Error::CorruptData(format!(
                "gateway route selected tablet {}, but SQL plan selected tablet {}",
                route.tablet_id.0, tablet_id.0
            )));
        }

        let command_construction_started = Instant::now();
        let mut writes = Vec::with_capacity(transaction.write_set().len());
        for (encoded_key, mutation) in transaction.write_set() {
            let row_key = decode_row_key(encoded_key)?;
            if row_key.table_id != table_id || self.route_row_key(&row_key)? != tablet_id {
                return Err(Error::UnsupportedSql(
                    "a remote single-tablet commit contains a foreign routed key".to_string(),
                ));
            }
            let (op, row) = match mutation {
                Mutation::Put(encoded_row) => (WriteKind::Put, Some(decode_row(encoded_row)?)),
                Mutation::Delete => (WriteKind::Delete, None),
            };
            writes.push(WriteEntry {
                key: encoded_key.clone(),
                row,
                op,
            });
        }

        let command = TabletCommand::SingleShardCommit(SingleShardCommitCommand {
            txn_id: transaction.id(),
            start_timestamp: transaction.start_ts(),
            commit_timestamp,
            writes,
        });
        metrics::histogram!("ragnordb_single_shard_command_construction_seconds")
            .record(command_construction_started.elapsed().as_secs_f64());
        let (request_id, logical_command_id) = if request_context.client_owns_identity {
            (
                request_context.next_command_request_id(route.raft_group_id)?,
                request_context.next_logical_command_id(CommandKind::SingleShardCommit)?,
            )
        } else {
            let id = participant_logical_command_id(
                transaction.id(),
                ParticipantCommandPhase::SingleShardCommit,
                &commit_timestamp.0.to_be_bytes(),
            )
            .map_err(|error| Error::InvalidArgument(error.to_string()))?;
            let request_id = request_id_for_logical_command(id, route.raft_group_id)
                .map_err(|error| Error::InvalidArgument(error.to_string()))?;
            (request_id, id)
        };
        let submit_timeout = request_context.remaining_timeout()?;
        let outcome = match gateway.submit_command_with_identity_and_ack(
            &route,
            request_id.clone(),
            logical_command_id,
            request_context.acknowledged_through(),
            command,
            submit_timeout,
        ) {
            Ok(outcome) => outcome,
            Err(Error::RequestOutcomeUnknown { identity }) => {
                let query_timeout = match request_context.remaining_timeout() {
                    Ok(timeout) => timeout,
                    Err(_) => return Err(Error::RequestOutcomeUnknown { identity }),
                };

                match gateway.query_original_outcome(
                    &route,
                    request_id,
                    logical_command_id,
                    query_timeout,
                ) {
                    Ok(Some(CachedTabletCommandOutcome::Applied(result))) => {
                        TabletCommandApplyOutcome {
                            result: result.into(),
                            deduplicated: true,
                            read_floor: ragnordb_common::ids::Timestamp(0),
                        }
                    }
                    Ok(Some(CachedTabletCommandOutcome::Rejected(rejection))) => {
                        return Err(match rejection.kind {
                            CachedTabletCommandRejectionKind::WriteConflict => {
                                Error::WriteConflict(rejection.reason)
                            }
                            CachedTabletCommandRejectionKind::InvalidCommand
                            | CachedTabletCommandRejectionKind::UnsupportedCommand => {
                                Error::InvalidArgument(rejection.reason)
                            }
                        });
                    }
                    Ok(None) => return Err(Error::RequestOutcomeUnknown { identity }),
                    Err(query_error) => {
                        return Err(Error::RequestOutcomeUnknown {
                            identity: format!("{identity}; outcome lookup failed: {query_error}"),
                        });
                    }
                }
            }
            Err(error) => return Err(error),
        };
        if !matches!(
            outcome.result,
            ragnordb_tablet::command::TabletCommandApplyResult::SingleShardCommit
        ) {
            return Err(Error::CorruptData(
                "remote tablet returned a non-commit outcome for a commit command".to_string(),
            ));
        }

        Ok(SingleNodeCommitOutcome {
            transaction_id: transaction.id(),
            commit_timestamp: Some(commit_timestamp),
            committed_writes: transaction.len(),
            wal_extent: None,
        })
    }

    /// Apply a Raft-authoritative single-tablet commit to the SQL read mirror.
    ///
    /// Metadata-owned tablets are read through the tablet gateway and therefore
    /// intentionally have no local SQL mirror. Their follower-side publication
    /// is a successful no-op; legacy replicated tables still require their
    /// local coordinator so a missing mirror remains fail-closed.
    pub fn apply_replicated_commit(&mut self, command: &SingleShardCommitCommand) -> Result<usize> {
        let first_key = command.writes.first().ok_or_else(|| {
            Error::InvalidArgument("replicated commit contains no writes".to_string())
        })?;
        let first_row_key = decode_row_key(&first_key.key)?;
        let table_id = first_row_key.table_id;
        if self.metadata_table_ids.contains(&table_id) {
            return Ok(0);
        }

        let tablet_id = self.route_row_key(&first_row_key)?;
        let mut transaction = Transaction::new(command.txn_id, command.start_timestamp)?;

        for write in &command.writes {
            let write_row_key = decode_row_key(&write.key)?;
            let write_table_id = write_row_key.table_id;
            if write_table_id != table_id {
                return Err(Error::InvalidArgument(
                    "replicated single-shard commit spans multiple tables".to_string(),
                ));
            }

            if self.route_row_key(&write_row_key)? != tablet_id {
                return Err(Error::InvalidArgument(
                    "replicated single-shard commit spans multiple routed tablets".to_string(),
                ));
            }

            match (write.op, write.row.as_ref()) {
                (WriteKind::Put, Some(row)) => {
                    transaction.buffer_put(write.key.clone(), encode_row(row)?)?;
                }
                (WriteKind::Delete, None) => {
                    transaction.buffer_delete(write.key.clone())?;
                }
                _ => {
                    return Err(Error::InvalidArgument(
                        "replicated commit contains an invalid row mutation".to_string(),
                    ));
                }
            }
        }

        if self.local_tablet_id(table_id)? != tablet_id {
            return Err(Error::UnsupportedSql(format!(
                "replicated commit targets tablet {}, but the local SQL mirror owns tablet {}",
                tablet_id.0,
                self.local_tablet_id(table_id)?.0
            )));
        }

        self.tablets
            .get_mut(&table_id)
            .ok_or_else(|| Error::CorruptData(format!(
                "replicated commit targets table {}, but the local catalog has no matching tablet",
                table_id.0
            )))?
            .apply_replicated_commit(&transaction, command.commit_timestamp)
    }

    /// commit a transaction through its table's durable coordinator
    ///
    /// this compatibility method returns only the affected-row count. Session
    /// integration uses `commit_transaction_outcome` to publish the coordinator's
    /// timestamp and WAL diagnostics
    pub fn commit_transaction<A>(
        &mut self,
        transaction: Transaction,
        timestamp_allocator: A,
    ) -> Result<usize>
    where
        A: CommitTimestampAllocator,
    {
        self.commit_transaction_outcome(transaction, timestamp_allocator)
            .map(|outcome| outcome.committed_writes)
    }

    /// commit a transaction and return its complete published outcome
    pub fn commit_transaction_outcome<A>(
        &mut self,
        transaction: Transaction,
        timestamp_allocator: A,
    ) -> Result<SingleNodeCommitOutcome>
    where
        A: CommitTimestampAllocator,
    {
        let mut request_context = TabletRequestContext::default();
        self.commit_transaction_outcome_with_request_context(
            transaction,
            timestamp_allocator,
            &mut request_context,
        )
    }

    /// Commit a transaction through either the local coordinator or the
    /// metadata-routed tablet gateway.
    pub fn commit_transaction_outcome_with_request_context<A>(
        &mut self,
        transaction: Transaction,
        timestamp_allocator: A,
        request_context: &mut TabletRequestContext,
    ) -> Result<SingleNodeCommitOutcome>
    where
        A: CommitTimestampAllocator,
    {
        self.commit_transaction_outcome_inner(transaction, timestamp_allocator, request_context)
    }

    fn commit_transaction_outcome_inner<A>(
        &mut self,
        transaction: Transaction,
        mut timestamp_allocator: A,
        request_context: &mut TabletRequestContext,
    ) -> Result<SingleNodeCommitOutcome>
    where
        A: CommitTimestampAllocator,
    {
        if transaction.is_empty() {
            return Ok(SingleNodeCommitOutcome {
                transaction_id: transaction.id(),
                commit_timestamp: None,
                committed_writes: 0,
                wal_extent: None,
            });
        }

        transaction.validate_age()?;

        let mut table_ids = BTreeSet::new();
        let mut tablet_ids = BTreeSet::new();

        for encoded_key in transaction.write_set().keys() {
            let row_key = decode_row_key(encoded_key)?;

            if self
                .catalog
                .catalog()
                .table_by_id(row_key.table_id)
                .is_none()
            {
                return Err(Error::SchemaMismatch(format!(
                    "transaction references unknown table ID {}",
                    row_key.table_id.0
                )));
            }

            table_ids.insert(row_key.table_id);
            tablet_ids.insert(self.route_row_key(&row_key)?);
        }

        if table_ids.len() != 1 || tablet_ids.len() != 1 {
            return Err(Error::UnsupportedSql(
                "a local transaction may write only one routed tablet; \
                 cross-table or cross-tablet transactions require distributed coordination"
                    .to_string(),
            ));
        }

        let table_id = *table_ids
            .first()
            .expect("non-empty table-ID set was checked above");

        let tablet_id = *tablet_ids
            .first()
            .expect("non-empty tablet-ID set was checked above");

        if self.is_local_compatibility_route(table_id, tablet_id)
            && let Some(coordinator) = self.tablets.get_mut(&table_id)
        {
            if tablet_id != TabletId(table_id.0) {
                return Err(Error::UnsupportedSql(format!(
                    "tablet {} is not installed in the local single-tablet commit path",
                    tablet_id.0
                )));
            }

            let outcome = coordinator.commit(transaction, timestamp_allocator)?;

            if let Some(extent) = outcome.wal_extent {
                self.replay_from_end_lsn = self.replay_from_end_lsn.max(extent.end_lsn.as_u64());
            }

            return Ok(outcome);
        }

        let mut floor = transaction.start_ts();
        loop {
            let commit_timestamp = timestamp_allocator.finalize_commit_timestamp(floor)?;
            match self.commit_remote_transaction_outcome_with_timestamp(
                &transaction,
                commit_timestamp,
                request_context,
            ) {
                Err(Error::CommitTimestampTooOld { floor: required }) if floor < required => {
                    floor = required;
                }
                result => return result,
            }
        }
    }

    /// Abort an uncommitted transaction by discarding its buffered mutations.
    pub fn rollback_transaction(&self, transaction: Transaction) -> usize {
        transaction.len()
    }
}
