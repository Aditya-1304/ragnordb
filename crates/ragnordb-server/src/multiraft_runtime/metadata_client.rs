use super::*;

/// Client-side proposal boundary for metadata-owned control-plane operations.
///
/// The SQL executor never allocates a table identity and never writes through
/// the legacy catalog WAL when this client is installed. A request is accepted
/// only after the metadata host has correlated the committed Raft apply result.
#[derive(Clone)]
pub struct MetadataProposalClient {
    pub(super) requests: mpsc::SyncSender<MetadataHostRequest>,
    pub(super) metadata: MetadataRuntimeHandle,
    pub(super) metadata_rpc: MetadataRpcClient,
    pub(super) metadata_nodes: Vec<NodeId>,
    local_node_id: NodeId,
    pub(super) host_wake: HostWake,
    admin_client_id: u128,
    next_admin_sequence: Arc<AtomicU64>,
    timestamp_leader: Arc<AtomicU64>,
    pub(super) schema_generation: Arc<AtomicU64>,
}

impl MetadataProposalClient {
    pub(super) fn new(
        requests: mpsc::SyncSender<MetadataHostRequest>,
        metadata: MetadataRuntimeHandle,
        metadata_rpc: MetadataRpcClient,
        metadata_nodes: Vec<NodeId>,
        local_node_id: NodeId,
        host_wake: HostWake,
    ) -> Self {
        let process_nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|duration| duration.as_nanos())
            .unwrap_or(1);
        let admin_client_id = process_nonce
            .wrapping_add(u128::from(local_node_id.0))
            .max(1);

        Self {
            requests,
            metadata,
            metadata_rpc,
            metadata_nodes,
            local_node_id,
            host_wake,
            admin_client_id,
            next_admin_sequence: Arc::new(AtomicU64::new(1)),
            timestamp_leader: Arc::new(AtomicU64::new(local_node_id.0)),
            schema_generation: Arc::default(),
        }
    }

    /// Submit one durable physical-node lifecycle transition.
    ///
    /// The request uses a process-scoped administrative identity for proposal
    /// correlation. The lifecycle itself remains idempotent in metadata, so a
    /// retry of the same target state cannot move a node backwards or replay a
    /// completed transition.
    pub fn set_node_lifecycle(
        &self,
        node_id: NodeId,
        lifecycle: NodeLifecycle,
        timeout: Duration,
    ) -> Result<MetadataApplyOutcome> {
        self.propose_admin_command(
            MetadataCommand::SetNodeLifecycle { node_id, lifecycle },
            timeout,
        )
    }

    pub(crate) fn propose_admin_command(
        &self,
        command: MetadataCommand,
        timeout: Duration,
    ) -> Result<MetadataApplyOutcome> {
        let sequence = self
            .next_admin_sequence
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                current.checked_add(1)
            })
            .map_err(|_| {
                Error::InvalidArgument("administrative request sequence exhausted".into())
            })?;
        let request_id = RequestId {
            client_id: self.admin_client_id,
            sequence,
            raft_group_id: METADATA_RAFT_GROUP_ID,
        };

        self.propose_metadata_command(command, request_id, None, timeout)
    }

    /// Submit one desired-placement checkpoint through the same forwarding and
    /// durable metadata-apply path used by administrative lifecycle changes.
    /// The caller supplies a stable request identity so a retry after a
    /// timeout or process restart cannot create a second topology transition.
    pub fn set_desired_replica_placement(
        &self,
        placement: DesiredReplicaPlacement,
        timeout: Duration,
    ) -> Result<MetadataApplyOutcome> {
        self.propose_admin_command(
            MetadataCommand::SetDesiredReplicaPlacement(placement),
            timeout,
        )
    }

    pub fn allocate_timestamps(
        &self,
        after: Timestamp,
        count: u64,
        timeout: Duration,
    ) -> Result<Timestamp> {
        let deadline = Instant::now() + timeout;
        let mut target = NodeId(self.timestamp_leader.load(Ordering::Relaxed));
        loop {
            let attempt = deadline
                .saturating_duration_since(Instant::now())
                .min(TIMESTAMP_ATTEMPT_TIMEOUT);
            let result = if target == self.local_node_id {
                self.allocate_local_timestamps(after, count, attempt)
            } else {
                self.metadata_rpc
                    .allocate_timestamps(target, after, count, attempt)
            };
            let error = match result {
                Err(error) if metadata_error_can_forward(&error) => error,
                Ok((first, schema_generation)) => {
                    self.schema_generation
                        .fetch_max(schema_generation, Ordering::AcqRel);
                    return Ok(first);
                }
                Err(error) => return Err(error),
            };
            let next = self
                .metadata_nodes
                .iter()
                .position(|node| *node == target)
                .map_or(0, |index| (index + 1) % self.metadata_nodes.len());
            target = self.metadata_nodes[next];
            self.timestamp_leader.store(target.0, Ordering::Relaxed);
            if Instant::now() >= deadline {
                return Err(error);
            }
            thread::sleep(Duration::from_millis(1));
        }
    }

    fn allocate_local_timestamps(
        &self,
        after: Timestamp,
        count: u64,
        timeout: Duration,
    ) -> Result<(Timestamp, u64)> {
        let (reply, response) = mpsc::channel();
        self.requests
            .try_send(MetadataHostRequest::AllocateTimestamps(TimestampWaiter {
                after,
                count,
                deadline: Instant::now() + timeout,
                reply: Box::new(move |result| {
                    let _ = reply.send(result);
                }),
            }))
            .map_err(|_| Error::ProposalUnavailable {
                reason: "metadata Raft host cannot accept timestamp requests".to_string(),
            })?;
        self.host_wake.wake();
        response
            .recv_timeout(timeout)
            .map_err(|_| Error::ProposalUnavailable {
                reason: "timestamp allocation was not confirmed in time".to_string(),
            })?
    }

    /// Durably pin MVCC history for one active transaction or supported
    /// historical reader. The metadata apply result is the visibility boundary
    /// callers must cross before issuing reads at `protected_timestamp`.
    pub fn register_gc_protection(
        &self,
        owner_id: u128,
        protection_id: u128,
        protected_timestamp: Timestamp,
        lease_deadline_ms: u64,
        now_ms: u64,
        timeout: Duration,
    ) -> Result<MetadataApplyOutcome> {
        let request_id = self.next_metadata_admin_request_id()?;
        self.propose_metadata_command(
            MetadataCommand::RegisterGcProtection {
                owner_id,
                protection_id,
                protected_timestamp,
                lease_deadline_ms,
                now_ms,
            },
            request_id,
            None,
            timeout,
        )
    }

    /// Atomically replace an aggregate protection floor and lease. The
    /// metadata state machine applies both fields together so GC never observes
    /// a release-then-register gap while the active transaction minimum moves.
    pub fn update_gc_protection(
        &self,
        owner_id: u128,
        protection_id: u128,
        protected_timestamp: Timestamp,
        lease_deadline_ms: u64,
        now_ms: u64,
        timeout: Duration,
    ) -> Result<MetadataApplyOutcome> {
        let request_id = self.next_metadata_admin_request_id()?;
        self.propose_metadata_command(
            MetadataCommand::UpdateGcProtection {
                owner_id,
                protection_id,
                protected_timestamp,
                lease_deadline_ms,
                now_ms,
            },
            request_id,
            None,
            timeout,
        )
    }

    /// Extend a live MVCC history pin without changing its protected
    /// timestamp. The catalog rejects terminal, expired, or regressed leases.
    pub fn renew_gc_protection(
        &self,
        owner_id: u128,
        protection_id: u128,
        lease_deadline_ms: u64,
        now_ms: u64,
        timeout: Duration,
    ) -> Result<MetadataApplyOutcome> {
        let request_id = self.next_metadata_admin_request_id()?;
        self.propose_metadata_command(
            MetadataCommand::RenewGcProtection {
                owner_id,
                protection_id,
                lease_deadline_ms,
                now_ms,
            },
            request_id,
            None,
            timeout,
        )
    }

    /// Release one durable history pin after its reader or transaction has
    /// finished. A process crash instead relies on the replicated lease expiry.
    pub fn release_gc_protection(
        &self,
        owner_id: u128,
        protection_id: u128,
        timeout: Duration,
    ) -> Result<MetadataApplyOutcome> {
        let request_id = self.next_metadata_admin_request_id()?;
        self.propose_metadata_command(
            MetadataCommand::ReleaseGcProtection {
                owner_id,
                protection_id,
            },
            request_id,
            None,
            timeout,
        )
    }

    /// Ask metadata to monotonically advance the global MVCC history boundary.
    /// Its state machine clamps the candidate against every protection live at
    /// `now_ms`; this command is independent of A-WAL retention.
    pub fn advance_gc_safe_point(
        &self,
        candidate: Timestamp,
        now_ms: u64,
        timeout: Duration,
    ) -> Result<MetadataApplyOutcome> {
        let request_id = self.next_metadata_admin_request_id()?;
        self.propose_metadata_command(
            MetadataCommand::AdvanceGcSafePoint { candidate, now_ms },
            request_id,
            None,
            timeout,
        )
    }

    fn next_metadata_admin_request_id(&self) -> Result<RequestId> {
        let sequence = self
            .next_admin_sequence
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                current.checked_add(1)
            })
            .map_err(|_| {
                Error::InvalidArgument("administrative request sequence exhausted".into())
            })?;
        Ok(RequestId {
            client_id: self.admin_client_id,
            sequence,
            raft_group_id: METADATA_RAFT_GROUP_ID,
        })
    }

    /// Propose removal of one physical metadata member through the metadata
    /// leader. A draining node is commonly a follower, so this path first
    /// attempts the local Ready owner and then uses the authenticated metadata
    /// RPC route to try the other configured metadata members. The RPC only
    /// forwards a proposal request; the receiving host remains the sole owner
    /// allowed to append a Raft ConfChange.
    pub(super) fn remove_metadata_replica(
        &self,
        replica_id: ReplicaId,
        expected_conf_state_version: u64,
        timeout: Duration,
    ) -> Result<()> {
        let deadline = Instant::now()
            .checked_add(timeout)
            .ok_or_else(|| Error::InvalidArgument("metadata removal deadline overflowed".into()))?;
        let local_result =
            self.propose_local_conf_change(replica_id, expected_conf_state_version, deadline);
        match local_result {
            Ok(()) => Ok(()),
            Err(local_error) if metadata_error_can_forward(&local_error) => {
                let mut last_error = local_error;
                for target in self
                    .metadata_nodes
                    .iter()
                    .copied()
                    .filter(|target| *target != self.local_node_id)
                {
                    let remaining = deadline.saturating_duration_since(Instant::now());
                    if remaining.is_zero() {
                        break;
                    }
                    let response = self.metadata_rpc.propose_conf_change(
                        target,
                        expected_conf_state_version,
                        replica_id,
                        remaining,
                    );
                    match response.and_then(metadata_conf_change_response_to_result) {
                        Ok(()) => return Ok(()),
                        Err(error) => last_error = error,
                    }
                }
                Err(last_error)
            }
            Err(error) => Err(error),
        }
    }

    fn propose_local_conf_change(
        &self,
        replica_id: ReplicaId,
        expected_conf_state_version: u64,
        deadline: Instant,
    ) -> Result<()> {
        let (reply, response) = mpsc::channel();
        self.requests
            .try_send(MetadataHostRequest::ConfChange {
                expected_conf_state_version,
                replica_id,
                reply,
            })
            .map_err(|error| match error {
                mpsc::TrySendError::Full(_) => Error::ProposalUnavailable {
                    reason: "metadata ConfChange queue is full".to_string(),
                },
                mpsc::TrySendError::Disconnected(_) => Error::ProposalUnavailable {
                    reason: "metadata Raft host is not running".to_string(),
                },
            })?;
        self.host_wake.wake();
        let remaining = deadline.saturating_duration_since(Instant::now());
        response
            .recv_timeout(remaining)
            .map_err(|error| match error {
                mpsc::RecvTimeoutError::Timeout => Error::ProposalUnavailable {
                    reason: "metadata ConfChange deadline elapsed before proposal".to_string(),
                },
                mpsc::RecvTimeoutError::Disconnected => Error::ProposalUnavailable {
                    reason: "metadata Raft host stopped before ConfChange proposal".to_string(),
                },
            })?
    }

    fn table_topology_for_outcome(
        &self,
        outcome: MetadataApplyOutcome,
        timeout: Duration,
    ) -> Result<MetadataTableTopology> {
        let MetadataApplyOutcome::TableCreated(created) = outcome else {
            return match outcome {
                MetadataApplyOutcome::Rejected(rejection) => {
                    Err(Error::ConstraintViolation(rejection.to_string()))
                }

                MetadataApplyOutcome::Applied
                | MetadataApplyOutcome::AlreadyApplied
                | MetadataApplyOutcome::ClientRegistered { .. }
                | MetadataApplyOutcome::ClientRenewed
                | MetadataApplyOutcome::TimestampsReserved { .. } => Err(Error::CorruptData(
                    "metadata CREATE TABLE apply did not return allocated topology".to_string(),
                )),

                MetadataApplyOutcome::TableCreated(_) => unreachable!(),
            };
        };

        let deadline = Instant::now().checked_add(timeout).ok_or_else(|| {
            Error::InvalidArgument("metadata topology deadline overflowed".into())
        })?;
        let state = loop {
            let state = self.metadata.state_snapshot();
            if state.table(created.table_id).is_some() && state.tablet(created.tablet_id).is_some()
            {
                break state;
            }
            if Instant::now() >= deadline {
                return Err(Error::ProposalUnavailable {
                    reason: format!(
                        "metadata topology {} was committed remotely but is not visible locally",
                        created.table_id.0
                    ),
                });
            }
            thread::sleep(Duration::from_millis(2));
        };
        let table = state.table(created.table_id).ok_or_else(|| {
            Error::CorruptData(format!(
                "metadata CREATE TABLE returned table {} without a table definition",
                created.table_id.0,
            ))
        })?;

        let created_tablet = state.tablet(created.tablet_id).ok_or_else(|| {
            Error::CorruptData(format!(
                "metadata CREATE TABLE returned tablet {} without a tablet descriptor",
                created.tablet_id.0,
            ))
        })?;

        if created_tablet.table_id != created.table_id
            || created_tablet.raft_group_id != created.raft_group_id
        {
            return Err(Error::CorruptData(format!(
                "metadata CREATE TABLE returned topology inconsistent with tablet {}",
                created.tablet_id.0,
            )));
        }

        let tablets = state.tablets_for_table(created.table_id);
        if tablets.is_empty() {
            return Err(Error::CorruptData(format!(
                "metadata table {} exposes no tablet descriptors",
                created.table_id.0,
            )));
        }

        for tablet in &tablets {
            if state.desired_placement(tablet.tablet_id).is_none() {
                return Err(Error::CorruptData(format!(
                    "metadata table {} returned tablet {} without desired placement",
                    created.table_id.0, tablet.tablet_id.0
                )));
            }
        }

        Ok(MetadataTableTopology {
            definition: table.to_definition(),
            tablets,
        })
    }

    fn propose_create_table_topology(
        &self,
        request: CreateTableRequest,
        request_id: RequestId,
        logical_request_id: Option<ClientRequestId>,
        timeout: Duration,
    ) -> Result<MetadataTableTopology> {
        self.propose_metadata_command(
            MetadataCommand::CreateTableTopology(request),
            request_id,
            logical_request_id,
            timeout,
        )
        .and_then(|outcome| self.table_topology_for_outcome(outcome, timeout))
    }

    fn propose_metadata_command(
        &self,
        command: MetadataCommand,
        request_id: RequestId,
        logical_request_id: Option<ClientRequestId>,
        timeout: Duration,
    ) -> Result<MetadataApplyOutcome> {
        let envelope = match logical_request_id {
            Some(client_request_id) => MetadataCommandEnvelope::new_with_logical_command_id(
                request_id.clone(),
                LogicalCommandId {
                    client_request_id,
                    command_ordinal: 1,
                    kind: CommandKind::Catalog,
                },
                command,
            ),
            None => MetadataCommandEnvelope::new(request_id.clone(), command),
        }
        .map_err(|error| Error::InvalidArgument(error.to_string()))?;
        let deadline = Instant::now()
            .checked_add(timeout)
            .ok_or_else(|| Error::InvalidArgument("metadata request deadline overflowed".into()))?;
        let envelope_bytes = envelope
            .encode()
            .map_err(|error| Error::InvalidArgument(error.to_string()))?;
        let mut last_error = None;
        while !deadline.saturating_duration_since(Instant::now()).is_zero() {
            match self.propose_local(envelope.clone(), deadline) {
                Ok(outcome) => return Ok(outcome),
                Err(error) if metadata_error_can_forward(&error) => last_error = Some(error),
                Err(error) => return Err(error),
            }

            for target in self
                .metadata_nodes
                .iter()
                .copied()
                .filter(|target| *target != self.local_node_id)
            {
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    break;
                }
                let response = self.metadata_rpc.propose(
                    target,
                    METADATA_RAFT_GROUP_ID,
                    ragnordb_common::rpc_codec::MetadataProposalRequest {
                        request_id: request_id.clone(),
                        command_envelope: envelope_bytes.clone(),
                    },
                    remaining.min(METADATA_ATTEMPT_TIMEOUT),
                );
                match response.and_then(metadata_response_to_outcome) {
                    Ok(outcome) => return Ok(outcome),
                    Err(error) if metadata_error_can_forward(&error) => last_error = Some(error),
                    Err(error) => return Err(error),
                }
            }

            let remaining = deadline.saturating_duration_since(Instant::now());
            if !remaining.is_zero() {
                thread::sleep(Duration::from_millis(2).min(remaining));
            }
        }

        Err(last_error.unwrap_or_else(|| Error::ProposalUnavailable {
            reason: "metadata proposal deadline elapsed".to_string(),
        }))
    }

    fn propose_local(
        &self,
        envelope: MetadataCommandEnvelope,
        deadline: Instant,
    ) -> Result<MetadataApplyOutcome> {
        let (reply, response) = mpsc::channel();
        self.requests
            .try_send(MetadataHostRequest::Command {
                envelope: Box::new(envelope),
                reply,
                deadline,
            })
            .map_err(|error| match error {
                mpsc::TrySendError::Full(_) => Error::ProposalUnavailable {
                    reason: "metadata proposal queue is full".to_string(),
                },
                mpsc::TrySendError::Disconnected(_) => Error::ProposalUnavailable {
                    reason: "metadata Raft host is not running".to_string(),
                },
            })?;
        self.host_wake.wake();

        let remaining = deadline.saturating_duration_since(Instant::now());
        response
            .recv_timeout(remaining)
            .map_err(|error| match error {
                mpsc::RecvTimeoutError::Timeout => Error::ProposalUnavailable {
                    reason: "metadata proposal deadline elapsed before apply".to_string(),
                },
                mpsc::RecvTimeoutError::Disconnected => Error::ProposalUnavailable {
                    reason: "metadata Raft host stopped before proposal applied".to_string(),
                },
            })?
    }
}

fn metadata_error_can_forward(error: &Error) -> bool {
    matches!(
        error,
        Error::NotLeader { .. }
            | Error::LeaderUnknown
            | Error::ProposalUnavailable { .. }
            | Error::TabletUnavailable { .. }
    )
}

fn metadata_response_to_outcome(
    response: ragnordb_common::rpc_codec::MetadataResponse,
) -> Result<MetadataApplyOutcome> {
    let ragnordb_common::rpc_codec::MetadataResponse::ProposeCommand {
        success,
        error_code,
        error_message,
        outcome,
        ..
    } = response
    else {
        return Err(Error::CorruptData(
            "metadata RPC returned a non-proposal response".to_string(),
        ));
    };
    if !success {
        return match error_code.as_str() {
            "NOT_LEADER" => Err(Error::NotLeader { leader_id: None }),
            "RECOVERY_REQUIRED" => Err(Error::RecoveryRequired {
                reason: error_message,
            }),
            "METADATA_REJECTED" => Err(Error::ConstraintViolation(error_message)),
            _ => Err(Error::ProposalUnavailable {
                reason: error_message,
            }),
        };
    }
    match outcome.ok_or_else(|| Error::CorruptData("metadata RPC omitted outcome".to_string()))? {
        ragnordb_common::rpc_codec::MetadataProposalOutcome::Applied => {
            Ok(MetadataApplyOutcome::Applied)
        }
        ragnordb_common::rpc_codec::MetadataProposalOutcome::AlreadyApplied => {
            Ok(MetadataApplyOutcome::AlreadyApplied)
        }
        ragnordb_common::rpc_codec::MetadataProposalOutcome::ClientRegistered { session_epoch } => {
            Ok(MetadataApplyOutcome::ClientRegistered {
                client_id: 0,
                session_epoch,
            })
        }
        ragnordb_common::rpc_codec::MetadataProposalOutcome::ClientRenewed => {
            Ok(MetadataApplyOutcome::ClientRenewed)
        }
        ragnordb_common::rpc_codec::MetadataProposalOutcome::TimestampsReserved {
            reserved_from,
            reserved_until,
        } => Ok(MetadataApplyOutcome::TimestampsReserved {
            reserved_from,
            reserved_until,
        }),
        ragnordb_common::rpc_codec::MetadataProposalOutcome::TimestampReservationRegressed {
            current,
            received,
        } => Ok(MetadataApplyOutcome::Rejected(
            ragnordb_catalog::MetadataRejection::TimestampReservationRegressed {
                current,
                received,
            },
        )),
        ragnordb_common::rpc_codec::MetadataProposalOutcome::TableCreated {
            table_id,
            tablet_id,
            raft_group_id,
        } => Ok(MetadataApplyOutcome::TableCreated(
            ragnordb_catalog::MetadataTableCreated {
                table_id,
                tablet_id,
                raft_group_id,
            },
        )),
        ragnordb_common::rpc_codec::MetadataProposalOutcome::Rejected { reason } => {
            Err(Error::ConstraintViolation(reason))
        }
    }
}

fn metadata_conf_change_response_to_result(
    response: ragnordb_common::rpc_codec::MetadataResponse,
) -> Result<()> {
    let ragnordb_common::rpc_codec::MetadataResponse::ProposeConfChange {
        success,
        error_code,
        error_message,
        leader_replica_id,
    } = response
    else {
        return Err(Error::CorruptData(
            "metadata RPC returned a non-ConfChange response".to_string(),
        ));
    };
    if success {
        return Ok(());
    }
    match error_code.as_str() {
        "NOT_LEADER" => Err(Error::NotLeader {
            leader_id: leader_replica_id.map(|replica_id| replica_id.0),
        }),
        "RECOVERY_REQUIRED" => Err(Error::RecoveryRequired {
            reason: error_message,
        }),
        _ => Err(Error::ProposalUnavailable {
            reason: error_message,
        }),
    }
}

impl MetadataTableCreator for MetadataProposalClient {
    fn metadata_generation(&self) -> Option<u64> {
        Some(self.metadata.state_snapshot_with_generation().0)
    }

    fn create_table(
        &self,
        request: CreateTableRequest,
        request_id: RequestId,
        timeout: Duration,
    ) -> Result<ragnordb_common::catalog_codec::TableDefinition> {
        self.propose_create_table_topology(request, request_id, None, timeout)
            .map(|topology| topology.definition)
    }

    fn table_descriptors(
        &self,
        table_id: ragnordb_common::ids::TableId,
    ) -> Result<Vec<TabletDescriptor>> {
        let state = self.metadata.state_snapshot();
        if state.table(table_id).is_none() {
            return Err(Error::CorruptData(format!(
                "metadata table {} is missing from the committed state",
                table_id.0
            )));
        }
        let tablets = state.tablets_for_table(table_id);

        if tablets.is_empty() {
            return Err(Error::CorruptData(format!(
                "metadata table {} exposes no tablet descriptors",
                table_id.0,
            )));
        }

        for tablet in &tablets {
            if state.desired_placement(tablet.tablet_id).is_none() {
                return Err(Error::CorruptData(format!(
                    "metadata table {} returned tablet {} without desired placement",
                    table_id.0, tablet.tablet_id.0
                )));
            }
        }

        Ok(tablets)
    }

    fn create_table_topology(
        &self,
        request: CreateTableRequest,
        request_id: RequestId,
        timeout: Duration,
    ) -> Result<MetadataTableTopology> {
        self.propose_create_table_topology(request, request_id, None, timeout)
    }

    fn create_table_topology_with_identity(
        &self,
        request: CreateTableRequest,
        request_id: RequestId,
        logical_request_id: Option<ClientRequestId>,
        timeout: Duration,
    ) -> Result<MetadataTableTopology> {
        self.propose_create_table_topology(request, request_id, logical_request_id, timeout)
    }

    fn create_index(
        &self,
        request: CreateTableRequest,
        timeout: Duration,
    ) -> Result<MetadataTableTopology> {
        let request_id = self.next_metadata_admin_request_id()?;
        self.propose_create_table_topology(request, request_id, None, timeout)
    }

    fn update_table(
        &self,
        table: ragnordb_common::catalog_codec::TableDefinition,
        timeout: Duration,
    ) -> Result<()> {
        let command = MetadataCommand::UpdateTableSchema {
            expected_schema_version: table.schema_version - 1,
            table,
        };
        match self.propose_admin_command(command, timeout)? {
            MetadataApplyOutcome::Rejected(
                rejection @ ragnordb_catalog::MetadataRejection::TableNameConflict(_),
            ) => Err(Error::ConstraintViolation(rejection.to_string())),
            MetadataApplyOutcome::Rejected(rejection) => {
                Err(Error::WriteConflict(rejection.to_string()))
            }
            _ => Ok(()),
        }
    }

    fn register_client(
        &self,
        request_id: RequestId,
        client_id: u128,
        requested_session_epoch: u64,
        timeout: Duration,
    ) -> Result<u64> {
        let request_sequence = request_id.sequence;
        let logical_client_id = request_id.client_id;
        let outcome = self.propose_metadata_command(
            MetadataCommand::RegisterClient {
                client_id,
                requested_session_epoch,
            },
            request_id,
            Some(ClientRequestId {
                // Registration uses a control-plane RequestId namespace so it
                // cannot collide with the SQL command carrying the same root
                // sequence on a fresh V2 connection.
                client_id: logical_client_id,
                session_epoch: requested_session_epoch.max(1),
                request_sequence,
            }),
            timeout,
        )?;
        match outcome {
            MetadataApplyOutcome::ClientRegistered { session_epoch, .. } => Ok(session_epoch),
            MetadataApplyOutcome::AlreadyApplied => self
                .metadata
                .state_snapshot()
                .client_session(client_id)
                .map(|session| session.session_epoch)
                .ok_or_else(|| Error::CorruptData("registered client session disappeared".into())),
            MetadataApplyOutcome::Rejected(rejection) => {
                Err(Error::ConstraintViolation(rejection.to_string()))
            }
            other => Err(Error::CorruptData(format!(
                "metadata client registration returned unexpected outcome {other:?}"
            ))),
        }
    }

    fn active_client_session_epoch(&self, client_id: u128) -> Result<Option<u64>> {
        Ok(self
            .metadata
            .state_snapshot()
            .client_session(client_id)
            .map(|session| session.session_epoch))
    }

    fn list_tables(&self) -> Vec<ragnordb_common::catalog_codec::TableDefinition> {
        self.metadata
            .state_snapshot()
            .list_tables()
            .into_iter()
            .map(|table| table.to_definition())
            .collect()
    }
}
