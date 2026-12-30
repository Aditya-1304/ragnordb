use super::*;

/// Cloneable SQL-side handle for one production tablet host.
pub struct ReplicatedTabletHandle {
    pub(super) requests: ByteBoundedSender<HostRequest>,
    pub(super) wake: ReactorWake,
    pub(super) ownership: ReactorOwnership,
    pub(super) status: Arc<RwLock<ReplicatedTabletStatus>>,
}

impl ReplicatedTabletHandle {
    /// Return the immutable owner assignment for this replica lifetime.
    /// Ownership is never changed in place; a future handoff must publish a
    /// new generation only after the old owner has quiesced and drained.
    pub fn reactor_ownership(&self) -> ReactorOwnership {
        self.ownership
    }

    /// Return whether this process currently owns the leader lease implied by
    /// the Raft soft state. The proposal path performs the same check again.
    pub fn is_leader(&self) -> bool {
        self.status().serving_leader
    }

    pub fn status(&self) -> ReplicatedTabletStatus {
        self.status
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    pub(crate) fn status_shared(&self) -> Arc<RwLock<ReplicatedTabletStatus>> {
        self.status.clone()
    }

    /// Establish an applied current-term ordering point before a latest read.
    pub fn read_barrier(&self, timeout: Duration) -> Result<()> {
        let deadline = Instant::now()
            .checked_add(timeout)
            .ok_or_else(|| Error::InvalidArgument("read barrier deadline overflowed".into()))?;
        self.read_barrier_until(deadline, None)
    }

    /// Establish an applied current-term ordering point without resetting the
    /// caller's deadline. ReadIndex admission and the fallback barrier share
    /// this exact deadline with the subsequent tablet read.
    pub(crate) fn read_barrier_until(
        &self,
        deadline: Instant,
        span: Option<ReadSpan>,
    ) -> Result<()> {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(Error::ProposalUnavailable {
                reason: "read barrier deadline elapsed before admission".to_string(),
            });
        }
        let (reply, response) = mpsc::sync_channel(1);
        self.requests
            .try_send(HostRequest::Barrier {
                reply: ClientReply::Barrier(reply, span),
                deadline,
            })
            .map_err(|error| Error::ProposalUnavailable {
                reason: match error {
                    mpsc::TrySendError::Full(_) => {
                        "read barrier admission queue is full before deadline".to_string()
                    }
                    mpsc::TrySendError::Disconnected(_) => {
                        "replicated tablet runtime has stopped".to_string()
                    }
                },
            })?;
        response
            .recv_timeout(remaining)
            .map_err(|_| Error::ProposalUnavailable {
                reason: "read barrier deadline elapsed before apply".to_string(),
            })?
    }

    /// Enqueue a node-to-node command without waiting for the proposal or
    /// apply result. The owning reactor publishes the result through the
    /// supplied token sink after the durable Raft/apply boundary is crossed.
    pub(crate) fn enqueue_rpc_command(
        &self,
        request: TabletCommandRequest,
        deadline: Instant,
        token: u64,
        completion: Arc<dyn TabletRpcCompletionSink>,
    ) -> Result<()> {
        if deadline <= Instant::now() {
            return Err(Error::ProposalUnavailable {
                reason: "tablet command deadline elapsed before admission".to_string(),
            });
        }
        self.requests
            .try_send(HostRequest::RpcCommand {
                request,
                completion,
                token,
                deadline,
            })
            .map_err(|error| Error::ProposalUnavailable {
                reason: match error {
                    mpsc::TrySendError::Full(_) => {
                        "tablet command admission queue is full".to_string()
                    }
                    mpsc::TrySendError::Disconnected(_) => {
                        "replicated tablet runtime has stopped".to_string()
                    }
                },
            })
    }

    /// Enqueue a point read without waiting on the reactor. Linearizability
    /// is preserved because the reactor performs the existing ReadIndex or
    /// fallback barrier before evaluating the read.
    pub(crate) fn enqueue_rpc_read_point(
        &self,
        request: TabletReadRequest,
        deadline: Instant,
        token: u64,
        completion: Arc<dyn TabletRpcCompletionSink>,
    ) -> Result<()> {
        if deadline <= Instant::now() {
            return Err(Error::ProposalUnavailable {
                reason: "tablet read deadline elapsed before admission".to_string(),
            });
        }
        self.requests
            .try_send(HostRequest::RpcReadPoint {
                request,
                completion,
                token,
                deadline,
            })
            .map_err(|error| Error::ProposalUnavailable {
                reason: match error {
                    mpsc::TrySendError::Full(_) => {
                        "tablet read admission queue is full".to_string()
                    }
                    mpsc::TrySendError::Disconnected(_) => {
                        "replicated tablet runtime has stopped".to_string()
                    }
                },
            })
    }

    /// Enqueue an authoritative transaction-status query through the tablet
    /// owner's existing linearizable read barrier.
    pub(crate) fn enqueue_rpc_transaction_status(
        &self,
        request: TabletTransactionStatusRequest,
        deadline: Instant,
        token: u64,
        completion: Arc<dyn TabletRpcCompletionSink>,
    ) -> Result<()> {
        if deadline <= Instant::now() {
            return Err(Error::ProposalUnavailable {
                reason: "transaction status deadline elapsed before admission".to_string(),
            });
        }
        self.requests
            .try_send(HostRequest::RpcTransactionStatus {
                request,
                completion,
                token,
                deadline,
            })
            .map_err(|error| Error::ProposalUnavailable {
                reason: match error {
                    mpsc::TrySendError::Full(_) => {
                        "tablet read admission queue is full".to_string()
                    }
                    mpsc::TrySendError::Disconnected(_) => {
                        "replicated tablet runtime has stopped".to_string()
                    }
                },
            })
    }

    /// Enqueue one participant intent inspection through the tablet owner's
    /// existing linearizable read barrier. This operation is read-only; any
    /// resulting resolution must be submitted as a separate Raft command.
    pub(crate) fn enqueue_rpc_point_inspection(
        &self,
        request: TabletPointInspectionRequest,
        deadline: Instant,
        token: u64,
        completion: Arc<dyn TabletRpcCompletionSink>,
    ) -> Result<()> {
        if deadline <= Instant::now() {
            return Err(Error::ProposalUnavailable {
                reason: "point inspection deadline elapsed before admission".to_string(),
            });
        }
        self.requests
            .try_send(HostRequest::RpcPointInspection {
                request,
                completion,
                token,
                deadline,
            })
            .map_err(|error| Error::ProposalUnavailable {
                reason: match error {
                    mpsc::TrySendError::Full(_) => {
                        "tablet read admission queue is full".to_string()
                    }
                    mpsc::TrySendError::Disconnected(_) => {
                        "replicated tablet runtime has stopped".to_string()
                    }
                },
            })
    }

    /// Enqueue one bounded scan page without waiting on the reactor. The
    /// scan remains a single tablet-owner operation, so snapshot/epoch and
    /// MVCC checks cannot race a concurrent state-machine transition.
    pub(crate) fn enqueue_rpc_scan(
        &self,
        request: TabletScanRequest,
        deadline: Instant,
        token: u64,
        completion: Arc<dyn TabletRpcCompletionSink>,
    ) -> Result<()> {
        if deadline <= Instant::now() {
            return Err(Error::ProposalUnavailable {
                reason: "tablet scan deadline elapsed before admission".to_string(),
            });
        }
        self.requests
            .try_send(HostRequest::RpcScan {
                request,
                completion,
                token,
                deadline,
            })
            .map_err(|error| Error::ProposalUnavailable {
                reason: match error {
                    mpsc::TrySendError::Full(_) => {
                        "tablet scan admission queue is full".to_string()
                    }
                    mpsc::TrySendError::Disconnected(_) => {
                        "replicated tablet runtime has stopped".to_string()
                    }
                },
            })
    }

    /// Enqueue an outcome lookup without waiting on the reactor. This lookup
    /// is read-only and does not bypass the tablet owner's epoch or leader
    /// validation.
    pub(crate) fn enqueue_rpc_outcome_query(
        &self,
        request: TabletOutcomeQueryRequest,
        deadline: Instant,
        token: u64,
        completion: Arc<dyn TabletRpcCompletionSink>,
    ) -> Result<()> {
        if deadline <= Instant::now() {
            return Err(Error::ProposalUnavailable {
                reason: "tablet outcome query deadline elapsed before admission".to_string(),
            });
        }
        self.requests
            .try_send(HostRequest::RpcOutcomeQuery {
                request,
                completion,
                token,
                deadline,
            })
            .map_err(|error| Error::ProposalUnavailable {
                reason: match error {
                    mpsc::TrySendError::Full(_) => {
                        "tablet outcome query admission queue is full".to_string()
                    }
                    mpsc::TrySendError::Disconnected(_) => {
                        "replicated tablet runtime has stopped".to_string()
                    }
                },
            })
    }

    /// Submit one already-routed command to this tablet's Raft leader.
    ///
    /// The request identity is preserved byte-for-byte through proposal,
    /// commit, apply, and response. This is the retry safety boundary for a
    /// gateway: a transport timeout may cause the same request to be sent
    /// again, but the tablet state machine decides whether it is a fresh or
    /// deduplicated operation.
    pub fn submit_command(
        &self,
        request: TabletCommandRequest,
        timeout: Duration,
    ) -> Result<TabletCommandApplyOutcome> {
        let completion_timer =
            crate::metrics::HistogramTimer::start("ragnordb_tablet_command_client_wait_seconds");
        let deadline = Instant::now()
            .checked_add(timeout)
            .ok_or_else(|| Error::InvalidArgument("tablet request deadline overflowed".into()))?;
        let (reply, response) = mpsc::sync_channel(1);
        let queue_admission_started = Instant::now();
        let admission = self.requests.send(HostRequest::Command {
            request,
            reply,
            deadline,
        });
        crate::metrics::histogram_record(
            "ragnordb_tablet_command_queue_admission_seconds",
            queue_admission_started.elapsed().as_secs_f64(),
        );
        admission.map_err(|_| Error::ProposalUnavailable {
            reason: "replicated tablet runtime has stopped".to_string(),
        })?;
        let result = response
            .recv_timeout(timeout)
            .map_err(|_| Error::ProposalUnavailable {
                reason: "tablet command deadline elapsed before apply".to_string(),
            })??;
        drop(completion_timer);
        Ok(result)
    }

    /// Read one committed row at a caller-supplied MVCC timestamp.
    ///
    /// The Ready owner performs the read on the same thread that owns the
    /// mutable state machine. This avoids exposing a concurrent `Tablet` read
    /// view that could race snapshot installation or apply-frontier updates.
    pub fn read_point(
        &self,
        request: TabletReadRequest,
        timeout: Duration,
    ) -> Result<Option<Vec<u8>>> {
        let deadline = Instant::now()
            .checked_add(timeout)
            .ok_or_else(|| Error::InvalidArgument("tablet read deadline overflowed".into()))?;
        self.read_point_until(request, deadline)
    }

    /// Execute a point read using an already-established absolute deadline.
    pub(crate) fn read_point_until(
        &self,
        request: TabletReadRequest,
        deadline: Instant,
    ) -> Result<Option<Vec<u8>>> {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(Error::ProposalUnavailable {
                reason: "tablet read deadline elapsed before execution".to_string(),
            });
        }
        let (reply, response) = mpsc::sync_channel(1);
        self.requests
            .try_send(HostRequest::ReadPoint {
                request,
                reply,
                deadline,
            })
            .map_err(|error| Error::ProposalUnavailable {
                reason: match error {
                    mpsc::TrySendError::Full(_) => {
                        "tablet read admission queue is full before deadline".to_string()
                    }
                    mpsc::TrySendError::Disconnected(_) => {
                        "replicated tablet runtime has stopped".to_string()
                    }
                },
            })?;
        response
            .recv_timeout(remaining)
            .map_err(|_| Error::ProposalUnavailable {
                reason: "tablet read deadline elapsed before execution".to_string(),
            })?
    }

    /// Read an authoritative transaction-status record after the caller has
    /// established the current-term read barrier for this tablet.
    pub(crate) fn transaction_status_until(
        &self,
        request: TabletTransactionStatusRequest,
        deadline: Instant,
    ) -> Result<Option<TxnStatusRecord>> {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(Error::ProposalUnavailable {
                reason: "transaction status deadline elapsed before execution".to_string(),
            });
        }
        let (reply, response) = mpsc::sync_channel(1);
        self.requests
            .try_send(HostRequest::TransactionStatus {
                request,
                reply,
                deadline,
            })
            .map_err(|error| Error::ProposalUnavailable {
                reason: match error {
                    mpsc::TrySendError::Full(_) => {
                        "tablet status admission queue is full before deadline".to_string()
                    }
                    mpsc::TrySendError::Disconnected(_) => {
                        "replicated tablet runtime has stopped".to_string()
                    }
                },
            })?;
        response
            .recv_timeout(remaining)
            .map_err(|_| Error::ProposalUnavailable {
                reason: "tablet status deadline elapsed before execution".to_string(),
            })?
    }

    /// Inspect one participant key after the caller has established the
    /// current-term read barrier. Visible row and read-conflicting lock are
    /// captured together on the owner thread.
    pub(crate) fn point_inspection_until(
        &self,
        request: TabletPointInspectionRequest,
        deadline: Instant,
    ) -> Result<TabletPointReadInspection> {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(Error::ProposalUnavailable {
                reason: "point inspection deadline elapsed before execution".to_string(),
            });
        }
        let (reply, response) = mpsc::sync_channel(1);
        self.requests
            .try_send(HostRequest::PointInspection {
                request,
                reply,
                deadline,
            })
            .map_err(|error| Error::ProposalUnavailable {
                reason: match error {
                    mpsc::TrySendError::Full(_) => {
                        "tablet read admission queue is full before deadline".to_string()
                    }
                    mpsc::TrySendError::Disconnected(_) => {
                        "replicated tablet runtime has stopped".to_string()
                    }
                },
            })?;
        response
            .recv_timeout(remaining)
            .map_err(|_| Error::ProposalUnavailable {
                reason: "point inspection deadline elapsed before execution".to_string(),
            })?
    }

    /// Read one bounded, ordered page at a caller-supplied MVCC timestamp.
    ///
    /// Like point reads, the Ready owner executes this on the state-machine
    /// thread after the caller has crossed the current-term read barrier.
    pub fn scan_page(
        &self,
        request: TabletScanRequest,
        timeout: Duration,
    ) -> Result<TabletScanBatch> {
        let deadline = Instant::now()
            .checked_add(timeout)
            .ok_or_else(|| Error::InvalidArgument("tablet scan deadline overflowed".into()))?;
        self.scan_page_until(request, deadline)
    }

    /// Execute one scan page using an already-established absolute deadline.
    pub(crate) fn scan_page_until(
        &self,
        request: TabletScanRequest,
        deadline: Instant,
    ) -> Result<TabletScanBatch> {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(Error::ProposalUnavailable {
                reason: "tablet scan deadline elapsed before execution".to_string(),
            });
        }
        let (reply, response) = mpsc::sync_channel(1);
        self.requests
            .try_send(HostRequest::Scan {
                request,
                reply,
                deadline,
            })
            .map_err(|error| Error::ProposalUnavailable {
                reason: match error {
                    mpsc::TrySendError::Full(_) => {
                        "tablet scan admission queue is full before deadline".to_string()
                    }
                    mpsc::TrySendError::Disconnected(_) => {
                        "replicated tablet runtime has stopped".to_string()
                    }
                },
            })?;
        response
            .recv_timeout(remaining)
            .map_err(|_| Error::ProposalUnavailable {
                reason: "tablet scan deadline elapsed before execution".to_string(),
            })?
    }

    /// Query a retained V2 mutation outcome without proposing or executing a
    /// new command. Unknown outcomes remain unknown to the caller.
    pub fn query_original_outcome(
        &self,
        request: TabletOutcomeQueryRequest,
        timeout: Duration,
    ) -> Result<Option<CachedTabletCommandOutcome>> {
        let deadline = Instant::now()
            .checked_add(timeout)
            .ok_or_else(|| Error::InvalidArgument("outcome query deadline overflowed".into()))?;
        let (reply, response) = mpsc::sync_channel(1);
        self.requests
            .send(HostRequest::OutcomeQuery {
                request,
                reply,
                deadline,
            })
            .map_err(|_| Error::ProposalUnavailable {
                reason: "replicated tablet runtime has stopped".to_string(),
            })?;
        response
            .recv_timeout(timeout)
            .map_err(|_| Error::ProposalUnavailable {
                reason: "tablet outcome query deadline elapsed".to_string(),
            })?
    }
}

impl DurableCommitLog for ReplicatedTabletHandle {
    fn append_single_node_commit(&self, commit: &SingleNodeTxnCommit) -> Result<DurableWalExtent> {
        let timeout = Duration::from_secs(30);
        let deadline = Instant::now() + timeout;
        let (reply, response) = mpsc::sync_channel(1);
        self.requests
            .send(HostRequest::Commit {
                commit: commit.clone(),
                reply,
                deadline,
            })
            .map_err(|_| Error::ProposalUnavailable {
                reason: "replicated tablet runtime has stopped".to_string(),
            })?;
        response
            .recv_timeout(timeout)
            .map_err(|_| Error::ProposalUnavailable {
                reason: "commit deadline elapsed before tablet apply".to_string(),
            })?
    }
}

impl DurableCatalogLog for ReplicatedTabletHandle {
    fn append_catalog_update(&self, update: &CatalogLogRecord) -> Result<CatalogLogExtent> {
        let timeout = Duration::from_secs(30);
        let deadline = Instant::now() + timeout;
        let (reply, response) = mpsc::sync_channel(1);
        self.requests
            .send(HostRequest::Catalog {
                update: update.clone(),
                reply,
                deadline,
            })
            .map_err(|_| Error::ProposalUnavailable {
                reason: "replicated tablet runtime has stopped".to_string(),
            })?;
        response
            .recv_timeout(timeout)
            .map_err(|_| Error::ProposalUnavailable {
                reason: "catalog deadline elapsed before tablet apply".to_string(),
            })?
    }
}
