use super::*;

impl<W> MultiRaftHost<W>
where
    W: RaftWal + Send + 'static,
{
    fn account_pending_addition(&mut self, wire_bytes: usize) {
        self.pending_message_count = self.pending_message_count.saturating_add(1);
        self.pending_message_bytes = self.pending_message_bytes.saturating_add(wire_bytes);
    }

    fn account_pending_removal(&mut self, wire_bytes: usize) {
        self.pending_message_count = self.pending_message_count.saturating_sub(1);
        self.pending_message_bytes = self.pending_message_bytes.saturating_sub(wire_bytes);
    }

    fn account_pending_group_removal(&mut self, pending: &PendingGroupMessages) {
        self.pending_message_count = self.pending_message_count.saturating_sub(pending.len());
        self.pending_message_bytes = self
            .pending_message_bytes
            .saturating_sub(pending.wire_bytes());
    }

    pub(super) fn remove_pending_group(&mut self, raft_group_id: RaftGroupId) {
        if let Some(pending) = self.pending_messages.remove(&raft_group_id) {
            self.account_pending_group_removal(&pending);
        }
    }

    /// Queues a tagged inbound message for bounded processing by its group.
    ///
    /// Validation happens at admission so an unknown group or wrong recipient
    /// cannot occupy scheduler capacity. Processing and Ready completion still
    /// happen only from [`Self::run_turn`].
    pub fn enqueue_message(
        &mut self,
        message: RoutedRaftMessage,
    ) -> Result<(), MultiRaftHostError> {
        self.ensure_active()?;
        let raft_group_id = message.raft_group_id;
        self.validate_message(&message)?;
        let control = is_control_message(&message.envelope);
        let wire_bytes = crate::transport::routed_message_wire_size(&message)
            .map_err(|error| MultiRaftHostError::InvalidMessage(error.to_string()))?;

        let (group_messages, group_bytes) = self
            .pending_messages
            .get(&raft_group_id)
            .map(|pending| (pending.len(), pending.wire_bytes()))
            .unwrap_or_default();
        if group_messages >= self.config.max_pending_group_messages
            || group_bytes.saturating_add(wire_bytes) > self.config.max_pending_group_message_bytes
        {
            return Err(MultiRaftHostError::PendingMessagesFull {
                raft_group_id,
                reason: "per-group pending-message limit reached".to_string(),
            });
        }
        if self.pending_message_count >= self.config.max_pending_messages
            || self.pending_message_bytes.saturating_add(wire_bytes)
                > self.config.max_pending_message_bytes
        {
            return Err(MultiRaftHostError::PendingMessagesFull {
                raft_group_id,
                reason: "node pending-message limit reached".to_string(),
            });
        }

        self.pending_messages
            .entry(raft_group_id)
            .or_default()
            .push_back(PendingMessage {
                message,
                wire_bytes,
            });
        self.account_pending_addition(wire_bytes);
        if control {
            self.runnable.enqueue_control(raft_group_id);
        } else {
            self.runnable.enqueue(raft_group_id);
        }
        Ok(())
    }

    /// Runs a bounded, fair host turn.
    ///
    /// Timer advancement is independent from work admission. A hot group can
    /// therefore remain runnable without preventing other queued groups from
    /// receiving a turn, and an inbound message remains queued when the
    /// message budget is exhausted. Group-local failures quarantine only that
    /// group; shared-WAL uncertainty fences the complete host.
    pub fn run_turn(
        &mut self,
        ticks: u64,
        budget: MultiRaftTurnBudget,
    ) -> Result<MultiRaftTurnResult, MultiRaftHostError> {
        self.ensure_active()?;
        self.persistence.bind_host_thread();

        if !self.timer_advance_pending {
            for (raft_group_id, due_ticks) in self.timers.advance(ticks) {
                if self.groups.contains_key(&raft_group_id)
                    && !self.quarantined.contains_key(&raft_group_id)
                {
                    self.timer_due
                        .entry(raft_group_id)
                        .and_modify(|pending| *pending = pending.saturating_add(due_ticks))
                        .or_insert(due_ticks);
                    self.runnable.enqueue_control(raft_group_id);
                }
            }
        }
        self.timer_advance_pending = false;

        let mut result = MultiRaftTurnResult::default();
        let mut persistence_error = None;

        while result.groups_serviced < budget.max_groups {
            let Some(raft_group_id) = self.runnable.pop() else {
                break;
            };

            if self.quarantined.contains_key(&raft_group_id) {
                self.timer_due.remove(&raft_group_id);
                self.remove_pending_group(raft_group_id);
                continue;
            }

            let timer_due_ticks = self.timer_due.remove(&raft_group_id);
            let timer_due = timer_due_ticks.is_some();
            let group_timer_ticks = timer_due_ticks.unwrap_or(0);

            let has_queued_message = self
                .pending_messages
                .get(&raft_group_id)
                .is_some_and(|pending| !pending.is_empty());
            let mut pending_message = if budget.max_messages == 0 {
                None
            } else {
                self.pending_messages
                    .get_mut(&raft_group_id)
                    .and_then(PendingGroupMessages::pop)
            };
            let had_message = pending_message.is_some();
            if let Some(message) = pending_message.as_ref() {
                self.account_pending_removal(message.wire_bytes);
            }

            if had_message && result.messages_processed >= budget.max_messages {
                let control = is_control_message(
                    &pending_message
                        .as_ref()
                        .expect("message was checked above")
                        .message
                        .envelope,
                );
                let message = pending_message.expect("message was checked above");
                let wire_bytes = message.wire_bytes;
                self.pending_messages
                    .get_mut(&raft_group_id)
                    .expect("popped message implies a group queue")
                    .push_front(message);
                self.account_pending_addition(wire_bytes);
                if timer_due {
                    self.timer_due
                        .entry(raft_group_id)
                        .and_modify(|pending| *pending = pending.saturating_add(group_timer_ticks))
                        .or_insert(group_timer_ticks);
                }
                if control {
                    self.runnable.enqueue_control(raft_group_id);
                } else {
                    self.runnable.enqueue(raft_group_id);
                }
                break;
            }

            let group_has_pending_work = self
                .groups
                .get(&raft_group_id)
                .is_some_and(|group| group.has_pending_work());
            let group_only_deferred_read_states = self
                .groups
                .get(&raft_group_id)
                .is_some_and(|group| group.has_only_deferred_read_states());

            if group_has_pending_work && self.persistence.contains_group(raft_group_id) {
                // A prepared Ready generation is already owned by the
                // persistence service. An inbound message or timer may have
                // made this group runnable again, but preparing the same
                // generation a second time would produce duplicate completion
                // and could fence a healthy node as if its Ready were lost.
                if let Some(message) = pending_message.take() {
                    let wire_bytes = message.wire_bytes;
                    self.pending_messages
                        .get_mut(&raft_group_id)
                        .expect("popped message implies a group queue")
                        .push_front(message);
                    self.account_pending_addition(wire_bytes);
                }
                if timer_due {
                    self.timer_due
                        .entry(raft_group_id)
                        .and_modify(|pending| *pending = pending.saturating_add(group_timer_ticks))
                        .or_insert(group_timer_ticks);
                }
                continue;
            }

            if has_queued_message && group_only_deferred_read_states && !had_message && !timer_due {
                // A zero message budget leaves the control message queued.
                // Do not publish a deferred ReadState while that message is
                // waiting: it may carry a newer term which invalidates the
                // state. Preserve the queue lane and give other groups a
                // chance to use this turn's non-message budget.
                let control = self
                    .pending_messages
                    .get(&raft_group_id)
                    .is_some_and(PendingGroupMessages::has_control);
                if control {
                    self.runnable.enqueue_control(raft_group_id);
                } else {
                    self.runnable.enqueue(raft_group_id);
                }
                result.groups_serviced += 1;
                continue;
            }

            let process_message = had_message
                && !timer_due
                && (!group_has_pending_work || group_only_deferred_read_states);
            let rearm_timer = timer_due || process_message;
            let retry_message = process_message.then(|| {
                pending_message
                    .as_ref()
                    .expect("a processed message must be present")
                    .clone()
            });
            let pipeline_message_timing = pending_message.as_ref().map(|pending| {
                let envelope = &pending.message.envelope;
                (
                    matches!(&envelope.msg, Message::AppendEntriesResponse(_)),
                    envelope.from.get(),
                    envelope.to.get(),
                    pending.message.diagnostics.transport_received_at,
                )
            });

            if process_message
                && crate::diagnostics::enabled()
                && let Some((true, source_replica_id, _, Some(received_at))) =
                    pipeline_message_timing
            {
                metrics::histogram!(
                    "ragnordb_raft_pipeline_append_entries_response_receive_to_step_seconds",
                    "raft_group_id" => raft_group_id.0.to_string(),
                    "follower_replica_id" => source_replica_id.to_string()
                )
                .record(received_at.elapsed().as_secs_f64());
            }

            if had_message && !process_message {
                let message = pending_message.take().expect("message was checked above");
                let wire_bytes = message.wire_bytes;
                self.pending_messages
                    .get_mut(&raft_group_id)
                    .expect("popped message implies a group queue")
                    .push_front(message);
                self.account_pending_addition(wire_bytes);
            }

            let group_budget = MultiRaftTurnBudget {
                max_groups: budget.max_groups.saturating_sub(result.groups_serviced),
                max_messages: budget
                    .max_messages
                    .saturating_sub(result.messages_processed),
                // These limits are per group. Keeping the same bounded slice
                // for every group lets the shared WAL batch independent Ready
                // generations without allowing one group to consume another's
                // apply or snapshot budget.
                max_ready_generations: budget.max_ready_generations,
                max_apply_entries: budget.max_apply_entries,
                max_apply_bytes: budget.max_apply_bytes,
                max_snapshot_bytes: budget.max_snapshot_bytes,
            };

            let group_result = {
                let group = self
                    .groups
                    .get_mut(&raft_group_id)
                    .expect("runnable group came from the active registry");

                match (process_message, pending_message.take()) {
                    (true, Some(message)) => group.step_and_prepare_budgeted_with_receive_time(
                        message.message.envelope,
                        group_budget,
                        message.message.diagnostics.transport_received_at,
                    ),
                    (false, None) | (false, Some(_)) => {
                        group.tick_and_prepare_budgeted(group_timer_ticks, group_budget)
                    }
                    (true, None) => unreachable!("message selection was checked above"),
                }
            };

            result.groups_serviced += 1;
            if process_message {
                result.messages_processed += 1;
            }

            match group_result {
                Ok(turn) => {
                    result.ready_generations += turn.ready_generations;
                    result.apply_entries += turn.apply_entries;
                    result.snapshot_bytes += turn.snapshot_bytes;

                    if let Some(batch) = turn.persistence {
                        let replica_id = self
                            .groups
                            .get(&raft_group_id)
                            .expect("persistence output belongs to a registered group")
                            .identity()
                            .replica_id
                            .0;
                        let pending = PendingPersistenceGroup {
                            raft_group_id,
                            replica_id,
                            timer_due: rearm_timer,
                            batch,
                            admitted_at: Instant::now(),
                            outbound: turn.outbound,
                            read_states: turn.read_states,
                        };

                        match self.persistence.try_submit(pending) {
                            Ok(()) => {}
                            Err(PersistenceAdmissionError::Capacity(pending)) => {
                                // The concrete Ready adapter keeps all
                                // persistence-dependent output in the Ready
                                // itself until completion. A custom adapter
                                // must preserve that same contract.
                                self.ensure_persistence_output_invariant(&pending)?;
                                self.reschedule_after_turn(
                                    pending.raft_group_id,
                                    pending.timer_due,
                                );
                                break;
                            }
                            Err(PersistenceAdmissionError::RequestTooLarge {
                                pending,
                                record_count,
                                encoded_bytes,
                            }) => {
                                self.ensure_persistence_output_invariant(&pending)?;
                                self.reschedule_after_turn(
                                    pending.raft_group_id,
                                    pending.timer_due,
                                );
                                persistence_error =
                                    Some(MultiRaftHostError::PersistenceRequestTooLarge {
                                        raft_group_id: pending.raft_group_id,
                                        record_count,
                                        encoded_bytes,
                                        max_records: self.persistence.max_pending_records,
                                        max_bytes: self.persistence.max_pending_bytes,
                                    });
                                break;
                            }
                        }
                    } else {
                        result.read_states.extend(
                            turn.read_states
                                .into_iter()
                                .map(|state| (raft_group_id, state)),
                        );
                        result
                            .outbound
                            .extend(turn.outbound.into_iter().map(|envelope| RoutedRaftMessage {
                                raft_group_id,
                                envelope,
                                diagnostics: RoutedRaftMessageDiagnostics::default(),
                            }));

                        self.ensure_shared_wal_healthy_for_turn()?;
                        self.reschedule_after_turn(raft_group_id, rearm_timer);
                    }
                }

                Err(HostedGroupError::RecoveryRequired) => {
                    self.state = HostState::RecoveryRequired;
                    return Err(MultiRaftHostError::RecoveryRequired);
                }

                Err(HostedGroupError::Group(reason)) => {
                    if self.node_wal.recovery_required() {
                        self.state = HostState::RecoveryRequired;
                        return Err(MultiRaftHostError::RecoveryRequired);
                    }
                    self.quarantined.insert(raft_group_id, reason);
                    self.remove_pending_group(raft_group_id);
                }

                Err(HostedGroupError::Retryable(reason)) => {
                    if self.node_wal.recovery_required() {
                        self.state = HostState::RecoveryRequired;
                        return Err(MultiRaftHostError::RecoveryRequired);
                    }
                    if let Some(message) = retry_message {
                        let control = is_control_message(&message.message.envelope);
                        let wire_bytes = message.wire_bytes;
                        self.pending_messages
                            .get_mut(&raft_group_id)
                            .expect("retrying message implies a group queue")
                            .push_front(message);
                        self.account_pending_addition(wire_bytes);
                        if control {
                            self.runnable.enqueue_control(raft_group_id);
                        } else {
                            self.runnable.enqueue(raft_group_id);
                        }
                    } else {
                        self.reschedule_after_turn(raft_group_id, rearm_timer);
                    }
                    let _ = reason;
                }

                Err(HostedGroupError::Rejected(reason)) => {
                    if self.node_wal.recovery_required() {
                        self.state = HostState::RecoveryRequired;
                        return Err(MultiRaftHostError::RecoveryRequired);
                    }
                    let _ = reason;
                    self.reschedule_after_turn(raft_group_id, rearm_timer);
                }
            }
        }

        if let Some(service_batch) = self.persistence.try_take_completion() {
            let shared_outcome = service_batch.outcome;
            let mut extent_offset = 0;
            let mut recovery_required = false;

            for pending in service_batch.groups {
                let raft_group_id = pending.raft_group_id;
                let record_count = pending.batch.record_count();
                let group_outcome = match &shared_outcome {
                    Ok(batch_result) => {
                        let extents = batch_result
                            .record_extents
                            .get(extent_offset..extent_offset + record_count)
                            .expect("cross-group WAL extent validation precedes splitting");
                        extent_offset += record_count;
                        Ok(BatchAppendResult {
                            record_extents: extents.to_vec(),
                            final_end_lsn: extents
                                .last()
                                .map(|extent| extent.end_lsn)
                                .unwrap_or(wal::lsn::Lsn::ZERO),
                        })
                    }
                    Err(error) => Err(error.clone()),
                };

                let rearm_timer = pending.timer_due;
                let completion = {
                    let group = self
                        .groups
                        .get_mut(&raft_group_id)
                        .expect("a pending persistence batch belongs to an active group");
                    group.complete_persistence(group_outcome, group_budget_for_completion(budget))
                };

                match completion {
                    Ok(turn) => {
                        let persistence_completed_at = Instant::now();
                        result.apply_entries += turn.apply_entries;
                        result.snapshot_bytes += turn.snapshot_bytes;
                        result.read_states.extend(
                            pending
                                .read_states
                                .into_iter()
                                .chain(turn.read_states)
                                .map(|state| (raft_group_id, state)),
                        );
                        result.outbound.extend(
                            pending
                                .outbound
                                .into_iter()
                                .chain(turn.outbound)
                                .map(|envelope| RoutedRaftMessage {
                                    raft_group_id,
                                    envelope,
                                    diagnostics: RoutedRaftMessageDiagnostics {
                                        persistence_completed_at: Some(persistence_completed_at),
                                        ..RoutedRaftMessageDiagnostics::default()
                                    },
                                }),
                        );

                        if self.node_wal.recovery_required() {
                            recovery_required = true;
                        } else {
                            self.reschedule_after_turn(raft_group_id, rearm_timer);
                        }
                    }
                    Err(HostedGroupError::RecoveryRequired) => {
                        recovery_required = true;
                    }
                    Err(HostedGroupError::Group(reason)) => {
                        if self.node_wal.recovery_required() {
                            recovery_required = true;
                        } else {
                            self.quarantined.insert(raft_group_id, reason);
                            self.remove_pending_group(raft_group_id);
                        }
                    }
                    Err(HostedGroupError::Retryable(_reason)) => {
                        self.reschedule_after_turn(raft_group_id, rearm_timer);
                    }
                    Err(HostedGroupError::Rejected(_reason)) => {
                        self.reschedule_after_turn(raft_group_id, rearm_timer);
                    }
                }
            }

            if recovery_required || self.node_wal.recovery_required() {
                self.state = HostState::RecoveryRequired;
                return Err(MultiRaftHostError::RecoveryRequired);
            }
        }

        self.persistence.dispatch_if_idle();
        if self.node_wal.recovery_required() && !self.persistence.in_flight {
            self.state = HostState::RecoveryRequired;
            return Err(MultiRaftHostError::RecoveryRequired);
        }

        if let Some(error) = persistence_error {
            return Err(error);
        }

        Ok(result)
    }

    pub(super) fn validate_message(
        &self,
        message: &RoutedRaftMessage,
    ) -> Result<(), MultiRaftHostError> {
        let raft_group_id = message.raft_group_id;
        let received = ReplicaId::from_raft(message.envelope.to);
        let tombstone_identity = RaftReplicaIdentity::new(raft_group_id, received)
            .map_err(|error| MultiRaftHostError::InvalidMessage(error.to_string()))?;
        if self.tombstoned.contains(&tombstone_identity) {
            return Err(MultiRaftHostError::TombstonedReplica(tombstone_identity));
        }

        if let Some(reason) = self.quarantined.get(&raft_group_id) {
            return Err(MultiRaftHostError::GroupQuarantined {
                raft_group_id,
                reason: reason.clone(),
            });
        }

        let identity = self
            .groups
            .get(&raft_group_id)
            .ok_or(MultiRaftHostError::UnknownGroup(raft_group_id))?
            .identity();
        let expected = identity
            .replica_id
            .to_raft()
            .expect("registered replica identity is validated");

        if message.envelope.to != expected {
            return Err(MultiRaftHostError::RecipientMismatch {
                raft_group_id,
                expected: identity.replica_id,
                received,
            });
        }

        Ok(())
    }

    fn ensure_persistence_output_invariant(
        &mut self,
        pending: &PendingPersistenceGroup,
    ) -> Result<(), MultiRaftHostError> {
        if pending.outbound.is_empty() && pending.read_states.is_empty() {
            return Ok(());
        }

        self.node_wal.require_recovery(
            "a hosted group exposed persistence-dependent output before A-WAL admission",
        );
        self.state = HostState::RecoveryRequired;
        Err(MultiRaftHostError::RecoveryRequired)
    }

    pub(super) fn ensure_schedulable_group(
        &self,
        raft_group_id: RaftGroupId,
    ) -> Result<(), MultiRaftHostError> {
        if let Some(reason) = self.quarantined.get(&raft_group_id) {
            return Err(MultiRaftHostError::GroupQuarantined {
                raft_group_id,
                reason: reason.clone(),
            });
        }

        if !self.groups.contains_key(&raft_group_id) {
            return Err(MultiRaftHostError::UnknownGroup(raft_group_id));
        }

        Ok(())
    }

    pub(super) fn reschedule_after_turn(&mut self, raft_group_id: RaftGroupId, rearm_timer: bool) {
        if rearm_timer {
            let group = self.groups.get(&raft_group_id);
            match group.and_then(|group| group.next_timer_delay_ticks()) {
                Some(delay) if group.is_some_and(|group| group.is_leader()) => {
                    self.timers.schedule_after(raft_group_id, delay.max(1));
                }
                Some(delay) => self.timers.reschedule_after(raft_group_id, delay.max(1)),
                None => self.timers.remove(raft_group_id),
            }
        }

        let has_messages = self
            .pending_messages
            .get(&raft_group_id)
            .is_some_and(|messages| !messages.is_empty());
        let has_control_messages = self
            .pending_messages
            .get(&raft_group_id)
            .is_some_and(PendingGroupMessages::has_control);
        let has_pending_work = self
            .groups
            .get(&raft_group_id)
            .is_some_and(|group| group.has_pending_work());

        if has_messages || has_pending_work {
            if has_control_messages {
                self.runnable.enqueue_control(raft_group_id);
            } else {
                self.runnable.enqueue(raft_group_id);
            }
        }
    }
}
