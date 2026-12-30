use super::*;

#[derive(Debug, Default)]
pub(super) struct RunnableGroupQueue {
    pub(super) control: VecDeque<RaftGroupId>,
    bulk: VecDeque<RaftGroupId>,
    pub(super) queued: BTreeSet<RaftGroupId>,
    control_queued: BTreeSet<RaftGroupId>,
}

impl RunnableGroupQueue {
    pub(super) fn enqueue(&mut self, raft_group_id: RaftGroupId) {
        if self.queued.insert(raft_group_id) {
            self.bulk.push_back(raft_group_id);
        }
    }

    pub(super) fn enqueue_control(&mut self, raft_group_id: RaftGroupId) {
        if self.control_queued.insert(raft_group_id) {
            self.bulk.retain(|queued| *queued != raft_group_id);
            self.control.push_back(raft_group_id);
            self.queued.insert(raft_group_id);
        }
    }

    pub(super) fn pop(&mut self) -> Option<RaftGroupId> {
        let raft_group_id = self.control.pop_front().or_else(|| self.bulk.pop_front())?;
        let removed = self.queued.remove(&raft_group_id);
        debug_assert!(removed);
        self.control_queued.remove(&raft_group_id);
        Some(raft_group_id)
    }

    pub(super) fn remove(&mut self, raft_group_id: RaftGroupId) -> bool {
        if !self.queued.remove(&raft_group_id) {
            return false;
        }

        self.control_queued.remove(&raft_group_id);
        self.control.retain(|queued| *queued != raft_group_id);
        self.bulk.retain(|queued| *queued != raft_group_id);
        true
    }

    pub(super) fn is_empty(&self) -> bool {
        self.queued.is_empty()
    }
}

#[derive(Debug, Default)]
pub(super) struct GroupTimerScheduler {
    pub(super) now: u64,
    deadlines: BTreeMap<u64, BTreeSet<RaftGroupId>>,
    scheduled: BTreeMap<RaftGroupId, ScheduledDeadline>,
}

#[derive(Debug, Clone, Copy)]
pub(super) struct ScheduledDeadline {
    pub(super) deadline: u64,
    scheduled_at: u64,
}

impl GroupTimerScheduler {
    pub(super) fn schedule_after(&mut self, raft_group_id: RaftGroupId, delay: u64) {
        let deadline = self.now.saturating_add(delay);

        if self
            .scheduled
            .get(&raft_group_id)
            .is_some_and(|existing| existing.deadline <= deadline)
        {
            return;
        }

        self.remove(raft_group_id);
        self.deadlines
            .entry(deadline)
            .or_default()
            .insert(raft_group_id);
        self.scheduled.insert(
            raft_group_id,
            ScheduledDeadline {
                deadline,
                scheduled_at: self.now,
            },
        );
    }

    pub(super) fn reschedule_after(&mut self, raft_group_id: RaftGroupId, delay: u64) {
        self.remove(raft_group_id);
        self.schedule_after(raft_group_id, delay);
    }

    pub(super) fn advance(&mut self, ticks: u64) -> Vec<(RaftGroupId, u64)> {
        self.now = self.now.saturating_add(ticks);
        let due_deadlines: Vec<u64> = self
            .deadlines
            .range(..=self.now)
            .map(|(deadline, _)| *deadline)
            .collect();
        let mut due_groups = Vec::new();

        for deadline in due_deadlines {
            if let Some(groups) = self.deadlines.remove(&deadline) {
                for raft_group_id in groups {
                    let scheduled = self
                        .scheduled
                        .remove(&raft_group_id)
                        .expect("every timer-wheel entry has a scheduled deadline");
                    due_groups.push((
                        raft_group_id,
                        self.now.saturating_sub(scheduled.scheduled_at),
                    ));
                }
            }
        }

        due_groups
    }

    pub(super) fn next_deadline(&self) -> Option<u64> {
        self.deadlines.keys().next().copied()
    }

    pub(super) fn advance_clock(&mut self, ticks: u64) {
        self.now = self.now.saturating_add(ticks);
    }

    pub(super) fn remove(&mut self, raft_group_id: RaftGroupId) {
        let Some(scheduled) = self.scheduled.remove(&raft_group_id) else {
            return;
        };

        if let Some(groups) = self.deadlines.get_mut(&scheduled.deadline) {
            groups.remove(&raft_group_id);
        }
        if self
            .deadlines
            .get(&scheduled.deadline)
            .is_some_and(BTreeSet::is_empty)
        {
            self.deadlines.remove(&scheduled.deadline);
        }
    }
}

#[derive(Debug, Default)]
pub(super) struct PendingGroupMessages {
    pub(super) control: VecDeque<PendingMessage>,
    bulk: VecDeque<PendingMessage>,
    message_count: usize,
    message_bytes: usize,
}

#[derive(Debug, Clone)]
pub(super) struct PendingMessage {
    pub(super) message: RoutedRaftMessage,
    pub(super) wire_bytes: usize,
}

impl PendingGroupMessages {
    pub(super) fn len(&self) -> usize {
        self.message_count
    }

    pub(super) fn wire_bytes(&self) -> usize {
        self.message_bytes
    }

    pub(super) fn is_empty(&self) -> bool {
        self.control.is_empty() && self.bulk.is_empty()
    }

    pub(super) fn has_control(&self) -> bool {
        !self.control.is_empty()
    }

    pub(super) fn pop(&mut self) -> Option<PendingMessage> {
        let message = self.control.pop_front().or_else(|| self.bulk.pop_front())?;
        self.message_count = self.message_count.saturating_sub(1);
        self.message_bytes = self.message_bytes.saturating_sub(message.wire_bytes);
        Some(message)
    }

    pub(super) fn push_front(&mut self, message: PendingMessage) {
        let wire_bytes = message.wire_bytes;
        if is_control_message(&message.message.envelope) {
            self.control.push_front(message);
        } else {
            self.bulk.push_front(message);
        }
        self.message_count = self.message_count.saturating_add(1);
        self.message_bytes = self.message_bytes.saturating_add(wire_bytes);
    }

    pub(super) fn push_back(&mut self, message: PendingMessage) {
        let wire_bytes = message.wire_bytes;
        if is_control_message(&message.message.envelope) {
            self.control.push_back(message);
        } else {
            self.bulk.push_back(message);
        }
        self.message_count = self.message_count.saturating_add(1);
        self.message_bytes = self.message_bytes.saturating_add(wire_bytes);
    }
}

pub(crate) fn is_control_message(message: &RaftMessageEnvelope) -> bool {
    matches!(
        message.msg,
        raft::message::Message::PreVote(_)
            | raft::message::Message::PreVoteResponse(_)
            | raft::message::Message::RequestVote(_)
            | raft::message::Message::RequestVoteResponse(_)
            | raft::message::Message::ReadIndex(_)
            | raft::message::Message::ReadIndexResponse(_)
            | raft::message::Message::TimeoutNow(_)
            | raft::message::Message::AppendEntriesResponse(_)
            | raft::message::Message::InstallSnapshot(_)
            | raft::message::Message::InstallSnapshotResponse(_)
    ) || matches!(
        &message.msg,
        raft::message::Message::AppendEntries(request) if request.entries.is_empty()
    )
}
