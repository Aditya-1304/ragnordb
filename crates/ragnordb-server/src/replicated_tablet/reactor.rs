use super::*;

/// Stable ownership assigned to one `(RaftGroupId, ReplicaId)` lifetime.
///
/// A generation is consumed for every registration, including a replacement
/// lifetime after an earlier group is removed. This prevents a delayed
/// shutdown or completion from being interpreted as work for a newer owner.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReactorOwnership {
    pub reactor_id: usize,
    pub generation: u64,
}

#[derive(Clone)]
pub(super) struct ReactorWake {
    pub(super) thread: Arc<Mutex<Option<thread::Thread>>>,
    runnable: Arc<Mutex<BTreeSet<RaftReplicaIdentity>>>,
}

impl ReactorWake {
    pub(super) fn new() -> Self {
        Self {
            thread: Arc::new(Mutex::new(None)),
            runnable: Arc::new(Mutex::new(BTreeSet::new())),
        }
    }

    fn bind_current_thread(&self) {
        *self
            .thread
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(thread::current());
    }

    pub(super) fn wake(&self) {
        if let Some(thread) = self
            .thread
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .as_ref()
            .cloned()
        {
            thread.unpark();
        }
    }

    pub(super) fn wake_group(&self, identity: RaftReplicaIdentity) {
        self.runnable
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(identity);
        self.wake();
    }

    fn take_runnable(&self) -> Vec<RaftReplicaIdentity> {
        let mut runnable = self
            .runnable
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        std::mem::take(&mut *runnable).into_iter().collect()
    }
}

pub(super) trait ReactorGroup: Send {
    fn identity(&self) -> RaftReplicaIdentity;
    fn ownership(&self) -> ReactorOwnership;
    fn is_shutdown(&self) -> bool;
    fn turn(&mut self) -> std::result::Result<bool, String>;
    fn fail(&mut self, reason: String);
}

pub(super) struct ReactorRegistration {
    pub(super) group: Box<dyn ReactorGroup>,
    pub(super) reply: mpsc::SyncSender<std::result::Result<(), String>>,
}

pub(super) enum ReactorCommand {
    Register(ReactorRegistration),
}

#[derive(Clone)]
pub(super) struct ReactorAssignment {
    pub(super) ownership: ReactorOwnership,
    pub(super) command: SyncSender<ReactorCommand>,
    pub(super) wake: ReactorWake,
    pub(super) mailbox_budget: Arc<MailboxBudget>,
}

/// Fixed-size reactor set for all local replicated tablet state machines.
///
/// Registration is round-robin and intentionally has no stealing or live
/// migration path. A reactor owns every mutable field of its groups and runs
/// each group for a bounded turn before servicing the next group. The only
/// cross-thread data exposed by a group is its bounded request/control
/// mailbox, immutable identity, and published status snapshot.
pub(crate) struct FixedReactorSet {
    slots: Vec<ReactorAssignment>,
    next_reactor: AtomicUsize,
    next_generation: AtomicU64,
    pub(super) shutdown: Arc<AtomicBool>,
    pub(super) ownerships: Arc<Mutex<BTreeMap<RaftReplicaIdentity, ReactorOwnership>>>,
    workers: Mutex<Vec<thread::JoinHandle<()>>>,
    fence_floors: OnceLock<mpsc::Sender<FenceFloorRequest>>,
}

impl FixedReactorSet {
    pub(crate) fn new(count: usize) -> Result<Arc<Self>> {
        if count == 0 {
            return Err(Error::Configuration(
                "reactor_count must be greater than zero".to_string(),
            ));
        }

        let shutdown = Arc::new(AtomicBool::new(false));
        let mailbox_budget = Arc::new(MailboxBudget::new(REACTOR_MAILBOX_BYTE_CAPACITY));
        let mut slots = Vec::with_capacity(count);
        let mut receivers = Vec::with_capacity(count);
        for reactor_id in 0..count {
            let (command, receiver) = mpsc::sync_channel(REACTOR_REGISTRATION_CAPACITY);
            let wake = ReactorWake::new();
            slots.push(ReactorAssignment {
                ownership: ReactorOwnership {
                    reactor_id,
                    generation: 0,
                },
                command,
                wake,
                mailbox_budget: mailbox_budget.clone(),
            });
            receivers.push(receiver);
        }

        let reactors = Arc::new(Self {
            slots,
            next_reactor: AtomicUsize::new(0),
            next_generation: AtomicU64::new(1),
            shutdown: Arc::clone(&shutdown),
            ownerships: Arc::new(Mutex::new(BTreeMap::new())),
            workers: Mutex::new(Vec::with_capacity(count)),
            fence_floors: OnceLock::new(),
        });

        for (reactor_id, receiver) in receivers.into_iter().enumerate() {
            let wake = reactors.slots[reactor_id].wake.clone();
            let worker_shutdown = Arc::clone(&shutdown);
            let ownerships = Arc::clone(&reactors.ownerships);
            let worker = thread::Builder::new()
                .name(format!("ragnordb-reactor-{reactor_id}"))
                .spawn(move || run_fixed_reactor(receiver, wake, worker_shutdown, ownerships))
                .map_err(|source| {
                    Error::Configuration(format!("spawn reactor {reactor_id}: {source}"))
                })?;
            reactors
                .workers
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .push(worker);
        }

        Ok(reactors)
    }

    pub(crate) fn enable_fence_floors(&self) -> Receiver<FenceFloorRequest> {
        let (sender, receiver) = mpsc::channel();
        let _ = self.fence_floors.set(sender);
        receiver
    }

    pub(super) fn fence_floor_source(
        &self,
        wake: &ReactorWake,
        identity: RaftReplicaIdentity,
    ) -> Option<FenceFloorSource> {
        self.fence_floors.get().map(|requests| FenceFloorSource {
            requests: requests.clone(),
            wake: wake.clone(),
            identity,
            pending: Arc::default(),
        })
    }

    pub(super) fn assign(&self) -> Result<ReactorAssignment> {
        let reactor_id = self.next_reactor.fetch_add(1, Ordering::Relaxed) % self.slots.len();
        let generation = self.next_generation.fetch_add(1, Ordering::Relaxed);
        let slot = &self.slots[reactor_id];
        Ok(ReactorAssignment {
            ownership: ReactorOwnership {
                reactor_id,
                generation,
            },
            command: slot.command.clone(),
            wake: slot.wake.clone(),
            mailbox_budget: slot.mailbox_budget.clone(),
        })
    }

    pub(super) fn register(
        &self,
        assignment: &ReactorAssignment,
        group: Box<dyn ReactorGroup>,
    ) -> Result<()> {
        if group.ownership() != assignment.ownership {
            return Err(Error::Configuration(
                "reactor group registration ownership does not match its assignment".to_string(),
            ));
        }
        let identity = group.identity();
        {
            let mut ownerships = self
                .ownerships
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if let std::collections::btree_map::Entry::Occupied(existing) =
                ownerships.entry(identity)
            {
                return Err(Error::Configuration(format!(
                    "reactor ownership already exists for {identity:?}: {:?}",
                    existing.get()
                )));
            }
            ownerships.insert(identity, assignment.ownership);
        }

        let rollback = || {
            let mut ownerships = self
                .ownerships
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            remove_matching_ownership(&mut ownerships, identity, assignment.ownership);
        };

        let (reply, response) = mpsc::sync_channel(1);
        let send_result = assignment
            .command
            .try_send(ReactorCommand::Register(ReactorRegistration {
                group,
                reply,
            }))
            .map_err(|error| {
                Error::Configuration(match error {
                    mpsc::TrySendError::Full(_) => "reactor registration queue is full".to_string(),
                    mpsc::TrySendError::Disconnected(_) => "reactor set has stopped".to_string(),
                })
            });
        if let Err(error) = send_result {
            rollback();
            return Err(error);
        }
        assignment.wake.wake();
        let result = response
            .recv()
            .map_err(|_| {
                Error::Configuration("reactor registration acknowledgement was lost".to_string())
            })?
            .map_err(Error::Configuration);
        result.inspect_err(|_| rollback())
    }

    pub(crate) fn wake_all(&self) {
        let identities = self
            .ownerships
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .iter()
            .map(|(identity, ownership)| (*identity, ownership.reactor_id))
            .collect::<Vec<_>>();
        for (identity, reactor_id) in identities {
            self.slots[reactor_id].wake.wake_group(identity);
        }
    }
}

impl Drop for FixedReactorSet {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::Release);
        for slot in &self.slots {
            slot.wake.wake();
        }
        let mut workers = self
            .workers
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        for worker in workers.drain(..) {
            let _ = worker.join();
        }
    }
}

fn run_fixed_reactor(
    receiver: Receiver<ReactorCommand>,
    wake: ReactorWake,
    shutdown: Arc<AtomicBool>,
    ownerships: Arc<Mutex<BTreeMap<RaftReplicaIdentity, ReactorOwnership>>>,
) {
    wake.bind_current_thread();
    let mut groups = BTreeMap::<RaftReplicaIdentity, Box<dyn ReactorGroup>>::new();
    let mut runnable = VecDeque::<RaftReplicaIdentity>::new();
    let mut queued = BTreeSet::<RaftReplicaIdentity>::new();

    while !shutdown.load(Ordering::Acquire) {
        for identity in wake.take_runnable() {
            if groups.contains_key(&identity) && queued.insert(identity) {
                runnable.push_back(identity);
            }
        }

        while let Ok(command) = receiver.try_recv() {
            match command {
                ReactorCommand::Register(registration) => {
                    let identity = registration.group.identity();
                    let result = if let std::collections::btree_map::Entry::Vacant(entry) =
                        groups.entry(identity)
                    {
                        entry.insert(registration.group);
                        if queued.insert(identity) {
                            runnable.push_back(identity);
                        }
                        Ok(())
                    } else {
                        Err(format!("reactor already owns group {identity:?}"))
                    };
                    let _ = registration.reply.send(result);
                }
            }
        }

        let mut serviced = 0;
        while serviced < REACTOR_TURN_GROUP_BUDGET {
            let Some(identity) = runnable.pop_front() else {
                break;
            };
            queued.remove(&identity);
            let Some(group) = groups.get_mut(&identity) else {
                continue;
            };
            if group.is_shutdown() {
                let ownership = group.ownership();
                groups.remove(&identity);
                remove_reactor_ownership(&ownerships, identity, ownership);
                continue;
            }
            serviced += 1;
            match group.turn() {
                Ok(true) => {
                    if groups
                        .get(&identity)
                        .is_some_and(|group| !group.is_shutdown() && queued.insert(identity))
                    {
                        runnable.push_back(identity);
                    }
                }
                Ok(false) => {}
                Err(reason) => {
                    group.fail(reason);
                    if group.is_shutdown() {
                        let ownership = group.ownership();
                        groups.remove(&identity);
                        remove_reactor_ownership(&ownerships, identity, ownership);
                    }
                }
            }
        }

        if serviced == 0 || groups.is_empty() {
            thread::park();
        } else {
            thread::yield_now();
        }
    }
}

pub(super) fn remove_matching_ownership(
    ownerships: &mut BTreeMap<RaftReplicaIdentity, ReactorOwnership>,
    identity: RaftReplicaIdentity,
    ownership: ReactorOwnership,
) {
    if ownerships.get(&identity) == Some(&ownership) {
        ownerships.remove(&identity);
    }
}

fn remove_reactor_ownership(
    ownerships: &Arc<Mutex<BTreeMap<RaftReplicaIdentity, ReactorOwnership>>>,
    identity: RaftReplicaIdentity,
    ownership: ReactorOwnership,
) {
    let mut directory = ownerships
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    remove_matching_ownership(&mut directory, identity, ownership);
}
