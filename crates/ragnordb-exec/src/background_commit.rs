use super::*;
use std::sync::{Mutex, OnceLock, atomic::AtomicUsize, mpsc};

const WORKERS: usize = 32;
const MAX_OUTSTANDING_KEYS: usize = 64;
const TIMEOUT: Duration = Duration::from_secs(5);

static OUTSTANDING_KEYS: AtomicUsize = AtomicUsize::new(0);

pub(super) struct BackgroundCommit {
    pub(super) gateway: SharedTabletGateway,
    pub(super) logical_command_id: LogicalCommandId,
    pub(super) command: CommitCommand,
}

struct Slot(usize);

impl Drop for Slot {
    fn drop(&mut self) {
        OUTSTANDING_KEYS.fetch_sub(self.0, Ordering::AcqRel);
    }
}

fn queue() -> Option<&'static mpsc::Sender<(BackgroundCommit, Slot)>> {
    static QUEUE: OnceLock<Option<mpsc::Sender<(BackgroundCommit, Slot)>>> = OnceLock::new();
    QUEUE
        .get_or_init(|| {
            let (sender, receiver) = mpsc::channel::<(BackgroundCommit, Slot)>();
            let receiver = Arc::new(Mutex::new(receiver));
            let started = (0..WORKERS)
                .filter(|_| {
                    let receiver = Arc::clone(&receiver);
                    std::thread::Builder::new()
                        .name("secondary-commit".to_string())
                        .spawn(move || {
                            loop {
                                let next = receiver
                                    .lock()
                                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                                    .recv();
                                let Ok((commit, _slot)) = next else { return };
                                let applied =
                                    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                                        commit.run()
                                    }));
                                if !matches!(applied, Ok(Ok(()))) {
                                    metrics::counter!(
                                        "ragnordb_txn_background_commit_failures_total"
                                    )
                                    .increment(1);
                                }
                            }
                        })
                        .is_ok()
                })
                .count();
            (started > 0).then_some(sender)
        })
        .as_ref()
}

pub(super) fn try_submit(commits: Vec<BackgroundCommit>) -> bool {
    let keys = commits
        .iter()
        .map(|commit| commit.command.keys.len())
        .sum::<usize>();
    let Some(queue) = queue() else { return false };
    if OUTSTANDING_KEYS
        .fetch_update(Ordering::AcqRel, Ordering::Acquire, |current| {
            (current + keys <= MAX_OUTSTANDING_KEYS).then_some(current + keys)
        })
        .is_err()
    {
        return false;
    }
    for commit in commits {
        let slot = Slot(commit.command.keys.len());
        let _ = queue.send((commit, slot));
    }
    true
}

impl BackgroundCommit {
    fn run(self) -> Result<()> {
        let mut context =
            TabletRequestContext::new(self.logical_command_id.client_request_id.client_id)?;
        context.set_timeout(TIMEOUT);
        let mut routes = self.command.keys.iter().map(|key| {
            let row_key = decode_row_key(key)?;
            self.gateway
                .lookup_tablet_route(row_key.table_id, &row_key.primary_key_bytes)
        });
        let route = routes
            .next()
            .ok_or_else(|| Error::InvalidArgument("background commit has no keys".to_string()))??;
        for other in routes {
            if other?.tablet_id != route.tablet_id {
                return Err(Error::TabletUnavailable {
                    reason: "background commit keys moved to different tablets".to_string(),
                });
            }
        }
        let request_id =
            request_id_for_logical_command(self.logical_command_id, route.raft_group_id)
                .map_err(|error| Error::InvalidArgument(error.to_string()))?;
        submit_with_outcome_recovery(
            self.gateway.as_ref(),
            &route,
            request_id,
            self.logical_command_id,
            TabletCommand::Commit(self.command),
            &context,
        )
        .map(|_| ())
        .map_err(participant_dispatch_error_to_error)
    }
}
