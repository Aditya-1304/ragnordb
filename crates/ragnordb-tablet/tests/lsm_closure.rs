use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::Path,
    sync::Arc,
};

use ragnordb_common::{
    codec::{Row, TxnStatus, TxnStatusRecord, Value, WriteKind},
    command_codec::{
        CommitCommand, PrewriteCommand, PruneTransactionStatuses, ResolveIntentCommand,
        RollbackCommand, SingleShardCommitCommand, TabletCommand, TabletCommandEnvelope,
        WriteEntry,
    },
    ids::{
        ClientRequestId, CommandKind, LogicalCommandId, RaftGroupId, ReplicaId, RequestId, TableId,
        TabletId, Timestamp, TxnId,
    },
};
use ragnordb_storage::{
    key::{encode_row_key, make_row_key},
    lsm::{NodeMemtableBudget, RecoveryFrontier, TableStore},
    mvcc::{InMemoryMvcc, MemtableMvcc, MvccStorage},
};
use ragnordb_tablet::{Tablet, command::TabletStateMachine};

const GROUP: RaftGroupId = RaftGroupId(17);
const REPLICA: ReplicaId = ReplicaId(1);
const TABLET: TabletId = TabletId(31);
const TABLE: TableId = TableId(9);
const ACTIVE_BYTES: usize = 16 * 1024;
const MAX_TABLE_FILES: usize = 18;

type Files = BTreeMap<String, Vec<u8>>;
type Lsm = TabletStateMachine<MemtableMvcc>;

struct Random(u64);

impl Random {
    fn below(&mut self, limit: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 11) % limit
    }
}

#[derive(Clone)]
struct Txn {
    id: u64,
    start: u64,
    keys: Vec<Vec<u8>>,
    decision: Option<Option<u64>>,
}

struct Workload {
    random: Random,
    clock: u64,
    sequence: u64,
    txns: Vec<Txn>,
    log: Vec<TabletCommandEnvelope>,
}

fn key(id: u64) -> Vec<u8> {
    encode_row_key(&make_row_key(TABLE, &[Value::Int(id as i64)]).unwrap()).unwrap()
}

impl Workload {
    fn writes(&mut self) -> Vec<WriteEntry> {
        let keys: BTreeSet<u64> = (0..=self.random.below(3))
            .map(|_| self.random.below(24))
            .collect();
        keys.into_iter()
            .map(|id| {
                let row = (self.random.below(4) > 0).then(|| Row {
                    values: vec![
                        Value::Int(id as i64),
                        Value::Text("x".repeat(self.random.below(400) as usize)),
                    ],
                });
                WriteEntry {
                    key: key(id),
                    op: if row.is_some() {
                        WriteKind::Put
                    } else {
                        WriteKind::Delete
                    },
                    row,
                }
            })
            .collect()
    }

    fn status(txn: &Txn, commit: Option<u64>) -> TxnStatusRecord {
        TxnStatusRecord {
            txn_id: TxnId(txn.id),
            start_timestamp: Timestamp(txn.start),
            commit_timestamp: commit.map(Timestamp),
            status: if commit.is_some() {
                TxnStatus::Committed
            } else {
                TxnStatus::Pending
            },
            primary_key: txn.keys[0].clone(),
            participant_tablet_ids: vec![TABLET.0],
            last_heartbeat_timestamp: None,
            lease_deadline_ms: None,
        }
    }

    fn finish(&mut self) -> Option<TabletCommand> {
        if self.txns.is_empty() {
            return None;
        }
        let recent = self.txns.len().saturating_sub(12) as u64;
        let mut index = recent + self.random.below(self.txns.len() as u64 - recent);
        if self.random.below(4) > 0
            && let Some(open) = self.txns.iter().position(|txn| txn.decision.is_none())
        {
            index = open as u64;
        }
        let first = self.txns[index as usize].decision.is_none();
        if first {
            let commit = (self.random.below(4) > 0).then(|| {
                self.clock += 1;
                self.clock
            });
            self.txns[index as usize].decision = Some(commit);
        }
        let txn = self.txns[index as usize].clone();
        let (txn_id, start_timestamp) = (TxnId(txn.id), Timestamp(txn.start));
        let resolve = self.random.below(3);
        let mut keys = txn.keys.clone();
        if resolve == 0 {
            keys.truncate(1 + self.random.below(keys.len() as u64) as usize);
        }
        Some(match (resolve, txn.decision.unwrap()) {
            (0 | 1, commit) => TabletCommand::ResolveIntent(ResolveIntentCommand {
                txn_id,
                start_timestamp,
                keys,
                resolved_status: if commit.is_some() {
                    TxnStatus::Committed
                } else {
                    TxnStatus::Aborted
                },
                commit_timestamp: commit.map(Timestamp),
            }),
            (_, Some(commit)) => TabletCommand::Commit(CommitCommand {
                txn_id,
                start_timestamp,
                commit_timestamp: Timestamp(commit),
                keys,
                committed_status: Some(Self::status(&txn, Some(commit))),
            }),
            (_, None) => TabletCommand::Rollback(RollbackCommand {
                txn_id,
                start_timestamp,
                keys,
            }),
        })
    }

    fn command(&mut self) -> TabletCommand {
        if self.random.below(15) == 0 {
            let floor = self.clock.saturating_sub(40).max(1);
            return TabletCommand::PruneTransactionStatuses(PruneTransactionStatuses {
                floor: Timestamp(floor),
                prune_below: Timestamp(floor.saturating_sub(self.random.below(20))),
                resolved_tablet_ids: vec![TABLET.0],
            });
        }
        let choice = self.random.below(10);
        if choice >= 6
            && let Some(command) = self.finish()
        {
            return command;
        }
        self.clock += 1;
        let writes = self.writes();
        let txn = Txn {
            id: self.clock,
            start: self.clock,
            keys: writes.iter().map(|write| write.key.clone()).collect(),
            decision: None,
        };
        if choice < 4 {
            self.clock += 1;
            return TabletCommand::SingleShardCommit(SingleShardCommitCommand {
                txn_id: TxnId(txn.id),
                start_timestamp: Timestamp(txn.start),
                commit_timestamp: Timestamp(self.clock),
                writes,
            });
        }
        let command = TabletCommand::Prewrite(PrewriteCommand {
            txn_id: TxnId(txn.id),
            start_timestamp: Timestamp(txn.start),
            writes,
            primary_key: txn.keys[0].clone(),
            ttl_ms: 30_000,
            pending_status: Some(Self::status(&txn, None)),
        });
        self.txns.push(txn);
        command
    }

    fn next(&mut self) -> TabletCommandEnvelope {
        if !self.log.is_empty() && self.random.below(12) == 0 {
            let back = self.random.below(self.log.len().min(40) as u64) as usize;
            let envelope = self.log[self.log.len() - 1 - back].clone();
            self.log.push(envelope.clone());
            return envelope;
        }
        self.sequence += 1;
        let command = self.command();
        let kind = match command {
            TabletCommand::Prewrite(_) => CommandKind::Prewrite,
            TabletCommand::Commit(_) => CommandKind::Commit,
            TabletCommand::Rollback(_) => CommandKind::Rollback,
            TabletCommand::ResolveIntent(_) => CommandKind::ResolveIntent,
            TabletCommand::PruneTransactionStatuses(_) => CommandKind::Catalog,
            _ => CommandKind::SingleShardCommit,
        };
        let client_id = 1 + u128::from(self.sequence % 3);
        let scoped = kind != CommandKind::Catalog && self.random.below(2) == 0;
        let id = if scoped {
            LogicalCommandId::for_transaction(TxnId(self.clock), 1, self.sequence, kind)
        } else {
            LogicalCommandId {
                client_request_id: ClientRequestId {
                    client_id,
                    session_epoch: 1,
                    request_sequence: self.sequence,
                },
                command_ordinal: 1,
                kind,
            }
        };
        let envelope = TabletCommandEnvelope::new_with_logical_command_id_and_ack(
            RequestId {
                client_id,
                sequence: self.sequence,
                raft_group_id: GROUP,
            },
            id,
            TABLET,
            4,
            (!scoped && self.sequence > 30).then(|| self.sequence - 30),
            command,
        )
        .unwrap();
        self.log.push(envelope.clone());
        envelope
    }
}

fn capture(directory: &Path) -> Files {
    let manifest = || fs::read(directory.join("MANIFEST")).ok();
    loop {
        let before = manifest();
        let mut files: Files = fs::read_dir(directory)
            .into_iter()
            .flatten()
            .filter_map(|file| {
                let file = file.ok()?;
                let name = file.file_name().into_string().ok()?;
                (name != "MANIFEST").then(|| Some((name, fs::read(file.path()).ok()?)))?
            })
            .collect();
        let after = manifest();
        let live = |bytes: &Vec<u8>| {
            bytes[56..bytes.len() - 4].chunks(8).all(|id| {
                let id = u64::from_le_bytes(id.try_into().unwrap());
                files.contains_key(&format!("{id:016x}.sst"))
            })
        };
        if before == after && before.as_ref().is_none_or(live) {
            files.extend(before.map(|bytes| ("MANIFEST".to_string(), bytes)));
            return files;
        }
    }
}

fn crash_images(previous: &Files, current: &Files) -> Vec<Files> {
    let mut images = vec![current.clone()];
    let mut before_rename = current.clone();
    before_rename.extend(previous.clone());
    before_rename.remove("MANIFEST");
    let mut torn = before_rename.clone();
    for (name, bytes) in &mut torn {
        if !previous.contains_key(name) {
            bytes.truncate(bytes.len() / 2);
        }
    }
    let mut after_rename = before_rename.clone();
    for (image, manifest) in [
        (&mut before_rename, previous.get("MANIFEST")),
        (&mut torn, previous.get("MANIFEST")),
        (&mut after_rename, current.get("MANIFEST")),
    ] {
        image.extend(manifest.map(|bytes| ("MANIFEST".to_string(), bytes.clone())));
        if let Some(next) = current.get("MANIFEST") {
            image.insert("MANIFEST.tmp".to_string(), next[..next.len() / 2].to_vec());
        }
    }
    images.extend([before_rename, torn, after_rename]);
    images
}

fn open(root: &Path, files: &Files) -> (Lsm, Arc<TableStore>) {
    let directory = root.join(format!("{}-{}", GROUP.0, REPLICA.0));
    fs::create_dir_all(&directory).unwrap();
    for (name, bytes) in files {
        fs::write(directory.join(name), bytes).unwrap();
    }
    let store = TableStore::open(root).unwrap();
    let budget = NodeMemtableBudget::new(64 * 1024 * 1024).unwrap();
    budget.attach_table_store(store.clone()).unwrap();
    let recovered = MemtableMvcc::recover(budget.clone(), ACTIVE_BYTES, GROUP, REPLICA, 0).unwrap();
    assert_eq!(recovered.is_some(), files.contains_key("MANIFEST"));
    let machine = match recovered {
        Some((storage, metadata)) => TabletStateMachine::recover(
            Tablet::with_storage(TABLET, TABLE, storage).unwrap(),
            4,
            metadata,
        ),
        None => TabletStateMachine::new_with_replica(
            Tablet::new_with_memtable_budget(TABLET, TABLE, budget, ACTIVE_BYTES).unwrap(),
            4,
            GROUP,
            REPLICA,
        ),
    };
    (machine.unwrap(), store)
}

fn applied<S: MvccStorage>(machine: &TabletStateMachine<S>) -> usize {
    match machine.recovery_frontier() {
        Some(RecoveryFrontier::ReplicatedTablet { applied_index, .. }) => applied_index as usize,
        _ => 0,
    }
}

fn assert_same(
    memory: &TabletStateMachine<InMemoryMvcc>,
    lsm: &Lsm,
    timestamps: impl IntoIterator<Item = u64>,
) {
    assert_eq!(applied(memory), applied(lsm));
    assert_eq!(
        memory.encode_snapshot_state().unwrap(),
        lsm.encode_snapshot_state().unwrap()
    );
    let (memory, lsm) = (memory.tablet().storage(), lsm.tablet().storage());
    for id in 0..24 {
        assert_eq!(
            memory.get_lock_record(&key(id)).unwrap(),
            lsm.get_lock_record(&key(id)).unwrap()
        );
    }
    for at in timestamps.into_iter().map(Timestamp) {
        for id in 0..24 {
            assert_eq!(
                format!("{:?}", memory.read(&key(id), at)),
                format!("{:?}", lsm.read(&key(id), at)),
                "key {id} at {at:?}"
            );
        }
        for (start, end) in [(None, None), (Some(key(5)), Some(key(17)))] {
            assert_eq!(
                format!("{:?}", memory.scan(start.as_deref(), end.as_deref(), at)),
                format!("{:?}", lsm.scan(start.as_deref(), end.as_deref(), at)),
                "scan at {at:?}"
            );
        }
    }
}

fn run(seed: u64) {
    let mut workload = Workload {
        random: Random(seed),
        clock: 1,
        sequence: 0,
        txns: Vec::new(),
        log: Vec::new(),
    };
    let mut memory = TabletStateMachine::new_with_replica(
        Tablet::with_storage(TABLET, TABLE, InMemoryMvcc::new()).unwrap(),
        4,
        GROUP,
        REPLICA,
    )
    .unwrap();
    let mut root = tempfile::tempdir().unwrap();
    let (mut lsm, mut store) = open(root.path(), &Files::new());
    let mut outcomes = Vec::new();
    let mut previous = Files::new();
    let mut recovered_from_tables = 0;
    let mut safe_point = 0;

    for index in 1..=4_000 {
        let envelope = workload.next();
        let outcome = format!(
            "{:?}",
            memory.apply_committed_at(envelope.clone(), index, 1)
        );
        assert_eq!(
            outcome,
            format!("{:?}", lsm.apply_committed_at(envelope, index, 1)),
            "command {index}"
        );
        outcomes.push(outcome);
        lsm.poll_flushed().unwrap();
        if index % 50 != 0 {
            continue;
        }
        let horizon = [
            safe_point,
            safe_point + workload.random.below(workload.clock - safe_point),
            workload.clock,
        ];
        assert_same(&memory, &lsm, horizon);
        let directory = root.path().join(format!("{}-{}", GROUP.0, REPLICA.0));
        let current = capture(&directory);
        assert!(current.len() <= MAX_TABLE_FILES);
        if index % 200 == 0 {
            for image in crash_images(&previous, &current) {
                let next_root = tempfile::tempdir().unwrap();
                let (mut recovered, next_store) = open(next_root.path(), &image);
                next_store.advance_gc_safe_point(Timestamp(safe_point));
                let start = applied(&recovered);
                recovered_from_tables += usize::from(start > 0);
                for (at, expected) in outcomes.iter().enumerate().skip(start) {
                    let envelope = workload.log[at].clone();
                    assert_eq!(
                        *expected,
                        format!(
                            "{:?}",
                            recovered.apply_committed_at(envelope, at as u64 + 1, 1)
                        ),
                        "replayed command {}",
                        at + 1
                    );
                    recovered.poll_flushed().unwrap();
                }
                assert_same(&memory, &recovered, horizon);
                (lsm, store) = (recovered, next_store);
                root = next_root;
            }
            previous = capture(&root.path().join(format!("{}-{}", GROUP.0, REPLICA.0)));
        }
        safe_point = safe_point.max(workload.clock.saturating_sub(60));
        store.advance_gc_safe_point(Timestamp(safe_point));
    }
    assert!(recovered_from_tables > 40);
    let pruned = outcomes
        .iter()
        .filter(|o| o.contains("PruneTransactionStatuses"))
        .count();
    assert!(pruned > 20, "{pruned} prunes");
    let accepted = outcomes.iter().filter(|o| o.starts_with("Ok")).count();
    assert!(accepted > outcomes.len() / 3, "{accepted} accepted");
}

#[test]
fn lsm_matches_memory_across_flush_compaction_collection_and_crashes() {
    std::thread::scope(|scope| {
        for seed in [
            0x9e37_79b9_7f4a_7c15,
            0x2545_f491_4f6c_dd1d,
            0x1234_5678_9abc,
        ] {
            scope.spawn(move || run(seed));
        }
    });
}
