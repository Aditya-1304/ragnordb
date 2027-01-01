use ragnordb_common::ids::TxnId;

use super::*;

#[test]
fn compaction_reclaims_only_superseded_versions_below_the_safe_point() {
    let root = tempfile::tempdir().unwrap();
    let store = TableStore::open(root.path()).unwrap();
    let identity = TabletStorageIdentity {
        tablet_id: TabletId(1),
        table_id: TableId(1),
        raft_group_id: RaftGroupId(1),
        replica_id: ReplicaId(1),
    };
    let owner = store.create(identity);
    let row = ragnordb_common::encoding::encode_row(&ragnordb_common::codec::Row {
        values: vec![ragnordb_common::codec::Value::Int(1)],
    })
    .unwrap();
    let history = [
        (b"a", 10, WriteKind::Put),
        (b"a", 20, WriteKind::Put),
        (b"a", 25, WriteKind::Rollback),
        (b"a", 30, WriteKind::Put),
        (b"a", 50, WriteKind::Put),
        (b"b", 10, WriteKind::Put),
        (b"b", 20, WriteKind::Delete),
        (b"c", 30, WriteKind::Put),
    ];
    for table in 0..COMPACTION_TABLES as u64 {
        let mut generation = ImmutableMemtableGeneration::default();
        generation.id = table;
        generation.frontier = Some(RecoveryFrontier::ReplicatedTablet {
            raft_group_id: RaftGroupId(1),
            replica_id: ReplicaId(1),
            applied_index: table + 1,
            applied_term: 1,
        });
        for (_, (key, at, op)) in history
            .iter()
            .enumerate()
            .filter(|(index, _)| *index as u64 % COMPACTION_TABLES as u64 == table)
        {
            let start = Timestamp(if *op == WriteKind::Rollback {
                *at
            } else {
                at - 1
            });
            generation.writes.entry(key.to_vec()).or_default().insert(
                Timestamp(*at),
                WriteRecord {
                    start_timestamp: start,
                    commit_timestamp: Timestamp(*at),
                    op: *op,
                },
            );
            if *op == WriteKind::Put {
                generation
                    .default
                    .entry(key.to_vec())
                    .or_default()
                    .insert(start, row.clone());
            }
        }
        if table == 0 {
            let intents = generation.default.entry(b"a".to_vec()).or_default();
            intents.insert(Timestamp(5), row.clone());
        }
        owner.0.flush(&generation).unwrap();
    }
    store.advance_gc_safe_point(Timestamp(40));
    store.advance_gc_safe_point(Timestamp(1));
    owner.0.compact(None).unwrap();

    let tables = lock(&owner.0.state).tables.clone();
    assert_eq!(tables.len(), 1);
    let kept = load_generation(&tables).unwrap();
    let timestamps = |key: &[u8]| {
        let at = |versions: Option<Vec<u64>>| versions.unwrap_or_default();
        (
            at(kept
                .writes
                .get(key)
                .map(|v| v.keys().map(|t| t.0).collect())),
            at(kept
                .default
                .get(key)
                .map(|v| v.keys().map(|t| t.0).collect())),
        )
    };
    assert_eq!(timestamps(b"a"), (vec![25, 30, 50], vec![5, 29, 49]));
    assert_eq!(timestamps(b"b"), (vec![20], vec![]));
    assert_eq!(timestamps(b"c"), (vec![30], vec![29]));
}

#[test]
fn table_verification_detects_changed_content_and_reads_the_old_format() {
    let root = tempfile::tempdir().unwrap();
    let write = |id: u64| {
        let path = table_path(root.path(), id);
        let mut writer = TableWriter::create(&path, 1).unwrap();
        let key = InternalKeyV1::for_txn_primary_status(TxnId(1)).unwrap();
        writer.add(&key.encode().unwrap(), Some(&[7; 64])).unwrap();
        writer.finish().unwrap();
        path
    };
    let path = write(1);
    let current = Table::open(path.clone(), 1, BlockCache::new(1))
        .unwrap()
        .description();
    assert!(current.checksum.is_some());
    current.verify(root.path()).unwrap();

    let original = fs::read(&path).unwrap();
    let footer = original.len() - FOOTER_BYTES;
    for at in [0, footer - 1] {
        let mut damaged = original.clone();
        damaged[at] ^= 1;
        fs::write(&path, damaged).unwrap();
        assert!(current.verify(root.path()).is_err());
    }

    let mut old = original[..footer + 7 * 8].to_vec();
    old.extend_from_slice(&TABLE_MAGIC_V1.to_le_bytes());
    old.extend_from_slice(&crc32c::crc32c(&old[footer..]).to_le_bytes());
    fs::write(&path, &old).unwrap();
    let previous = Table::open(path.clone(), 1, BlockCache::new(1))
        .unwrap()
        .description();
    assert_eq!(previous.checksum, None);
    previous.verify(root.path()).unwrap();
    assert!(current.verify(root.path()).is_err());
    old[0] ^= 1;
    fs::write(&path, &old).unwrap();
    assert!(previous.verify(root.path()).is_err());
}

#[test]
fn an_interrupted_publication_blocks_later_ones_and_keeps_the_files() {
    let root = tempfile::tempdir().unwrap();
    let store = TableStore::open(root.path()).unwrap();
    let owner = store.create(TabletStorageIdentity {
        tablet_id: TabletId(1),
        table_id: TableId(1),
        raft_group_id: RaftGroupId(1),
        replica_id: ReplicaId(1),
    });
    let mut generation = ImmutableMemtableGeneration::default();
    generation.frontier = Some(RecoveryFrontier::ReplicatedTablet {
        raft_group_id: RaftGroupId(1),
        replica_id: ReplicaId(1),
        applied_index: 1,
        applied_term: 1,
    });
    owner.0.flush(&generation).unwrap();
    let files = || fs::read_dir(&owner.0.directory).unwrap().count();
    let durable = files();
    lock(&owner.0.state).published = false;

    let interrupted = owner.0.clone();
    let publisher = thread::spawn(move || {
        let _publication = interrupted.publication_guard().unwrap();
        panic!("publication stopped halfway");
    });
    assert!(publisher.join().is_err());

    assert!(owner.0.flush(&generation).is_err());
    assert!(owner.checkpoint(&root.path().join("copy"), 0).is_err());
    assert_eq!(files(), durable);
    let directory = owner.0.directory.clone();
    drop(owner);
    assert_eq!(fs::read_dir(directory).unwrap().count(), durable);
}
