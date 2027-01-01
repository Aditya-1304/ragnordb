use super::*;

pub struct TableStore {
    pub(super) root: PathBuf,
    pub(super) next_id: AtomicU64,
    pub(super) gc_safe_point: AtomicU64,
    pub(super) cache: Arc<BlockCache>,
    pub(super) disk: Arc<NodeDisk>,
    pub(super) flushes: mpsc::Sender<FlushTask>,
    pub(super) compactions: mpsc::Sender<Arc<TabletFiles>>,
    pub(super) tablets: Mutex<HashMap<(RaftGroupId, ReplicaId), Weak<TabletFiles>>>,
    pub(super) ranges: Mutex<HashMap<(RaftGroupId, ReplicaId), TabletRange>>,
}

impl fmt::Debug for TableStore {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "TableStore({})", self.root.display())
    }
}

impl TableStore {
    pub fn open(root: impl Into<PathBuf>) -> Result<Arc<Self>> {
        Self::open_on_disk(root, NodeDisk::unlimited())
    }

    pub fn disk(&self) -> &Arc<NodeDisk> {
        &self.disk
    }

    pub fn open_on_disk(root: impl Into<PathBuf>, disk: Arc<NodeDisk>) -> Result<Arc<Self>> {
        let root = root.into();
        fs::create_dir_all(&root).map_err(storage)?;
        let mut last_id = 0;
        for directory in fs::read_dir(&root).map_err(storage)? {
            for file in fs::read_dir(directory.map_err(storage)?.path()).map_err(storage)? {
                last_id = last_id.max(table_id(&file.map_err(storage)?.path()).unwrap_or(0));
            }
        }
        let (flushes, flush_tasks) = mpsc::channel();
        let (compactions, compaction_tasks) = mpsc::channel::<Arc<TabletFiles>>();
        let flush_tasks = Arc::new(Mutex::new(flush_tasks));
        for _ in 0..FLUSH_WORKERS {
            let tasks = flush_tasks.clone();
            thread::Builder::new()
                .name("ragnordb-flush".to_string())
                .spawn(move || {
                    loop {
                        let task = lock(&tasks).recv();
                        match task {
                            Ok(FlushTask::Flush(files)) => files.flush_next(),
                            Ok(FlushTask::Release(generation)) => drop(generation),
                            Err(_) => return,
                        }
                    }
                })
                .map_err(storage)?;
        }
        thread::Builder::new()
            .name("ragnordb-compaction".to_string())
            .spawn(move || {
                for files in compaction_tasks {
                    if let Err(error) = files.compact(None) {
                        lock(&files.state).error = Some(error.to_string());
                    }
                }
            })
            .map_err(storage)?;
        Ok(Arc::new(Self {
            root,
            next_id: AtomicU64::new(last_id + 1),
            gc_safe_point: AtomicU64::new(0),
            cache: BlockCache::new(
                (node_memory().block_cache_bytes() / MAX_CACHED_BLOCK_BYTES).max(1),
            ),
            disk,
            flushes,
            compactions,
            tablets: Mutex::default(),
            ranges: Mutex::default(),
        }))
    }

    pub fn advance_gc_safe_point(&self, safe_point: Timestamp) {
        self.gc_safe_point
            .fetch_max(safe_point.0, Ordering::Relaxed);
    }

    pub(super) fn directory(&self, group: RaftGroupId, replica: ReplicaId) -> PathBuf {
        self.root.join(format!("{}-{}", group.0, replica.0))
    }

    pub fn remove(&self, group: RaftGroupId, replica: ReplicaId) -> Result<()> {
        match fs::remove_dir_all(self.directory(group, replica)) {
            Err(error) if error.kind() != io::ErrorKind::NotFound => Err(storage(error)),
            _ => sync_dir(&self.root).map_err(storage),
        }
    }

    pub(crate) fn create(self: &Arc<Self>, identity: TabletStorageIdentity) -> TabletFilesOwner {
        self.files(identity, FilesState::default())
    }

    fn files(
        self: &Arc<Self>,
        identity: TabletStorageIdentity,
        state: FilesState,
    ) -> TabletFilesOwner {
        let files = Arc::new(TabletFiles {
            directory: self.directory(identity.raft_group_id, identity.replica_id),
            store: self.clone(),
            identity,
            state: Mutex::new(state),
            changed: Condvar::new(),
            publication: Mutex::new(()),
            compaction: Mutex::new(()),
            pending: Mutex::default(),
            staged: Mutex::default(),
        });
        lock(&self.tablets).insert(
            (identity.raft_group_id, identity.replica_id),
            Arc::downgrade(&files),
        );
        TabletFilesOwner(files)
    }

    pub(crate) fn recover(
        self: &Arc<Self>,
        group: RaftGroupId,
        replica: ReplicaId,
        minimum_index: u64,
    ) -> Result<Option<(TabletFilesOwner, CommandGenerationMetadata)>> {
        let directory = self.directory(group, replica);
        let manifest = match fs::read(directory.join(MANIFEST)) {
            Ok(bytes) => Some(u64s(checked(&bytes)?)),
            Err(error) if error.kind() == io::ErrorKind::NotFound => None,
            Err(error) => return Err(storage(error)),
        };
        let Some(manifest) = manifest else {
            self.remove(group, replica)?;
            return Ok(None);
        };
        let [
            magic,
            tablet,
            table,
            raft_group,
            raft_replica,
            index,
            term,
            ids @ ..,
        ] = manifest.as_slice()
        else {
            return Err(corrupt("truncated manifest"));
        };
        if [*magic, *raft_group, *raft_replica] != [MANIFEST_MAGIC, group.0, replica.0] {
            return Err(corrupt("manifest belongs to another replica"));
        }
        if *index < minimum_index {
            self.remove(group, replica)?;
            return Ok(None);
        }
        for file in fs::read_dir(&directory).map_err(storage)? {
            let path = file.map_err(storage)?.path();
            if path.file_name() != Some(MANIFEST.as_ref())
                && !table_id(&path).is_some_and(|id| ids.contains(&id))
            {
                fs::remove_file(path).map_err(storage)?;
            }
        }
        let tables = ids
            .iter()
            .map(|id| {
                Table::open(table_path(&directory, *id), *id, self.cache.clone()).map(Arc::new)
            })
            .collect::<Result<Vec<_>>>()?;
        let identity = TabletStorageIdentity {
            tablet_id: TabletId(*tablet),
            table_id: TableId(*table),
            raft_group_id: group,
            replica_id: replica,
        };
        let frontier = RecoveryFrontier::ReplicatedTablet {
            raft_group_id: group,
            replica_id: replica,
            applied_index: *index,
            applied_term: *term,
        };
        let metadata = load_metadata(&tables, identity, frontier)?;
        let state = FilesState {
            tables,
            frontier: Some(frontier),
            published: true,
            ..FilesState::default()
        };
        Ok(Some((self.files(identity, state), metadata)))
    }

    pub(crate) fn adopt(
        self: &Arc<Self>,
        identity: TabletStorageIdentity,
        checkpoint: &TableCheckpoint,
        source: &Path,
    ) -> Result<(TabletFilesOwner, CommandGenerationMetadata)> {
        let frontier = RecoveryFrontier::ReplicatedTablet {
            raft_group_id: identity.raft_group_id,
            replica_id: identity.replica_id,
            applied_index: checkpoint.applied_index,
            applied_term: checkpoint.applied_term,
        };
        let owner = self.files(
            identity,
            FilesState {
                frontier: Some(frontier),
                ..FilesState::default()
            },
        );
        let directory = &owner.0.directory;
        fs::create_dir_all(directory).map_err(storage)?;
        for expected in &checkpoint.tables {
            let adopted = self.next_id.fetch_add(1, Ordering::Relaxed);
            let path = table_path(directory, adopted);
            fs::hard_link(table_path(source, expected.id), &path).map_err(storage)?;
            let table =
                Table::open(path.clone(), adopted, self.cache.clone()).inspect_err(|_| {
                    let _ = fs::remove_file(&path);
                })?;
            let matches = table.description()
                == TableFile {
                    id: adopted,
                    ..*expected
                };
            lock(&owner.0.state).tables.push(Arc::new(table));
            if !matches {
                return Err(corrupt("table differs from its checkpoint"));
            }
        }
        sync_dir(directory).map_err(storage)?;
        let metadata = load_metadata(&lock(&owner.0.state).tables, identity, frontier)?;
        Ok((owner, metadata))
    }
}
