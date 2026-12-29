use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    fmt,
    fs::{self, File},
    io::{self, BufWriter, Write},
    iter::Peekable,
    ops::Bound::{self, Excluded, Included, Unbounded},
    os::unix::fs::FileExt,
    path::{Path, PathBuf},
    sync::{
        Arc, Condvar, Mutex, MutexGuard,
        atomic::{AtomicU64, Ordering},
        mpsc,
    },
    thread,
    time::Duration,
};

use bloom_bloom::BloomFilter;
use ragnordb_common::{
    Error, Result,
    codec::{LockRecord, WriteKind, WriteRecord},
    disk::NodeDisk,
    ids::{RaftGroupId, ReplicaId, TableId, TabletId, Timestamp},
    memory::{MemoryCharge, MemoryUse, node_memory, progress_charge},
};

use super::{
    CommandGenerationMetadata, LegacyOutcomeEdit, LogicalOutcomeEdit, RecoveryFrontier,
    RetryFloorEdit, TabletStorageIdentity, TxnStatusEdit,
    internal_key::{
        InternalKeyV1, RecordNamespace, namespace_prefix, row_key_of, row_prefix, split_versioned,
        versioned,
    },
    value::{ValueRecordV1, decode_value_v1, encode_value_v1},
};
use crate::mvcc::{FlushHandoffError, ImmutableMemtableGeneration, ImmutableMemtableSink};

const TABLE_MAGIC_V1: u64 = u64::from_le_bytes(*b"RGNRSST1");
const TABLE_MAGIC: u64 = u64::from_le_bytes(*b"RGNRSST2");
const MANIFEST_MAGIC: u64 = u64::from_le_bytes(*b"RGNRMAN1");
const MANIFEST: &str = "MANIFEST";
const BLOCK_BYTES: usize = 16 * 1024;
const FOOTER_BYTES_V1: usize = 8 * 8 + 4;
const FOOTER_BYTES: usize = 9 * 8 + 4;
const VERIFY_BYTES: usize = 1 << 20;
const TOMBSTONE: u32 = u32::MAX;
const MAX_CACHED_BLOCK_BYTES: usize = 4 * BLOCK_BYTES;
const COMPACTION_TABLES: usize = 4;
const STALL_TABLES: usize = 16;
const FLUSH_WORKERS: usize = 4;
const FLUSH_RETRY: Duration = Duration::from_secs(1);

type Record = (Vec<u8>, Option<Vec<u8>>);
type CachedBlock = Mutex<Option<(u64, usize, Arc<Block>)>>;
type ReadBlock = fn(&Table, usize) -> Result<Arc<Block>>;
type WriteVersions = BTreeMap<Timestamp, WriteRecord>;

fn storage(error: impl fmt::Display) -> Error {
    Error::TabletUnavailable {
        reason: format!("tablet table storage: {error}"),
    }
}

fn corrupt(what: &str) -> Error {
    Error::CorruptData(format!("tablet table storage: {what}"))
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn u32_at(bytes: &[u8], at: usize) -> usize {
    u32::from_le_bytes(bytes[at..at + 4].try_into().expect("four bytes")) as usize
}

fn u64s(bytes: &[u8]) -> Vec<u64> {
    bytes
        .as_chunks::<8>()
        .0
        .iter()
        .map(|word| u64::from_le_bytes(*word))
        .collect()
}

fn checked(bytes: &[u8]) -> Result<&[u8]> {
    match bytes.split_last_chunk::<4>() {
        Some((body, crc)) if crc32c::crc32c(body) == u32::from_le_bytes(*crc) => Ok(body),
        _ => Err(corrupt("checksum mismatch")),
    }
}

fn sync_dir(path: &Path) -> io::Result<()> {
    File::open(path)?.sync_all()
}

struct Block {
    data: Vec<u8>,
    offsets: usize,
    len: usize,
}

impl Block {
    fn parse(mut data: Vec<u8>) -> Result<Self> {
        let body = checked(&data)?.len();
        data.truncate(body);
        let len = body
            .checked_sub(4)
            .map(|at| u32_at(&data, at))
            .ok_or_else(|| corrupt("truncated block"))?;
        let offsets = (len * 4 + 4 <= body)
            .then(|| body - 4 - len * 4)
            .ok_or_else(|| corrupt("truncated block index"))?;
        Ok(Self { data, offsets, len })
    }

    fn entry(&self, index: usize) -> (&[u8], Option<&[u8]>) {
        let at = u32_at(&self.data, self.offsets + index * 4);
        let key_len = u32_at(&self.data, at);
        let value_len = u32_at(&self.data, at + 4);
        let (key, rest) = self.data[at + 8..self.offsets].split_at(key_len);
        let value = (value_len != TOMBSTONE as usize).then(|| &rest[..value_len]);
        (key, value)
    }

    fn seek(&self, key: &[u8]) -> usize {
        let (mut low, mut high) = (0, self.len);
        while low < high {
            let middle = (low + high) / 2;
            if self.entry(middle).0 < key {
                low = middle + 1;
            } else {
                high = middle;
            }
        }
        low
    }
}

#[derive(Default)]
struct BlockBuilder {
    data: Vec<u8>,
    offsets: Vec<u32>,
}

impl BlockBuilder {
    fn add(&mut self, key: &[u8], value: Option<&[u8]>) -> Result<()> {
        let size = |len: usize| u32::try_from(len).map_err(storage);
        self.offsets.push(size(self.data.len())?);
        self.data.extend_from_slice(&size(key.len())?.to_le_bytes());
        let value_len = value.map_or(Ok(TOMBSTONE), |value| size(value.len()))?;
        self.data.extend_from_slice(&value_len.to_le_bytes());
        self.data.extend_from_slice(key);
        self.data.extend_from_slice(value.unwrap_or_default());
        Ok(())
    }

    fn finish(&mut self) -> Vec<u8> {
        let mut data = std::mem::take(&mut self.data);
        let offsets = std::mem::take(&mut self.offsets);
        for offset in &offsets {
            data.extend_from_slice(&offset.to_le_bytes());
        }
        data.extend_from_slice(&(offsets.len() as u32).to_le_bytes());
        data.extend_from_slice(&crc32c::crc32c(&data).to_le_bytes());
        data
    }
}

struct TableWriter {
    file: BufWriter<File>,
    offset: u64,
    checksum: u32,
    block: BlockBuilder,
    index: BlockBuilder,
    last_key: Vec<u8>,
    bloom: Option<BloomFilter>,
    entries: u64,
    defaults: u64,
    writes: u64,
    max_timestamp: u64,
}

impl TableWriter {
    fn create(path: &Path, expected_entries: usize) -> Result<Self> {
        Ok(Self {
            file: BufWriter::with_capacity(1 << 20, File::create(path).map_err(storage)?),
            offset: 0,
            checksum: 0,
            block: BlockBuilder::default(),
            index: BlockBuilder::default(),
            last_key: Vec::new(),
            bloom: BloomFilter::try_with_false_positive_rate(expected_entries.max(1), 0.01).ok(),
            entries: 0,
            defaults: 0,
            writes: 0,
            max_timestamp: 0,
        })
    }

    fn add(&mut self, key: &[u8], value: Option<&[u8]>) -> Result<()> {
        let defaults = key.starts_with(&namespace_prefix(RecordNamespace::Default));
        if defaults || key.starts_with(&namespace_prefix(RecordNamespace::Write)) {
            let (prefix, timestamp) = split_versioned(key)?;
            if let Some(bloom) = &mut self.bloom {
                bloom.insert_key(prefix);
            }
            self.max_timestamp = self.max_timestamp.max(timestamp.0);
            let counter = if defaults {
                &mut self.defaults
            } else {
                &mut self.writes
            };
            *counter += u64::from(value.is_some());
        }
        self.entries += 1;
        self.block.add(key, value)?;
        self.last_key.clear();
        self.last_key.extend_from_slice(key);
        if self.block.data.len() >= BLOCK_BYTES {
            self.finish_block()?;
        }
        Ok(())
    }

    fn write(&mut self, bytes: &[u8]) -> Result<[u64; 2]> {
        let position = [self.offset, bytes.len() as u64];
        self.file.write_all(bytes).map_err(storage)?;
        self.offset += bytes.len() as u64;
        self.checksum = crc32c::crc32c_append(self.checksum, bytes);
        Ok(position)
    }

    fn finish_block(&mut self) -> Result<()> {
        if self.block.offsets.is_empty() {
            return Ok(());
        }
        let block = self.block.finish();
        let [offset, len] = self.write(&block)?;
        let mut location = offset.to_le_bytes().to_vec();
        location.extend_from_slice(&len.to_le_bytes());
        self.index.add(&self.last_key, Some(&location))
    }

    fn finish(mut self) -> Result<()> {
        self.finish_block()?;
        let index = self.index.finish();
        let index = self.write(&index)?;
        let bloom = self
            .bloom
            .take()
            .and_then(|bloom| bloom.try_to_bytes().ok());
        let bloom = self.write(&bloom.unwrap_or_default())?;
        let mut footer = Vec::with_capacity(FOOTER_BYTES);
        for word in [
            index[0],
            index[1],
            bloom[0],
            bloom[1],
            self.defaults,
            self.writes,
            self.max_timestamp,
            u64::from(self.checksum),
            TABLE_MAGIC,
        ] {
            footer.extend_from_slice(&word.to_le_bytes());
        }
        footer.extend_from_slice(&crc32c::crc32c(&footer).to_le_bytes());
        self.write(&footer)?;
        self.file
            .into_inner()
            .map_err(storage)?
            .sync_all()
            .map_err(storage)
    }
}

struct BlockCache(Vec<CachedBlock>);

impl BlockCache {
    fn new(slots: usize) -> Arc<Self> {
        Arc::new(Self((0..slots).map(|_| Mutex::default()).collect()))
    }

    fn slot(&self, table: u64, index: usize) -> &CachedBlock {
        let hash = (table.rotate_left(32) ^ index as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15);
        &self.0[(hash >> 32) as usize % self.0.len()]
    }

    fn get(&self, table: u64, index: usize) -> Option<Arc<Block>> {
        lock(self.slot(table, index))
            .as_ref()
            .filter(|cached| (cached.0, cached.1) == (table, index))
            .map(|cached| cached.2.clone())
    }

    fn put(&self, table: u64, index: usize, block: &Arc<Block>) {
        if block.data.len() <= MAX_CACHED_BLOCK_BYTES {
            *lock(self.slot(table, index)) = Some((table, index, block.clone()));
        }
    }

    fn evict(&self, table: u64) {
        for slot in &self.0 {
            lock(slot).take_if(|cached| cached.0 == table);
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableCheckpoint {
    pub applied_index: u64,
    pub applied_term: u64,
    pub tables: Vec<TableFile>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TableFile {
    pub id: u64,
    pub bytes: u64,
    pub checksum: Option<u32>,
}

impl TableFile {
    pub fn verify(&self, directory: &Path) -> Result<()> {
        let table = Table::open(table_path(directory, self.id), self.id, BlockCache::new(1))?;
        if table.description() != *self {
            return Err(corrupt("table differs from its checkpoint"));
        }
        let Some(expected) = self.checksum else {
            for index in 0..table.index.len {
                table.read_block(index)?;
            }
            return Ok(());
        };
        let mut remaining = self.bytes - FOOTER_BYTES as u64;
        let mut buffer = vec![0; VERIFY_BYTES];
        let (mut offset, mut checksum) = (0, 0);
        while remaining > 0 {
            let chunk = &mut buffer[..remaining.min(VERIFY_BYTES as u64) as usize];
            table.file.read_exact_at(chunk, offset).map_err(storage)?;
            checksum = crc32c::crc32c_append(checksum, chunk);
            offset += chunk.len() as u64;
            remaining -= chunk.len() as u64;
        }
        if checksum != expected {
            return Err(corrupt("table content checksum mismatch"));
        }
        Ok(())
    }
}

pub(crate) struct Table {
    id: u64,
    path: PathBuf,
    file: File,
    pub(crate) bytes: u64,
    checksum: Option<u32>,
    index: Block,
    bloom: Option<BloomFilter>,
    cache: Arc<BlockCache>,
    pub(crate) locks: BTreeMap<Vec<u8>, LockRecord>,
    pub(crate) lock_tombstones: BTreeSet<Vec<u8>>,
    pub(crate) defaults: u64,
    pub(crate) writes: u64,
    pub(crate) max_timestamp: Timestamp,
    _memory: MemoryCharge,
}

impl fmt::Debug for Table {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "Table({}, {} bytes)", self.id, self.bytes)
    }
}

impl Drop for Table {
    fn drop(&mut self) {
        self.cache.evict(self.id);
    }
}

impl Table {
    fn open(path: PathBuf, id: u64, cache: Arc<BlockCache>) -> Result<Self> {
        let file = File::open(&path).map_err(storage)?;
        let bytes = file.metadata().map_err(storage)?.len();
        let read = |offset: u64, len: u64| -> Result<Vec<u8>> {
            if offset.checked_add(len).is_none_or(|end| end > bytes) {
                return Err(corrupt("section is outside its file"));
            }
            let mut buffer = vec![0; len as usize];
            file.read_exact_at(&mut buffer, offset).map_err(storage)?;
            Ok(buffer)
        };
        let footer_bytes = match u64s(&read(bytes.saturating_sub(12), 8)?)[0] {
            TABLE_MAGIC => FOOTER_BYTES,
            TABLE_MAGIC_V1 => FOOTER_BYTES_V1,
            _ => return Err(corrupt("unknown table format")),
        } as u64;
        let footer = read(bytes.saturating_sub(footer_bytes), footer_bytes)?;
        let footer = u64s(checked(&footer)?);
        let index = Block::parse(read(footer[0], footer[1])?)?;
        let bloom = BloomFilter::from_bytes(&read(footer[2], footer[3])?).ok();
        let mut table = Self {
            id,
            path,
            file,
            bytes,
            checksum: (footer_bytes == FOOTER_BYTES as u64).then(|| footer[7] as u32),
            index,
            bloom,
            cache,
            locks: BTreeMap::new(),
            lock_tombstones: BTreeSet::new(),
            defaults: footer[4],
            writes: footer[5],
            max_timestamp: Timestamp(footer[6]),
            _memory: progress_charge(MemoryUse::Table, (footer[1] + footer[3]) as usize),
        };
        let namespace = namespace_prefix(RecordNamespace::Lock);
        let (mut locks, mut tombstones) = (BTreeMap::new(), BTreeSet::new());
        for record in table.iter_from(&namespace)? {
            let (key, value) = record?;
            if !key.starts_with(&namespace) {
                break;
            }
            let key = row_key_of(&key)?;
            match value.map(|value| decode_value_v1(&value)).transpose()? {
                Some(ValueRecordV1::Lock(lock)) => {
                    locks.insert(key, lock);
                }
                None => {
                    tombstones.insert(key);
                }
                Some(_) => return Err(corrupt("lock key holds another record")),
            }
        }
        table.locks = locks;
        table.lock_tombstones = tombstones;
        Ok(table)
    }

    fn description(&self) -> TableFile {
        TableFile {
            id: self.id,
            bytes: self.bytes,
            checksum: self.checksum,
        }
    }

    fn block(&self, index: usize) -> Result<Arc<Block>> {
        if let Some(block) = self.cache.get(self.id, index) {
            return Ok(block);
        }
        let block = self.read_block(index)?;
        self.cache.put(self.id, index, &block);
        Ok(block)
    }

    fn read_block(&self, index: usize) -> Result<Arc<Block>> {
        let location = u64s(self.index.entry(index).1.unwrap_or_default());
        let [offset, len] = location[..] else {
            return Err(corrupt("malformed block location"));
        };
        if offset.checked_add(len).is_none_or(|end| end > self.bytes) {
            return Err(corrupt("block is outside its file"));
        }
        let mut data = vec![0; len as usize];
        self.file
            .read_exact_at(&mut data, offset)
            .map_err(storage)?;
        Ok(Arc::new(Block::parse(data)?))
    }

    fn iter_from(&self, key: &[u8]) -> Result<TableIter<'_>> {
        self.iter_with(key, Self::block)
    }

    fn iter_with(&self, key: &[u8], read: ReadBlock) -> Result<TableIter<'_>> {
        let index = self.index.seek(key);
        let block = (index < self.index.len)
            .then(|| read(self, index))
            .transpose()?;
        Ok(TableIter {
            table: self,
            read,
            index,
            position: block.as_ref().map_or(0, |block| block.seek(key)),
            block,
        })
    }

    pub(crate) fn may_contain(&self, prefix: &[u8]) -> bool {
        self.bloom
            .as_ref()
            .is_none_or(|bloom| bloom.contains_key(prefix))
    }

    pub(crate) fn default(
        &self,
        prefix: &[u8],
        start_ts: Timestamp,
    ) -> Result<Option<Option<Vec<u8>>>> {
        if !self.may_contain(prefix) {
            return Ok(None);
        }
        let key = versioned(prefix.to_vec(), start_ts);
        let index = self.index.seek(&key);
        if index >= self.index.len {
            return Ok(None);
        }
        let block = self.block(index)?;
        let position = block.seek(&key);
        if position >= block.len {
            return Ok(None);
        }
        match block.entry(position) {
            (found, value) if found == key => value.map(decode_row_value).transpose().map(Some),
            _ => Ok(None),
        }
    }

    pub(crate) fn write_versions(
        &self,
        prefix: &[u8],
        lower: Bound<Timestamp>,
        upper: Bound<Timestamp>,
        newest_first: bool,
        limit: usize,
    ) -> Result<WriteVersions> {
        let mut versions = WriteVersions::new();
        let newest = match upper {
            Included(timestamp) => timestamp,
            Excluded(Timestamp(0)) => return Ok(versions),
            Excluded(timestamp) => Timestamp(timestamp.0 - 1),
            Unbounded => Timestamp(u64::MAX),
        };
        if !self.may_contain(prefix) {
            return Ok(versions);
        }
        for record in self.iter_from(&versioned(prefix.to_vec(), newest))? {
            let (key, value) = record?;
            let Some((found, timestamp)) = key
                .starts_with(prefix)
                .then(|| split_versioned(&key))
                .transpose()?
            else {
                break;
            };
            let below = match lower {
                Included(lower) => timestamp < lower,
                Excluded(lower) => timestamp <= lower,
                Unbounded => false,
            };
            if found != prefix || below {
                break;
            }
            versions.insert(timestamp, decode_write_value(value)?);
            if versions.len() > limit {
                if newest_first {
                    break;
                }
                versions.pop_last();
            }
        }
        Ok(versions)
    }

    pub(crate) fn write_keys(
        &self,
        lower: &Bound<Vec<u8>>,
        upper: &Bound<Vec<u8>>,
        limit: usize,
    ) -> Result<BTreeMap<Vec<u8>, WriteVersions>> {
        let namespace = namespace_prefix(RecordNamespace::Write);
        let start = match lower {
            Included(key) => row_prefix(RecordNamespace::Write, key),
            Excluded(key) => {
                let mut start = row_prefix(RecordNamespace::Write, key);
                start.extend_from_slice(&[u8::MAX; 9]);
                start
            }
            Unbounded => namespace.to_vec(),
        };
        let mut keys = BTreeMap::new();
        let mut previous = Vec::new();
        for record in self.iter_from(&start)? {
            let (key, _) = record?;
            if !key.starts_with(&namespace) {
                break;
            }
            let (prefix, _) = split_versioned(&key)?;
            if prefix == previous {
                continue;
            }
            previous = prefix.to_vec();
            let row_key = row_key_of(prefix)?;
            let beyond = match upper {
                Included(upper) => row_key > *upper,
                Excluded(upper) => row_key >= *upper,
                Unbounded => false,
            };
            if beyond || keys.len() >= limit {
                break;
            }
            keys.insert(row_key, WriteVersions::new());
        }
        Ok(keys)
    }
}

fn decode_row_value(value: &[u8]) -> Result<Vec<u8>> {
    match decode_value_v1(value)? {
        ValueRecordV1::DefaultRow(row) => Ok(row),
        _ => Err(corrupt("default key holds another record")),
    }
}

fn decode_write_value(value: Option<Vec<u8>>) -> Result<WriteRecord> {
    match decode_value_v1(&value.ok_or_else(|| corrupt("write key holds a tombstone"))?)? {
        ValueRecordV1::Write(write) => Ok(write),
        _ => Err(corrupt("write key holds another record")),
    }
}

struct TableIter<'a> {
    table: &'a Table,
    read: ReadBlock,
    index: usize,
    block: Option<Arc<Block>>,
    position: usize,
}

impl Iterator for TableIter<'_> {
    type Item = Result<Record>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            let block = self.block.as_ref()?;
            if self.position < block.len {
                let (key, value) = block.entry(self.position);
                self.position += 1;
                return Some(Ok((key.to_vec(), value.map(<[u8]>::to_vec))));
            }
            self.index += 1;
            self.position = 0;
            self.block = None;
            if self.index < self.table.index.len {
                match (self.read)(self.table, self.index) {
                    Ok(block) => self.block = Some(block),
                    Err(error) => return Some(Err(error)),
                }
            }
        }
    }
}

struct Merge<'a> {
    newest_first: Vec<(TableIter<'a>, Option<Record>)>,
}

impl<'a> Merge<'a> {
    fn new(oldest_first: &'a [Arc<Table>], start: &[u8]) -> Result<Self> {
        let newest_first = oldest_first
            .iter()
            .rev()
            .map(|table| {
                let mut records = table.iter_with(start, Table::read_block)?;
                let head = records.next().transpose()?;
                Ok((records, head))
            })
            .collect::<Result<_>>()?;
        Ok(Self { newest_first })
    }

    fn step(&mut self) -> Result<Option<Record>> {
        let mut newest: Option<usize> = None;
        for index in 0..self.newest_first.len() {
            let Some((key, _)) = &self.newest_first[index].1 else {
                continue;
            };
            if newest
                .and_then(|best| self.newest_first[best].1.as_ref())
                .is_none_or(|(best, _)| key < best)
            {
                newest = Some(index);
            }
        }
        let Some(newest) = newest else {
            return Ok(None);
        };
        let record = self.newest_first[newest].1.take();
        for (records, head) in &mut self.newest_first[newest..] {
            let superseded = match (&*head, &record) {
                (Some((key, _)), Some((winner, _))) => key == winner,
                _ => true,
            };
            if superseded {
                *head = records.next().transpose()?;
            }
        }
        Ok(record)
    }
}

impl Iterator for Merge<'_> {
    type Item = Result<Record>;

    fn next(&mut self) -> Option<Self::Item> {
        self.step().transpose()
    }
}

struct VersionGc<'a> {
    boundary: Timestamp,
    writes: Peekable<Merge<'a>>,
    ahead: RowHistory,
    written: RowHistory,
    collected: BTreeSet<Timestamp>,
}

#[derive(Default)]
struct RowHistory {
    prefix: Vec<u8>,
    covered: bool,
}

impl RowHistory {
    fn collect(
        &mut self,
        boundary: Timestamp,
        key: &[u8],
        value: Option<&[u8]>,
    ) -> Result<Option<Timestamp>> {
        let (prefix, timestamp) = split_versioned(key)?;
        if prefix != self.prefix {
            self.prefix = prefix.to_vec();
            self.covered = false;
        }
        if timestamp > boundary {
            return Ok(None);
        }
        let write = decode_write_value(value.map(<[u8]>::to_vec))?;
        if write.op == WriteKind::Rollback {
            return Ok(None);
        }
        Ok(std::mem::replace(&mut self.covered, true).then_some(write.start_timestamp))
    }
}

impl<'a> VersionGc<'a> {
    fn new(tables: &'a [Arc<Table>], boundary: Timestamp) -> Result<Self> {
        Ok(Self {
            boundary,
            writes: Merge::new(tables, &namespace_prefix(RecordNamespace::Write))?.peekable(),
            ahead: RowHistory::default(),
            written: RowHistory::default(),
            collected: BTreeSet::new(),
        })
    }

    fn drops(&mut self, key: &[u8], value: Option<&[u8]>) -> Result<bool> {
        if key.starts_with(&namespace_prefix(RecordNamespace::Write)) {
            return Ok(self.written.collect(self.boundary, key, value)?.is_some());
        }
        if !key.starts_with(&namespace_prefix(RecordNamespace::Default)) {
            return Ok(false);
        }
        let (prefix, start) = split_versioned(key)?;
        self.advance(&prefix[2..])?;
        Ok(self.ahead.prefix.get(2..) == Some(&prefix[2..]) && self.collected.contains(&start))
    }

    fn advance(&mut self, row: &[u8]) -> Result<()> {
        let namespace = namespace_prefix(RecordNamespace::Write);
        while let Some(record) = self.writes.next_if(|record| {
            record.as_ref().map_or(true, |(key, _)| {
                key.starts_with(&namespace)
                    && split_versioned(key).map_or(true, |(prefix, _)| &prefix[2..] <= row)
            })
        }) {
            let (key, value) = record?;
            if !key.starts_with(&self.ahead.prefix) || self.ahead.prefix.is_empty() {
                self.collected.clear();
            }
            self.collected
                .extend(self.ahead.collect(self.boundary, &key, value.as_deref())?);
        }
        Ok(())
    }
}

pub(crate) fn load_generation(tables: &[Arc<Table>]) -> Result<ImmutableMemtableGeneration> {
    let mut generation = ImmutableMemtableGeneration::default();
    for record in Merge::new(tables, &namespace_prefix(RecordNamespace::Default))? {
        let (key, value) = record?;
        if key.as_slice() >= namespace_prefix(RecordNamespace::Lock).as_slice() {
            break;
        }
        let Some(value) = value else { continue };
        let (prefix, timestamp) = split_versioned(&key)?;
        let row_key = row_key_of(prefix)?;
        if key.starts_with(&namespace_prefix(RecordNamespace::Default)) {
            generation
                .default
                .entry(row_key)
                .or_default()
                .insert(timestamp, decode_row_value(&value)?);
        } else {
            generation
                .writes
                .entry(row_key)
                .or_default()
                .insert(timestamp, decode_write_value(Some(value))?);
        }
    }
    for table in tables {
        for key in &table.lock_tombstones {
            generation.locks.remove(key);
        }
        generation.locks.extend(table.locks.clone());
    }
    Ok(generation)
}

fn load_metadata(
    tables: &[Arc<Table>],
    storage_identity: TabletStorageIdentity,
    frontier: RecoveryFrontier,
) -> Result<CommandGenerationMetadata> {
    let mut metadata = CommandGenerationMetadata {
        storage_identity,
        transaction_status_edits: Vec::new(),
        logical_outcome_edits: Vec::new(),
        legacy_outcome_edits: Vec::new(),
        retry_floor_edits: Vec::new(),
        frontier,
    };
    for record in Merge::new(tables, &namespace_prefix(RecordNamespace::TxnPrimaryStatus))? {
        let (key, value) = record?;
        let Some(value) = value else { continue };
        let key = InternalKeyV1::decode(&key)?;
        match decode_value_v1(&value)? {
            ValueRecordV1::TransactionStatus(status) => {
                metadata.transaction_status_edits.push(TxnStatusEdit::Put {
                    txn_id: status.txn_id,
                    status,
                });
            }
            ValueRecordV1::LogicalOutcome(outcome) => {
                let id = key
                    .retry_outcome_id()
                    .ok_or_else(|| corrupt("retry outcome has another key"))?;
                metadata
                    .logical_outcome_edits
                    .push(LogicalOutcomeEdit::Put { id, outcome });
            }
            ValueRecordV1::LegacyOutcome {
                last_sequence_applied,
                outcome,
            } => {
                let client_id = key
                    .logical_identity()
                    .try_into()
                    .map(u128::from_be_bytes)
                    .map_err(|_| corrupt("legacy outcome has another key"))?;
                metadata.legacy_outcome_edits.push(LegacyOutcomeEdit::Put {
                    client_id,
                    last_sequence_applied,
                    outcome,
                });
            }
            ValueRecordV1::RetryFloor {
                client_id,
                session_epoch,
                acknowledged_through,
            } => metadata.retry_floor_edits.push(RetryFloorEdit::Advance {
                client_id,
                session_epoch,
                acknowledged_through,
            }),
            _ => return Err(corrupt("metadata key holds another record")),
        }
    }
    Ok(metadata)
}

enum Value<'a> {
    Row(&'a [u8]),
    Encoded(Option<Vec<u8>>),
}

fn generation_records(
    generation: &ImmutableMemtableGeneration,
) -> Result<Vec<(Vec<u8>, Value<'_>)>> {
    let mut records = Vec::new();
    let encoded = |value: ValueRecordV1| encode_value_v1(&value).map(Some).map(Value::Encoded);
    for (key, versions) in &generation.default {
        let prefix = row_prefix(RecordNamespace::Default, key);
        for (timestamp, row) in versions {
            records.push((versioned(prefix.clone(), *timestamp), Value::Row(row)));
        }
    }
    for (key, timestamp) in &generation.default_tombstones {
        let prefix = row_prefix(RecordNamespace::Default, key);
        records.push((versioned(prefix, *timestamp), Value::Encoded(None)));
    }
    for (key, versions) in &generation.writes {
        let prefix = row_prefix(RecordNamespace::Write, key);
        for (timestamp, write) in versions {
            records.push((
                versioned(prefix.clone(), *timestamp),
                encoded(ValueRecordV1::Write(write.clone()))?,
            ));
        }
    }
    for (key, record) in &generation.locks {
        records.push((
            row_prefix(RecordNamespace::Lock, key),
            encoded(ValueRecordV1::Lock(record.clone()))?,
        ));
    }
    for key in &generation.lock_tombstones {
        records.push((row_prefix(RecordNamespace::Lock, key), Value::Encoded(None)));
    }
    if let Some(metadata) = &generation.command_metadata {
        for TxnStatusEdit::Put { txn_id, status } in &metadata.transaction_status_edits {
            records.push((
                InternalKeyV1::for_txn_primary_status(*txn_id)?.encode()?,
                encoded(ValueRecordV1::TransactionStatus(status.clone()))?,
            ));
        }
        for edit in &metadata.logical_outcome_edits {
            let (id, value) = match edit {
                LogicalOutcomeEdit::Put { id, outcome } => {
                    (id, encoded(ValueRecordV1::LogicalOutcome(outcome.clone()))?)
                }
                LogicalOutcomeEdit::Delete { id } => (id, Value::Encoded(None)),
            };
            records.push((InternalKeyV1::for_retry_outcome(*id)?.encode()?, value));
        }
        for LegacyOutcomeEdit::Put {
            client_id,
            last_sequence_applied,
            outcome,
        } in &metadata.legacy_outcome_edits
        {
            records.push((
                InternalKeyV1::for_legacy_outcome(*client_id)?.encode()?,
                encoded(ValueRecordV1::LegacyOutcome {
                    last_sequence_applied: *last_sequence_applied,
                    outcome: outcome.clone(),
                })?,
            ));
        }
        for RetryFloorEdit::Advance {
            client_id,
            session_epoch,
            acknowledged_through,
        } in &metadata.retry_floor_edits
        {
            records.push((
                InternalKeyV1::for_retry_floor(*client_id, *session_epoch)?.encode()?,
                encoded(ValueRecordV1::RetryFloor {
                    client_id: *client_id,
                    session_epoch: *session_epoch,
                    acknowledged_through: *acknowledged_through,
                })?,
            ));
        }
    }
    records.sort_by(|left, right| left.0.cmp(&right.0));
    Ok(records)
}

enum FlushTask {
    Flush(Arc<TabletFiles>),
    Release(Arc<ImmutableMemtableGeneration>),
}

pub struct TableStore {
    root: PathBuf,
    next_id: AtomicU64,
    gc_safe_point: AtomicU64,
    cache: Arc<BlockCache>,
    disk: Arc<NodeDisk>,
    flushes: mpsc::Sender<FlushTask>,
    compactions: mpsc::Sender<Arc<TabletFiles>>,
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
                    if let Err(error) = files.compact() {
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
        }))
    }

    pub fn advance_gc_safe_point(&self, safe_point: Timestamp) {
        self.gc_safe_point
            .fetch_max(safe_point.0, Ordering::Relaxed);
    }

    fn directory(&self, group: RaftGroupId, replica: ReplicaId) -> PathBuf {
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
        TabletFilesOwner(Arc::new(TabletFiles {
            directory: self.directory(identity.raft_group_id, identity.replica_id),
            store: self.clone(),
            identity,
            state: Mutex::new(state),
            changed: Condvar::new(),
            publication: Mutex::new(()),
            compaction: Mutex::new(()),
            pending: Mutex::default(),
        }))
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

pub fn table_path(directory: &Path, id: u64) -> PathBuf {
    directory.join(format!("{id:016x}.sst"))
}

fn table_id(path: &Path) -> Option<u64> {
    u64::from_str_radix(path.file_name()?.to_str()?.strip_suffix(".sst")?, 16).ok()
}

#[derive(Debug, Default)]
struct FilesState {
    tables: Vec<Arc<Table>>,
    frontier: Option<RecoveryFrontier>,
    flushed_generation: Option<u64>,
    error: Option<String>,
    version: u64,
    published: bool,
    closed: bool,
}

#[derive(Debug)]
struct TabletFiles {
    store: Arc<TableStore>,
    directory: PathBuf,
    identity: TabletStorageIdentity,
    state: Mutex<FilesState>,
    changed: Condvar,
    publication: Mutex<()>,
    compaction: Mutex<()>,
    pending: Mutex<VecDeque<Arc<ImmutableMemtableGeneration>>>,
}

impl TabletFiles {
    fn write_table(
        &self,
        expected_entries: usize,
        fill: impl FnOnce(&mut TableWriter) -> Result<()>,
    ) -> Result<Arc<Table>> {
        let _memory = progress_charge(MemoryUse::Flush, expected_entries.saturating_mul(2));
        fs::create_dir_all(&self.directory).map_err(storage)?;
        let id = self.store.next_id.fetch_add(1, Ordering::Relaxed);
        let path = table_path(&self.directory, id);
        let written = TableWriter::create(&path, expected_entries)
            .and_then(|mut writer| {
                fill(&mut writer)?;
                writer.finish()
            })
            .and_then(|()| Table::open(path.clone(), id, self.store.cache.clone()));
        if written.is_err() {
            let _ = fs::remove_file(&path);
        }
        written.map(Arc::new)
    }

    fn write_generation(&self, generation: &ImmutableMemtableGeneration) -> Result<Arc<Table>> {
        let _memory = progress_charge(MemoryUse::Flush, generation.charged_bytes());
        let records = generation_records(generation)?;
        self.write_table(records.len(), |writer| {
            for (key, value) in &records {
                match value {
                    Value::Row(row) => writer.add(
                        key,
                        Some(&encode_value_v1(&ValueRecordV1::DefaultRow(row.to_vec()))?),
                    )?,
                    Value::Encoded(value) => writer.add(key, value.as_deref())?,
                }
            }
            Ok(())
        })
    }

    fn write_manifest(
        &self,
        tables: &[Arc<Table>],
        frontier: RecoveryFrontier,
        replaced: &mut bool,
    ) -> Result<()> {
        let RecoveryFrontier::ReplicatedTablet {
            applied_index,
            applied_term,
            ..
        } = frontier
        else {
            return Err(corrupt("only replicated tablets publish tables"));
        };
        let mut bytes = Vec::new();
        for word in [
            MANIFEST_MAGIC,
            self.identity.tablet_id.0,
            self.identity.table_id.0,
            self.identity.raft_group_id.0,
            self.identity.replica_id.0,
            applied_index,
            applied_term,
        ]
        .into_iter()
        .chain(tables.iter().map(|table| table.id))
        {
            bytes.extend_from_slice(&word.to_le_bytes());
        }
        bytes.extend_from_slice(&crc32c::crc32c(&bytes).to_le_bytes());
        let temporary = self.directory.join("MANIFEST.tmp");
        let mut write = || {
            let mut file = File::create(&temporary)?;
            file.write_all(&bytes)?;
            file.sync_all()?;
            sync_dir(&self.directory)?;
            sync_dir(&self.store.root)?;
            fs::rename(&temporary, self.directory.join(MANIFEST))?;
            *replaced = true;
            sync_dir(&self.directory)
        };
        write().map_err(storage)
    }

    fn publish(
        &self,
        table: Arc<Table>,
        edit: impl FnOnce(&mut Vec<Arc<Table>>, Arc<Table>) -> Vec<Arc<Table>>,
        flushed: Option<(u64, RecoveryFrontier)>,
    ) -> Result<bool> {
        let _publication = lock(&self.publication);
        let (mut tables, frontier, closed) = {
            let state = lock(&self.state);
            (state.tables.clone(), state.frontier, state.closed)
        };
        let path = table.path.clone();
        let replaced = edit(&mut tables, table);
        let frontier = flushed.map(|(_, frontier)| frontier).or(frontier);
        let mut manifest_replaced = false;
        let written = match frontier {
            _ if closed => Ok(false),
            Some(frontier) => self
                .write_manifest(&tables, frontier, &mut manifest_replaced)
                .map(|()| true),
            None => Err(corrupt("tables have no recovery frontier")),
        };
        if !matches!(written, Ok(true)) {
            if !manifest_replaced {
                let _ = fs::remove_file(path);
            }
            return written;
        }
        let mut state = lock(&self.state);
        state.tables = tables;
        state.frontier = frontier;
        state.published = true;
        state.version += 1;
        if let Some((generation, _)) = flushed {
            state.flushed_generation = Some(generation);
        }
        self.changed.notify_all();
        drop(state);
        for table in replaced {
            let _ = fs::remove_file(&table.path);
        }
        Ok(true)
    }

    fn flush(&self, generation: &ImmutableMemtableGeneration) -> Result<()> {
        let frontier = generation
            .frontier
            .ok_or_else(|| corrupt("frozen generation has no recovery frontier"))?;
        self.publish(
            self.write_generation(generation)?,
            |tables, table| {
                tables.push(table);
                Vec::new()
            },
            Some((generation.id, frontier)),
        )?;
        Ok(())
    }

    fn flush_next(self: Arc<Self>) {
        let Some(generation) = lock(&self.pending).front().cloned() else {
            return;
        };
        self.flush_until_durable(&generation);
        let more = {
            let mut pending = lock(&self.pending);
            pending.pop_front();
            !pending.is_empty()
        };
        if more {
            let _ = self.store.flushes.send(FlushTask::Flush(self.clone()));
        }
    }

    fn flush_until_durable(self: &Arc<Self>, generation: &ImmutableMemtableGeneration) {
        if lock(&self.state).tables.len() >= STALL_TABLES
            && let Err(error) = self.compact()
        {
            lock(&self.state).error = Some(error.to_string());
        }
        while !lock(&self.state).closed {
            match self.flush(generation) {
                Ok(()) => {
                    let _ = self.store.compactions.send(self.clone());
                    return;
                }
                Err(error) => lock(&self.state).error = Some(error.to_string()),
            }
            thread::sleep(FLUSH_RETRY);
        }
    }

    fn compact(&self) -> Result<()> {
        let _compaction = lock(&self.compaction);
        loop {
            let (start, inputs) = {
                let state = lock(&self.state);
                let mut newer = 0;
                let mut start = None;
                for (index, table) in state.tables.iter().enumerate().rev() {
                    if state.tables.len() - index >= COMPACTION_TABLES && table.bytes <= newer {
                        start = Some(index);
                    }
                    newer += table.bytes;
                }
                match start {
                    Some(start) if !state.closed => (start, state.tables[start..].to_vec()),
                    _ => return Ok(()),
                }
            };
            let _space = self
                .store
                .disk
                .try_reserve(inputs.iter().map(|table| table.bytes).sum())?;
            let entries = inputs
                .iter()
                .map(|table| table.defaults + table.writes)
                .sum::<u64>();
            let boundary = Timestamp(self.store.gc_safe_point.load(Ordering::Relaxed));
            let table = self.write_table(entries as usize, |writer| {
                let mut gc = (start == 0 && boundary.0 > 0)
                    .then(|| VersionGc::new(&inputs, boundary))
                    .transpose()?;
                for record in Merge::new(&inputs, &[])? {
                    let (key, value) = record?;
                    if value.is_none() && start == 0 {
                        continue;
                    }
                    let drops = match &mut gc {
                        Some(gc) => gc.drops(&key, value.as_deref())?,
                        None => false,
                    };
                    if !drops {
                        writer.add(&key, value.as_deref())?;
                    }
                }
                Ok(())
            })?;
            let end = start + inputs.len();
            drop(inputs);
            if !self.publish(
                table,
                |tables, table| tables.splice(start..end, [table]).collect(),
                None,
            )? {
                return Ok(());
            }
        }
    }
}

#[derive(Debug)]
pub(crate) struct TabletFilesOwner(Arc<TabletFiles>);

pub(crate) struct FilesUpdate {
    pub(crate) version: u64,
    pub(crate) tables: Vec<Arc<Table>>,
    pub(crate) flushed_generation: Option<u64>,
}

impl TabletFilesOwner {
    pub(crate) fn ingest(&self, generation: &ImmutableMemtableGeneration) -> Result<()> {
        let table = self.0.write_generation(generation)?;
        let mut state = lock(&self.0.state);
        state.tables.push(table);
        state.frontier = generation.frontier;
        state.version += 1;
        Ok(())
    }

    pub(crate) fn checkpoint(
        &self,
        target: &Path,
        minimum_index: u64,
    ) -> Result<Option<TableCheckpoint>> {
        let _publication = lock(&self.0.publication);
        let (tables, frontier) = {
            let state = lock(&self.0.state);
            if !state.published || state.closed {
                return Ok(None);
            }
            (state.tables.clone(), state.frontier)
        };
        let Some(RecoveryFrontier::ReplicatedTablet {
            applied_index,
            applied_term,
            ..
        }) = frontier
        else {
            return Ok(None);
        };
        if applied_index < minimum_index {
            return Ok(None);
        }
        fs::create_dir(target).map_err(storage)?;
        for table in &tables {
            fs::hard_link(&table.path, table_path(target, table.id)).map_err(storage)?;
        }
        Ok(Some(TableCheckpoint {
            applied_index,
            applied_term,
            tables: tables.iter().map(|table| table.description()).collect(),
        }))
    }

    pub(crate) fn update_since(&self, version: u64) -> Option<FilesUpdate> {
        let state = lock(&self.0.state);
        (state.version != version).then(|| FilesUpdate {
            version: state.version,
            tables: state.tables.clone(),
            flushed_generation: state.flushed_generation,
        })
    }

    pub(crate) fn wait_past(&self, version: u64, timeout: Duration) -> bool {
        let state = lock(&self.0.state);
        !self
            .0
            .changed
            .wait_timeout_while(state, timeout, |state| state.version == version)
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .1
            .timed_out()
    }

    pub(crate) fn take_error(&self) -> Option<String> {
        lock(&self.0.state).error.take()
    }

    pub(crate) fn release(&self, generation: Arc<ImmutableMemtableGeneration>) {
        let _ = self.0.store.flushes.send(FlushTask::Release(generation));
    }

    pub(crate) fn discard(&self) {
        self.close(true);
    }

    fn close(&self, discard: bool) {
        let _publication = lock(&self.0.publication);
        let mut state = lock(&self.0.state);
        state.closed = true;
        if discard || !state.published {
            for table in state.tables.drain(..) {
                let _ = fs::remove_file(&table.path);
            }
        }
    }
}

impl Drop for TabletFilesOwner {
    fn drop(&mut self) {
        self.close(false);
    }
}

impl ImmutableMemtableSink for TabletFilesOwner {
    fn try_submit(
        &self,
        generation: Arc<ImmutableMemtableGeneration>,
    ) -> std::result::Result<(), FlushHandoffError> {
        let mut pending = lock(&self.0.pending);
        pending.push_back(generation);
        if pending.len() > 1 {
            return Ok(());
        }
        self.0
            .store
            .flushes
            .send(FlushTask::Flush(self.0.clone()))
            .map_err(|_| FlushHandoffError::Closed)
    }
}

#[cfg(test)]
mod tests {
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
        owner.0.compact().unwrap();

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
}
