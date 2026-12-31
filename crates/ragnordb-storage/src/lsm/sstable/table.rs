use super::*;

pub(super) const TABLE_MAGIC_V1: u64 = u64::from_le_bytes(*b"RGNRSST1");

const TABLE_MAGIC: u64 = u64::from_le_bytes(*b"RGNRSST2");

const FOOTER_BYTES_V1: usize = 8 * 8 + 4;

pub(super) const FOOTER_BYTES: usize = 9 * 8 + 4;

const VERIFY_BYTES: usize = 1 << 20;

pub(super) const MAX_CACHED_BLOCK_BYTES: usize = 4 * BLOCK_BYTES;

pub(super) type CachedBlock = Mutex<Option<(u64, usize, Arc<Block>)>>;

pub(super) type ReadBlock = fn(&Table, usize) -> Result<Arc<Block>>;

pub(super) fn checked(bytes: &[u8]) -> Result<&[u8]> {
    match bytes.split_last_chunk::<4>() {
        Some((body, crc)) if crc32c::crc32c(body) == u32::from_le_bytes(*crc) => Ok(body),
        _ => Err(corrupt("checksum mismatch")),
    }
}

pub(super) struct Block {
    data: Vec<u8>,
    offsets: usize,
    pub(super) len: usize,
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

    pub(super) fn entry(&self, index: usize) -> (&[u8], Option<&[u8]>) {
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
pub(super) struct BlockBuilder {
    data: Vec<u8>,
    offsets: Vec<u32>,
}

impl BlockBuilder {
    pub(super) fn add(&mut self, key: &[u8], value: Option<&[u8]>) -> Result<()> {
        let size = |len: usize| u32::try_from(len).map_err(storage);
        self.offsets.push(size(self.data.len())?);
        self.data.extend_from_slice(&size(key.len())?.to_le_bytes());
        let value_len = value.map_or(Ok(TOMBSTONE), |value| size(value.len()))?;
        self.data.extend_from_slice(&value_len.to_le_bytes());
        self.data.extend_from_slice(key);
        self.data.extend_from_slice(value.unwrap_or_default());
        Ok(())
    }

    pub(super) fn finish(&mut self) -> Vec<u8> {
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

const SYNC_BYTES: u64 = 4 << 20;

pub(super) struct TableWriter {
    pub(super) file: BufWriter<File>,
    offset: u64,
    synced: u64,
    pub(super) checksum: u32,
    block: BlockBuilder,
    pub(super) index: BlockBuilder,
    last_key: Vec<u8>,
    bloom: Option<BloomFilter>,
    pub(super) entries: u64,
    pub(super) defaults: u64,
    pub(super) writes: u64,
    max_timestamp: u64,
}

impl TableWriter {
    pub(super) fn create(path: &Path, expected_entries: usize) -> Result<Self> {
        Ok(Self {
            file: BufWriter::with_capacity(1 << 20, File::create(path).map_err(storage)?),
            offset: 0,
            synced: 0,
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

    pub(super) fn add(&mut self, key: &[u8], value: Option<&[u8]>) -> Result<()> {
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

    pub(super) fn write(&mut self, bytes: &[u8]) -> Result<[u64; 2]> {
        let position = [self.offset, bytes.len() as u64];
        self.file.write_all(bytes).map_err(storage)?;
        self.offset += bytes.len() as u64;
        self.checksum = crc32c::crc32c_append(self.checksum, bytes);
        if self.offset - self.synced >= SYNC_BYTES {
            self.file.flush().map_err(storage)?;
            self.file.get_ref().sync_data().map_err(storage)?;
            self.synced = self.offset;
        }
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

    pub(super) fn finish(mut self) -> Result<()> {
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

pub(super) struct BlockCache(pub(super) Vec<CachedBlock>);

impl BlockCache {
    pub(super) fn new(slots: usize) -> Arc<Self> {
        Arc::new(Self((0..slots).map(|_| Mutex::default()).collect()))
    }

    fn slot(&self, table: u64, index: usize) -> &CachedBlock {
        let hash = (table.rotate_left(32) ^ index as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15);
        &self.0[(hash >> 32) as usize % self.0.len()]
    }

    pub(super) fn get(&self, table: u64, index: usize) -> Option<Arc<Block>> {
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
    pub(super) id: u64,
    pub(super) path: PathBuf,
    pub(super) file: File,
    pub(crate) bytes: u64,
    pub(super) checksum: Option<u32>,
    pub(super) index: Block,
    bloom: Option<BloomFilter>,
    pub(super) cache: Arc<BlockCache>,
    pub(crate) locks: BTreeMap<Vec<u8>, LockRecord>,
    pub(crate) lock_tombstones: BTreeSet<Vec<u8>>,
    pub(crate) defaults: u64,
    pub(crate) writes: u64,
    pub(crate) max_timestamp: Timestamp,
    pub(super) _memory: MemoryCharge,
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
    pub(super) fn open(path: PathBuf, id: u64, cache: Arc<BlockCache>) -> Result<Self> {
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

    pub(super) fn description(&self) -> TableFile {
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

    pub(super) fn read_block(&self, index: usize) -> Result<Arc<Block>> {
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

    pub(super) fn iter_with(&self, key: &[u8], read: ReadBlock) -> Result<TableIter<'_>> {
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

    pub(crate) fn last_write_keys(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        limit: usize,
    ) -> Result<BTreeMap<Vec<u8>, WriteVersions>> {
        let [format, namespace] = namespace_prefix(RecordNamespace::Write);
        let bound = |key: Option<&[u8]>, namespace: u8| {
            key.map_or(vec![format, namespace], |key| {
                row_prefix(RecordNamespace::Write, key)
            })
        };
        let (floor, ceiling) = (bound(start, namespace), bound(end, namespace + 1));
        let mut keys = BTreeMap::new();
        let mut previous = Vec::new();
        let blocks = (self.index.seek(&ceiling) + 1).min(self.index.len);
        for index in (0..blocks).rev() {
            let block = self.block(index)?;
            for position in (0..block.seek(&ceiling)).rev() {
                let (key, _) = block.entry(position);
                if key < floor.as_slice() {
                    return Ok(keys);
                }
                let (prefix, _) = split_versioned(key)?;
                if prefix == previous {
                    continue;
                }
                if keys.len() >= limit {
                    return Ok(keys);
                }
                previous = prefix.to_vec();
                keys.insert(row_key_of(prefix)?, WriteVersions::new());
            }
        }
        Ok(keys)
    }
}

pub(super) fn decode_row_value(value: &[u8]) -> Result<Vec<u8>> {
    match decode_value_v1(value)? {
        ValueRecordV1::DefaultRow(row) => Ok(row),
        _ => Err(corrupt("default key holds another record")),
    }
}

pub(super) fn decode_write_value(value: Option<Vec<u8>>) -> Result<WriteRecord> {
    match decode_value_v1(&value.ok_or_else(|| corrupt("write key holds a tombstone"))?)? {
        ValueRecordV1::Write(write) => Ok(write),
        _ => Err(corrupt("write key holds another record")),
    }
}

pub(super) struct TableIter<'a> {
    pub(super) table: &'a Table,
    pub(super) read: ReadBlock,
    pub(super) index: usize,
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
