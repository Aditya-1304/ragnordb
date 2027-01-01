mod compaction;
mod flush;
mod manifest;
mod range;
mod store;
mod table;

pub(crate) use compaction::*;
pub(crate) use flush::*;
use manifest::*;
use range::RowBounds;
pub use range::TabletRange;
pub use store::*;
pub use table::*;

use std::{
    collections::{BTreeMap, BTreeSet, HashMap, VecDeque},
    fmt,
    fs::{self, File},
    io::{self, BufWriter, Write},
    iter::Peekable,
    ops::Bound::{self, Excluded, Included, Unbounded},
    os::unix::fs::FileExt,
    path::{Path, PathBuf},
    sync::{
        Arc, Condvar, Mutex, MutexGuard, Weak,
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

const MANIFEST: &str = "MANIFEST";
const BLOCK_BYTES: usize = 16 * 1024;
const TOMBSTONE: u32 = u32::MAX;
const FLUSH_WORKERS: usize = 4;
const FLUSH_RETRY: Duration = Duration::from_secs(1);

type Record = (Vec<u8>, Option<Vec<u8>>);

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

fn sync_dir(path: &Path) -> io::Result<()> {
    File::open(path)?.sync_all()
}

pub fn table_path(directory: &Path, id: u64) -> PathBuf {
    directory.join(format!("{id:016x}.sst"))
}

fn table_id(path: &Path) -> Option<u64> {
    u64::from_str_radix(path.file_name()?.to_str()?.strip_suffix(".sst")?, 16).ok()
}

impl TabletFiles {}

#[cfg(test)]
mod tests;
