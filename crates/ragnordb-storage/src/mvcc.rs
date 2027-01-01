//! Multi-version concurrency control over a pluggable ordered storage backend.
//!
//! the engine maintains the three logical maps used by RagnorDB's MVCC model:
//!
//! ```text
//! default/{row_key}/{start_ts} -> encoded row
//! lock/{row_key}               -> uncommitted lock record
//! write/{row_key}/{commit_ts}  -> committed write record
//! ```
//!
//! `default` stores row payloads by transaction start timestamp
//! `write` stores the commit history used by snapshot readers.
//! `put` record points back to its payload in `default`;
//! `Delete` is a tombstone; `Rollback` prevents a delayed transaction
//! message from resurrecting an absorbed write
//!
//! For committed `Put` and `Delete` records, `write_ts` is the commit
//! timestamp and must be greater than the transaction start timestamp.
//!
//! A `Rollback` record has no independently allocated commit timestamp.
//! Consequently, it is stored at the aborted transaction's start timestamp,
//! and its `commit_timestamp` field also contains that start timestamp. The
//! field name is retained for compatibility with the existing shared codec.
//!
//! this commits buffered single tablet transaction directly after
//! validating the entire batch.
//! Distributed prewrite, terminal intent resolution, transaction status
//! records, Raft application, WAL durability, and garbage collection are
//! implemented at separate layer boundaries. Read-time resolution returns a
//! durable command plan to the tablet/Raft owner; it never mutates MVCC state
//! as a side effect of an ordinary read.
//!
//! the existing raft `WriteEntry` currently stores one `Value`,
//! while `Mutation::Put` stores a complete canonical encoded row
//! those representation must be aligned before `SingleShardCommit` is wired
//! into raft

mod engine;
mod in_memory;
mod memtable;
mod overlay;
mod reads;
mod validate;

pub use in_memory::*;
pub use memtable::*;
use overlay::*;
use reads::*;
use validate::*;

use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    fmt,
    ops::Bound::{self, Excluded, Included, Unbounded},
    path::Path,
    sync::Arc,
    time::{Duration, Instant},
};

use crate::{
    key::decode_row_key,
    lsm::{
        ActiveCommandMetadata, CommandGenerationMetadata, DEFAULT_TABLET_IMMUTABLE_HARD_COUNT,
        DEFAULT_TABLET_IMMUTABLE_SOFT_COUNT, MemoryClass, MemoryReservation, MemtablePressure,
        NodeMemtableBudget, RecoveryFrontier, TableCheckpoint, TabletStorageIdentity,
        internal_key::{RecordNamespace, row_prefix},
        memory::MemtableCharge,
        sstable::{Table, TabletFilesOwner, load_generation},
    },
};
use prost::Message;

use ragnordb_common::{
    Error, Result,
    codec::{LockRecord, WriteKind, WriteRecord},
    encoding::decode_row,
    ids::{RaftGroupId, ReplicaId, TableId, Timestamp, TxnId},
    proto::snapshot as snapshot_proto,
};

use crate::checkpoint::CapturedMvccState;

/// Owned range boundaries used for canonical encoded row-key scans.
type EncodedScanBounds = (Bound<Vec<u8>>, Bound<Vec<u8>>);

const FLUSH_WAIT: Duration = Duration::from_secs(10);
const EARLY_FREEZE_BYTES: usize = 1024 * 1024;

/// A transaction local mutation waiting to be committed
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Mutation {
    /// insert or replace a row using its canonical encoded representation
    Put(Vec<u8>),

    /// make the row absent for snapshots at or after the commit timestamp
    Delete,
}

impl Mutation {
    fn write_kind(&self) -> WriteKind {
        match self {
            Self::Put(_) => WriteKind::Put,
            Self::Delete => WriteKind::Delete,
        }
    }
}

/// Distribution of retained versions or write records across keys.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct VersionChainStats {
    /// Number of keys that currently retain exactly one version or record.
    pub one: usize,
    /// Number of keys with two through four versions or records.
    pub two_to_four: usize,
    /// Number of keys with five through sixteen versions or records.
    pub five_to_sixteen: usize,
    /// Number of keys with more than sixteen versions or records.
    pub more_than_sixteen: usize,
    /// Largest version or record chain retained for any one key.
    pub max_per_key: usize,
}

fn version_chain_stats(lengths: impl Iterator<Item = usize>) -> VersionChainStats {
    lengths.fold(VersionChainStats::default(), |mut stats, length| {
        stats.max_per_key = stats.max_per_key.max(length);
        match length {
            0 => {}
            1 => stats.one += 1,
            2..=4 => stats.two_to_four += 1,
            5..=16 => stats.five_to_sixteen += 1,
            _ => stats.more_than_sixteen += 1,
        }
        stats
    })
}

/// Diagnostic counters for the in-memory MVCC engine.
///
/// These values describe logical retained state. Computing the totals and
/// chain distributions walks the version maps, so callers should sample them
/// for diagnostics rather than on every transaction.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MvccStats {
    /// number of distinct row keys with at least one default value
    pub default_keys: usize,

    /// total number of default value version
    pub default_versions: usize,

    /// Distribution of retained default-value versions across keys.
    pub default_version_chains: VersionChainStats,

    /// number of unresolved locks
    pub locks: usize,

    /// number of unresolved locks
    pub write_keys: usize,

    /// total number of Put, Delete and Rollback write records.
    pub write_records: usize,

    /// Distribution of retained write records across keys.
    pub write_record_chains: VersionChainStats,
}

/// One bounded, ordered MVCC scan response.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MvccScanPage {
    /// Rows visible at the requested snapshot, ordered by encoded row key.
    pub rows: Vec<(Vec<u8>, Vec<u8>)>,

    /// Exclusive cursor for the next page, absent once the range is exhausted.
    pub resume_after: Option<Vec<u8>>,
}

/// One bounded, ordered scan response over unresolved transaction intents.
#[derive(Debug, Clone, PartialEq)]
pub struct IntentScanPage {
    /// Canonical row keys paired with the validated lock records they own.
    pub locks: Vec<(Vec<u8>, LockRecord)>,

    /// Whether another intent remains after the final returned key.
    pub has_more: bool,
}

/// Identifies the logical record family whose distinct row keys are scanned.
///
/// The family is a logical API value. It does not prescribe whether the
/// persistent implementation uses one ordered keyspace or separate trees.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MvccKeyFamily {
    /// Committed write records, which provide the row-key scan domain.
    Writes,
    /// Current transaction intents, including keys with no committed history.
    Locks,
}

/// Direction used to traverse one row's ordered write history.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MvccCursorDirection {
    /// Visit the oldest matching timestamp first.
    Forward,
    /// Visit the newest matching timestamp first.
    Reverse,
}

/// A bounded page of distinct row keys from one logical MVCC family.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MvccKeyPage {
    /// Row keys in canonical byte order.
    pub keys: Vec<Vec<u8>>,
    /// Whether the backend has another matching key after this page.
    pub has_more: bool,
}

/// A bounded page from one row's committed write history.
#[derive(Debug, Clone, PartialEq)]
pub struct MvccWritePage {
    /// Timestamp and validated logical write-record pairs in requested order.
    pub writes: Vec<(Timestamp, WriteRecord)>,
    /// Whether another matching write record remains in the requested range.
    pub has_more: bool,
}

/// One checked change to the logical MVCC record set.
#[derive(Debug, Clone, PartialEq)]
pub enum MvccRecordEdit {
    /// Store a row payload under its transaction start timestamp.
    PutDefault {
        /// Canonical encoded row key.
        key: Vec<u8>,
        /// Transaction start timestamp that owns the payload.
        start_ts: Timestamp,
        /// Canonical encoded row bytes.
        row: Vec<u8>,
    },
    /// Remove a row payload when an intent is rolled back.
    DeleteDefault {
        /// Canonical encoded row key.
        key: Vec<u8>,
        /// Transaction start timestamp whose payload is removed.
        start_ts: Timestamp,
    },
    /// Install or replace one validated transaction lock.
    PutLock {
        /// Canonical encoded row key.
        key: Vec<u8>,
        /// Transaction lock record.
        lock: LockRecord,
    },
    /// Remove the lock resolved by a committed or rolled-back intent.
    DeleteLock {
        /// Canonical encoded row key.
        key: Vec<u8>,
    },
    /// Store a committed write or rollback witness.
    PutWrite {
        /// Canonical encoded row key.
        key: Vec<u8>,
        /// Timestamp used to order this record in the write family.
        write_ts: Timestamp,
        /// Logical write record.
        write: WriteRecord,
    },
}

/// An MVCC-only batch prepared by the shared transaction rules.
///
/// This does not yet represent the complete tablet `CommandDelta`: primary
/// status, retry outcomes, processed Raft position, and other command-owned
/// state are added at Stage 4.3. It gives backends one all-or-nothing boundary
/// for the row/default, lock, and write records handled by the MVCC engine.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct MvccDelta {
    /// Ordered edits that become visible together when publication succeeds.
    pub edits: Vec<MvccRecordEdit>,
}

/// Read-only physical interface for one immutable MVCC generation.
///
/// Implementations expose logical records, not persistent byte encodings.
/// Cursor methods must enforce their row/record limits during traversal; they
/// must not collect an unbounded range and trim it afterward. Implementations
/// that can block on filesystem or cache-miss I/O belong behind the bounded
/// node storage service, never inline on an ownership reactor.
pub trait MvccReadGeneration {
    /// Look up one row payload by its logical family key.
    fn get_default(&self, key: &[u8], start_ts: Timestamp) -> Result<Option<Vec<u8>>>;

    /// Look up the current transaction intent for one row key.
    fn get_lock(&self, key: &[u8]) -> Result<Option<LockRecord>>;

    /// Look up one write record by row key and ordering timestamp.
    fn get_write(&self, key: &[u8], write_ts: Timestamp) -> Result<Option<WriteRecord>>;

    /// Traverse one row's write history through a bounded ordered cursor.
    fn write_page(
        &self,
        key: &[u8],
        lower: Bound<Timestamp>,
        upper: Bound<Timestamp>,
        resume_after: Option<Timestamp>,
        direction: MvccCursorDirection,
        max_records: usize,
    ) -> Result<MvccWritePage>;

    /// Traverse distinct row keys in a family through a bounded ordered cursor.
    fn key_page(
        &self,
        family: MvccKeyFamily,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        resume_after: Option<&[u8]>,
        max_keys: usize,
        reverse: bool,
    ) -> Result<MvccKeyPage>;

    /// Traverse lock records in canonical row-key order under row and byte caps.
    fn lock_page(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        resume_after: Option<&[u8]>,
        max_locks: usize,
        max_bytes: usize,
    ) -> Result<IntentScanPage>;

    /// Read the row version visible at `read_ts` using the shared MVCC rules.
    fn read(&self, key: &[u8], read_ts: Timestamp) -> Result<Option<Vec<u8>>> {
        validate_encoded_key_argument(key, "read key")?;
        read_visible_version(self, key, read_ts)
    }

    /// Return the lock that conflicts with a snapshot read, if any.
    fn intent_for_read(&self, key: &[u8], read_ts: Timestamp) -> Result<Option<LockRecord>> {
        intent_for_read(self, key, read_ts)
    }

    /// Scan unresolved intents in canonical key order using bounded cursors.
    fn scan_intent_page(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        resume_after: Option<&[u8]>,
        max_locks: usize,
    ) -> Result<IntentScanPage> {
        scan_intent_page(self, start, end, resume_after, max_locks)
    }

    /// Inspect the bounded intent page that conflicts with a snapshot read.
    fn scan_conflicting_intents(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        resume_after: Option<&[u8]>,
        read_ts: Timestamp,
        max_locks: usize,
        max_bytes: usize,
    ) -> Result<IntentScanPage> {
        scan_conflicting_intents(
            self,
            start,
            end,
            resume_after,
            read_ts,
            max_locks,
            max_bytes,
        )
    }

    /// Scan one bounded page of rows visible at `read_ts`.
    fn scan_page(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        resume_after: Option<&[u8]>,
        read_ts: Timestamp,
        max_rows: usize,
        max_bytes: usize,
    ) -> Result<MvccScanPage> {
        scan_page_from(
            self,
            start,
            end,
            resume_after,
            read_ts,
            max_rows,
            max_bytes,
            false,
        )
    }

    fn scan_page_reverse(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        read_ts: Timestamp,
        max_rows: usize,
        max_bytes: usize,
    ) -> Result<MvccScanPage> {
        scan_page_before(self, start, end, read_ts, max_rows, max_bytes)
    }

    /// Collect all visible rows by repeatedly using the bounded scan contract.
    fn scan(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        read_ts: Timestamp,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        Ok(self
            .scan_page(start, end, None, read_ts, usize::MAX, usize::MAX)?
            .rows)
    }

    /// Return the durable recovery boundary covered by this generation.
    fn recovery_frontier(&self) -> Result<Option<RecoveryFrontier>>;

    /// Export the legacy materialized snapshot image from this generation.
    ///
    /// This compatibility path is optional so a persistent backend is not
    /// required to decode and reserialize its complete immutable file set.
    /// Such a backend may return an explicit unsupported error until the
    /// file-based snapshot contract is introduced.
    fn export_snapshot(&self) -> Result<CapturedMvccState> {
        Err(Error::NotImplemented(
            "materialized MVCC snapshot export is not supported by this backend",
        ))
    }
}

/// Mutable physical backend consumed by the shared MVCC rules engine.
///
/// Its live read operations implement [`MvccReadGeneration`]. A pin returns
/// another read generation that stays stable while newer deltas are published.
pub trait MvccBackend: MvccReadGeneration {
    /// Immutable generation handle returned by [`Self::pin_generation`].
    type PinnedGeneration: MvccReadGeneration + Send + Sync + 'static;

    /// Publish all edits in one MVCC delta or leave the generation unchanged.
    fn publish_atomic(&mut self, delta: MvccDelta) -> Result<()>;

    /// Publish with retained proposal capacity, or use progress capacity when
    /// the entry arrives from a follower or recovery replay.
    fn publish_atomic_with_reservation(
        &mut self,
        delta: MvccDelta,
        reservation: Option<MemoryReservation>,
    ) -> Result<()> {
        if reservation.is_some() {
            return Err(Error::NotImplemented(
                "this MVCC backend cannot consume a retained memtable reservation",
            ));
        }
        self.publish_atomic(delta)
    }

    /// Determine whether a complete tablet command needs the current active
    /// MVCC generation frozen before its edits are applied. The tablet owner
    /// makes this decision because it owns the matching command metadata.
    fn command_generation_requires_freeze(
        &self,
        _delta: &MvccDelta,
        _metadata: &CommandGenerationMetadata,
    ) -> Result<bool> {
        Ok(false)
    }

    /// Publish MVCC edits together with the complete command metadata. The
    /// storage publication owner plans and performs any boundary rollover.
    fn publish_command_generation_with_reservation(
        &mut self,
        _delta: MvccDelta,
        _metadata: CommandGenerationMetadata,
        _reservation: Option<MemoryReservation>,
    ) -> Result<()> {
        Err(Error::NotImplemented(
            "complete tablet command-generation publication is not supported by this backend",
        ))
    }

    /// Attach complete metadata/frontier restored from a snapshot base.
    fn install_restored_command_metadata(
        &mut self,
        _metadata: CommandGenerationMetadata,
    ) -> Result<()> {
        Ok(())
    }

    fn poll_flushed(&mut self) -> Result<()> {
        Ok(())
    }

    fn flush_tables(&mut self) -> Result<()> {
        Err(Error::NotImplemented("this backend has no table files"))
    }

    fn absorb_tables(
        &mut self,
        _source: &Path,
        _checkpoint: &TableCheckpoint,
        _bounds: [&Vec<u8>; 3],
        _combine: &mut dyn FnMut(CommandGenerationMetadata) -> CommandGenerationMetadata,
    ) -> Result<CommandGenerationMetadata> {
        Err(Error::NotImplemented("this backend has no table files"))
    }

    fn table_bytes(&self) -> u64 {
        0
    }

    fn checkpoint_tables(
        &mut self,
        _target: &Path,
        _minimum_index: u64,
    ) -> Result<Option<TableCheckpoint>> {
        Ok(None)
    }

    /// Return current memtable pressure when this backend is budgeted.
    fn memtable_pressure(&self) -> Option<MemtablePressure> {
        None
    }

    /// Return the shared node budget when this backend is budgeted.
    fn node_memtable_budget(&self) -> Option<NodeMemtableBudget> {
        None
    }

    /// Pin a stable view for serving reads, snapshot export, and compaction.
    fn pin_generation(&self) -> Result<Self::PinnedGeneration>;

    /// Return logical state counters without exposing backend representation.
    fn stats(&self) -> MvccStats;

    /// Return identifier and timestamp maxima represented by stored records.
    fn allocator_high_water_marks(&self) -> (TxnId, Timestamp);
}

/// A stable physical generation with the shared logical MVCC read behavior.
///
/// Async readers retain this value for the duration of their read. A later
/// backend publication may expose a newer generation without changing the
/// records or recovery frontier observed through this view.
pub struct MvccReadView<G> {
    generation: G,
}

impl<G: MvccReadGeneration> MvccReadView<G> {
    fn new(generation: G) -> Self {
        Self { generation }
    }

    /// Read the row version visible at `read_ts` from this pinned generation.
    pub fn read(&self, key: &[u8], read_ts: Timestamp) -> Result<Option<Vec<u8>>> {
        self.generation.read(key, read_ts)
    }

    /// Return the lock that conflicts with a snapshot read, if any.
    pub fn intent_for_read(&self, key: &[u8], read_ts: Timestamp) -> Result<Option<LockRecord>> {
        self.generation.intent_for_read(key, read_ts)
    }

    /// Scan unresolved intents in canonical key order using an exclusive
    /// continuation key.
    pub fn scan_intent_page(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        resume_after: Option<&[u8]>,
        max_locks: usize,
    ) -> Result<IntentScanPage> {
        self.generation
            .scan_intent_page(start, end, resume_after, max_locks)
    }

    /// Inspect a bounded page of intents that conflict with a foreground
    /// snapshot read.
    pub fn scan_conflicting_intents(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        resume_after: Option<&[u8]>,
        read_ts: Timestamp,
        max_locks: usize,
        max_bytes: usize,
    ) -> Result<IntentScanPage> {
        self.generation.scan_conflicting_intents(
            start,
            end,
            resume_after,
            read_ts,
            max_locks,
            max_bytes,
        )
    }

    /// Scan one bounded page of rows visible at `read_ts`.
    pub fn scan_page(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        resume_after: Option<&[u8]>,
        read_ts: Timestamp,
        max_rows: usize,
        max_bytes: usize,
    ) -> Result<MvccScanPage> {
        self.generation
            .scan_page(start, end, resume_after, read_ts, max_rows, max_bytes)
    }

    /// Return all rows in the range from this generation.
    pub fn scan(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        read_ts: Timestamp,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        self.generation.scan(start, end, read_ts)
    }

    /// Return the recovery boundary covered by this same pinned generation.
    pub fn recovery_frontier(&self) -> Result<Option<RecoveryFrontier>> {
        self.generation.recovery_frontier()
    }

    /// Export checked snapshot state from this same pinned generation.
    pub fn capture_snapshot_state(&self) -> Result<CapturedMvccState> {
        self.generation.export_snapshot()
    }
}

/// Storage contract required by the transaction-aware tablet layer.
///
/// All keys passed to this trait must be complete canonical row-key encodings
/// produced by `ragnordb_storage::key::encode_row_key`.
pub trait MvccStorage {
    /// Pin the complete current MVCC generation for a coherent tablet-level
    /// read or snapshot. Reference backends may materialize an owned copy;
    /// persistent backends should return a lightweight immutable generation
    /// handle.
    fn pin_read_generation(&self) -> Result<Box<dyn MvccReadGeneration + Send + Sync>> {
        Err(Error::NotImplemented(
            "pinning a complete MVCC generation is not supported by this backend",
        ))
    }

    /// Read one physical Default record for complete command-delta validation.
    fn get_default_record(&self, _key: &[u8], _start_ts: Timestamp) -> Result<Option<Vec<u8>>> {
        Err(Error::NotImplemented(
            "physical default-record lookup is not supported by this backend",
        ))
    }

    /// Read one physical Lock record for complete command-delta validation.
    fn get_lock_record(&self, _key: &[u8]) -> Result<Option<LockRecord>> {
        Err(Error::NotImplemented(
            "physical lock-record lookup is not supported by this backend",
        ))
    }

    /// Read one physical Write record for complete command-delta validation.
    fn get_write_record(&self, _key: &[u8], _write_ts: Timestamp) -> Result<Option<WriteRecord>> {
        Err(Error::NotImplemented(
            "physical write-record lookup is not supported by this backend",
        ))
    }

    /// Read the row version visible at `read_ts`.
    fn read(&self, key: &[u8], read_ts: Timestamp) -> Result<Option<Vec<u8>>>;

    /// Return the lock that conflicts with a snapshot read, if any.
    ///
    /// This is a read-only inspection boundary for intent resolution. The
    /// caller must consult the authoritative transaction status and submit a
    /// replicated resolve command; it must not mutate the backend directly
    /// from this inspection method.
    fn intent_for_read(&self, _key: &[u8], _read_ts: Timestamp) -> Result<Option<LockRecord>> {
        Err(Error::NotImplemented(
            "intent inspection is not supported by this MVCC backend",
        ))
    }

    /// Scan unresolved intents in canonical key order using an exclusive
    /// continuation key.
    ///
    /// The cleaner uses this read-only boundary to bound work per background
    /// pass. It must never infer expiry from the local lock age; the caller
    /// still has to consult the authoritative transaction-status record before
    /// dispatching a replicated resolution command.
    fn scan_intent_page(
        &self,
        _start: Option<&[u8]>,
        _end: Option<&[u8]>,
        _resume_after: Option<&[u8]>,
        _max_locks: usize,
    ) -> Result<IntentScanPage> {
        Err(Error::NotImplemented(
            "intent scanning is not supported by this MVCC backend",
        ))
    }

    /// Inspect a bounded page of intents that conflict with a foreground
    /// snapshot read. The tablet owner invokes this before returning visible
    /// scan rows so lock-only inserts and old committed values cannot hide a
    /// read-conflicting intent.
    fn scan_conflicting_intents(
        &self,
        _start: Option<&[u8]>,
        _end: Option<&[u8]>,
        _resume_after: Option<&[u8]>,
        _read_ts: Timestamp,
        _max_locks: usize,
        _max_bytes: usize,
    ) -> Result<IntentScanPage> {
        Err(Error::NotImplemented(
            "foreground scan intent inspection is not supported by this MVCC backend",
        ))
    }

    /// Scan the half-open encoded-key range `[start, end)` at `read_ts`.
    ///
    /// Returned rows must be ordered by canonical encoded row key.
    fn scan(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        read_ts: Timestamp,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>>;

    /// Scan one bounded page using an exclusive continuation key.
    ///
    /// `max_bytes` counts encoded key bytes plus encoded row bytes. This method
    /// is required so a physical backend must enforce the page bound while
    /// traversing its ordered storage; a collecting `scan` fallback would let
    /// an LSM cache miss materialize an unbounded range on the owner path.
    fn scan_page(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        resume_after: Option<&[u8]>,
        read_ts: Timestamp,
        max_rows: usize,
        max_bytes: usize,
    ) -> Result<MvccScanPage>;

    fn scan_page_reverse(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        read_ts: Timestamp,
        max_rows: usize,
        max_bytes: usize,
    ) -> Result<MvccScanPage>;

    /// Atomically install one distributed transaction intent.
    ///
    /// An exact replay is idempotent. A conflicting lock, a newer committed write,
    /// or an existing rollback marker rejects the prewrite without changing either
    /// the default-value or lock map.
    ///
    /// Backends that have not implemented distributed intents fail explicitly.
    fn prewrite(
        &mut self,
        _txn_id: TxnId,
        _start_ts: Timestamp,
        _key: &[u8],
        _mutation: &Mutation,
        _primary_key: &[u8],
        _ttl_ms: u64,
    ) -> Result<()> {
        Err(Error::NotImplemented(
            "distributed prewrite is not supported by this MVCC backend",
        ))
    }

    /// Atomically install every intent owned by one tablet participant.
    fn prewrite_batch(
        &mut self,
        _txn_id: TxnId,
        _start_ts: Timestamp,
        _mutations: &BTreeMap<Vec<u8>, Mutation>,
        _primary_key: &[u8],
        _ttl_ms: u64,
    ) -> Result<()> {
        Err(Error::NotImplemented(
            "distributed prewrite batches are not supported by this MVCC backend",
        ))
    }

    /// Prepare a distributed prewrite without publishing any MVCC record.
    /// Replicated apply combines this with status, retry, and Raft metadata.
    fn prepare_prewrite_batch(
        &self,
        _txn_id: TxnId,
        _start_ts: Timestamp,
        _mutations: &BTreeMap<Vec<u8>, Mutation>,
        _primary_key: &[u8],
        _ttl_ms: u64,
    ) -> Result<MvccDelta> {
        Err(Error::NotImplemented(
            "side-effect-free distributed prewrite preparation is not supported by this MVCC backend",
        ))
    }

    /// Prepare an atomic single-shard commit without publishing its records.
    fn prepare_commit_batch(
        &self,
        _txn_id: TxnId,
        _start_ts: Timestamp,
        _commit_ts: Timestamp,
        _mutations: &BTreeMap<Vec<u8>, Mutation>,
    ) -> Result<MvccDelta> {
        Err(Error::NotImplemented(
            "side-effect-free commit preparation is not supported by this MVCC backend",
        ))
    }

    /// Prepare an atomic intent commit without removing any live intent.
    fn prepare_commit_intents_batch(
        &self,
        _txn_id: TxnId,
        _start_ts: Timestamp,
        _commit_ts: Timestamp,
        _keys: &BTreeSet<Vec<u8>>,
    ) -> Result<MvccDelta> {
        Err(Error::NotImplemented(
            "side-effect-free intent commit preparation is not supported by this MVCC backend",
        ))
    }

    /// Prepare rollback witnesses and intent cleanup without publishing them.
    fn prepare_rollback_intents_batch(
        &self,
        _txn_id: TxnId,
        _start_ts: Timestamp,
        _keys: &BTreeSet<Vec<u8>>,
    ) -> Result<MvccDelta> {
        Err(Error::NotImplemented(
            "side-effect-free intent rollback preparation is not supported by this MVCC backend",
        ))
    }

    /// Prepare against the base generation plus earlier edits staged by the
    /// same Raft entry. Implementations that cannot provide a sparse overlay
    /// must fail explicitly instead of validating against stale base state.
    fn prepare_prewrite_batch_with_overlay(
        &self,
        staged: &MvccDelta,
        txn_id: TxnId,
        start_ts: Timestamp,
        mutations: &BTreeMap<Vec<u8>, Mutation>,
        primary_key: &[u8],
        ttl_ms: u64,
    ) -> Result<MvccDelta> {
        if staged.edits.is_empty() {
            self.prepare_prewrite_batch(txn_id, start_ts, mutations, primary_key, ttl_ms)
        } else {
            Err(Error::NotImplemented(
                "MVCC backend does not support sparse command-batch overlays",
            ))
        }
    }

    /// Prepare a single-shard commit against the private effects of earlier
    /// subcommands in the same committed Raft entry.
    fn prepare_commit_batch_with_overlay(
        &self,
        staged: &MvccDelta,
        txn_id: TxnId,
        start_ts: Timestamp,
        commit_ts: Timestamp,
        mutations: &BTreeMap<Vec<u8>, Mutation>,
    ) -> Result<MvccDelta> {
        if staged.edits.is_empty() {
            self.prepare_commit_batch(txn_id, start_ts, commit_ts, mutations)
        } else {
            Err(Error::NotImplemented(
                "MVCC backend does not support sparse command-batch overlays",
            ))
        }
    }

    /// Prepare intent commit using locks, defaults, and writes staged by prior
    /// commands in this Raft entry.
    fn prepare_commit_intents_batch_with_overlay(
        &self,
        staged: &MvccDelta,
        txn_id: TxnId,
        start_ts: Timestamp,
        commit_ts: Timestamp,
        keys: &BTreeSet<Vec<u8>>,
    ) -> Result<MvccDelta> {
        if staged.edits.is_empty() {
            self.prepare_commit_intents_batch(txn_id, start_ts, commit_ts, keys)
        } else {
            Err(Error::NotImplemented(
                "MVCC backend does not support sparse command-batch overlays",
            ))
        }
    }

    /// Prepare rollback against the staged view, preserving sequential batch
    /// semantics without exposing intermediate edits.
    fn prepare_rollback_intents_batch_with_overlay(
        &self,
        staged: &MvccDelta,
        txn_id: TxnId,
        start_ts: Timestamp,
        keys: &BTreeSet<Vec<u8>>,
    ) -> Result<MvccDelta> {
        if staged.edits.is_empty() {
            self.prepare_rollback_intents_batch(txn_id, start_ts, keys)
        } else {
            Err(Error::NotImplemented(
                "MVCC backend does not support sparse command-batch overlays",
            ))
        }
    }

    /// Publish one already prepared MVCC delta. Tablet command application
    /// uses this only after complete-delta validation succeeds.
    fn publish_mvcc_delta(&mut self, _delta: MvccDelta) -> Result<()> {
        Err(Error::NotImplemented(
            "prepared MVCC delta publication is not supported by this backend",
        ))
    }

    /// Publish using capacity retained before local Raft admission. Followers
    /// and recovery pass no reservation and reserve from committed-progress
    /// capacity at apply time.
    fn publish_mvcc_delta_with_reservation(
        &mut self,
        delta: MvccDelta,
        reservation: Option<MemoryReservation>,
    ) -> Result<()> {
        if reservation.is_some() {
            return Err(Error::NotImplemented(
                "this MVCC backend cannot consume a retained memtable reservation",
            ));
        }
        self.publish_mvcc_delta(delta)
    }

    /// Ask the tablet owner whether applying this command requires freezing
    /// the currently active MVCC generation.
    fn command_generation_requires_freeze(
        &self,
        _delta: &MvccDelta,
        _metadata: &CommandGenerationMetadata,
    ) -> Result<bool> {
        Err(Error::NotImplemented(
            "complete tablet generation rollover planning is not supported by this backend",
        ))
    }

    /// Publish one complete command generation, including any rollover.
    fn publish_command_generation_with_reservation(
        &mut self,
        _delta: MvccDelta,
        _metadata: CommandGenerationMetadata,
        _reservation: Option<MemoryReservation>,
    ) -> Result<()> {
        Err(Error::NotImplemented(
            "complete tablet command-generation publication is not supported by this backend",
        ))
    }

    /// Attach complete metadata/frontier restored from a snapshot base.
    fn install_restored_command_metadata(
        &mut self,
        _metadata: CommandGenerationMetadata,
    ) -> Result<()> {
        Ok(())
    }

    fn poll_flushed(&mut self) -> Result<()> {
        Ok(())
    }

    fn flush_tables(&mut self) -> Result<()> {
        Err(Error::NotImplemented("this backend has no table files"))
    }

    fn absorb_tables(
        &mut self,
        _source: &Path,
        _checkpoint: &TableCheckpoint,
        _bounds: [&Vec<u8>; 3],
        _combine: &mut dyn FnMut(CommandGenerationMetadata) -> CommandGenerationMetadata,
    ) -> Result<CommandGenerationMetadata> {
        Err(Error::NotImplemented("this backend has no table files"))
    }

    fn table_bytes(&self) -> u64 {
        0
    }

    fn checkpoint_tables(
        &mut self,
        _target: &Path,
        _minimum_index: u64,
    ) -> Result<Option<TableCheckpoint>> {
        Ok(None)
    }

    /// Current managed-memory pressure for the tablet, if memtable-backed.
    fn memtable_pressure(&self) -> Option<MemtablePressure> {
        None
    }

    /// Shared node budget for this storage, if memtable-backed.
    fn node_memtable_budget(&self) -> Option<NodeMemtableBudget> {
        None
    }

    /// commit one previously installed distributed transaction intent
    ///
    /// an exact replay succeeds without creating a second write version. A
    /// missing, conflicting, or rolled-back intent fails without mutation
    fn commit_intent(
        &mut self,
        _txn_id: TxnId,
        _start_ts: Timestamp,
        _commit_ts: Timestamp,
        _key: &[u8],
    ) -> Result<()> {
        Err(Error::NotImplemented(
            "distributed intent commit is not supported by this MVCC backend",
        ))
    }

    /// Atomically commit all participant intents or leave all keys unchanged.
    fn commit_intents_batch(
        &mut self,
        _txn_id: TxnId,
        _start_ts: Timestamp,
        _commit_ts: Timestamp,
        _keys: &BTreeSet<Vec<u8>>,
    ) -> Result<()> {
        Err(Error::NotImplemented(
            "distributed intent commit batches are not supported by this MVCC backend",
        ))
    }

    /// roll back one distributed transaction intent and persist its tombstone
    ///
    /// the rollback marker prevents a delayed prewrite or commit from
    /// resurrecting an aborted transaction. Exact replays are idempotent
    fn rollback_intent(&mut self, _txn_id: TxnId, _start_ts: Timestamp, _key: &[u8]) -> Result<()> {
        Err(Error::NotImplemented(
            "distributed intent rollback is not supported by this MVCC backend",
        ))
    }

    /// Atomically roll back all participant intents or leave all keys unchanged.
    fn rollback_intents_batch(
        &mut self,
        _txn_id: TxnId,
        _start_ts: Timestamp,
        _keys: &BTreeSet<Vec<u8>>,
    ) -> Result<()> {
        Err(Error::NotImplemented(
            "distributed intent rollback batches are not supported by this MVCC backend",
        ))
    }

    /// Atomically validate and commit a transaction's complete mutation set.
    ///
    /// No mutation may be applied when validation of any key fails.
    fn commit_batch(
        &mut self,
        txn_id: TxnId,
        start_ts: Timestamp,
        commit_ts: Timestamp,
        mutations: &BTreeMap<Vec<u8>, Mutation>,
    ) -> Result<usize>;

    /// validate a transactions complete mutatin set without changing MVCC state
    ///
    /// this boundary intentionally does not accept a commit timestamp. conflict
    /// validation must finish before the durable commit coordinator allocates
    /// the final visibility timestamp and appends the transction to WAL
    ///
    /// an empty mutation set is valid at this generic storage boundary
    /// the tablet or commit coordinator rejects empty write commits while
    /// handling read only transaction without entering the durable write path
    fn validate_commit_batch(
        &self,
        txn_id: TxnId,
        start_ts: Timestamp,
        mutations: &BTreeMap<Vec<u8>, Mutation>,
    ) -> Result<()>;

    /// Return current diagnostic counters.
    fn stats(&self) -> MvccStats;
}

/// Nonblocking ownership boundary consumed by a future flush worker.
pub trait ImmutableMemtableSink: Send + Sync + fmt::Debug {
    /// Queue a complete immutable generation without waiting for worker progress.
    fn try_submit(
        &self,
        generation: Arc<ImmutableMemtableGeneration>,
    ) -> std::result::Result<(), FlushHandoffError>;
}

/// A bounded sink refused a generation without taking ownership.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FlushHandoffError {
    /// The handoff queue currently has no free slot.
    Full,
    /// The sink is shutting down and will not accept more generations.
    Closed,
    /// The sink rejected the generation for another explicit reason.
    Rejected(String),
}

impl fmt::Display for FlushHandoffError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Full => formatter.write_str("immutable flush handoff queue is full"),
            Self::Closed => formatter.write_str("immutable flush handoff queue is closed"),
            Self::Rejected(reason) => formatter.write_str(reason),
        }
    }
}

impl std::error::Error for FlushHandoffError {}

/// Shared MVCC rules parameterized by a physical record backend.
///
/// Mutation methods require exclusive access. A tablet owner or bounded
/// storage worker must serialize mutable access to one engine instance.
#[derive(Debug, Clone, Default)]
pub struct MvccEngine<B = InMemoryMvccBackend> {
    backend: B,
}

/// Simple in-memory MVCC reference engine retained for differential comparisons.
pub type InMemoryMvcc = MvccEngine<InMemoryMvccBackend>;

/// Production transitional memtable engine used by replicated tablets.
pub type MemtableMvcc = MvccEngine<MemtableMvccBackend>;

/// MVCC state reconstructed from one validated snapshot table
///
/// the observed maxima are compared with the snapshot's declared allocator
/// high-water marks before recovery may publish the restored state
pub(crate) struct RestoredMvccState {
    pub(crate) storage: InMemoryMvcc,
    pub(crate) max_transaction_id: TxnId,
    pub(crate) max_timestamp: Timestamp,
}

#[cfg(test)]
mod tests;
