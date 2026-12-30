//! This file contains all the IDs which other crate uses throughout the codebase
//! every ID type implements:
//!  to_proto(&self) -> proto::ids::{Type}
//!  from_proto(proto) -> Self
//!
//! The proto field is always a single uint64 { id: self.0 },
//! except for RequestId (client_id as 16 bytes + sequence as u64)
//! and RowKey (table_id_bytes + primary_key_bytes).

use crate::proto::ids;
use serde::{Deserialize, Serialize};

/// Identifies one physical server/storage identity in the database cluster.
///
/// Node IDs remain stable for the lifetime of a server's storage identity.
/// They are used for transport routing and node-level metadata, but never
/// directly as Raft voter identities.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct NodeId(pub u64);

impl NodeId {
    pub fn to_proto(&self) -> ids::NodeId {
        ids::NodeId { id: self.0 }
    }

    pub fn from_proto(proto: ids::NodeId) -> Self {
        NodeId(proto.id)
    }
}

/// Identifies one lifetime of one replica within one Raft group.
///
/// A replica ID is distinct from the physical [`NodeId`] hosting the replica.
/// Moving or replacing a replica allocates a new replica ID, even when the
/// physical node remains unchanged. Removed replica IDs are never reused.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct ReplicaId(pub u64);

impl ReplicaId {
    pub fn to_proto(&self) -> ids::ReplicaId {
        ids::ReplicaId { id: self.0 }
    }

    pub fn from_proto(proto: ids::ReplicaId) -> Self {
        Self(proto.id)
    }

    /// Converts the database identity into the Raft core's strong identity.
    ///
    /// Validation remains explicit because protobuf scalar fields default to
    /// zero when absent or malformed.
    pub fn to_raft(self) -> Result<raft::types::ReplicaId, &'static str> {
        raft::types::ReplicaId::new(self.0).ok_or("replica ID must be non-zero")
    }

    pub fn from_raft(replica_id: raft::types::ReplicaId) -> Self {
        Self(replica_id.get())
    }
}

/// This Identifies a single tablet (shard) within in the cluster
///
/// Each tablet is owned by exactly one raft group and holds
/// a partition of a table's key space.
/// Tablet IDs are assigned by the metadata of the raft group during the table creation (CREATE TABLE)
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct TabletId(pub u64);

impl TabletId {
    pub fn to_proto(&self) -> ids::TabletId {
        ids::TabletId { id: self.0 }
    }

    pub fn from_proto(proto: ids::TabletId) -> Self {
        TabletId(proto.id)
    }
}

/// This identifies a logical SQL table across the cluster
///
/// Table IDs are assigned once by the metadata Raft group
/// and are never reused after that, even after Dropping the Table
/// they form the first component of every internal key path (/table/{table_id}/...)
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct TableId(pub u64);

impl TableId {
    pub fn to_proto(&self) -> ids::TableId {
        ids::TableId { id: self.0 }
    }

    pub fn from_proto(proto: ids::TableId) -> Self {
        TableId(proto.id)
    }
}

/// this is the stable identifier for one column within a table schema
///
/// Column Ids are assinged when a table is created and are never reused within
/// that table. A column Id is distint from its ordinal: the Id remain stable
/// across the schema versions, while the ordinal identifies its position in the
/// encoded row representation
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct ColumnId(pub u64);

impl ColumnId {
    pub fn to_proto(&self) -> ids::ColumnId {
        ids::ColumnId { id: self.0 }
    }

    pub fn from_proto(proto: ids::ColumnId) -> Self {
        Self(proto.id)
    }
}

/// This identifies a distributed transaction globally.
///
/// Assigned by the timestamp oracle (also called metadata Raft group) during the start/begining of a transaction
/// this is used in lock records, write records and transaction status records
/// to associate intents with their corresponding owning transaction
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct TxnId(pub u64);

impl TxnId {
    pub fn to_proto(&self) -> ids::TxnId {
        ids::TxnId { id: self.0 }
    }

    pub fn from_proto(proto: ids::TxnId) -> Self {
        TxnId(proto.id)
    }
}

/// A hybrid-monotonic timestamp for MVCC ordering
///
/// Timestamps are allocated from the timestamp oracle in the
/// metadata raft group. They satisfy:
///   start_ts < commit_ts for every committed transaction
///   timestamps are monotonic and never reused
///
/// Used in:
///   - MVCC version keys (default/{user_key}/{start_ts})
///   - Write records (write/{user_key}/{commit_ts})
///   - Snapshot reads (read at start_ts)
#[derive(
    Default, Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
pub struct Timestamp(pub u64);

impl Timestamp {
    pub fn to_proto(&self) -> ids::Timestamp {
        ids::Timestamp { id: self.0 }
    }

    pub fn from_proto(proto: ids::Timestamp) -> Self {
        Timestamp(proto.id)
    }
}

/// This identifies a single Raft consensus group.
///
/// Every tablet has its own Raft group. also there is only one
/// metadata raft group
/// RaftgroupID binds together :
///   - A-WAL records (each record stores group_id)
///   - Raft log stores (per-group index→LSN maps)
///   - Inter-node transport demux
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct RaftGroupId(pub u64);
impl RaftGroupId {
    pub fn to_proto(&self) -> ids::RaftGroupId {
        ids::RaftGroupId { id: self.0 }
    }
    pub fn from_proto(proto: ids::RaftGroupId) -> Self {
        RaftGroupId(proto.id)
    }
}

/// This identifies a singe row by its table and primary key encoded in it
///
/// Rowkey is the internal representation of a SQL row's location:
///   /table/{table_id}/pk/{encoded_primary_key}
///
/// still it is not the full MVCC internal key - it does not include
/// timestamp or column family. Those will be added by the tablet layer
/// when constructing default/lock/write keys
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct RowKey {
    pub table_id: TableId,
    pub primary_key_bytes: Vec<u8>,
}
impl RowKey {
    pub fn to_proto(&self) -> crate::proto::row::RowKey {
        crate::proto::row::RowKey {
            table_id_bytes: self.table_id.0.to_le_bytes().to_vec(),
            primary_key_bytes: self.primary_key_bytes.clone(),
        }
    }
    pub fn from_proto(proto: crate::proto::row::RowKey) -> Result<Self, &'static str> {
        if proto.table_id_bytes.len() != 8 {
            return Err("invalid table_id_bytes length");
        }
        let table_id = u64::from_le_bytes(
            proto
                .table_id_bytes
                .try_into()
                .map_err(|_| "invalid table_id_bytes")?,
        );
        Ok(RowKey {
            table_id: TableId(table_id),
            primary_key_bytes: proto.primary_key_bytes,
        })
    }
}

/// This helps in uniquely identifing a client request for idempotent retry
///
/// When a client retries after a timeout, the same RequestId ensures
/// that the tablet state machine does not apply the command twice or even
/// multiple times
/// the state machine caches (client_id, last_sequence) and compares
/// incoming requests against it
///
/// client_id: 128-bit unique client identifier (e.g., UUID v4).
/// sequence:  monotonically increasing per-client counter.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RequestId {
    pub client_id: u128,
    pub sequence: u64,
    pub raft_group_id: RaftGroupId,
}
impl RequestId {
    pub fn to_proto(&self) -> ids::RequestId {
        ids::RequestId {
            client_id: self.client_id.to_le_bytes().to_vec(),
            sequence: self.sequence,
            raft_group_id: Some(self.raft_group_id.to_proto()),
        }
    }
    pub fn from_proto(proto: ids::RequestId) -> Result<Self, &'static str> {
        if proto.client_id.len() != 16 {
            return Err("invalid client_id length");
        }
        let client_id = u128::from_le_bytes(
            proto
                .client_id
                .try_into()
                .map_err(|_| "invalid client_id")?,
        );
        Ok(RequestId {
            client_id,
            sequence: proto.sequence,
            raft_group_id: RaftGroupId::from_proto(
                proto.raft_group_id.ok_or("missing raft_group_id")?,
            ),
        })
    }
}

/// Protocol V2 request identity that is independent of any one Raft group.
///
/// `session_epoch` fences a client restart and `request_sequence` identifies
/// one request within that session. A retry must preserve all three values.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct ClientRequestId {
    pub client_id: u128,
    pub session_epoch: u64,
    pub request_sequence: u64,
}

impl ClientRequestId {
    pub fn validate(self) -> Result<(), &'static str> {
        if self.client_id == 0 {
            return Err("client ID must be non-zero");
        }
        if self.session_epoch == 0 {
            return Err("client session epoch must be non-zero");
        }
        if self.request_sequence == 0 {
            return Err("client request sequence must be non-zero");
        }
        Ok(())
    }

    pub fn to_proto(self) -> ids::ClientRequestId {
        ids::ClientRequestId {
            client_id: self.client_id.to_le_bytes().to_vec(),
            session_epoch: self.session_epoch,
            request_sequence: self.request_sequence,
        }
    }

    pub fn from_proto(proto: ids::ClientRequestId) -> Result<Self, &'static str> {
        if proto.client_id.len() != 16 {
            return Err("invalid client_id length");
        }
        let identity = Self {
            client_id: u128::from_le_bytes(
                proto
                    .client_id
                    .try_into()
                    .map_err(|_| "invalid client_id")?,
            ),
            session_epoch: proto.session_epoch,
            request_sequence: proto.request_sequence,
        };
        identity.validate()?;
        Ok(identity)
    }
}

/// Stable semantic kind carried by a logical command identity.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[repr(u8)]
pub enum CommandKind {
    Read = 1,
    Prewrite = 2,
    Commit = 3,
    Rollback = 4,
    ResolveIntent = 5,
    SingleShardCommit = 6,
    Catalog = 7,
    Noop = 8,
}

impl CommandKind {
    pub fn to_proto(self) -> ids::CommandKind {
        match self {
            Self::Read => ids::CommandKind::Read,
            Self::Prewrite => ids::CommandKind::Prewrite,
            Self::Commit => ids::CommandKind::Commit,
            Self::Rollback => ids::CommandKind::Rollback,
            Self::ResolveIntent => ids::CommandKind::ResolveIntent,
            Self::SingleShardCommit => ids::CommandKind::SingleShardCommit,
            Self::Catalog => ids::CommandKind::Catalog,
            Self::Noop => ids::CommandKind::Noop,
        }
    }

    pub fn from_proto(kind: ids::CommandKind) -> Result<Self, &'static str> {
        match kind {
            ids::CommandKind::Read => Ok(Self::Read),
            ids::CommandKind::Prewrite => Ok(Self::Prewrite),
            ids::CommandKind::Commit => Ok(Self::Commit),
            ids::CommandKind::Rollback => Ok(Self::Rollback),
            ids::CommandKind::ResolveIntent => Ok(Self::ResolveIntent),
            ids::CommandKind::SingleShardCommit => Ok(Self::SingleShardCommit),
            ids::CommandKind::Catalog => Ok(Self::Catalog),
            ids::CommandKind::Noop => Ok(Self::Noop),
            ids::CommandKind::Unspecified => Err("command kind is unspecified"),
        }
    }
}

/// Protocol V2 identity for one logical command, independent of routing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct LogicalCommandId {
    pub client_request_id: ClientRequestId,
    pub command_ordinal: u32,
    pub kind: CommandKind,
}

const TRANSACTION_SESSION_EPOCH: u64 = u64::MAX;

impl LogicalCommandId {
    pub fn for_transaction(
        txn_id: TxnId,
        low: u64,
        request_sequence: u64,
        kind: CommandKind,
    ) -> Self {
        Self {
            client_request_id: ClientRequestId {
                client_id: u128::from(txn_id.0) << 64 | u128::from(low.max(1)),
                session_epoch: TRANSACTION_SESSION_EPOCH,
                request_sequence: request_sequence.max(1),
            },
            command_ordinal: 1,
            kind,
        }
    }

    pub fn first_of_transaction(txn_id: u64) -> Self {
        Self {
            client_request_id: ClientRequestId {
                client_id: u128::from(txn_id) << 64,
                session_epoch: 0,
                request_sequence: 0,
            },
            command_ordinal: 0,
            kind: CommandKind::Read,
        }
    }

    pub fn transaction_id(&self) -> Option<TxnId> {
        let txn_id = (self.client_request_id.client_id >> 64) as u64;
        (self.client_request_id.session_epoch == TRANSACTION_SESSION_EPOCH && txn_id != 0)
            .then_some(TxnId(txn_id))
    }

    pub fn validate(self) -> Result<(), &'static str> {
        self.client_request_id.validate()?;
        if self.command_ordinal == 0 {
            return Err("logical command ordinal must be non-zero");
        }
        Ok(())
    }

    pub fn to_proto(self) -> ids::LogicalCommandId {
        ids::LogicalCommandId {
            client_request_id: Some(self.client_request_id.to_proto()),
            command_ordinal: self.command_ordinal,
            kind: self.kind.to_proto() as i32,
        }
    }

    pub fn from_proto(proto: ids::LogicalCommandId) -> Result<Self, &'static str> {
        let identity = Self {
            client_request_id: ClientRequestId::from_proto(
                proto
                    .client_request_id
                    .ok_or("missing logical command client request ID")?,
            )?,
            command_ordinal: proto.command_ordinal,
            kind: CommandKind::from_proto(
                ids::CommandKind::try_from(proto.kind).map_err(|_| "invalid command kind")?,
            )?,
        };
        identity.validate()?;
        Ok(identity)
    }
}

/// distributed transaction phase used to derive a stable participant request
///
/// each phase receives an independent request namespace. Recovery and a new
/// coordinator can therefore reproduce the same request ID without sharing
/// volatile client sequence state
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum ParticipantCommandPhase {
    Prewrite = 1,
    Commit = 2,
    Rollback = 3,
    ResolveIntent = 4,
    SingleShardCommit = 5,
}

impl ParticipantCommandPhase {
    pub const fn command_kind(self) -> CommandKind {
        match self {
            Self::Prewrite => CommandKind::Prewrite,
            Self::Commit => CommandKind::Commit,
            Self::Rollback => CommandKind::Rollback,
            Self::ResolveIntent => CommandKind::ResolveIntent,
            Self::SingleShardCommit => CommandKind::SingleShardCommit,
        }
    }
}

/// Derive a topology-independent logical command identity for one transaction
/// mutation. The current tablet and Raft group are deliberately absent from
/// this hash; they are transport routing inputs and may change after a split,
/// merge, replica move, or leader failover.
pub fn participant_logical_command_id(
    txn_id: TxnId,
    phase: ParticipantCommandPhase,
    logical_mutation_id: &[u8],
) -> Result<LogicalCommandId, &'static str> {
    if txn_id.0 == 0 {
        return Err("participant command transaction ID must be non-zero");
    }
    if logical_mutation_id.is_empty() {
        return Err("participant command logical mutation ID must be non-empty");
    }

    const DOMAIN: &[u8] = b"ragnordb/participant-logical-command/v1";

    let mut hasher = blake3::Hasher::new();
    hasher.update(DOMAIN);
    hasher.update(&txn_id.0.to_be_bytes());
    hasher.update(&[phase as u8]);
    hasher.update(&(logical_mutation_id.len() as u64).to_be_bytes());
    hasher.update(logical_mutation_id);
    let digest = hasher.finalize();
    let bytes = digest.as_bytes();

    let word =
        |at: usize| u64::from_be_bytes(bytes[at..at + 8].try_into().expect("digest is 32 bytes"));
    let identity =
        LogicalCommandId::for_transaction(txn_id, word(0), word(8), phase.command_kind());
    identity.validate()?;
    Ok(identity)
}

/// Convert a stable logical command identity into the group-qualified request
/// identity required by the current transport destination.
pub fn request_id_for_logical_command(
    logical_command_id: LogicalCommandId,
    raft_group_id: RaftGroupId,
) -> Result<RequestId, &'static str> {
    logical_command_id.validate()?;
    if raft_group_id.0 == 0 {
        return Err("participant request Raft group ID must be non-zero");
    }

    Ok(RequestId {
        client_id: logical_command_id.client_request_id.client_id,
        sequence: logical_command_id.client_request_id.request_sequence,
        raft_group_id,
    })
}

/// derive the request identity for one distributed transaction participant
///
/// The fixed, versioned byte layout makes the result independent of platform
/// endianness and process-local hash implementations. Sequence one is used
/// because the phase is already part of the derived client namespace.
pub fn participant_request_id(
    txn_id: TxnId,
    phase: ParticipantCommandPhase,
    participant_tablet_id: TabletId,
    raft_group_id: RaftGroupId,
) -> Result<RequestId, &'static str> {
    if txn_id.0 == 0 {
        return Err("participant request transaction ID must be non-zero");
    }

    if participant_tablet_id.0 == 0 {
        return Err("participant request tablet ID must be non-zero");
    }

    if raft_group_id.0 == 0 {
        return Err("participant request Raft group ID must be non-zero");
    }

    const DOMAIN: &[u8] = b"ragnordb/participant-request/v1";

    let mut hasher = blake3::Hasher::new();
    hasher.update(DOMAIN);
    hasher.update(&txn_id.0.to_be_bytes());
    hasher.update(&[phase as u8]);
    hasher.update(&raft_group_id.0.to_be_bytes());
    hasher.update(&participant_tablet_id.0.to_be_bytes());
    let digest = hasher.finalize();
    let mut client_bytes = [0_u8; 16];
    client_bytes.copy_from_slice(&digest.as_bytes()[..16]);
    let client_id = u128::from_be_bytes(client_bytes);

    Ok(RequestId {
        client_id,
        sequence: 1,
        raft_group_id,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn node_id_roundtrip() {
        let id = NodeId(42);
        let decoded = NodeId::from_proto(id.to_proto());

        assert_eq!(id, decoded);
    }

    #[test]
    fn tablet_id_roundtrip() {
        let id = TabletId(99);
        let decoded = TabletId::from_proto(id.to_proto());

        assert_eq!(id, decoded);
    }

    #[test]
    fn raft_group_id_roundtrip() {
        let id = RaftGroupId(7);
        let decoded = RaftGroupId::from_proto(id.to_proto());

        assert_eq!(id, decoded);
    }

    #[test]
    fn request_id_roundtrip() {
        let id = RequestId {
            client_id: u128::MAX,
            sequence: 12345,
            raft_group_id: RaftGroupId(7),
        };

        let decoded = RequestId::from_proto(id.to_proto()).unwrap();

        assert_eq!(id, decoded);
    }

    #[test]
    fn request_id_invalid_client_id_length() {
        let proto = crate::proto::ids::RequestId {
            client_id: vec![1, 2, 3],
            sequence: 0,
            raft_group_id: Some(RaftGroupId(7).to_proto()),
        };

        assert!(RequestId::from_proto(proto).is_err());
    }

    #[test]
    fn logical_command_id_roundtrip_preserves_session_and_kind() {
        let identity = LogicalCommandId {
            client_request_id: ClientRequestId {
                client_id: 77,
                session_epoch: 4,
                request_sequence: 9,
            },
            command_ordinal: 2,
            kind: CommandKind::SingleShardCommit,
        };

        assert_eq!(
            LogicalCommandId::from_proto(identity.to_proto()).unwrap(),
            identity
        );
    }

    #[test]
    fn logical_command_id_rejects_zero_session_and_ordinal() {
        let zero_session = ClientRequestId {
            client_id: 1,
            session_epoch: 0,
            request_sequence: 1,
        };
        assert!(zero_session.validate().is_err());

        let zero_ordinal = LogicalCommandId {
            client_request_id: ClientRequestId {
                client_id: 1,
                session_epoch: 1,
                request_sequence: 1,
            },
            command_ordinal: 0,
            kind: CommandKind::Noop,
        };
        assert!(zero_ordinal.validate().is_err());
    }

    #[test]
    fn row_key_roundtrip() {
        let key = RowKey {
            table_id: TableId(5),
            primary_key_bytes: vec![0, 0, 0, 1],
        };

        let decoded = RowKey::from_proto(key.to_proto()).unwrap();

        assert_eq!(key, decoded);
    }

    #[test]
    fn row_key_invalid_table_id_bytes() {
        let proto = crate::proto::row::RowKey {
            table_id_bytes: vec![1, 2, 3],
            primary_key_bytes: vec![],
        };

        assert!(RowKey::from_proto(proto).is_err());
    }

    #[test]
    fn timestamp_ordering() {
        let a = Timestamp(100);
        let b = Timestamp(200);

        assert!(a < b);
        assert_eq!(Timestamp::from_proto(a.to_proto()), a);
    }

    #[test]
    fn column_id_roundtrip() {
        let id = ColumnId(42);
        let decoded = ColumnId::from_proto(id.to_proto());

        assert_eq!(decoded, id);
    }

    #[test]
    fn participant_request_ids_are_stable_and_phase_scoped() {
        let txn_id = TxnId(91);
        let tablet_id = TabletId(17);

        let first = participant_request_id(
            txn_id,
            ParticipantCommandPhase::Prewrite,
            tablet_id,
            RaftGroupId(9),
        )
        .unwrap();

        let replay = participant_request_id(
            txn_id,
            ParticipantCommandPhase::Prewrite,
            tablet_id,
            RaftGroupId(9),
        )
        .unwrap();

        let commit = participant_request_id(
            txn_id,
            ParticipantCommandPhase::Commit,
            tablet_id,
            RaftGroupId(9),
        )
        .unwrap();

        let other_tablet = participant_request_id(
            txn_id,
            ParticipantCommandPhase::Prewrite,
            TabletId(18),
            RaftGroupId(9),
        )
        .unwrap();
        let other_group = participant_request_id(
            txn_id,
            ParticipantCommandPhase::Prewrite,
            tablet_id,
            RaftGroupId(10),
        )
        .unwrap();

        assert_eq!(first, replay);
        assert_ne!(first, commit);
        assert_ne!(first, other_tablet);
        assert_ne!(first, other_group);
        assert_eq!(first.sequence, 1);
        assert_eq!(
            first.client_id,
            102_646_484_353_885_394_073_598_988_506_450_246_135
        );
    }
}
