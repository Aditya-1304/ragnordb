use crate::decimal::Decimal;
use crate::ids::{TabletId, Timestamp, TxnId};
use crate::proto::{mvcc, row};

/// A typed SQL cell value
///
/// Maps to SQL's INT, TEXT, BOOL, and NULL
/// These are the only supported types rn, will add more in future
/// all are encoded by prost oneof
const _: () = assert!(std::mem::size_of::<Value>() == 24);

#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Value {
    Int(i64),
    Text(String),
    Bool(bool),
    Decimal(Decimal),
    Null,
}

impl Value {
    pub fn to_proto(&self) -> row::Value {
        let kind = match self {
            Value::Int(v) => row::value::Kind::IntValue(*v),
            Value::Text(v) => row::value::Kind::TextValue(v.clone()),
            Value::Bool(v) => row::value::Kind::BoolValue(*v),
            Value::Decimal(v) => row::value::Kind::DecimalValue(v.raw().to_be_bytes().to_vec()),
            Value::Null => row::value::Kind::NullValue(row::NullValue::Null as i32),
        };

        row::Value { kind: Some(kind) }
    }

    pub fn from_proto(proto: row::Value) -> Result<Self, &'static str> {
        match proto.kind {
            Some(row::value::Kind::IntValue(v)) => Ok(Value::Int(v)),
            Some(row::value::Kind::TextValue(v)) => Ok(Value::Text(v)),
            Some(row::value::Kind::BoolValue(v)) => Ok(Value::Bool(v)),
            Some(row::value::Kind::DecimalValue(v)) => v
                .try_into()
                .map(|raw| Value::Decimal(Decimal::from_raw(i128::from_be_bytes(raw))))
                .map_err(|_| "decimal value must be 16 bytes"),
            Some(row::value::Kind::NullValue(_)) => Ok(Value::Null),
            None => Err("missing value kind"),
        }
    }
}

/// complete SQL row (orderded list)
///
/// this is returned by the executor and used in write entries
/// column order matches the table schemma
/// or the INSERT column list
#[derive(Debug, Clone, PartialEq)]
pub struct Row {
    pub values: Vec<Value>,
}

impl Row {
    pub fn to_proto(&self) -> row::Row {
        row::Row {
            values: self.values.iter().map(|v| v.to_proto()).collect(),
        }
    }

    pub fn from_proto(proto: row::Row) -> Result<Self, &'static str> {
        let values = proto
            .values
            .into_iter()
            .map(Value::from_proto)
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Row { values })
    }
}

/// This is an uncommited lock/intent on a key
///
/// this is written during the prewrite phase of distributed transaction
/// if a reader encounters a lock, it must check the status of
/// transaction before resolving
///
/// Fields:
///   txn_id         - owning transaction
///   primary_key    - the primary key of this transaction
///   start_timestamp- transaction start timestamp
///   ttl_ms         - lock time-to-live; after expiry, the lock
///                    can be cleaned if the txn status is expired
///   op             - Put, Delete, or Rollback
#[derive(Debug, Clone, PartialEq)]
pub struct LockRecord {
    pub txn_id: TxnId,
    pub primary_key: Vec<u8>,
    pub start_timestamp: Timestamp,
    pub ttl_ms: u64,
    pub op: WriteKind,
}

/// this is a committed version for a key
///
/// this is Written during the commit phase. Maps commit_ts -> (starts_ts, op).
/// the actual data is stored at default/{key}/{start_ts}.
/// readers find the latest write record with commit_ts <= read_ts
/// then loade the default/{key}/{start_ts}.
#[derive(Debug, Clone, PartialEq)]
pub struct WriteRecord {
    pub start_timestamp: Timestamp,
    pub commit_timestamp: Timestamp,
    pub op: WriteKind,
}

/// Kind of write operation
///   Put      — insert or update
///   Delete   — tombstone (row is considered absent)
///   Rollback— marks a rolled-back key so late prewrite/commit
///             messages do not resurrect data
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriteKind {
    Put,
    Delete,
    Rollback,
}

impl WriteKind {
    pub fn to_proto(&self) -> mvcc::WriteKind {
        match self {
            WriteKind::Put => mvcc::WriteKind::Put,
            WriteKind::Delete => mvcc::WriteKind::Delete,
            WriteKind::Rollback => mvcc::WriteKind::Rollback,
        }
    }

    pub fn from_proto(proto: mvcc::WriteKind) -> Result<Self, &'static str> {
        match proto {
            mvcc::WriteKind::Put => Ok(WriteKind::Put),
            mvcc::WriteKind::Delete => Ok(WriteKind::Delete),
            mvcc::WriteKind::Rollback => Ok(WriteKind::Rollback),
            mvcc::WriteKind::Unspecified => Err("unspecified write kind"),
        }
    }
}

impl LockRecord {
    /// Validate the lock contract before it crosses a durable or RPC boundary.
    ///
    /// Rollback is represented by a write record, never by a live lock. Keeping
    /// that distinction explicit prevents a malformed lock from being mistaken
    /// for an active intent during recovery or read-time resolution.
    pub fn validate(&self) -> Result<(), &'static str> {
        if self.txn_id.0 == 0 {
            return Err("lock record requires a non-zero transaction ID");
        }
        if self.primary_key.is_empty() {
            return Err("lock record requires a non-empty primary key");
        }
        if self.start_timestamp.0 == 0 {
            return Err("lock record requires a non-zero start timestamp");
        }
        if self.ttl_ms == 0 {
            return Err("lock record requires a non-zero TTL");
        }
        if self.op == WriteKind::Rollback {
            return Err("lock record cannot contain a rollback operation");
        }

        Ok(())
    }

    pub fn to_proto(&self) -> Result<mvcc::LockRecord, &'static str> {
        self.validate()?;

        Ok(mvcc::LockRecord {
            txn_id: Some(self.txn_id.to_proto()),
            primary_key: self.primary_key.clone(),
            start_timestamp: Some(self.start_timestamp.to_proto()),
            ttl_ms: self.ttl_ms,
            op: self.op.to_proto() as i32,
        })
    }

    pub fn from_proto(proto: mvcc::LockRecord) -> Result<Self, &'static str> {
        let record = LockRecord {
            txn_id: TxnId::from_proto(proto.txn_id.ok_or("missing txn_id")?),
            primary_key: proto.primary_key,
            start_timestamp: Timestamp::from_proto(
                proto.start_timestamp.ok_or("missing start_ts")?,
            ),
            ttl_ms: proto.ttl_ms,
            op: WriteKind::from_proto(mvcc::WriteKind::try_from(proto.op).map_err(|_| "inv")?)?,
        };
        record.validate()?;
        Ok(record)
    }
}

impl WriteRecord {
    /// Validate the timestamp relationship that gives each write record its
    /// unambiguous MVCC meaning. Rollback records use the transaction start
    /// timestamp as their durable marker because they have no commit timestamp.
    pub fn validate(&self) -> Result<(), &'static str> {
        if self.start_timestamp.0 == 0 {
            return Err("write record requires a non-zero start timestamp");
        }
        if self.commit_timestamp.0 == 0 {
            return Err("write record requires a non-zero commit timestamp");
        }

        match self.op {
            WriteKind::Put | WriteKind::Delete if self.commit_timestamp <= self.start_timestamp => {
                Err("committed write timestamp must be greater than start timestamp")
            }
            WriteKind::Rollback if self.commit_timestamp != self.start_timestamp => {
                Err("rollback write timestamp must equal start timestamp")
            }
            _ => Ok(()),
        }
    }

    pub fn to_proto(&self) -> Result<mvcc::WriteRecord, &'static str> {
        self.validate()?;

        Ok(mvcc::WriteRecord {
            start_timestamp: Some(self.start_timestamp.to_proto()),
            commit_timestamp: Some(self.commit_timestamp.to_proto()),
            op: self.op.to_proto() as i32,
        })
    }

    pub fn from_proto(proto: mvcc::WriteRecord) -> Result<Self, &'static str> {
        let record = WriteRecord {
            start_timestamp: Timestamp::from_proto(
                proto.start_timestamp.ok_or("missing start_ts")?,
            ),
            commit_timestamp: Timestamp::from_proto(
                proto.commit_timestamp.ok_or("missing commit_ts")?,
            ),
            op: WriteKind::from_proto(mvcc::WriteKind::try_from(proto.op).map_err(|_| "inv")?)?,
        };
        record.validate()?;
        Ok(record)
    }
}

///This is the durable transaction status, stored on the primary key's tablet
///
/// it is the source of truth for intent resolution:
///   Pending   — transaction is active or prewriting
///   Committed — transaction committed at commit_timestamp
///   Aborted   — transaction was rolled back
///
/// participant_tablet_ids: the set of tablets involved, so
///   intent cleaners can find all keys that need resolution.
/// last_heartbeat_timestamp: updated by the coordinator to
///   identify the latest logical heartbeat update.
/// lease_deadline_ms: fenced wall-clock deadline owned by the status
///   authority; it must never be reconstructed from an MVCC timestamp.
#[derive(Debug, Clone, PartialEq)]
pub struct TxnStatusRecord {
    pub txn_id: TxnId,
    pub start_timestamp: Timestamp,
    pub commit_timestamp: Option<Timestamp>,
    pub status: TxnStatus,
    pub primary_key: Vec<u8>,
    pub participant_tablet_ids: Vec<u64>,
    pub last_heartbeat_timestamp: Option<Timestamp>,
    pub lease_deadline_ms: Option<u64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TxnStatus {
    Pending,
    Committed,
    Aborted,
}

impl TxnStatus {
    pub fn to_proto(&self) -> mvcc::TxnStatus {
        match self {
            TxnStatus::Pending => mvcc::TxnStatus::Pending,
            TxnStatus::Committed => mvcc::TxnStatus::Committed,
            TxnStatus::Aborted => mvcc::TxnStatus::Aborted,
        }
    }

    pub fn from_proto(proto: mvcc::TxnStatus) -> Result<Self, &'static str> {
        match proto {
            mvcc::TxnStatus::Pending => Ok(TxnStatus::Pending),
            mvcc::TxnStatus::Committed => Ok(TxnStatus::Committed),
            mvcc::TxnStatus::Aborted => Ok(TxnStatus::Aborted),
            mvcc::TxnStatus::Unspecified => Err("unspecified txn status"),
        }
    }
}

impl TxnStatusRecord {
    /// Validate the durable status state and its deterministic participant list.
    ///
    /// The first participant is the primary/status tablet. The remaining tablet
    /// IDs are sorted and unique so the record has one canonical representation;
    /// the primary key remains the durable locator when that tablet later moves.
    pub fn validate(&self) -> Result<(), &'static str> {
        if self.txn_id.0 == 0 {
            return Err("transaction status requires a non-zero transaction ID");
        }
        if self.start_timestamp.0 == 0 {
            return Err("transaction status requires a non-zero start timestamp");
        }
        if self.primary_key.is_empty() {
            return Err("transaction status requires a non-empty primary key");
        }
        if self.participant_tablet_ids.is_empty() {
            return Err("transaction status requires a primary participant tablet");
        }
        if self.participant_tablet_ids[0] == 0 {
            return Err("transaction status requires a non-zero primary tablet ID");
        }
        if self.participant_tablet_ids[1..]
            .windows(2)
            .any(|pair| pair[0] >= pair[1])
        {
            return Err("participant tablet IDs after the primary must be strictly increasing");
        }
        if self.participant_tablet_ids[1..].contains(&self.participant_tablet_ids[0]) {
            return Err("primary tablet ID must not be repeated in participants");
        }
        if self
            .last_heartbeat_timestamp
            .is_some_and(|timestamp| timestamp < self.start_timestamp)
        {
            return Err("last heartbeat timestamp must not precede start timestamp");
        }
        if self.lease_deadline_ms.is_some_and(|deadline| deadline == 0) {
            return Err("lease deadline must be non-zero when present");
        }

        match (self.status, self.commit_timestamp) {
            (TxnStatus::Committed, Some(commit_timestamp))
                if commit_timestamp > self.start_timestamp => {}
            (TxnStatus::Committed, Some(_)) => {
                return Err("commit_timestamp must be greater than start_timestamp");
            }
            (TxnStatus::Committed, None) => {
                return Err("committed transaction requires commit_timestamp");
            }
            (TxnStatus::Pending | TxnStatus::Aborted, None) => {}
            (TxnStatus::Pending, Some(_)) => {
                return Err("pending transaction must not contain commit_timestamp");
            }
            (TxnStatus::Aborted, Some(_)) => {
                return Err("aborted transaction must not contain commit_timestamp");
            }
        }

        Ok(())
    }

    /// Return the status tablet encoded by the first participant entry.
    pub fn primary_tablet_id(&self) -> Result<TabletId, &'static str> {
        self.validate()?;
        Ok(TabletId(self.participant_tablet_ids[0]))
    }

    pub fn to_proto(&self) -> Result<mvcc::TxnStatusRecord, &'static str> {
        self.validate()?;

        Ok(mvcc::TxnStatusRecord {
            txn_id: Some(self.txn_id.to_proto()),
            start_timestamp: Some(self.start_timestamp.to_proto()),
            commit_timestamp: self.commit_timestamp.map(|timestamp| timestamp.to_proto()),
            status: self.status.to_proto() as i32,
            primary_key: self.primary_key.clone(),
            participant_tablet_ids: self.participant_tablet_ids.clone(),
            last_heartbeat_timestamp: self
                .last_heartbeat_timestamp
                .map(|timestamp| timestamp.to_proto()),
            lease_deadline_ms: self.lease_deadline_ms.unwrap_or_default(),
        })
    }

    /// Decode and validate a durable transaction status record.
    ///
    /// Validation is performed after decoding so malformed WAL, snapshot, or
    /// network data cannot introduce an impossible transaction state.
    pub fn from_proto(proto: mvcc::TxnStatusRecord) -> Result<Self, &'static str> {
        let record = TxnStatusRecord {
            txn_id: TxnId::from_proto(proto.txn_id.ok_or("missing txn_id")?),
            start_timestamp: Timestamp::from_proto(
                proto.start_timestamp.ok_or("missing start_timestamp")?,
            ),
            commit_timestamp: proto.commit_timestamp.map(Timestamp::from_proto),
            status: TxnStatus::from_proto(
                mvcc::TxnStatus::try_from(proto.status)
                    .map_err(|_| "invalid transaction status")?,
            )?,
            primary_key: proto.primary_key,
            participant_tablet_ids: proto.participant_tablet_ids,
            last_heartbeat_timestamp: proto.last_heartbeat_timestamp.map(Timestamp::from_proto),
            lease_deadline_ms: (proto.lease_deadline_ms != 0).then_some(proto.lease_deadline_ms),
        };

        record.validate()?;

        Ok(record)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ids::TxnId;

    #[test]
    fn value_int_roundtrip() {
        let v = Value::Int(42);
        let proto = v.to_proto();
        let decoded = Value::from_proto(proto).unwrap();

        assert!(matches!(decoded, Value::Int(42)));
    }

    #[test]
    fn value_text_roundtrip() {
        let v = Value::Text("hello".to_string());
        let proto = v.to_proto();
        let decoded = Value::from_proto(proto).unwrap();

        assert!(matches!(decoded, Value::Text(ref s) if s == "hello"));
    }

    #[test]
    fn value_bool_roundtrip() {
        let v = Value::Bool(true);
        let proto = v.to_proto();
        let decoded = Value::from_proto(proto).unwrap();

        assert!(matches!(decoded, Value::Bool(true)));
    }

    #[test]
    fn value_null_roundtrip() {
        let v = Value::Null;
        let proto = v.to_proto();
        let decoded = Value::from_proto(proto).unwrap();

        assert!(matches!(decoded, Value::Null));
    }

    #[test]
    fn row_roundtrip() {
        let row = Row {
            values: vec![
                Value::Int(1),
                Value::Text("Ada".to_string()),
                Value::Bool(true),
                Value::Null,
            ],
        };

        let proto = row.to_proto();
        let decoded = Row::from_proto(proto).unwrap();

        assert_eq!(decoded.values.len(), 4);
        assert!(matches!(&decoded.values[0], Value::Int(1)));
        assert!(matches!(&decoded.values[3], Value::Null));
    }

    #[test]
    fn lock_record_roundtrip() {
        let record = LockRecord {
            txn_id: TxnId(99),
            primary_key: b"/table/1/pk/1".to_vec(),
            start_timestamp: Timestamp(100),
            ttl_ms: 30_000,
            op: WriteKind::Put,
        };

        let proto = record.to_proto().unwrap();
        let decoded = LockRecord::from_proto(proto).unwrap();

        assert_eq!(decoded.txn_id.0, 99);
        assert_eq!(decoded.start_timestamp.0, 100);
        assert_eq!(decoded.ttl_ms, 30_000);
        assert!(matches!(decoded.op, WriteKind::Put));
    }

    #[test]
    fn write_record_roundtrip() {
        let record = WriteRecord {
            start_timestamp: Timestamp(100),
            commit_timestamp: Timestamp(105),
            op: WriteKind::Delete,
        };

        let proto = record.to_proto().unwrap();
        let decoded = WriteRecord::from_proto(proto).unwrap();

        assert_eq!(decoded.start_timestamp.0, 100);
        assert_eq!(decoded.commit_timestamp.0, 105);
        assert!(matches!(decoded.op, WriteKind::Delete));
    }

    #[test]
    fn txn_status_record_roundtrip() {
        let record = TxnStatusRecord {
            txn_id: TxnId(42),
            start_timestamp: Timestamp(200),
            commit_timestamp: Some(Timestamp(210)),
            status: TxnStatus::Committed,
            primary_key: b"/table/1/pk/1".to_vec(),
            participant_tablet_ids: vec![1, 2, 3],
            last_heartbeat_timestamp: Some(Timestamp(205)),
            lease_deadline_ms: Some(30_000),
        };

        let proto = record.to_proto().unwrap();
        let decoded = TxnStatusRecord::from_proto(proto).unwrap();

        assert_eq!(decoded.txn_id.0, 42);
        assert!(matches!(decoded.status, TxnStatus::Committed));
        assert_eq!(decoded.participant_tablet_ids, vec![1, 2, 3]);
        assert_eq!(decoded.lease_deadline_ms, Some(30_000));
    }

    #[test]
    fn lock_record_rejects_invalid_durable_fields() {
        let record = LockRecord {
            txn_id: TxnId(0),
            primary_key: Vec::new(),
            start_timestamp: Timestamp(0),
            ttl_ms: 0,
            op: WriteKind::Rollback,
        };

        assert_eq!(
            record.to_proto().unwrap_err(),
            "lock record requires a non-zero transaction ID"
        );

        let mut proto = mvcc::LockRecord {
            txn_id: Some(TxnId(7).to_proto()),
            primary_key: b"primary".to_vec(),
            start_timestamp: Some(Timestamp(8).to_proto()),
            ttl_ms: 1_000,
            op: mvcc::WriteKind::Rollback as i32,
        };
        assert_eq!(
            LockRecord::from_proto(proto.clone()).unwrap_err(),
            "lock record cannot contain a rollback operation"
        );

        proto.op = mvcc::WriteKind::Put as i32;
        proto.ttl_ms = 0;
        assert_eq!(
            LockRecord::from_proto(proto).unwrap_err(),
            "lock record requires a non-zero TTL"
        );
    }

    #[test]
    fn write_record_rejects_invalid_timestamp_relationships() {
        let record = WriteRecord {
            start_timestamp: Timestamp(10),
            commit_timestamp: Timestamp(10),
            op: WriteKind::Put,
        };

        assert_eq!(
            record.to_proto().unwrap_err(),
            "committed write timestamp must be greater than start timestamp"
        );

        let rollback = WriteRecord {
            start_timestamp: Timestamp(10),
            commit_timestamp: Timestamp(11),
            op: WriteKind::Rollback,
        };

        assert_eq!(
            rollback.to_proto().unwrap_err(),
            "rollback write timestamp must equal start timestamp"
        );
    }

    #[test]
    fn txn_status_record_requires_canonical_participant_metadata() {
        let mut record = transaction_status_record(TxnStatus::Pending, None);
        record.participant_tablet_ids = vec![7, 3, 3];

        assert_eq!(
            record.to_proto().unwrap_err(),
            "participant tablet IDs after the primary must be strictly increasing"
        );

        record.participant_tablet_ids = vec![7, 3, 5];
        record.last_heartbeat_timestamp = Some(Timestamp(99));
        assert_eq!(
            record.to_proto().unwrap_err(),
            "last heartbeat timestamp must not precede start timestamp"
        );

        record.last_heartbeat_timestamp = Some(Timestamp(100));
        assert_eq!(record.primary_tablet_id().unwrap().0, 7);
    }

    #[test]
    fn write_kind_unspecified_rejected() {
        assert!(WriteKind::from_proto(mvcc::WriteKind::Unspecified).is_err());
    }

    #[test]
    fn txn_status_unspecified_rejected() {
        assert!(TxnStatus::from_proto(mvcc::TxnStatus::Unspecified).is_err());
    }

    #[test]
    fn value_from_proto_none_rejected() {
        let proto = row::Value { kind: None };

        assert!(Value::from_proto(proto).is_err());
    }

    fn transaction_status_record(
        status: TxnStatus,
        commit_timestamp: Option<Timestamp>,
    ) -> TxnStatusRecord {
        TxnStatusRecord {
            txn_id: TxnId(42),
            start_timestamp: Timestamp(100),
            commit_timestamp,
            status,
            primary_key: b"/table/1/pk/1".to_vec(),
            participant_tablet_ids: vec![1, 2],
            last_heartbeat_timestamp: Some(Timestamp(100)),
            lease_deadline_ms: Some(30_000),
        }
    }

    #[test]
    fn committed_status_requires_commit_timestamp() {
        let record = transaction_status_record(TxnStatus::Committed, None);

        assert_eq!(
            record.to_proto().unwrap_err(),
            "committed transaction requires commit_timestamp"
        );
    }

    #[test]
    fn committed_status_requires_newer_timestamp() {
        let record = transaction_status_record(TxnStatus::Committed, Some(Timestamp(100)));

        assert_eq!(
            record.to_proto().unwrap_err(),
            "commit_timestamp must be greater than start_timestamp"
        );
    }

    #[test]
    fn pending_status_rejects_commit_timestamp() {
        let record = transaction_status_record(TxnStatus::Pending, Some(Timestamp(110)));

        assert_eq!(
            record.to_proto().unwrap_err(),
            "pending transaction must not contain commit_timestamp"
        );
    }

    #[test]
    fn aborted_status_rejects_commit_timestamp() {
        let record = transaction_status_record(TxnStatus::Aborted, Some(Timestamp(110)));

        assert_eq!(
            record.to_proto().unwrap_err(),
            "aborted transaction must not contain commit_timestamp"
        );
    }

    #[test]
    fn decoding_rejects_invalid_committed_status() {
        let valid = transaction_status_record(TxnStatus::Committed, Some(Timestamp(110)));

        let mut proto = valid.to_proto().unwrap();
        proto.commit_timestamp = None;

        let error = TxnStatusRecord::from_proto(proto).unwrap_err();

        assert_eq!(error, "committed transaction requires commit_timestamp");
    }
}
