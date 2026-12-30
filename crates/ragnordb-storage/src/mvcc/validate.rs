use super::*;

pub(super) fn validate_mvcc_delta(delta: &MvccDelta) -> Result<()> {
    let mut changed_records = BTreeSet::new();
    for edit in &delta.edits {
        let (family, key, timestamp) = match edit {
            MvccRecordEdit::PutDefault { key, start_ts, row } => {
                validate_encoded_key_argument(key, "MVCC default edit key")?;
                decode_row(row).map_err(|error| {
                    Error::InvalidArgument(format!(
                        "default edit does not contain a canonical encoded row: {error}"
                    ))
                })?;
                (0, key, start_ts.0)
            }
            MvccRecordEdit::DeleteDefault { key, start_ts } => {
                validate_encoded_key_argument(key, "MVCC default edit key")?;
                (0, key, start_ts.0)
            }
            MvccRecordEdit::PutLock { key, lock } => {
                validate_encoded_key_argument(key, "MVCC lock edit key")?;
                lock.validate().map_err(|error| {
                    Error::CorruptData(format!("MVCC lock edit is invalid: {error}"))
                })?;
                (1, key, 0)
            }
            MvccRecordEdit::DeleteLock { key } => {
                validate_encoded_key_argument(key, "MVCC lock edit key")?;
                (1, key, 0)
            }
            MvccRecordEdit::PutWrite {
                key,
                write_ts,
                write,
            } => {
                validate_encoded_key_argument(key, "MVCC write edit key")?;
                validate_write_record(*write_ts, write)?;
                (2, key, write_ts.0)
            }
        };
        if !changed_records.insert((family, key.clone(), timestamp)) {
            return Err(Error::InvalidArgument(
                "MVCC delta edits the same logical record more than once".to_string(),
            ));
        }
    }
    Ok(())
}

pub(super) fn validate_snapshot_row_key(
    table_id: TableId,
    key: &[u8],
    context: &str,
) -> Result<()> {
    let row_key = decode_row_key(key).map_err(|source| {
        Error::CorruptData(format!(
            "snapshot {context} has an invalid row key: {source}"
        ))
    })?;

    if row_key.table_id != table_id {
        return Err(Error::CorruptData(format!(
            "snapshot {context} row key belongs to table {}, expected table {}",
            row_key.table_id.0, table_id.0
        )));
    }

    Ok(())
}

pub(super) fn validate_commit_preflight_metadata(txn_id: TxnId, start_ts: Timestamp) -> Result<()> {
    if txn_id.0 == 0 {
        return Err(Error::InvalidArgument(
            "transaction ID 0 is reserved".to_string(),
        ));
    }

    if start_ts.0 == 0 {
        return Err(Error::InvalidArgument(
            "transaction start timestamp 0 is reserved".to_string(),
        ));
    }

    Ok(())
}

pub(super) fn validate_commit_metadata(
    txn_id: TxnId,
    start_ts: Timestamp,
    commit_ts: Timestamp,
) -> Result<()> {
    validate_commit_preflight_metadata(txn_id, start_ts)?;

    if commit_ts.0 == 0 {
        return Err(Error::InvalidArgument(
            "transaction commit timestamp 0 is reserved".to_string(),
        ));
    }

    if commit_ts <= start_ts {
        return Err(Error::InvalidArgument(format!(
            "commit timestamp {} must be greater than start timestamp {}",
            commit_ts.0, start_ts.0
        )));
    }

    Ok(())
}

/// Validate one record against the timestamp used as its write-map key.
///
/// `Put` and `Delete` use a true commit timestamp. `Rollback` uses `start_ts`
/// because the rollback command does not allocate or carry a commit timestamp.
pub(super) fn validate_write_record(stored_write_ts: Timestamp, write: &WriteRecord) -> Result<()> {
    if write.commit_timestamp != stored_write_ts {
        return Err(Error::CorruptData(format!(
            "write-map timestamp {} does not match record timestamp {}",
            stored_write_ts.0, write.commit_timestamp.0
        )));
    }

    if write.start_timestamp.0 == 0 {
        return Err(Error::CorruptData(
            "write record contains reserved start timestamp 0".to_string(),
        ));
    }

    match write.op {
        WriteKind::Put | WriteKind::Delete => {
            if write.commit_timestamp <= write.start_timestamp {
                return Err(Error::CorruptData(format!(
                    "committed write timestamp {} does not follow start \
                     timestamp {}",
                    write.commit_timestamp.0, write.start_timestamp.0
                )));
            }
        }

        WriteKind::Rollback => {
            if write.commit_timestamp != write.start_timestamp {
                return Err(Error::CorruptData(format!(
                    "rollback record timestamp {} must equal start timestamp {}",
                    write.commit_timestamp.0, write.start_timestamp.0
                )));
            }
        }
    }

    Ok(())
}

pub(super) fn validate_encoded_key_argument(key: &[u8], context: &str) -> Result<()> {
    decode_row_key(key).map(|_| ()).map_err(|error| {
        Error::InvalidArgument(format!(
            "{context} is not a canonical encoded row key: {error}"
        ))
    })
}
