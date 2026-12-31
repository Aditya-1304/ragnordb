use super::*;

/// Maximum physical records or keys fetched by one MVCC cursor page.
pub(super) const MVCC_WRITE_CURSOR_PAGE_SIZE: usize = 128;

const MVCC_ROW_CURSOR_PAGE_SIZE: usize = 128;

pub(super) fn max_lower_bound(left: Bound<Timestamp>, right: Bound<Timestamp>) -> Bound<Timestamp> {
    match (left, right) {
        (Unbounded, bound) | (bound, Unbounded) => bound,
        (Included(left), Included(right)) => Included(left.max(right)),
        (Excluded(left), Excluded(right)) => Excluded(left.max(right)),
        (Included(left), Excluded(right)) | (Excluded(right), Included(left)) => {
            if left > right {
                Included(left)
            } else if right > left {
                Excluded(right)
            } else {
                Excluded(left)
            }
        }
    }
}

pub(super) fn min_upper_bound(left: Bound<Timestamp>, right: Bound<Timestamp>) -> Bound<Timestamp> {
    match (left, right) {
        (Unbounded, bound) | (bound, Unbounded) => bound,
        (Included(left), Included(right)) => Included(left.min(right)),
        (Excluded(left), Excluded(right)) => Excluded(left.min(right)),
        (Included(left), Excluded(right)) | (Excluded(right), Included(left)) => {
            if left < right {
                Included(left)
            } else if right < left {
                Excluded(right)
            } else {
                Excluded(left)
            }
        }
    }
}

pub(super) fn timestamp_range_is_empty(lower: &Bound<Timestamp>, upper: &Bound<Timestamp>) -> bool {
    match (lower, upper) {
        (Bound::Unbounded, _) | (_, Bound::Unbounded) => false,
        (Bound::Included(lower), Bound::Included(upper)) => lower > upper,
        (Bound::Included(lower), Bound::Excluded(upper))
        | (Bound::Excluded(lower), Bound::Included(upper))
        | (Bound::Excluded(lower), Bound::Excluded(upper)) => lower >= upper,
    }
}

/// Maintains an independent bounded cursor for one logical key family while
/// scans merge keys from writes and locks in canonical row-key order.
pub(super) struct MvccFamilyKeyCursor {
    pub(super) family: MvccKeyFamily,
    pub(super) resume_after: Option<Vec<u8>>,
    buffered: VecDeque<Vec<u8>>,
    pub(super) exhausted: bool,
}

impl MvccFamilyKeyCursor {
    pub(super) fn new(family: MvccKeyFamily, resume_after: Option<&[u8]>) -> Self {
        Self {
            family,
            resume_after: resume_after.map(ToOwned::to_owned),
            buffered: VecDeque::new(),
            exhausted: false,
        }
    }

    /// Refill only after the current bounded page has been consumed. Advancing
    /// one family's physical cursor never changes the other family's position.
    fn fill<R: MvccReadGeneration + ?Sized>(
        &mut self,
        generation: &R,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        reverse: bool,
    ) -> Result<()> {
        if self.exhausted || !self.buffered.is_empty() {
            return Ok(());
        }

        let cursor = self.resume_after.as_deref();
        let (end, resume_after) = if reverse {
            (cursor.or(end), None)
        } else {
            (end, cursor)
        };
        let page = generation.key_page(
            self.family,
            start,
            end,
            resume_after,
            MVCC_ROW_CURSOR_PAGE_SIZE,
            reverse,
        )?;

        if page.keys.is_empty() {
            if page.has_more {
                return Err(Error::CorruptData(
                    "MVCC key cursor returned an empty page with has_more=true".to_string(),
                ));
            }

            self.exhausted = true;
            return Ok(());
        }

        self.resume_after = page.keys.last().cloned();
        self.exhausted = !page.has_more;
        self.buffered.extend(page.keys);

        Ok(())
    }
}

/// Return the next distinct key in the ordered union of the write and lock
/// families while retaining separate physical continuation positions.
fn next_candidate_key<R: MvccReadGeneration + ?Sized>(
    generation: &R,
    writes: &mut MvccFamilyKeyCursor,
    locks: &mut MvccFamilyKeyCursor,
    start: Option<&[u8]>,
    end: Option<&[u8]>,
    reverse: bool,
) -> Result<Option<Vec<u8>>> {
    writes.fill(generation, start, end, reverse)?;
    locks.fill(generation, start, end, reverse)?;

    let write_key = writes.buffered.front().cloned();
    let lock_key = locks.buffered.front().cloned();

    match (write_key, lock_key) {
        (None, None) => Ok(None),
        (Some(key), None) => {
            writes.buffered.pop_front();
            Ok(Some(key))
        }
        (None, Some(key)) => {
            locks.buffered.pop_front();
            Ok(Some(key))
        }
        (Some(write_key), Some(lock_key)) => match if reverse {
            lock_key.cmp(&write_key)
        } else {
            write_key.cmp(&lock_key)
        } {
            std::cmp::Ordering::Less => {
                writes.buffered.pop_front();
                Ok(Some(write_key))
            }
            std::cmp::Ordering::Greater => {
                locks.buffered.pop_front();
                Ok(Some(lock_key))
            }
            std::cmp::Ordering::Equal => {
                writes.buffered.pop_front();
                locks.buffered.pop_front();
                Ok(Some(write_key))
            }
        },
    }
}

pub(super) fn read_visible_version<R: MvccReadGeneration + ?Sized>(
    generation: &R,
    key: &[u8],
    read_ts: Timestamp,
) -> Result<Option<Vec<u8>>> {
    if let Some(lock) = generation.get_lock(key)?
        && lock.start_timestamp <= read_ts
    {
        return Err(Error::WriteConflict(format!(
            "row is locked by transaction {} at start timestamp {}",
            lock.txn_id.0, lock.start_timestamp.0
        )));
    }

    let mut resume_after = None;
    loop {
        let page = generation.write_page(
            key,
            Unbounded,
            Included(read_ts),
            resume_after,
            MvccCursorDirection::Reverse,
            MVCC_WRITE_CURSOR_PAGE_SIZE,
        )?;

        for (stored_write_ts, write) in &page.writes {
            validate_write_record(*stored_write_ts, write)?;

            match write.op {
                WriteKind::Put => {
                    let row = generation
                        .get_default(key, write.start_timestamp)?
                        .ok_or_else(|| {
                            Error::CorruptData(format!(
                                "Put at write timestamp {} references missing default \
                                 value at start timestamp {}",
                                stored_write_ts.0, write.start_timestamp.0
                            ))
                        })?;

                    decode_row(&row)?;
                    return Ok(Some(row));
                }
                WriteKind::Delete => return Ok(None),
                WriteKind::Rollback => {}
            }
        }

        if !page.has_more {
            return Ok(None);
        }
        resume_after = page.writes.last().map(|(timestamp, _)| *timestamp);
    }
}

pub(super) fn intent_for_read<R: MvccReadGeneration + ?Sized>(
    generation: &R,
    key: &[u8],
    read_ts: Timestamp,
) -> Result<Option<LockRecord>> {
    validate_encoded_key_argument(key, "intent read key")?;

    let Some(lock) = generation.get_lock(key)? else {
        return Ok(None);
    };
    if lock.start_timestamp > read_ts {
        return Ok(None);
    }

    lock.validate().map_err(|error| {
        Error::CorruptData(format!("intent lock cannot be used for a read: {error}"))
    })?;
    Ok(Some(lock))
}

pub(super) fn scan_intent_page<R: MvccReadGeneration + ?Sized>(
    generation: &R,
    start: Option<&[u8]>,
    end: Option<&[u8]>,
    resume_after: Option<&[u8]>,
    max_locks: usize,
) -> Result<IntentScanPage> {
    if max_locks == 0 {
        return Err(Error::InvalidArgument(
            "intent scan page max_locks must be greater than zero".to_string(),
        ));
    }

    encoded_scan_bounds(start, end)?;
    if let Some(resume_after) = resume_after {
        validate_encoded_key_argument(resume_after, "intent scan resume key")?;
        if end.is_some_and(|end| resume_after >= end) {
            return Ok(IntentScanPage {
                locks: Vec::new(),
                has_more: false,
            });
        }
    }

    let page = generation.lock_page(start, end, resume_after, max_locks, usize::MAX)?;
    for (key, lock) in &page.locks {
        validate_encoded_key_argument(key, "intent scan key")?;
        lock.validate().map_err(|error| {
            Error::CorruptData(format!("intent scan found an invalid lock: {error}"))
        })?;
    }
    Ok(page)
}

pub(super) fn scan_conflicting_intents<R: MvccReadGeneration + ?Sized>(
    generation: &R,
    start: Option<&[u8]>,
    end: Option<&[u8]>,
    resume_after: Option<&[u8]>,
    read_ts: Timestamp,
    max_locks: usize,
    max_bytes: usize,
) -> Result<IntentScanPage> {
    if max_locks == 0 {
        return Err(Error::InvalidArgument(
            "foreground scan intent max_locks must be greater than zero".to_string(),
        ));
    }
    if max_bytes == 0 {
        return Err(Error::InvalidArgument(
            "foreground scan intent max_bytes must be greater than zero".to_string(),
        ));
    }

    encoded_scan_bounds(start, end)?;
    if let Some(resume_after) = resume_after {
        validate_encoded_key_argument(resume_after, "foreground scan intent resume key")?;
        if end.is_some_and(|end| resume_after >= end) {
            return Ok(IntentScanPage {
                locks: Vec::new(),
                has_more: false,
            });
        }
    }

    let mut locks = Vec::new();
    let mut encoded_bytes = 0usize;
    let mut cursor = resume_after.map(ToOwned::to_owned);
    loop {
        // Filter by the snapshot timestamp before applying result limits. A
        // later-starting intent is not a conflict and must not create a false
        // continuation page after the final conflicting intent.
        let page = generation.lock_page(start, end, cursor.as_deref(), 1, usize::MAX)?;
        let Some((key, lock)) = page.locks.into_iter().next() else {
            return Ok(IntentScanPage {
                locks,
                has_more: false,
            });
        };

        validate_encoded_key_argument(&key, "foreground scan intent key")?;
        lock.validate().map_err(|error| {
            Error::CorruptData(format!("foreground scan found an invalid lock: {error}"))
        })?;
        cursor = Some(key.clone());
        if lock.start_timestamp > read_ts {
            if !page.has_more {
                return Ok(IntentScanPage {
                    locks,
                    has_more: false,
                });
            }
            continue;
        }

        if locks.len() >= max_locks {
            return Ok(IntentScanPage {
                locks,
                has_more: true,
            });
        }

        let encoded_lock = lock
            .to_proto()
            .map_err(|error| Error::CorruptData(error.to_string()))?
            .encoded_len();
        let entry_bytes = key.len().checked_add(encoded_lock).ok_or_else(|| {
            Error::InvalidArgument("foreground scan intent byte count overflowed".to_string())
        })?;
        let next_bytes = encoded_bytes.checked_add(entry_bytes).ok_or_else(|| {
            Error::InvalidArgument("foreground scan intent byte count overflowed".to_string())
        })?;
        if next_bytes > max_bytes {
            if locks.is_empty() {
                return Err(Error::InvalidArgument(
                    "foreground scan intent byte budget is smaller than the first encoded lock"
                        .to_string(),
                ));
            }
            return Ok(IntentScanPage {
                locks,
                has_more: true,
            });
        }

        encoded_bytes = next_bytes;
        locks.push((key, lock));
        if !page.has_more {
            return Ok(IntentScanPage {
                locks,
                has_more: false,
            });
        }
    }
}

const SCAN_KEYS_EXAMINED_PER_ROW: usize = 16;
const MIN_SCAN_KEYS_EXAMINED: usize = 1024;

pub(super) fn scan_page_before<R: MvccReadGeneration + ?Sized>(
    generation: &R,
    start: Option<&[u8]>,
    end: Option<&[u8]>,
    read_ts: Timestamp,
    max_rows: usize,
    max_bytes: usize,
) -> Result<MvccScanPage> {
    let mut page = scan_page_from(
        generation, start, end, None, read_ts, max_rows, max_bytes, true,
    )?;
    if page.resume_after.as_deref() == start {
        page.resume_after = None;
    }
    Ok(page)
}

#[allow(clippy::too_many_arguments)]
pub(super) fn scan_page_from<R: MvccReadGeneration + ?Sized>(
    generation: &R,
    start: Option<&[u8]>,
    end: Option<&[u8]>,
    resume_after: Option<&[u8]>,
    read_ts: Timestamp,
    max_rows: usize,
    max_bytes: usize,
    reverse: bool,
) -> Result<MvccScanPage> {
    validate_scan_page_limits(max_rows, max_bytes)?;
    encoded_scan_bounds(start, end)?;

    if let Some(resume_after) = resume_after {
        validate_encoded_key_argument(resume_after, "scan resume key")?;
        if end.is_some_and(|end| resume_after >= end) {
            return Ok(MvccScanPage {
                rows: Vec::new(),
                resume_after: None,
            });
        }
    }

    let mut rows = Vec::new();
    let mut encoded_bytes = 0_usize;
    let mut writes = MvccFamilyKeyCursor::new(MvccKeyFamily::Writes, resume_after);
    let mut locks = MvccFamilyKeyCursor::new(MvccKeyFamily::Locks, resume_after);

    let max_examined = max_rows
        .saturating_mul(SCAN_KEYS_EXAMINED_PER_ROW)
        .max(MIN_SCAN_KEYS_EXAMINED);
    let mut examined = 0_usize;
    let mut last_key = None;

    loop {
        if examined >= max_examined {
            return Ok(MvccScanPage {
                rows,
                resume_after: last_key,
            });
        }
        let Some(key) =
            next_candidate_key(generation, &mut writes, &mut locks, start, end, reverse)?
        else {
            return Ok(MvccScanPage {
                rows,
                resume_after: None,
            });
        };

        // Locks must participate even when they have no committed history;
        // otherwise a scan could pass a locked insertion.
        let Some(row) = read_visible_version(generation, &key, read_ts)? else {
            examined += 1;
            last_key = Some(key);
            continue;
        };

        if rows.len() >= max_rows {
            return Ok(MvccScanPage {
                rows,
                resume_after: last_key,
            });
        }

        let row_bytes = key.len().checked_add(row.len()).ok_or_else(|| {
            Error::InvalidArgument("scan page encoded byte count overflowed".to_string())
        })?;
        let next_bytes = encoded_bytes.checked_add(row_bytes).ok_or_else(|| {
            Error::InvalidArgument("scan page encoded byte count overflowed".to_string())
        })?;
        if next_bytes > max_bytes {
            if rows.is_empty() {
                return Err(Error::InvalidArgument(
                    "scan page byte budget is smaller than the first encoded row".to_string(),
                ));
            }
            return Ok(MvccScanPage {
                rows,
                resume_after: last_key,
            });
        }

        encoded_bytes = next_bytes;
        examined += 1;
        last_key = Some(key.clone());
        rows.push((key, row));
    }
}

pub(super) fn timestamp_in_bounds(
    timestamp: Timestamp,
    lower: &Bound<Timestamp>,
    upper: &Bound<Timestamp>,
) -> bool {
    let above_lower = match lower {
        Bound::Included(bound) => timestamp >= *bound,
        Bound::Excluded(bound) => timestamp > *bound,
        Bound::Unbounded => true,
    };
    let below_upper = match upper {
        Bound::Included(bound) => timestamp <= *bound,
        Bound::Excluded(bound) => timestamp < *bound,
        Bound::Unbounded => true,
    };
    above_lower && below_upper
}

pub(super) fn encoded_scan_bounds(
    start: Option<&[u8]>,
    end: Option<&[u8]>,
) -> Result<EncodedScanBounds> {
    if let Some(start) = start {
        validate_encoded_key_argument(start, "scan start key")?;
    }

    if let Some(end) = end {
        validate_encoded_key_argument(end, "scan end key")?;
    }

    if let (Some(start), Some(end)) = (start, end)
        && start >= end
    {
        return Err(Error::InvalidArgument(
            "scan start key must be less than scan end key".to_string(),
        ));
    }

    Ok((
        start.map_or(Unbounded, |key| Included(key.to_vec())),
        end.map_or(Unbounded, |key| Excluded(key.to_vec())),
    ))
}

fn validate_scan_page_limits(max_rows: usize, max_bytes: usize) -> Result<()> {
    if max_rows == 0 {
        return Err(Error::InvalidArgument(
            "scan page max_rows must be greater than zero".to_string(),
        ));
    }
    if max_bytes == 0 {
        return Err(Error::InvalidArgument(
            "scan page max_bytes must be greater than zero".to_string(),
        ));
    }
    Ok(())
}

pub(super) fn scan_lower_bound(
    start: Option<&[u8]>,
    resume_after: Option<&[u8]>,
) -> Bound<Vec<u8>> {
    match (start, resume_after) {
        (None, None) => Unbounded,
        (Some(start), None) => Included(start.to_vec()),
        (None, Some(resume_after)) => Excluded(resume_after.to_vec()),
        (Some(start), Some(resume_after)) if resume_after < start => Included(start.to_vec()),
        (Some(_), Some(resume_after)) => Excluded(resume_after.to_vec()),
    }
}
