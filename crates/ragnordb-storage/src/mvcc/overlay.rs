use super::*;

/// Read-only sparse overlay used while preparing subcommands in one Raft
/// batch. It keeps only the batch's edited records and delegates untouched
/// reads to the immutable base backend.
pub(super) struct DeltaOverlayBackend<'a, B> {
    pub(super) base: &'a B,
    pub(super) staged: &'a MvccDelta,
}

impl<B: MvccBackend> MvccReadGeneration for DeltaOverlayBackend<'_, B> {
    fn get_default(&self, key: &[u8], start_ts: Timestamp) -> Result<Option<Vec<u8>>> {
        for edit in self.staged.edits.iter().rev() {
            match edit {
                MvccRecordEdit::PutDefault {
                    key: edit_key,
                    start_ts: edit_ts,
                    row,
                } if edit_key == key && *edit_ts == start_ts => return Ok(Some(row.clone())),
                MvccRecordEdit::DeleteDefault {
                    key: edit_key,
                    start_ts: edit_ts,
                } if edit_key == key && *edit_ts == start_ts => return Ok(None),
                _ => {}
            }
        }
        self.base.get_default(key, start_ts)
    }

    fn get_lock(&self, key: &[u8]) -> Result<Option<LockRecord>> {
        for edit in self.staged.edits.iter().rev() {
            match edit {
                MvccRecordEdit::PutLock {
                    key: edit_key,
                    lock,
                } if edit_key == key => return Ok(Some(lock.clone())),
                MvccRecordEdit::DeleteLock { key: edit_key } if edit_key == key => {
                    return Ok(None);
                }
                _ => {}
            }
        }
        self.base.get_lock(key)
    }

    fn get_write(&self, key: &[u8], write_ts: Timestamp) -> Result<Option<WriteRecord>> {
        if let Some(write) = self.staged.edits.iter().rev().find_map(|edit| match edit {
            MvccRecordEdit::PutWrite {
                key: edit_key,
                write_ts: edit_ts,
                write,
            } if edit_key == key && *edit_ts == write_ts => Some(write.clone()),
            _ => None,
        }) {
            return Ok(Some(write));
        }
        self.base.get_write(key, write_ts)
    }

    fn write_page(
        &self,
        key: &[u8],
        lower: Bound<Timestamp>,
        upper: Bound<Timestamp>,
        resume_after: Option<Timestamp>,
        direction: MvccCursorDirection,
        max_records: usize,
    ) -> Result<MvccWritePage> {
        if max_records == 0 {
            return Err(Error::InvalidArgument(
                "MVCC write cursor max_records must be greater than zero".to_string(),
            ));
        }

        let staged_writes = self
            .staged
            .edits
            .iter()
            .filter_map(|edit| match edit {
                MvccRecordEdit::PutWrite {
                    key: edit_key,
                    write_ts,
                    write,
                } if edit_key == key && timestamp_in_bounds(*write_ts, &lower, &upper) => {
                    let after_resume = match (direction, resume_after) {
                        (MvccCursorDirection::Forward, Some(resume)) => *write_ts > resume,
                        (MvccCursorDirection::Reverse, Some(resume)) => *write_ts < resume,
                        (_, None) => true,
                    };
                    after_resume.then_some((*write_ts, write.clone()))
                }
                _ => None,
            })
            .collect::<BTreeMap<_, _>>();
        let base_limit = max_records
            .checked_add(staged_writes.len())
            .ok_or_else(|| {
                Error::InvalidArgument("MVCC overlay page size overflowed".to_string())
            })?;
        let base_page =
            self.base
                .write_page(key, lower, upper, resume_after, direction, base_limit)?;

        let mut merged = base_page.writes.into_iter().collect::<BTreeMap<_, _>>();
        merged.extend(staged_writes);
        let mut writes = merged
            .into_iter()
            .filter(|(timestamp, _)| {
                timestamp_in_bounds(*timestamp, &lower, &upper)
                    && match (direction, resume_after) {
                        (MvccCursorDirection::Forward, Some(resume)) => *timestamp > resume,
                        (MvccCursorDirection::Reverse, Some(resume)) => *timestamp < resume,
                        (_, None) => true,
                    }
            })
            .collect::<Vec<_>>();
        if direction == MvccCursorDirection::Reverse {
            writes.reverse();
        }
        let has_more = base_page.has_more || writes.len() > max_records;
        writes.truncate(max_records);
        Ok(MvccWritePage { writes, has_more })
    }

    fn key_page(
        &self,
        family: MvccKeyFamily,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        resume_after: Option<&[u8]>,
        max_keys: usize,
        reverse: bool,
    ) -> Result<MvccKeyPage> {
        self.base
            .key_page(family, start, end, resume_after, max_keys, reverse)
    }

    fn lock_page(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        resume_after: Option<&[u8]>,
        max_locks: usize,
        max_bytes: usize,
    ) -> Result<IntentScanPage> {
        self.base
            .lock_page(start, end, resume_after, max_locks, max_bytes)
    }

    fn recovery_frontier(&self) -> Result<Option<RecoveryFrontier>> {
        self.base.recovery_frontier()
    }

    fn export_snapshot(&self) -> Result<CapturedMvccState> {
        self.base.export_snapshot()
    }
}

impl<B: MvccBackend> MvccBackend for DeltaOverlayBackend<'_, B> {
    // This private preparation view is never pinned or published. Keeping the
    // associated type valid lets it reuse the shared MVCC preparation rules.
    type PinnedGeneration = B::PinnedGeneration;

    fn publish_atomic(&mut self, _delta: MvccDelta) -> Result<()> {
        Err(Error::NotImplemented(
            "a private MVCC command overlay cannot publish independently",
        ))
    }

    fn pin_generation(&self) -> Result<Self::PinnedGeneration> {
        Err(Error::NotImplemented(
            "a private MVCC command overlay cannot be pinned",
        ))
    }

    fn stats(&self) -> MvccStats {
        self.base.stats()
    }

    fn allocator_high_water_marks(&self) -> (TxnId, Timestamp) {
        self.base.allocator_high_water_marks()
    }
}
