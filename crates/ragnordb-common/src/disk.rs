use std::{
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex, MutexGuard,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use crate::{Error, Result};

const THROTTLE_SHARE: u64 = 32;
const SAMPLE_INTERVAL: Duration = Duration::from_millis(200);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DiskState {
    Healthy,
    Throttled,
    UserWritesDisabled,
}

impl DiskState {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Healthy => "healthy",
            Self::Throttled => "throttled",
            Self::UserWritesDisabled => "user_writes_disabled",
        }
    }

    fn next(self, headroom: u64, reserve: u64) -> Self {
        let margin = reserve / 4;
        let below = |limit: u64, inside: bool| {
            headroom < limit.saturating_add(if inside { margin } else { 0 })
        };
        if below(reserve, self == Self::UserWritesDisabled) {
            Self::UserWritesDisabled
        } else if below(reserve.saturating_mul(2), self != Self::Healthy) {
            Self::Throttled
        } else {
            Self::Healthy
        }
    }
}

#[derive(Debug)]
struct DiskSample {
    state: DiskState,
    allowance: u64,
    taken_at: Instant,
}

#[derive(Debug)]
pub struct NodeDisk {
    path: Option<PathBuf>,
    reserve: u64,
    available: AtomicU64,
    unflushed: AtomicU64,
    reserved: AtomicU64,
    sample: Mutex<DiskSample>,
}

impl NodeDisk {
    pub fn unlimited() -> Arc<Self> {
        Arc::new(Self::new(None, 0, u64::MAX))
    }

    pub fn open(path: &Path, reserve: u64) -> Result<Arc<Self>> {
        if reserve == 0 {
            return Ok(Self::unlimited());
        }
        Ok(Arc::new(Self::new(
            Some(path.to_path_buf()),
            reserve,
            available_bytes(path)?,
        )))
    }

    fn new(path: Option<PathBuf>, reserve: u64, available: u64) -> Self {
        let disk = Self {
            path,
            reserve,
            available: AtomicU64::new(available),
            unflushed: AtomicU64::new(0),
            reserved: AtomicU64::new(0),
            sample: Mutex::new(DiskSample {
                state: DiskState::Healthy,
                allowance: 0,
                taken_at: Instant::now(),
            }),
        };
        disk.resample(available, 0);
        disk
    }

    pub fn refresh(&self, unflushed: u64) -> Result<()> {
        let age = self.sample().taken_at.elapsed();
        if let Some(path) = &self.path
            && age >= SAMPLE_INTERVAL
        {
            self.resample(available_bytes(path)?, unflushed);
        }
        Ok(())
    }

    fn resample(&self, available: u64, unflushed: u64) {
        self.available.store(available, Ordering::Release);
        self.unflushed.store(unflushed, Ordering::Release);
        let headroom = self.headroom();
        let mut sample = self.sample();
        sample.state = sample.state.next(headroom, self.reserve);
        sample.taken_at = Instant::now();
        let spare = headroom.saturating_sub(self.reserve);
        sample.allowance = match sample.state {
            DiskState::Healthy => spare,
            DiskState::Throttled => spare / THROTTLE_SHARE,
            DiskState::UserWritesDisabled => 0,
        };
    }

    fn sample(&self) -> MutexGuard<'_, DiskSample> {
        self.sample
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub fn state(&self) -> DiskState {
        self.sample().state
    }

    pub fn available(&self) -> u64 {
        self.available.load(Ordering::Acquire)
    }

    pub fn reserved(&self) -> u64 {
        self.reserved.load(Ordering::Acquire)
    }

    pub fn headroom(&self) -> u64 {
        self.available()
            .saturating_sub(self.unflushed.load(Ordering::Acquire))
            .saturating_sub(self.reserved())
    }

    pub fn ensure_user_writes(&self) -> Result<()> {
        match self.state() {
            DiskState::UserWritesDisabled => Err(self.full("user writes are disabled")),
            _ => Ok(()),
        }
    }

    pub fn admit_user(&self, bytes: u64) -> Result<()> {
        let mut sample = self.sample();
        match sample.allowance.checked_sub(bytes) {
            Some(left) => {
                sample.allowance = left;
                Ok(())
            }
            None => {
                drop(sample);
                Err(self.full("the write allowance is used up"))
            }
        }
    }

    pub fn try_reserve(self: &Arc<Self>, bytes: u64) -> Result<DiskReservation> {
        let limit = self
            .available()
            .saturating_sub(self.unflushed.load(Ordering::Acquire))
            .saturating_sub(self.reserve / 2);
        self.reserved
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |reserved| {
                reserved.checked_add(bytes).filter(|next| *next <= limit)
            })
            .map_err(|_| self.full("background work does not fit"))?;
        Ok(DiskReservation {
            disk: self.clone(),
            bytes,
        })
    }

    fn full(&self, what: &str) -> Error {
        Error::ResourceExhausted {
            reason: format!(
                "node disk is low: {what}, {} bytes are free and {} are kept in reserve",
                self.available(),
                self.reserve
            ),
        }
    }
}

#[derive(Debug)]
pub struct DiskReservation {
    disk: Arc<NodeDisk>,
    bytes: u64,
}

impl Drop for DiskReservation {
    fn drop(&mut self) {
        self.disk.reserved.fetch_sub(self.bytes, Ordering::AcqRel);
    }
}

fn available_bytes(path: &Path) -> Result<u64> {
    let stat = rustix::fs::statvfs(path).map_err(|error| Error::TabletUnavailable {
        reason: format!("read free space of {}: {error}", path.display()),
    })?;
    Ok(stat.f_bavail.saturating_mul(stat.f_frsize))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn states_change_with_hysteresis_and_allowances_bound_admission() {
        let disk = Arc::new(NodeDisk::new(None, 100, 1_000));
        let state_at = |available| {
            disk.resample(available, 0);
            disk.state()
        };
        assert_eq!(state_at(200), DiskState::Healthy);
        assert_eq!(state_at(199), DiskState::Throttled);
        assert_eq!(state_at(224), DiskState::Throttled);
        assert_eq!(state_at(225), DiskState::Healthy);
        assert_eq!(state_at(99), DiskState::UserWritesDisabled);
        assert_eq!(state_at(124), DiskState::UserWritesDisabled);
        assert!(disk.ensure_user_writes().is_err());
        assert_eq!(state_at(125), DiskState::Throttled);

        disk.resample(1_000, 500);
        assert!(disk.admit_user(401).is_err());
        disk.admit_user(400).unwrap();
        assert!(disk.admit_user(1).is_err());

        let compaction = disk.try_reserve(450).unwrap();
        assert!(disk.try_reserve(1).is_err());
        assert_eq!(disk.headroom(), 50);
        drop(compaction);
        assert_eq!(disk.headroom(), 500);
        assert!(NodeDisk::unlimited().admit_user(u64::MAX).is_ok());
    }
}
