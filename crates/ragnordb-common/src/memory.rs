use std::sync::{
    Arc, OnceLock,
    atomic::{AtomicUsize, Ordering},
};

use crate::{Error, Result};

pub const DEFAULT_NODE_MEMORY_BYTES: usize = 2 * 1024 * 1024 * 1024;
pub const MIN_NODE_MEMORY_BYTES: usize = 512 * 1024 * 1024;

static NODE_MEMORY: OnceLock<Arc<NodeMemory>> = OnceLock::new();

pub fn node_memory() -> &'static Arc<NodeMemory> {
    NODE_MEMORY.get_or_init(|| Arc::new(NodeMemory::partition(DEFAULT_NODE_MEMORY_BYTES)))
}

pub fn configure_node_memory(limit_bytes: usize) -> Result<()> {
    if limit_bytes < MIN_NODE_MEMORY_BYTES {
        return Err(Error::Configuration(format!(
            "memory_limit_bytes must be at least {MIN_NODE_MEMORY_BYTES}"
        )));
    }
    if NODE_MEMORY
        .get_or_init(|| Arc::new(NodeMemory::partition(limit_bytes)))
        .limit_bytes
        != limit_bytes
    {
        return Err(Error::Configuration(
            "node memory was already configured with another limit".to_string(),
        ));
    }
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MemoryUse {
    Request,
    Query,
    Transaction,
    Transport,
    Table,
    Flush,
    Snapshot,
}

impl MemoryUse {
    pub const ALL: [Self; 7] = [
        Self::Request,
        Self::Query,
        Self::Transaction,
        Self::Transport,
        Self::Table,
        Self::Flush,
        Self::Snapshot,
    ];

    pub const fn name(self) -> &'static str {
        match self {
            Self::Request => "request",
            Self::Query => "query",
            Self::Transaction => "transaction",
            Self::Transport => "transport",
            Self::Table => "table",
            Self::Flush => "flush",
            Self::Snapshot => "snapshot",
        }
    }
}

#[derive(Debug)]
pub struct NodeMemory {
    limit_bytes: usize,
    memtable_bytes: usize,
    block_cache_bytes: usize,
    general_bytes: usize,
    user_bytes: usize,
    used: AtomicUsize,
    user_used: AtomicUsize,
    uses: [AtomicUsize; MemoryUse::ALL.len()],
    rejections: AtomicUsize,
}

impl NodeMemory {
    pub fn partition(limit_bytes: usize) -> Self {
        let memtable_bytes = limit_bytes / 2;
        let block_cache_bytes = limit_bytes / 8;
        let general_bytes = limit_bytes - memtable_bytes - block_cache_bytes;
        Self {
            limit_bytes,
            memtable_bytes,
            block_cache_bytes,
            general_bytes,
            user_bytes: general_bytes - general_bytes / 4,
            used: AtomicUsize::new(0),
            user_used: AtomicUsize::new(0),
            uses: Default::default(),
            rejections: AtomicUsize::new(0),
        }
    }

    pub fn limit_bytes(&self) -> usize {
        self.limit_bytes
    }

    pub fn memtable_bytes(&self) -> usize {
        self.memtable_bytes
    }

    pub fn block_cache_bytes(&self) -> usize {
        self.block_cache_bytes
    }

    pub fn general_bytes(&self) -> usize {
        self.general_bytes
    }

    pub fn used_bytes(&self) -> usize {
        self.used.load(Ordering::Relaxed)
    }

    pub fn used_by(&self, usage: MemoryUse) -> usize {
        self.uses[usage as usize].load(Ordering::Relaxed)
    }

    pub fn rejections(&self) -> usize {
        self.rejections.load(Ordering::Relaxed)
    }

    pub fn charge(self: &Arc<Self>, usage: MemoryUse) -> MemoryCharge {
        MemoryCharge {
            memory: self.clone(),
            usage,
            user: AtomicUsize::new(0),
            progress: AtomicUsize::new(0),
        }
    }

    fn admit_user(&self, usage: MemoryUse, bytes: usize) -> Result<()> {
        let within = |counter: &AtomicUsize, limit: usize| {
            counter
                .fetch_update(Ordering::AcqRel, Ordering::Relaxed, |used| {
                    used.checked_add(bytes).filter(|next| *next <= limit)
                })
                .is_ok()
        };
        if within(&self.user_used, self.user_bytes) {
            if within(&self.used, self.general_bytes) {
                self.uses[usage as usize].fetch_add(bytes, Ordering::Relaxed);
                return Ok(());
            }
            self.user_used.fetch_sub(bytes, Ordering::AcqRel);
        }
        self.rejections.fetch_add(1, Ordering::Relaxed);
        Err(Error::ResourceExhausted {
            reason: format!(
                "node memory is full: {} needs {bytes} bytes, {} of {} are in use",
                usage.name(),
                self.used_bytes(),
                self.general_bytes
            ),
        })
    }
}

#[derive(Debug)]
pub struct MemoryCharge {
    memory: Arc<NodeMemory>,
    usage: MemoryUse,
    user: AtomicUsize,
    progress: AtomicUsize,
}

impl MemoryCharge {
    pub fn bytes(&self) -> usize {
        self.user.load(Ordering::Relaxed) + self.progress.load(Ordering::Relaxed)
    }

    pub fn try_grow(&self, bytes: usize) -> Result<()> {
        self.memory.admit_user(self.usage, bytes)?;
        self.user.fetch_add(bytes, Ordering::AcqRel);
        Ok(())
    }

    pub fn grow_for_progress(&self, bytes: usize) {
        self.memory.used.fetch_add(bytes, Ordering::AcqRel);
        self.memory.uses[self.usage as usize].fetch_add(bytes, Ordering::Relaxed);
        self.progress.fetch_add(bytes, Ordering::AcqRel);
    }

    pub fn release(&self) {
        let user = self.user.swap(0, Ordering::AcqRel);
        let total = user + self.progress.swap(0, Ordering::AcqRel);
        self.memory.uses[self.usage as usize].fetch_sub(total, Ordering::Relaxed);
        self.memory.used.fetch_sub(total, Ordering::AcqRel);
        self.memory.user_used.fetch_sub(user, Ordering::AcqRel);
    }
}

impl Drop for MemoryCharge {
    fn drop(&mut self) {
        self.release();
    }
}

pub fn progress_charge(usage: MemoryUse, bytes: usize) -> MemoryCharge {
    let charge = node_memory().charge(usage);
    charge.grow_for_progress(bytes);
    charge
}

pub fn process_rss_bytes() -> Option<u64> {
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    let line = status
        .lines()
        .find_map(|line| line.strip_prefix("VmRSS:"))?;
    let kib: u64 = line.trim().strip_suffix("kB")?.trim().parse().ok()?;
    kib.checked_mul(1024)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn user_work_is_rejected_while_progress_continues_and_every_byte_returns() {
        let memory = Arc::new(NodeMemory::partition(800));
        let query = memory.charge(MemoryUse::Query);
        assert!(query.try_grow(226).is_err());
        assert!(query.try_grow(usize::MAX).is_err());
        query.try_grow(225).unwrap();
        assert!(memory.charge(MemoryUse::Request).try_grow(1).is_err());

        let transport = memory.charge(MemoryUse::Transport);
        transport.grow_for_progress(100);
        query.release();
        assert!(query.try_grow(201).is_err());
        query.try_grow(200).unwrap();
        assert_eq!(memory.used_bytes(), 300);
        assert_eq!(memory.used_by(MemoryUse::Query), 200);

        drop((query, transport));
        assert_eq!(memory.used_bytes(), 0);
        assert_eq!(memory.user_used.load(Ordering::Relaxed), 0);
        assert_eq!(memory.rejections(), 4);
    }
}
