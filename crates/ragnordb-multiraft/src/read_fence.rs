use std::hash::{DefaultHasher, Hash, Hasher};

use ragnordb_common::ids::Timestamp;

const SLOTS: usize = 1024;

#[derive(Debug)]
pub(crate) struct ReadFence {
    floor: Timestamp,
    last_commit_index: u64,
    slots: Box<[(Timestamp, u64)]>,
}

impl Default for ReadFence {
    fn default() -> Self {
        Self {
            floor: Timestamp(0),
            last_commit_index: 0,
            slots: vec![(Timestamp(0), 0); SLOTS].into_boxed_slice(),
        }
    }
}

impl ReadFence {
    fn slot(key: &[u8]) -> usize {
        let mut hasher = DefaultHasher::new();
        key.hash(&mut hasher);
        hasher.finish() as usize % SLOTS
    }

    pub(crate) fn activate(&mut self, floor: Timestamp) {
        self.floor = self.floor.max(floor);
        self.last_commit_index = 0;
        self.slots.iter_mut().for_each(|slot| slot.1 = 0);
    }

    pub(crate) fn read(&mut self, key: Option<&[u8]>, timestamp: Timestamp) -> u64 {
        let (floor, index) = match key {
            Some(key) => {
                let slot = &mut self.slots[Self::slot(key)];
                (&mut slot.0, slot.1)
            }
            None => (&mut self.floor, self.last_commit_index),
        };
        *floor = (*floor).max(timestamp);
        index
    }

    pub(crate) fn commit_floor<'a>(&self, keys: impl Iterator<Item = &'a [u8]>) -> Timestamp {
        keys.fold(self.floor, |floor, key| {
            floor.max(self.slots[Self::slot(key)].0)
        })
    }

    pub(crate) fn record_commit<'a>(&mut self, keys: impl Iterator<Item = &'a [u8]>, index: u64) {
        self.last_commit_index = index;
        for key in keys {
            self.slots[Self::slot(key)].1 = index;
        }
    }
}
