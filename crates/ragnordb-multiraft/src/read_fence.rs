use std::hash::{DefaultHasher, Hash, Hasher};

use ragnordb_common::ids::Timestamp;

const SLOTS: usize = 65_536;

#[derive(Debug, Default)]
pub(crate) struct ReadFence {
    floor: Timestamp,
    last_commit_index: u64,
    slots: Vec<(Timestamp, u64)>,
}

impl ReadFence {
    fn slot(key: &[u8]) -> usize {
        let mut hasher = DefaultHasher::new();
        key.hash(&mut hasher);
        hasher.finish() as usize % SLOTS
    }

    fn slot_mut(&mut self, key: &[u8]) -> &mut (Timestamp, u64) {
        if self.slots.is_empty() {
            self.slots = vec![(Timestamp(0), 0); SLOTS];
        }
        &mut self.slots[Self::slot(key)]
    }

    pub(crate) fn activate(&mut self, floor: Timestamp) {
        self.floor = self.floor.max(floor);
        self.last_commit_index = 0;
        self.slots.iter_mut().for_each(|slot| slot.1 = 0);
    }

    pub(crate) fn read(&mut self, key: Option<&[u8]>, timestamp: Timestamp) -> u64 {
        let (floor, index) = match key {
            Some(key) => {
                let slot = self.slot_mut(key);
                (&mut slot.0, slot.1)
            }
            None => (&mut self.floor, self.last_commit_index),
        };
        *floor = (*floor).max(timestamp);
        index
    }

    pub(crate) fn commit_floor<'a>(&self, keys: impl Iterator<Item = &'a [u8]>) -> Timestamp {
        keys.fold(self.floor, |floor, key| {
            self.slots
                .get(Self::slot(key))
                .map_or(floor, |slot| floor.max(slot.0))
        })
    }

    pub(crate) fn record_commit<'a>(&mut self, keys: impl Iterator<Item = &'a [u8]>, index: u64) {
        self.last_commit_index = index;
        for key in keys {
            self.slot_mut(key).1 = index;
        }
    }
}
