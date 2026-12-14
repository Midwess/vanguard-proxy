use super::{Entity, EntityGeneration, EntityIndex};
use std::sync::atomic::{AtomicU32, AtomicUsize, Ordering::Relaxed};

#[derive(Default)]
pub(super) struct EntityAllocator {
    recycled: Vec<Entity>,
    available: AtomicUsize,
    next_index: AtomicU32,
}

impl EntityAllocator {
    pub(super) fn alloc(&self) -> Entity {
        // The counter wraps when the recycled list is empty. Those values fall outside the list.
        let slot = self.available.fetch_sub(1, Relaxed).wrapping_sub(1);
        if let Some(entity) = self.recycled.get(slot) {
            return *entity;
        }

        let index = self
            .next_index
            .try_update(Relaxed, Relaxed, |index| index.checked_add(1))
            .expect("entity index space exhausted");
        let index = EntityIndex::from_raw_u32(index).expect("allocated index below u32::MAX");
        Entity::from_index_and_generation(index, EntityGeneration::FIRST)
    }

    pub(super) fn free(&mut self, entity: Entity) {
        let available = *self.available.get_mut();
        let keep = if available <= self.recycled.len() {
            available
        } else {
            0
        };
        self.recycled.truncate(keep);
        self.recycled.push(entity);
        *self.available.get_mut() = self.recycled.len();
    }
}
