use super::{Entity, EntityGeneration, allocator::EntityAllocator};

/// Stores entity state. IDs identify entities within this store.
pub struct Entities<T> {
    allocator: EntityAllocator,
    slots: Vec<Slot<T>>,
}

struct Slot<T> {
    generation: EntityGeneration,
    value: Option<T>,
}

impl<T> Default for Entities<T> {
    fn default() -> Self {
        Self {
            allocator: EntityAllocator::default(),
            slots: Vec::new(),
        }
    }
}

impl<T> Entities<T> {
    pub fn spawn(&mut self, value: T) -> Entity {
        let entity = self.allocator.alloc();
        let index = entity.index_u32() as usize;
        let slot = Slot {
            generation: entity.generation(),
            value: Some(value),
        };
        if index == self.slots.len() {
            self.slots.push(slot);
        } else {
            self.slots[index] = slot;
        }
        entity
    }

    pub fn get(&self, entity: Entity) -> Option<&T> {
        let slot = self.slots.get(entity.index_u32() as usize)?;
        if slot.generation == entity.generation() {
            slot.value.as_ref()
        } else {
            None
        }
    }

    pub fn get_mut(&mut self, entity: Entity) -> Option<&mut T> {
        let slot = self.slots.get_mut(entity.index_u32() as usize)?;
        if slot.generation == entity.generation() {
            slot.value.as_mut()
        } else {
            None
        }
    }

    /// Borrows distinct live entities so their state can be driven independently.
    pub fn get_disjoint_mut<const N: usize>(
        &mut self,
        entities: [Entity; N],
    ) -> Option<[&mut T; N]> {
        let indices = entities.map(|entity| entity.index_u32() as usize);
        let slots = self.slots.get_disjoint_mut(indices).ok()?;
        for (slot, entity) in slots.iter().zip(entities) {
            if slot.generation != entity.generation() || slot.value.is_none() {
                return None;
            }
        }
        Some(slots.map(|slot| slot.value.as_mut().expect("validated live entity")))
    }

    pub fn despawn(&mut self, entity: Entity) -> Option<T> {
        let slot = self.slots.get_mut(entity.index_u32() as usize)?;
        if slot.generation != entity.generation() {
            return None;
        }
        let value = slot.value.take()?;
        slot.generation = slot.generation.after_versions(1);
        self.allocator.free(Entity::from_index_and_generation(
            entity.index(),
            slot.generation,
        ));
        Some(value)
    }
}
