use std::num::NonZeroU32;

/// The slot occupied by an entity.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[repr(transparent)]
pub struct EntityIndex(NonZeroU32);

impl EntityIndex {
    pub const fn from_raw_u32(index: u32) -> Option<Self> {
        match NonZeroU32::new(!index) {
            Some(encoded) => Some(Self(encoded)),
            None => None,
        }
    }

    pub const fn index(self) -> u32 {
        !self.0.get()
    }
}

/// Identifies one lifetime of an entity slot.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[repr(transparent)]
pub struct EntityGeneration(u32);

impl EntityGeneration {
    pub const FIRST: Self = Self(0);

    pub const fn after_versions(self, versions: u32) -> Self {
        Self(self.0.wrapping_add(versions))
    }
}

/// Identifies a slot and generation within one entity store.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[repr(C, align(8))]
pub struct Entity {
    index: EntityIndex,
    generation: EntityGeneration,
}

impl Entity {
    pub const fn from_index_and_generation(
        index: EntityIndex,
        generation: EntityGeneration,
    ) -> Self {
        Self { index, generation }
    }

    pub const fn index(self) -> EntityIndex {
        self.index
    }

    pub const fn index_u32(self) -> u32 {
        self.index.index()
    }

    pub const fn generation(self) -> EntityGeneration {
        self.generation
    }
}
