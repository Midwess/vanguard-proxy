// Adapted from Compallm SEC (9b9c92f8). Copyright 2026 The Compallm Contributors.
// Modified for Osant: yielded events removed. SPDX-License-Identifier: Elastic-2.0.

use super::future_storage::FutureStorage;
use crate::{Error, Result};
use smallvec::SmallVec;
use std::{
    any::{Any, TypeId, type_name},
    cell::{Cell, Ref, RefCell, RefMut, UnsafeCell},
    collections::HashMap,
    hash::{BuildHasherDefault, Hasher},
    marker::PhantomData,
    mem::ManuallyDrop,
    ops::{Deref, DerefMut},
    ptr::{self, NonNull},
    rc::Rc,
};

type TypeIdMap<V> = HashMap<TypeId, V, BuildHasherDefault<TypeIdHasher>>;

thread_local! {
    static COMPONENT_SLOTS: RefCell<TypeIdMap<usize>> = RefCell::default();
    static RESOURCE_SLOTS: RefCell<TypeIdMap<usize>> = RefCell::default();
}

fn register<T: 'static>(slots: &RefCell<TypeIdMap<usize>>) -> usize {
    let mut slots = slots.borrow_mut();
    let next = slots.len();
    *slots.entry(TypeId::of::<T>()).or_insert(next)
}

pub(super) struct ComponentSlot<T>(usize, PhantomData<fn() -> T>);
pub(super) struct ResourceSlot<T>(usize, PhantomData<fn() -> T>);

impl<T: 'static> ComponentSlot<T> {
    pub(super) fn new() -> Self {
        Self(COMPONENT_SLOTS.with(register::<T>), PhantomData)
    }

    pub(super) fn index(&self) -> usize {
        self.0
    }

    fn find() -> Option<Self> {
        COMPONENT_SLOTS
            .with_borrow(|slots| slots.get(&TypeId::of::<T>()).copied())
            .map(|index| Self(index, PhantomData))
    }
}

impl<T: 'static> ResourceSlot<T> {
    pub(super) fn new() -> Self {
        Self(RESOURCE_SLOTS.with(register::<T>), PhantomData)
    }

    fn find() -> Option<Self> {
        RESOURCE_SLOTS
            .with_borrow(|slots| slots.get(&TypeId::of::<T>()).copied())
            .map(|index| Self(index, PhantomData))
    }
}

#[derive(Default)]
struct TypeIdHasher(u64);

impl Hasher for TypeIdHasher {
    fn finish(&self) -> u64 {
        self.0
    }

    fn write(&mut self, bytes: &[u8]) {
        for &byte in bytes {
            self.0 = self.0.rotate_left(8).wrapping_add(u64::from(byte));
        }
    }

    #[inline]
    fn write_u64(&mut self, hash: u64) {
        self.0 = hash;
    }
}

/// Components belonging to one entity.
#[derive(Default)]
pub struct Components {
    values: ComponentValues,
    dispatch_storage: FutureStorage,
}

impl Components {
    pub(super) fn values(&self) -> &ComponentValues {
        &self.values
    }

    pub(super) fn dispatch_parts(&mut self) -> (&ComponentValues, &mut FutureStorage) {
        (&self.values, &mut self.dispatch_storage)
    }

    pub fn insert<T: 'static>(&mut self, value: T) {
        self.insert_bundle((value,));
    }

    /// Installs components together in one stable allocation.
    pub fn insert_bundle(&mut self, bundle: impl Bundle) {
        bundle.insert(self);
    }

    pub fn read<T: 'static>(&self) -> Result<Read<'_, T>> {
        self.values.read()
    }

    pub fn write<T: 'static>(&self) -> Result<Mut<'_, T>> {
        self.values.write()
    }
}

/// A tuple of components that can share one allocation.
pub trait Bundle {
    #[doc(hidden)]
    fn insert(self, components: &mut Components);
}

/// The shared allocation behind a bundle's component entries.
trait BundleCells {
    /// Drops the value in one cell while the bundle's other components live on.
    ///
    /// # Safety
    ///
    /// `cell` points at a cell of this bundle, and the caller has exclusive access to it.
    unsafe fn drop_component(&self, cell: NonNull<()>);
}

macro_rules! impl_bundle {
    ($($value:ident : $ty:ident : $index:tt),+) => {
        impl<$($ty: 'static),+> Bundle for ($($ty,)+) {
            fn insert(self, components: &mut Components) {
                let ($($value,)+) = self;
                let owner = Rc::new(($(PackedCell::new($value),)+));
                $(components.values.insert(&owner, |bundle| &bundle.$index);)+
            }
        }

        impl<$($ty: 'static),+> BundleCells for ($(PackedCell<$ty>,)+) {
            unsafe fn drop_component(&self, cell: NonNull<()>) {
                $(
                    if ptr::eq(cell.as_ptr().cast_const(), ptr::from_ref(&self.$index).cast()) {
                        // SAFETY: The caller has exclusive access to this cell.
                        unsafe { self.$index.drop_value() };
                        return;
                    }
                )+
            }
        }
    };
}

impl_bundle!(a: A: 0);
impl_bundle!(a: A: 0, b: B: 1);
impl_bundle!(a: A: 0, b: B: 1, c: C: 2);
impl_bundle!(a: A: 0, b: B: 1, c: C: 2, d: D: 3);
impl_bundle!(a: A: 0, b: B: 1, c: C: 2, d: D: 3, e: E: 4);
impl_bundle!(a: A: 0, b: B: 1, c: C: 2, d: D: 3, e: E: 4, f: F: 5);
impl_bundle!(a: A: 0, b: B: 1, c: C: 2, d: D: 3, e: E: 4, f: F: 5, g: G: 6);
impl_bundle!(a: A: 0, b: B: 1, c: C: 2, d: D: 3, e: E: 4, f: F: 5, g: G: 6, h: H: 7);
// Vanguard: bundles of up to twelve components; see VANGUARD.md.
impl_bundle!(a: A: 0, b: B: 1, c: C: 2, d: D: 3, e: E: 4, f: F: 5, g: G: 6, h: H: 7, i: I: 8);
impl_bundle!(a: A: 0, b: B: 1, c: C: 2, d: D: 3, e: E: 4, f: F: 5, g: G: 6, h: H: 7, i: I: 8, j: J: 9);
impl_bundle!(a: A: 0, b: B: 1, c: C: 2, d: D: 3, e: E: 4, f: F: 5, g: G: 6, h: H: 7, i: I: 8, j: J: 9, k: K: 10);
impl_bundle!(a: A: 0, b: B: 1, c: C: 2, d: D: 3, e: E: 4, f: F: 5, g: G: 6, h: H: 7, i: I: 8, j: J: 9, k: K: 10, l: L: 11);

/// One component of a bundle. The bundle's vtable drops the component, so an
/// entry is a cell pointer and the bundle pointer.
struct ComponentEntry {
    cell: NonNull<()>,
    owner: Rc<dyn BundleCells>,
}

struct PackedCell<T> {
    value: UnsafeCell<ManuallyDrop<RefCell<T>>>,
    occupied: Cell<bool>,
}

impl<T> PackedCell<T> {
    fn new(value: T) -> Self {
        Self {
            value: UnsafeCell::new(ManuallyDrop::new(RefCell::new(value))),
            occupied: Cell::new(true),
        }
    }

    unsafe fn drop_value(&self) {
        if self.occupied.replace(false) {
            // SAFETY: The slot is being removed exclusively, or its allocation
            // is being dropped. The occupied flag prevents a second drop.
            unsafe { ManuallyDrop::drop(&mut *self.value.get()) };
        }
    }
}

impl<T> Drop for PackedCell<T> {
    fn drop(&mut self) {
        // SAFETY: Exclusive ownership excludes all live borrows during destruction.
        unsafe { self.drop_value() };
    }
}

impl Drop for ComponentEntry {
    fn drop(&mut self) {
        // SAFETY: The entry was created with a cell of this owner, and dropping it
        // needs exclusive access to the collection that holds the only entry for it.
        unsafe { self.owner.drop_component(self.cell) };
    }
}

#[derive(Default)]
pub(super) struct ComponentValues(SmallVec<[Option<ComponentEntry>; 4]>);

impl ComponentValues {
    fn insert<T: 'static, P: BundleCells + 'static>(
        &mut self,
        owner: &Rc<P>,
        cell: impl FnOnce(&P) -> &PackedCell<T>,
    ) {
        let index = ComponentSlot::<T>::new().index();
        if index >= self.0.len() {
            self.0.resize_with(index + 1, || None);
        }
        self.0[index].replace(ComponentEntry {
            cell: NonNull::from(cell(owner)).cast(),
            owner: Rc::clone(owner) as Rc<dyn BundleCells>,
        });
    }

    fn read<T: 'static>(&self) -> Result<Read<'_, T>> {
        self.read_at(&ComponentSlot::find().ok_or_else(missing_component::<T>)?)
    }

    pub(super) fn read_at<T: 'static>(&self, slot: &ComponentSlot<T>) -> Result<Read<'_, T>> {
        self.cell(slot)?
            .try_borrow()
            .map(|value| Read(Borrow::Local(value)))
            .map_err(|_| borrowed::<T>())
    }

    fn write<T: 'static>(&self) -> Result<Mut<'_, T>> {
        self.write_at(&ComponentSlot::find().ok_or_else(missing_component::<T>)?)
    }

    pub(super) fn write_at<T: 'static>(&self, slot: &ComponentSlot<T>) -> Result<Mut<'_, T>> {
        self.cell(slot)?
            .try_borrow_mut()
            .map(|value| Mut(Borrow::Local(value)))
            .map_err(|_| borrowed::<T>())
    }

    fn cell<T: 'static>(&self, slot: &ComponentSlot<T>) -> Result<&RefCell<T>> {
        let entry = self
            .0
            .get(slot.index())
            .and_then(Option::as_ref)
            .ok_or_else(missing_component::<T>)?;
        // SAFETY: The registry assigns the slot only to T. Its live entry points
        // at an initialized PackedCell<T> in the retained Rc allocation.
        Ok(unsafe {
            &*entry
                .cell
                .cast::<PackedCell<T>>()
                .as_ref()
                .value
                .get()
                .cast()
        })
    }
}

/// Resources shared by the handlers on a schedule.
#[derive(Default)]
pub struct World {
    resources: Vec<Option<Box<dyn Any>>>,
    thread: PhantomData<Rc<()>>,
}

impl World {
    pub fn insert_resource<T: 'static>(&mut self, resource: T) {
        let index = ResourceSlot::<T>::new().0;
        if index >= self.resources.len() {
            self.resources.resize_with(index + 1, || None);
        }
        self.resources[index] = Some(Box::new(resource));
    }

    pub fn resource<T: 'static>(&self) -> Result<Res<'_, T>> {
        self.resource_at(&ResourceSlot::find().ok_or_else(missing_resource::<T>)?)
    }

    pub(super) fn resource_at<T: 'static>(&self, slot: &ResourceSlot<T>) -> Result<Res<'_, T>> {
        self.resources
            .get(slot.0)
            .and_then(Option::as_deref)
            .and_then(|value| value.downcast_ref())
            .map(Res)
            .ok_or_else(missing_resource::<T>)
    }
}

/// Shared access to an entity component.
pub struct Read<'a, T>(Borrow<Ref<'a, T>, &'a T>);

/// Exclusive access to an entity component.
pub struct Mut<'a, T>(Borrow<RefMut<'a, T>, &'a mut T>);

/// Shared access to a world resource.
pub struct Res<'a, T>(pub(super) &'a T);

enum Borrow<L, S> {
    Local(L),
    Shared(S),
}

impl<'a, T> Read<'a, T> {
    pub(super) fn shared(value: &'a T) -> Self {
        Self(Borrow::Shared(value))
    }
}

impl<'a, T> Mut<'a, T> {
    pub(super) fn shared(value: &'a mut T) -> Self {
        Self(Borrow::Shared(value))
    }
}

impl<T> Deref for Read<'_, T> {
    type Target = T;

    fn deref(&self) -> &T {
        match &self.0 {
            Borrow::Local(value) => value,
            Borrow::Shared(value) => value,
        }
    }
}

impl<T> Deref for Mut<'_, T> {
    type Target = T;

    fn deref(&self) -> &T {
        match &self.0 {
            Borrow::Local(value) => value,
            Borrow::Shared(value) => value,
        }
    }
}

impl<T> DerefMut for Mut<'_, T> {
    fn deref_mut(&mut self) -> &mut T {
        match &mut self.0 {
            Borrow::Local(value) => value,
            Borrow::Shared(value) => value,
        }
    }
}

impl<T> Deref for Res<'_, T> {
    type Target = T;

    fn deref(&self) -> &T {
        self.0
    }
}

fn missing_component<T>() -> Error {
    Error::MissingComponent(type_name::<T>())
}

fn missing_resource<T>() -> Error {
    Error::MissingResource(type_name::<T>())
}

fn borrowed<T>() -> Error {
    Error::ComponentBorrowed(type_name::<T>())
}

impl<'a, T> From<&'a T> for Read<'a, T> {
    fn from(value: &'a T) -> Self {
        Self::shared(value)
    }
}
