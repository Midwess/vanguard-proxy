//! Thread-safe component storage for a single SEC schedule. Only the declaration,
//! component set and work indices cross threads. Futures and their borrows stay local.
use super::super::state::Res;
use super::{
    AsyncComponent, EventMatcher, FutureStorage, Handler, HandlerResult, StoredFuture,
    function_system::HandlerOutput,
    param::{Param, for_each_parameter_tuple},
};
use crate::{Error, Mut, Read, Result};
use smallvec::SmallVec;
use std::{
    any::{Any, TypeId, type_name},
    collections::HashMap,
    ops::AsyncFn,
};
use tokio::sync::{RwLock, RwLockReadGuard, RwLockWriteGuard};

type Value = Box<dyn Any + Send + Sync>;

/// One entity's components and immutable resources. Share the same instance
/// across dispatches to coordinate their access to the same values.
#[derive(Default)]
pub struct SharedComponents {
    values: HashMap<TypeId, RwLock<Value>>,
    resources: HashMap<TypeId, Value>,
}

impl SharedComponents {
    pub fn insert<T: Send + Sync + 'static>(&mut self, value: T) {
        self.values
            .insert(TypeId::of::<T>(), RwLock::new(Box::new(value)));
    }

    pub fn insert_resource<T: Send + Sync + 'static>(&mut self, value: T) {
        self.resources.insert(TypeId::of::<T>(), Box::new(value));
    }

    pub async fn read<T: Send + Sync + 'static>(&self) -> Result<RwLockReadGuard<'_, T>> {
        let value = self
            .values
            .get(&TypeId::of::<T>())
            .ok_or(Error::MissingComponent(type_name::<T>()))?;
        Ok(RwLockReadGuard::map(value.read().await, |v| {
            v.downcast_ref().expect("typed component")
        }))
    }

    pub async fn write<T: Send + Sync + 'static>(
        &self,
    ) -> Result<tokio::sync::RwLockMappedWriteGuard<'_, T>> {
        let value = self
            .values
            .get(&TypeId::of::<T>())
            .ok_or(Error::MissingComponent(type_name::<T>()))?;
        Ok(RwLockWriteGuard::map(value.write().await, |v| {
            v.downcast_mut().expect("typed component")
        }))
    }
}

#[derive(Clone, Copy)]
pub(in crate::orchestrator) struct Requirement {
    id: TypeId,
    name: &'static str,
    write: bool,
}

impl Requirement {
    fn new<T: 'static>(write: bool) -> Self {
        Self {
            id: TypeId::of::<T>(),
            name: type_name::<T>(),
            write,
        }
    }

    pub(in crate::orchestrator) fn conflicts(self, other: Self) -> bool {
        self.id == other.id && (self.write || other.write)
    }
}

enum Guard<'a> {
    Read(RwLockReadGuard<'a, Value>),
    Write(RwLockWriteGuard<'a, Value>),
}

enum Binding<'a> {
    Read(&'a dyn Any),
    Write(Option<&'a mut dyn Any>),
}

pub(in crate::orchestrator) struct Bindings<'a> {
    values: SmallVec<[(TypeId, Binding<'a>); 4]>,
    resources: &'a HashMap<TypeId, Value>,
}

trait SharedParam: Param + 'static {
    fn declare(access: &mut Vec<Requirement>);
    fn get<'a>(values: &mut Bindings<'a>) -> Result<Self::Item<'a>>;
}

impl SharedParam for () {
    fn declare(_: &mut Vec<Requirement>) {}
    fn get(_: &mut Bindings<'_>) -> Result<()> {
        Ok(())
    }
}

impl<T: Send + Sync + 'static> SharedParam for Read<'static, T> {
    fn declare(access: &mut Vec<Requirement>) {
        access.push(Requirement::new::<T>(false));
    }
    fn get<'a>(values: &mut Bindings<'a>) -> Result<Read<'a, T>> {
        values
            .values
            .iter()
            .find_map(|(_, value)| match value {
                Binding::Read(value) => (*value).downcast_ref().map(Read::shared),
                _ => None,
            })
            .ok_or(Error::MissingComponent(type_name::<T>()))
    }
}

impl<T: Send + Sync + 'static> SharedParam for Mut<'static, T> {
    fn declare(access: &mut Vec<Requirement>) {
        access.push(Requirement::new::<T>(true));
    }
    fn get<'a>(values: &mut Bindings<'a>) -> Result<Mut<'a, T>> {
        values
            .values
            .iter_mut()
            .find_map(|(id, value)| match value {
                Binding::Write(value) if *id == TypeId::of::<T>() => {
                    value.take()?.downcast_mut().map(Mut::shared)
                }
                _ => None,
            })
            .ok_or(Error::MissingComponent(type_name::<T>()))
    }
}

impl<T: Send + Sync + 'static> SharedParam for Res<'static, T> {
    fn declare(_: &mut Vec<Requirement>) {}
    fn get<'a>(values: &mut Bindings<'a>) -> Result<Res<'a, T>> {
        values
            .resources
            .get(&TypeId::of::<T>())
            .and_then(|v| v.downcast_ref())
            .map(Res)
            .ok_or(Error::MissingResource(type_name::<T>()))
    }
}

pub(in crate::orchestrator) trait SharedHandler<P>:
    Handler<P> + Send + Sync + 'static
{
    fn requirements(access: &mut Vec<Requirement>);
    fn invoke<'a>(
        &'a self,
        values: Bindings<'a>,
        events: EventMatcher<'a>,
    ) -> impl Future<Output = HandlerResult> + 'a;
}

macro_rules! shared_handler {
    ($($p:ident),*) => {
        impl<F, O, $($p,)*> SharedHandler<($($p,)*)> for F
        where
            O: HandlerOutput + 'static,
            O::Receiver: SharedParam,
            $($p: SharedParam,)*
            F: Handler<($($p,)*)> + Send + Sync + 'static
             + for<'a> AsyncFn($($p::Item<'a>),*) -> std::result::Result<O, O::Error>,
        {
            fn requirements(access: &mut Vec<Requirement>) {
                O::Receiver::declare(access);
                $($p::declare(access);)*
            }

            async fn invoke<'a>(&'a self, mut values: Bindings<'a>, events: EventMatcher<'a>) -> HandlerResult {
                let receiver = O::Receiver::get(&mut values)?;
                let output = self($($p::get(&mut values)?),*).await;
                O::complete(output, receiver, events)
            }
        }
    };
}
shared_handler!();
for_each_parameter_tuple!(shared_handler);
shared_handler!(A, B, C, D, E, G, H, I, J);

pub(in crate::orchestrator) trait SharedSystem: Send + Sync {
    fn access(&self) -> &[Requirement];
    fn run<'a>(
        &'a self,
        entity: &'a SharedComponents,
        events: EventMatcher<'a>,
        storage: &'a FutureStorage,
    ) -> StoredFuture<'a>;
}

struct Function<F, P> {
    component: AsyncComponent<F, P>,
    access: Vec<Requirement>,
}

impl<F: SharedHandler<P>, P: 'static> SharedSystem for Function<F, P> {
    fn access(&self) -> &[Requirement] {
        &self.access
    }

    fn run<'a>(
        &'a self,
        entity: &'a SharedComponents,
        events: EventMatcher<'a>,
        storage: &'a FutureStorage,
    ) -> StoredFuture<'a> {
        storage.store(async move {
            let mut guards = SmallVec::<[Guard<'_>; 4]>::new();
            for item in &self.access {
                let lock = entity
                    .values
                    .get(&item.id)
                    .ok_or(Error::MissingComponent(item.name))?;
                guards.push(if item.write {
                    Guard::Write(lock.write().await)
                } else {
                    Guard::Read(lock.read().await)
                });
            }
            let values = self
                .access
                .iter()
                .zip(guards.iter_mut())
                .map(|(req, guard)| {
                    (
                        req.id,
                        match guard {
                            Guard::Read(g) => Binding::Read(g.as_ref()),
                            Guard::Write(g) => Binding::Write(Some(g.as_mut())),
                        },
                    )
                })
                .collect();
            self.component
                .function
                .invoke(
                    Bindings {
                        values,
                        resources: &entity.resources,
                    },
                    events,
                )
                .await
        })
    }
}

pub(in crate::orchestrator) fn compile_shared<F: SharedHandler<P>, P: 'static>(
    component: AsyncComponent<F, P>,
) -> Result<Box<dyn SharedSystem>> {
    let mut access = Vec::new();
    F::requirements(&mut access);
    // A total order across declarations prevents opposite parameter orders
    // from deadlocking. Repeated reads need one guard, even with a waiting writer.
    access.sort_unstable_by_key(|a| a.id);
    if access.windows(2).any(|pair| pair[0].conflicts(pair[1])) {
        return Err(Error::ConflictingAccess);
    }
    access.dedup_by_key(|a| a.id);
    Ok(Box::new(Function { component, access }))
}
