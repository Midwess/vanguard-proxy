// Adapted from Compallm SEC (9b9c92f8). Copyright 2026 The Compallm Contributors.
// Modified for Osant: yielded events removed. SPDX-License-Identifier: Elastic-2.0.

use super::{
    Access, ComponentValues, EventMatcher, FutureStorage, HandlerResult, StoredFuture, System,
    World,
    param::{Param, for_each_parameter_tuple, validate_access},
};
use crate::{Error, Mut, Result};
use std::{any::Any, future::Future, marker::PhantomData, ops::AsyncFn, result};

pub struct AsyncComponent<F, Params> {
    pub(super) function: F,
    params: PhantomData<fn() -> Params>,
}

impl<F: Clone, Params> Clone for AsyncComponent<F, Params> {
    fn clone(&self) -> Self {
        Self {
            function: self.function.clone(),
            params: PhantomData,
        }
    }
}

impl<F, Params> AsyncComponent<F, Params> {
    #[expect(
        private_bounds,
        reason = "The declaration API infers parameters through the internal handler trait."
    )]
    pub fn new(function: F) -> Self
    where
        F: Handler<Params>,
    {
        Self {
            function,
            params: PhantomData,
        }
    }

    pub(in crate::orchestrator) fn compile(self) -> Result<(Box<dyn System>, Vec<Access>)>
    where
        F: Handler<Params> + 'static,
        Params: 'static,
    {
        let mut access = Vec::new();
        let state = F::bind(&mut access);
        validate_access(&access)?;
        Ok((
            Box::new(FunctionSystem {
                declaration: self,
                state,
            }),
            access,
        ))
    }
}

struct FunctionSystem<F: Handler<P>, P> {
    declaration: AsyncComponent<F, P>,
    state: F::State,
}

impl<F: Handler<Params>, Params> System for FunctionSystem<F, Params> {
    fn can_emit(&self) -> bool {
        F::CAN_EMIT
    }

    fn run<'a>(
        &'a self,
        components: &'a ComponentValues,
        world: &'a World,
        events: EventMatcher<'a>,
        storage: &'a FutureStorage,
    ) -> StoredFuture<'a> {
        let work = self
            .declaration
            .function
            .run(&self.state, components, world, events);
        storage.store(work)
    }
}

pub(in crate::orchestrator) trait Handler<Params> {
    const CAN_EMIT: bool;
    type State: 'static;
    fn run(
        &self,
        state: &Self::State,
        components: &ComponentValues,
        world: &World,
        events: EventMatcher<'_>,
    ) -> impl Future<Output = HandlerResult>;
    fn bind(output: &mut Vec<Access>) -> Self::State;
}

/// Delivers a handler's result to `Returned<Self>`, preserving its error type.
pub trait ReturnValue: Sized + 'static {
    type Error: std::error::Error + 'static;
}

/// Install an empty slot in the dispatch components before running returning handlers.
/// At most one handler may return this type per dispatch.
pub struct Returned<T: ReturnValue>(Option<result::Result<T, T::Error>>);

impl<T: ReturnValue> Default for Returned<T> {
    fn default() -> Self {
        Self(None)
    }
}

impl<T: ReturnValue> Returned<T> {
    pub fn take(&mut self) -> Option<result::Result<T, T::Error>> {
        self.0.take()
    }
}

pub(in crate::orchestrator) trait HandlerOutput: Sized {
    const CAN_EMIT: bool;
    type Error;
    type Receiver: Param;

    fn complete(
        result: result::Result<Self, Self::Error>,
        receiver: <Self::Receiver as Param>::Item<'_>,
        events: EventMatcher<'_>,
    ) -> HandlerResult;
}

impl HandlerOutput for () {
    const CAN_EMIT: bool = false;
    type Error = Error;
    type Receiver = ();

    fn complete(result: Result<Self>, _: (), _: EventMatcher<'_>) -> HandlerResult {
        result.map(|()| None)
    }
}

// Vanguard: see VANGUARD.md.
/// Whether the current dispatch continues after a handler returns.
///
/// `Stop` ends the dispatch successfully: no later handler or event block for this
/// dispatch starts, handlers still running beside it are dropped as they are after an
/// error, and pending follow-up events are discarded. Use it when a handler has fully
/// answered the work, not to report a failure.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Flow {
    Continue,
    Stop,
}

impl HandlerOutput for Flow {
    const CAN_EMIT: bool = false;
    type Error = Error;
    type Receiver = ();

    fn complete(result: Result<Self>, _: (), _: EventMatcher<'_>) -> HandlerResult {
        match result? {
            Flow::Continue => Ok(None),
            Flow::Stop => Err(Error::Stopped),
        }
    }
}

impl<E: Any> HandlerOutput for Option<E> {
    const CAN_EMIT: bool = true;
    type Error = Error;
    type Receiver = ();

    fn complete(result: Result<Self>, _: (), events: EventMatcher<'_>) -> HandlerResult {
        Ok(result?.and_then(|event| events.matching_blocks(&event)))
    }
}

impl<T: ReturnValue> HandlerOutput for T {
    const CAN_EMIT: bool = false;
    type Error = T::Error;
    type Receiver = Mut<'static, Returned<T>>;

    fn complete(
        result: result::Result<Self, T::Error>,
        mut receiver: Mut<'_, Returned<T>>,
        _: EventMatcher<'_>,
    ) -> HandlerResult {
        if receiver.0.is_some() {
            return Err(Error::DuplicateReturn);
        }
        receiver.0 = Some(result);
        Ok(None)
    }
}

impl<F: AsyncFn() -> result::Result<O, O::Error>, O: HandlerOutput> Handler<()> for F {
    const CAN_EMIT: bool = O::CAN_EMIT;
    type State = <O::Receiver as Param>::State;

    async fn run(
        &self,
        receiver: &Self::State,
        components: &ComponentValues,
        world: &World,
        events: EventMatcher<'_>,
    ) -> HandlerResult {
        let receiver = O::Receiver::fetch(receiver, components, world)?;
        O::complete(self().await, receiver, events)
    }

    fn bind(output: &mut Vec<Access>) -> Self::State {
        O::Receiver::bind(output)
    }
}

macro_rules! impl_handler {
    ($($param:ident),+) => {
        impl<F, O: HandlerOutput, $($param: Param),+> Handler<($($param,)+)> for F
        where
            F: AsyncFn($($param),+) -> result::Result<O, O::Error>
                + for<'a> AsyncFn($($param::Item<'a>),+) -> result::Result<O, O::Error>,
        {
            const CAN_EMIT: bool = O::CAN_EMIT;

            type State = (<O::Receiver as Param>::State, $($param::State,)+);

            #[allow(non_snake_case)]
            async fn run(&self, state: &Self::State, components: &ComponentValues, world: &World, events: EventMatcher<'_>) -> HandlerResult {
                #[allow(non_snake_case, clippy::too_many_arguments)]
                async fn invoke<O, Failure, $($param),+>(
                    handler: impl AsyncFn($($param),+) -> result::Result<O, Failure>,
                    $($param: $param),+
                ) -> result::Result<O, Failure> {
                    handler($($param),+).await
                }
                let (receiver, $($param,)+) = state;
                let receiver = O::Receiver::fetch(receiver, components, world)?;
                let result = invoke(self, $($param::fetch($param, components, world)?),+).await;
                O::complete(result, receiver, events)
            }

            fn bind(output: &mut Vec<Access>) -> Self::State {
                (O::Receiver::bind(output), $($param::bind(output),)+)
            }
        }
    };
}

for_each_parameter_tuple!(impl_handler);
impl_handler!(A, B, C, D, E, G, H, I, J);
// Vanguard: 10 and 11 parameters, for the `Access` handler that runs a middleware chain
// through the worker's balancer, address cursors, health and connection pool.
impl_handler!(A, B, C, D, E, G, H, I, J, K);
impl_handler!(A, B, C, D, E, G, H, I, J, K, L);
