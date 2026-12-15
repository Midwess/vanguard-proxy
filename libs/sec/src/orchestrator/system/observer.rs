// Adapted from Compallm SEC (9b9c92f8). Copyright 2026 The Compallm Contributors.
// Modified for Osant: yielded events removed. SPDX-License-Identifier: Elastic-2.0.

use super::{
    super::{Components, World},
    param::{ObserverParam, for_each_parameter_tuple, validate_access},
};
use crate::Result;
use std::{future::Future, ops::AsyncFnMut};

pub(in crate::orchestrator) trait Observer<Params, Event> {
    type State;

    fn bind() -> Result<Self::State>;
    fn next(
        &mut self,
        state: &Self::State,
        components: &mut Components,
        world: &World,
    ) -> impl Future<Output = Result<Option<Event>>>;
}

impl<F, Event> Observer<(), Event> for F
where
    F: AsyncFnMut() -> Result<Option<Event>>,
{
    type State = ();

    fn bind() -> Result<()> {
        Ok(())
    }

    async fn next(&mut self, _: &(), _: &mut Components, _: &World) -> Result<Option<Event>> {
        self().await
    }
}

#[doc(hidden)]
pub struct AllComponents;

impl<F, Event> Observer<AllComponents, Event> for F
where
    F: AsyncFnMut(&mut Components) -> Result<Option<Event>>,
{
    type State = ();

    fn bind() -> Result<()> {
        Ok(())
    }

    async fn next(
        &mut self,
        _: &(),
        components: &mut Components,
        _: &World,
    ) -> Result<Option<Event>> {
        self(components).await
    }
}

macro_rules! impl_observer {
    ($($param:ident),+) => {
        impl<F, Event, $($param: ObserverParam),+> Observer<($($param,)+), Event> for F
        where
            F: AsyncFnMut($($param),+) -> Result<Option<Event>>
                + for<'a> AsyncFnMut($($param::Item<'a>),+) -> Result<Option<Event>>,
        {
            type State = ($($param::State,)+);

            fn bind() -> Result<Self::State> {
                let mut access = Vec::new();
                let state = ($($param::bind(&mut access),)+);
                validate_access(&access)?;
                Ok(state)
            }

            #[allow(non_snake_case)]
            async fn next(
                &mut self,
                state: &Self::State,
                components: &mut Components,
                world: &World,
            ) -> Result<Option<Event>> {
                #[allow(clippy::too_many_arguments)]
                async fn invoke<Event, $($param),+>(
                    mut observer: impl AsyncFnMut($($param),+) -> Result<Option<Event>>,
                    $($param: $param),+
                ) -> Result<Option<Event>> {
                    observer($($param),+).await
                }

                let ($($param,)+) = state;
                invoke(self, $($param::fetch($param, components.values(), world)?),+).await
            }
        }
    };
}

for_each_parameter_tuple!(impl_observer);
