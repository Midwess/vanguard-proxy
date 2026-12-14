use super::super::{
    Mut, Read, Res, StreamEmitter, World,
    schedule::EventMatcher,
    state::{ComponentSlot, ComponentValues, ResourceSlot},
};
use crate::{Error, Result};

#[doc(hidden)]
#[derive(Clone, Copy)]
pub struct Access {
    component: usize,
    mutable: bool,
}

impl Access {
    pub(in crate::orchestrator) fn conflicts(self, other: Self) -> bool {
        self.component == other.component && (self.mutable || other.mutable)
    }

    pub(in crate::orchestrator) fn is_mutable(self) -> bool {
        self.mutable
    }
}

pub(in crate::orchestrator) trait Param {
    const STREAMS: bool = false;
    type State: 'static;
    type Item<'a>;
    fn fetch<'a>(
        slot: &Self::State,
        components: &'a ComponentValues,
        world: &'a World,
        events: Option<EventMatcher<'a>>,
    ) -> Result<Self::Item<'a>>;
    fn bind(output: &mut Vec<Access>) -> Self::State;
}

impl Param for () {
    type State = ();
    type Item<'a> = ();

    fn fetch<'a>(
        _: &(),
        _: &'a ComponentValues,
        _: &'a World,
        _: Option<EventMatcher<'a>>,
    ) -> Result<()> {
        Ok(())
    }

    fn bind(_: &mut Vec<Access>) {}
}

impl<T: 'static> Param for Read<'static, T> {
    type State = ComponentSlot<T>;
    type Item<'a> = Read<'a, T>;

    fn fetch<'a>(
        slot: &Self::State,
        components: &'a ComponentValues,
        _: &'a World,
        _: Option<EventMatcher<'a>>,
    ) -> Result<Self::Item<'a>> {
        components.read_at(slot)
    }

    fn bind(output: &mut Vec<Access>) -> Self::State {
        let slot = ComponentSlot::new();
        output.push(Access {
            component: slot.index(),
            mutable: false,
        });
        slot
    }
}

impl<T: 'static> Param for Mut<'static, T> {
    type State = ComponentSlot<T>;
    type Item<'a> = Mut<'a, T>;

    fn fetch<'a>(
        slot: &Self::State,
        components: &'a ComponentValues,
        _: &'a World,
        _: Option<EventMatcher<'a>>,
    ) -> Result<Self::Item<'a>> {
        components.write_at(slot)
    }

    fn bind(output: &mut Vec<Access>) -> Self::State {
        let slot = ComponentSlot::new();
        output.push(Access {
            component: slot.index(),
            mutable: true,
        });
        slot
    }
}

impl<T: 'static> Param for Res<'static, T> {
    type State = ResourceSlot<T>;
    type Item<'a> = Res<'a, T>;

    fn fetch<'a>(
        slot: &Self::State,
        _: &'a ComponentValues,
        world: &'a World,
        _: Option<EventMatcher<'a>>,
    ) -> Result<Self::Item<'a>> {
        world.resource_at(slot)
    }

    fn bind(_: &mut Vec<Access>) -> Self::State {
        ResourceSlot::new()
    }
}

impl Param for StreamEmitter<'static> {
    const STREAMS: bool = true;
    type State = ();
    type Item<'a> = StreamEmitter<'a>;

    fn fetch<'a>(
        _: &(),
        _: &'a ComponentValues,
        _: &'a World,
        events: Option<EventMatcher<'a>>,
    ) -> Result<Self::Item<'a>> {
        Ok(StreamEmitter::new(
            events.expect("event matcher is available to stream handlers"),
        ))
    }

    fn bind(_: &mut Vec<Access>) {}
}

pub(super) trait ObserverParam: Param {}

impl<T: 'static> ObserverParam for Read<'static, T> {}
impl<T: 'static> ObserverParam for Mut<'static, T> {}
impl<T: 'static> ObserverParam for Res<'static, T> {}

pub(super) fn validate_access(access: &[Access]) -> Result<()> {
    for (index, &item) in access.iter().enumerate() {
        if access[..index]
            .iter()
            .any(|&earlier| earlier.conflicts(item))
        {
            return Err(Error::ConflictingAccess);
        }
    }
    Ok(())
}

macro_rules! for_each_parameter_tuple {
    ($implement:ident) => {
        $implement!(A);
        $implement!(A, B);
        $implement!(A, B, C);
        $implement!(A, B, C, D);
        $implement!(A, B, C, D, E);
        $implement!(A, B, C, D, E, G);
        $implement!(A, B, C, D, E, G, H);
        $implement!(A, B, C, D, E, G, H, I);
    };
}

pub(super) use for_each_parameter_tuple;
