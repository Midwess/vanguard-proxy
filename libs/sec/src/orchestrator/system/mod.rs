mod function_system;
mod observer;
mod param;

use super::{
    World,
    future_storage::{FutureStorage, HandlerResult, StoredFuture},
    schedule::EventMatcher,
    state::ComponentValues,
};

pub(super) use function_system::Handler;
pub use function_system::{AsyncComponent, Flow, ReturnValue, Returned};
pub(super) use observer::Observer;
pub(super) use param::Access;

pub(super) trait System {
    fn can_emit(&self) -> bool;

    fn run<'a>(
        &'a self,
        components: &'a ComponentValues,
        world: &'a World,
        events: EventMatcher<'a>,
        storage: &'a FutureStorage,
    ) -> StoredFuture<'a>;
}
