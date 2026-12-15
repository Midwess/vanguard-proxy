use super::future_storage::{FutureStorage, StoredFuture};
use std::{
    pin::Pin,
    task::{Context, Poll},
};

pub struct ScopedStorage<'turn>(&'turn FutureStorage);

impl<'turn> ScopedStorage<'turn> {
    pub fn store<F: Future + 'turn>(self, future: F) -> ScopedFuture<'turn, F::Output> {
        ScopedFuture(self.0.store(future))
    }
}

pub struct ScopedFuture<'turn, R>(StoredFuture<'turn, R>);

impl<R> Future for ScopedFuture<'_, R> {
    type Output = R;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<R> {
        Pin::new(&mut self.0).poll(cx)
    }
}

/// Owner-local storage for serial scoped turns. Long-lived waits belong to
/// the caller, so an event can park without retaining this turn's borrows.
#[derive(Default)]
pub struct ScopedDispatch(FutureStorage);

impl ScopedDispatch {
    pub fn begin(&mut self) -> ScopedStorage<'_> {
        self.0.reset();
        ScopedStorage(&self.0)
    }
}
