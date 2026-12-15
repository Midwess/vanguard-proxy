//! An admission queue embedded in the object resolved by a handler.
//! Aliases of an object share one queue. The phase bit selects access,
//! never the identity of the object. A waiter sleeps on its own executor.
use super::Rule;
use tokio::sync::{Semaphore, SemaphorePermit};

const READERS: u32 = 1 << 16;

pub struct Resource {
    permits: Semaphore,
}
impl Default for Resource {
    fn default() -> Self {
        Self {
            permits: Semaphore::new(READERS as usize),
        }
    }
}

pub struct Reservation<'a> {
    _permit: SemaphorePermit<'a>,
    exclusive: bool,
}
impl Reservation<'_> {
    pub fn exclusive(&self) -> bool {
        self.exclusive
    }
}
impl Resource {
    /// Resolve one declared category on this particular object. A writer
    /// waits for the whole reader budget. Tokio's FIFO prevents later
    /// readers from repeatedly overtaking a queued writer. Dropping a
    /// pending future cancels its reservation without consuming a permit.
    pub async fn reserve<H>(&self, rule: &Rule<H>, category: u64) -> Option<Reservation<'_>> {
        if !category.is_power_of_two()
            || (rule.reads | rule.writes) & category == 0
            || (rule.reads & rule.writes) & category != 0
        {
            return None;
        }
        let readers = Rule {
            handler: (),
            reads: category,
            writes: 0,
        };
        let exclusive = rule.conflicts(&readers);
        let count = if exclusive { READERS } else { 1 };
        let permit = self.permits.acquire_many(count).await.ok()?;
        Some(Reservation {
            _permit: permit,
            exclusive,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::task::{Context, Poll, Waker};
    #[test]
    fn only_aliases_conflict_and_cancelled_writer_releases_its_place() {
        futures_lite::future::block_on(async {
            let a = std::sync::Arc::new(Resource::default());
            let alias = a.clone();
            let b = Resource::default();
            let reader = Rule {
                reads: 4,
                writes: 2,
                handler: (),
            };
            let writer = Rule {
                reads: 2,
                writes: 4,
                handler: (),
            };
            let mut cx = Context::from_waker(Waker::noop());
            let x = a.reserve(&reader, 4).await.unwrap();
            let y = alias.reserve(&reader, 4).await.unwrap();
            assert!(!x.exclusive() && !y.exclusive());
            let mut waiting = Box::pin(alias.reserve(&writer, 4));
            assert!(waiting.as_mut().poll(&mut cx).is_pending());
            assert!(b.reserve(&writer, 4).await.unwrap().exclusive());
            let mut later = Box::pin(a.reserve(&reader, 4));
            assert!(later.as_mut().poll(&mut cx).is_pending());
            drop(waiting);
            assert!(matches!(later.as_mut().poll(&mut cx), Poll::Ready(Some(_))));
            drop((x, y));
            let held = a.reserve(&writer, 4).await.unwrap();
            let mut conflicted = Box::pin(alias.reserve(&reader, 4));
            assert!(conflicted.as_mut().poll(&mut cx).is_pending());
            drop(held);
            assert!(conflicted.await.is_some());
            assert!(b.reserve(&reader, 8).await.is_none());
            assert!(b.reserve(&reader, 6).await.is_none());
        });
    }
}

/// One mutable value transferred to the holder of an exclusive phase.
/// The returned lease may travel with a blocking operation. It releases
/// the value when that operation actually ends, even after cancellation.
pub struct Exclusive<T> {
    put: async_channel::Sender<T>,
    take: async_channel::Receiver<T>,
}

pub struct Lease<T> {
    put: async_channel::Sender<T>,
    value: Option<T>,
}

impl<T: Default> Default for Exclusive<T> {
    fn default() -> Self {
        let (put, take) = async_channel::bounded(1);
        assert!(put.try_send(T::default()).is_ok());
        Self { put, take }
    }
}
impl<T> Exclusive<T> {
    fn lease(&self, value: T) -> Lease<T> {
        Lease {
            put: self.put.clone(),
            value: Some(value),
        }
    }
    pub async fn reserve<H>(&self, rule: &Rule<H>, category: u64) -> Option<Lease<T>> {
        if !category.is_power_of_two() || rule.writes & category == 0 || rule.reads & category != 0
        {
            return None;
        }
        let value = match self.take.try_recv() {
            Ok(value) => value,
            Err(_) => self.take.recv().await.ok()?,
        };
        Some(self.lease(value))
    }
    /// For synchronous callers outside the executor. Async handlers use reserve.
    pub fn blocking(&self) -> Lease<T> {
        self.lease(self.take.recv_blocking().expect("resource retains sender"))
    }
    pub fn try_take(&self) -> Option<Lease<T>> {
        self.take.try_recv().ok().map(|value| self.lease(value))
    }
}

impl<T> std::ops::Deref for Lease<T> {
    type Target = T;
    fn deref(&self) -> &T {
        self.value.as_ref().unwrap()
    }
}
impl<T> std::ops::DerefMut for Lease<T> {
    fn deref_mut(&mut self) -> &mut T {
        self.value.as_mut().unwrap()
    }
}
impl<T> Drop for Lease<T> {
    fn drop(&mut self) {
        // The last reference to the resource may have closed while this
        // operation ran. In that case the returned value is dropped here.
        if let Err(error) = self.put.try_send(self.value.take().unwrap()) {
            debug_assert!(error.is_closed());
        }
    }
}

#[cfg(test)]
#[test]
fn owned_position_survives_cancelled_waiter_and_worker_handoff() {
    use std::task::{Context, Waker};
    let position = Exclusive::<u64>::default();
    let rule = Rule {
        reads: 0,
        writes: 4,
        handler: (),
    };
    futures_lite::future::block_on(async {
        assert!(position.reserve(&rule, 1).await.is_none());
        let mut held = position.reserve(&rule, 4).await.unwrap();
        *held = 7;
        let mut cancelled = Box::pin(position.reserve(&rule, 4));
        assert!(
            cancelled
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        drop(cancelled);
        assert!(position.try_take().is_none());
        std::thread::spawn(move || *held += 1).join().unwrap();
        let next = position.reserve(&rule, 4).await.unwrap();
        assert_eq!(*next, 8);
        drop(next);
        assert_eq!(*position.blocking(), 8);
    });
}
