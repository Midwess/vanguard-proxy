use super::{LocalPool, TypedLocalPool, pool::Pool};
use crate::{Error, Result};
use std::{future::Future, ops::AsyncFn, rc::Rc};

/// Configures the local workers and the limits on queued and active jobs.
#[must_use]
pub struct LocalPoolBuilder {
    num_threads: usize,
    queue_capacity: usize,
    max_in_flight_per_worker: usize,
}

impl Default for LocalPoolBuilder {
    fn default() -> Self {
        Self {
            num_threads: 1,
            queue_capacity: 256,
            max_in_flight_per_worker: 64,
        }
    }
}

impl LocalPoolBuilder {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn num_threads(mut self, count: usize) -> Self {
        self.num_threads = count;
        self
    }

    pub fn queue_capacity(mut self, capacity: usize) -> Self {
        self.queue_capacity = capacity;
        self
    }

    /// Limits the jobs each worker runs at once. Further jobs wait in the queue.
    ///
    /// A job that waits on I/O resumes after its worker has polled the other ready
    /// jobs, so this limit also bounds that delay to roughly the limit times the
    /// average poll, for example 256 × 0.2 µs ≈ 50 µs. Lower it for tail latency;
    /// raise it to hold more idle connections per worker.
    pub fn max_in_flight_per_worker(mut self, limit: usize) -> Self {
        self.max_in_flight_per_worker = limit;
        self
    }

    pub fn build(self) -> Result<LocalPool> {
        self.start(|| Ok(|job: super::pool::Job, slot| job(slot)))
            .map(LocalPool)
    }

    /// Registers a handler once and queues each input inline with its reply sender.
    pub fn build_typed<I, F, Fut, T>(self, handler: F) -> Result<TypedLocalPool<I, T>>
    where
        I: Send + 'static,
        F: Fn(I) -> Fut + Clone + Send + 'static,
        Fut: Future<Output = T> + 'static,
        T: Send + 'static,
    {
        self.build_typed_with(move || Ok(async move |input| handler(input).await))
    }

    /// Initializes one local async handler per local worker before admitting jobs.
    ///
    /// The initializer runs inside the worker's Tokio runtime. If it returns an
    /// error, startup shuts down the workers that have already started.
    pub fn build_typed_with<I, H, T>(
        self,
        initialize: impl FnOnce() -> Result<H> + Clone + Send + 'static,
    ) -> Result<TypedLocalPool<I, T>>
    where
        I: Send + 'static,
        H: AsyncFn(I) -> T + 'static,
        T: Send + 'static,
    {
        self.start(move || {
            let handler = Rc::new(initialize()?);
            Ok(move |(input, reply), slot| {
                let handler = Rc::clone(&handler);
                super::job::start_job(slot, reply, async move { handler(input).await })
            })
        })
        .map(TypedLocalPool)
    }

    fn start<J, Start>(
        self,
        start_worker: impl FnOnce() -> Result<Start> + Clone + Send + 'static,
    ) -> Result<Pool<J>>
    where
        J: Send + 'static,
        Start: Fn(J, Option<super::job::LocalJob>) -> super::job::LocalJob,
    {
        if self.num_threads == 0 || self.queue_capacity == 0 || self.max_in_flight_per_worker == 0 {
            return Err(Error::InvalidPoolLimits);
        }
        Pool::start(
            self.num_threads,
            self.queue_capacity,
            self.max_in_flight_per_worker,
            start_worker,
        )
    }
}
