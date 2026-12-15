// Adapted from Compallm SEC's typed uring_pool/pool.rs (9b9c92f8).
// Copyright 2026 The Compallm Contributors. Modified for Osant.
// SPDX-License-Identifier: Elastic-2.0; see crates/sec/LICENSE.

use super::threaded::{Dispatch, Work};
use crate::{Error, Result, ready_tasks};
use async_channel::Sender;
use std::{
    pin::Pin,
    sync::Arc,
    thread::{self, JoinHandle},
};
use tokio::{
    runtime,
    sync::{OwnedSemaphorePermit, Semaphore, oneshot},
};

type Local = Box<dyn FnOnce() -> Pin<Box<dyn Future<Output = ()>>> + Send>;

pub(super) enum Job {
    Local(Local, OwnedSemaphorePermit),
    Event(Arc<Dispatch>, Work),
}

pub(super) struct Threads {
    pub(super) queue: Sender<Job>,
    admissions: Arc<Semaphore>,
    pub(super) events: Arc<Semaphore>,
    handles: Vec<JoinHandle<()>>,
}

impl Threads {
    pub(super) fn start(
        name: &str,
        threads: usize,
        active: usize,
        capacity: usize,
    ) -> Result<Self> {
        let slots = threads
            .checked_mul(active)
            .ok_or(Error::InvalidPoolLimits)?;
        if threads == 0
            || !(1..=ready_tasks::MAX_ACTIVE).contains(&active)
            || capacity == 0
            || capacity > Semaphore::MAX_PERMITS
            || slots > Semaphore::MAX_PERMITS
        {
            return Err(Error::InvalidPoolLimits);
        }
        // Each of at most slots live events has at most MAX_ACTIVE scheduled
        // handlers. Each queued local task holds an admission permit.
        // The semaphores bound actual entries without allocating the maximum up front.
        let (queue, jobs) = async_channel::unbounded();
        let mut scheduler = Self {
            queue,
            admissions: Arc::new(Semaphore::new(capacity)),
            events: Arc::new(Semaphore::new(slots)),
            handles: Vec::new(),
        };
        for index in 0..threads {
            let runtime = runtime::Builder::new_current_thread().enable_io().build()?;
            let jobs = jobs.clone();
            let sender = scheduler.queue.clone();
            scheduler.handles.push(
                thread::Builder::new()
                    .name(format!("{name}-{index}"))
                    .spawn(move || {
                        runtime.block_on(ready_tasks::drive(jobs, sender.clone(), active, |job| {
                            let sender = sender.clone();
                            async move {
                                match job {
                                    Job::Local(start, permit) => {
                                        drop(permit);
                                        start().await;
                                    }
                                    Job::Event(dispatch, work) => {
                                        dispatch.execute(work, &sender).await
                                    }
                                }
                            }
                        }));
                        runtime.shutdown_background();
                    })?,
            );
        }
        Ok(scheduler)
    }

    pub(super) async fn run<T: Send + 'static, F: Future<Output = T> + 'static>(
        &self,
        start: impl FnOnce() -> F + Send + 'static,
    ) -> Result<T> {
        let permit = self
            .admissions
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| Error::PoolClosed)?;
        let (mut reply, result) = oneshot::channel();
        let job = Job::Local(
            Box::new(move || {
                Box::pin(async move {
                    tokio::select! {
                        biased;
                        _ = reply.closed() => {},
                        result = async { start().await } => { let _ = reply.send(result); }
                    }
                })
            }),
            permit,
        );
        self.queue.try_send(job).map_err(|_| Error::PoolClosed)?;
        result.await.map_err(|_| Error::PoolClosed)
    }
}

impl Drop for Threads {
    fn drop(&mut self) {
        self.queue.close();
        let current = thread::current().id();
        if self
            .handles
            .iter()
            .any(|thread| thread.thread().id() == current)
        {
            return;
        }
        for thread in self.handles.drain(..) {
            let _ = thread.join();
        }
    }
}
