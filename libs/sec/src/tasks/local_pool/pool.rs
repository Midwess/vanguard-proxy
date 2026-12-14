use super::{
    LocalPoolBuilder,
    job::{LocalJob, start_job},
    worker::Worker,
};
use crate::{Error, Result};
use async_channel::{Receiver, Sender};
use futures_channel::oneshot;
use futures_util::{FutureExt, future::lazy};
use std::{
    future::Future,
    sync::mpsc,
    thread::{self, JoinHandle},
};
use tokio::{runtime, task::LocalSet};

pub(super) type Job = Box<dyn FnOnce(Option<LocalJob>) -> LocalJob + Send>;
type TypedJob<I, T> = (I, oneshot::Sender<T>);

/// Owns the worker threads and controls the lifetime of their Tokio runtimes.
///
/// Jobs on a worker share its thread cooperatively, so a job that computes for 1 ms
/// delays every other job on that worker by 1 ms. Run CPU-heavy work on a
/// [`ThreadPool`](crate::thread_pool::ThreadPool) and await the result.
pub struct LocalPool(pub(super) Pool<Job>);

/// Owns local workers that accept inputs of one concrete type.
pub struct TypedLocalPool<I, T>(pub(super) Pool<TypedJob<I, T>>);

pub(super) struct Pool<J> {
    jobs: Receiver<J>,
    sender: Sender<J>,
    workers: Vec<JoinHandle<()>>,
    /// Closes when every worker has torn down its Tokio runtime.
    stopped: Receiver<()>,
}

/// Submits work to a running pool.
#[derive(Clone)]
pub struct LocalPoolHandle {
    jobs: Sender<Job>,
}

/// Submits typed inputs to the shared admission queue.
pub struct TypedLocalPoolHandle<I, T> {
    jobs: Sender<TypedJob<I, T>>,
}

impl<I, T> Clone for TypedLocalPoolHandle<I, T> {
    fn clone(&self) -> Self {
        Self {
            jobs: self.jobs.clone(),
        }
    }
}

impl LocalPool {
    pub fn new() -> Result<Self> {
        LocalPoolBuilder::new().build()
    }

    pub fn handle(&self) -> LocalPoolHandle {
        LocalPoolHandle {
            jobs: self.0.sender.clone(),
        }
    }

    /// Stops admission, cancels queued and running jobs, and waits for the workers
    /// without blocking the calling thread. Dropping the pool does the same but blocks.
    pub async fn shutdown(self) {
        self.0.shutdown().await;
    }
}

impl<I, T> TypedLocalPool<I, T> {
    pub fn handle(&self) -> TypedLocalPoolHandle<I, T> {
        TypedLocalPoolHandle {
            jobs: self.0.sender.clone(),
        }
    }

    /// Stops admission, cancels queued and running jobs, and waits for the workers
    /// without blocking the calling thread. Dropping the pool does the same but blocks.
    pub async fn shutdown(self) {
        self.0.shutdown().await;
    }
}

impl<J: Send + 'static> Pool<J> {
    pub(super) fn start<Start>(
        count: usize,
        queue_capacity: usize,
        max_in_flight: usize,
        start_worker: impl FnOnce() -> Result<Start> + Clone + Send + 'static,
    ) -> Result<Self>
    where
        Start: Fn(J, Option<LocalJob>) -> LocalJob,
    {
        let (sender, jobs) = async_channel::bounded(queue_capacity);
        let (running, stopped) = async_channel::bounded(1);
        let mut pool = Self {
            jobs,
            sender,
            workers: Vec::with_capacity(count),
            stopped,
        };
        let mut startups = Vec::with_capacity(count);
        for index in 0..count {
            let jobs = pool.jobs.clone();
            let shutdown = pool.sender.clone();
            let start_worker = start_worker.clone();
            let running = running.clone();
            let (started, ready) = mpsc::sync_channel(1);
            let worker = thread::Builder::new()
                .name(format!("SEC local worker ({index})"))
                .spawn(move || {
                    match runtime::Builder::new_current_thread().enable_all().build() {
                        Ok(runtime) => LocalSet::new().block_on(&runtime, async move {
                            let worker = Worker::new(max_in_flight)
                                .map_err(Error::from)
                                .and_then(|worker| Ok((worker, start_worker()?)));
                            match worker {
                                Ok((worker, start)) => {
                                    if started.send(Ok(())).is_ok() {
                                        worker.run(jobs, &shutdown, start).await;
                                    }
                                }
                                Err(error) => {
                                    let _ = started.send(Err(error));
                                }
                            }
                        }),
                        Err(error) => {
                            let _ = started.send(Err(error.into()));
                        }
                    }
                    // The runtime has been dropped, so the worker holds no runtime resources.
                    drop(running);
                })?;
            pool.workers.push(worker);
            startups.push(ready);
        }
        drop(running);

        // Workers start their runtimes concurrently. Waiting for every report keeps a
        // failed startup from returning while another worker is still initializing.
        let mut failure = None;
        for ready in startups {
            let started = ready
                .recv()
                .map_err(|_| Error::WorkerStartupFailed)
                .and_then(|started| started);
            if let Err(error) = started {
                failure.get_or_insert(error);
            }
        }
        match failure {
            Some(error) => Err(error),
            None => Ok(pool),
        }
    }
}

impl<J> Pool<J> {
    async fn shutdown(mut self) {
        self.close();
        if !self.on_worker() {
            let _ = self.stopped.recv().await;
        }
        // Every worker has passed its last step, so its thread is only exiting.
        self.workers.clear();
    }

    fn close(&self) {
        self.jobs.close();
        while self.jobs.try_recv().is_ok() {}
    }

    /// A worker cannot wait for its own thread to stop.
    fn on_worker(&self) -> bool {
        let current = thread::current().id();
        self.workers
            .iter()
            .any(|worker| worker.thread().id() == current)
    }
}

impl LocalPoolHandle {
    /// Waits for a queue slot and submits a factory to a local worker.
    ///
    /// The factory constructs and runs its future on the selected worker. The
    /// future may hold thread-local state and its result crosses back to the caller.
    /// Dropping the result receiver requests cancellation.
    pub async fn dispatch<F, Fut, T>(&self, factory: F) -> Result<oneshot::Receiver<T>>
    where
        F: FnOnce() -> Fut + Send + 'static,
        Fut: Future<Output = T> + 'static,
        T: Send + 'static,
    {
        let (reply, result) = oneshot::channel();
        let job: Job =
            Box::new(move |slot| start_job(slot, reply, lazy(move |_| factory()).flatten()));
        submit(&self.jobs, job).await?;
        Ok(result)
    }
}

impl<I, T> TypedLocalPoolHandle<I, T> {
    /// Waits for a queue slot and returns a receiver for the handler's result.
    ///
    /// Dropping the receiver requests cancellation.
    pub async fn dispatch(&self, input: I) -> Result<oneshot::Receiver<T>> {
        let (reply, result) = oneshot::channel();
        submit(&self.jobs, (input, reply)).await?;
        Ok(result)
    }
}

async fn submit<J>(jobs: &Sender<J>, job: J) -> Result<()> {
    jobs.send(job).await.map_err(|_| Error::PoolClosed)
}

impl<J> Drop for Pool<J> {
    fn drop(&mut self) {
        self.close();
        if self.on_worker() {
            return;
        }
        for worker in self.workers.drain(..) {
            let _ = worker.join();
        }
    }
}
