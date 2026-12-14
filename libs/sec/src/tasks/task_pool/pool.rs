use super::{Task, TaskPoolBuilder};
use crate::Result;
use async_channel::Sender;
use async_executor::Executor;
use futures_lite::future::block_on;
use std::{
    future::Future,
    sync::Arc,
    thread::{self, JoinHandle},
};

/// A shared pool of workers for futures that can move between threads.
#[derive(Clone)]
pub struct TaskPool {
    inner: Arc<PoolInner>,
}

struct PoolInner {
    executor: Arc<Executor<'static>>,
    shutdown: Sender<()>,
    workers: Vec<JoinHandle<()>>,
}

impl TaskPool {
    pub fn new() -> Result<Self> {
        TaskPoolBuilder::new().build()
    }

    pub(super) fn start(count: usize, name: &str, stack_size: Option<usize>) -> Result<Self> {
        let (shutdown, closed) = async_channel::bounded::<()>(1);
        let mut inner = PoolInner {
            executor: Arc::new(Executor::new()),
            shutdown,
            workers: Vec::new(),
        };

        for index in 0..count {
            let mut worker = thread::Builder::new().name(format!("{name} ({index})"));
            if let Some(bytes) = stack_size {
                worker = worker.stack_size(bytes);
            }
            let executor = Arc::clone(&inner.executor);
            let closed = closed.clone();
            inner.workers.push(worker.spawn(move || {
                let _ = block_on(executor.run(closed.recv()));
            })?);
        }

        Ok(Self {
            inner: Arc::new(inner),
        })
    }

    pub fn thread_num(&self) -> usize {
        self.inner.workers.len()
    }

    /// Schedules a future and returns an awaitable handle to its result.
    pub fn spawn_async<F, T>(&self, future: F) -> Task<T>
    where
        F: Future<Output = T> + Send + 'static,
        T: Send + 'static,
    {
        self.inner.executor.spawn(future)
    }
}

impl Drop for PoolInner {
    fn drop(&mut self) {
        self.shutdown.close();
        let current = thread::current().id();
        if self
            .workers
            .iter()
            .any(|worker| worker.thread().id() == current)
        {
            return;
        }
        for worker in self.workers.drain(..) {
            let _ = worker.join();
        }
    }
}
