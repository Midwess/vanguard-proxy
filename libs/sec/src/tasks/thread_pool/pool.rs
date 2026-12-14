use super::{Task, ThreadPoolBuildError, ThreadPoolBuilder};
use std::sync::Arc;

/// A shared pool of worker threads for synchronous CPU jobs.
#[derive(Clone)]
pub struct ThreadPool {
    workers: Arc<rayon::ThreadPool>,
}

impl ThreadPool {
    pub fn new() -> Result<Self, ThreadPoolBuildError> {
        ThreadPoolBuilder::new().build()
    }

    pub(super) fn from_rayon(workers: rayon::ThreadPool) -> Self {
        Self {
            workers: Arc::new(workers),
        }
    }

    pub fn thread_num(&self) -> usize {
        self.workers.current_num_threads()
    }

    /// Schedules a closure and returns an awaitable handle to its result.
    ///
    /// Dropping the handle cancels queued work. A closure already running finishes.
    pub fn spawn_compute<F, T>(&self, work: F) -> Task<T>
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static,
    {
        let workers = Arc::clone(&self.workers);
        let (runnable, task) = async_task::Builder::new().propagate_panic(true).spawn(
            |()| async move { work() },
            move |runnable: async_task::Runnable| {
                workers.spawn(move || {
                    runnable.run();
                });
            },
        );
        runnable.schedule();
        task
    }

    /// Schedules CPU work through [Self::spawn_compute].
    pub fn spawn<F, T>(&self, work: F) -> Task<T>
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static,
    {
        self.spawn_compute(work)
    }
}
