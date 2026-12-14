use super::{ThreadPool, ThreadPoolBuildError};

/// Configures the threads used to run CPU jobs.
#[derive(Default)]
#[must_use]
pub struct ThreadPoolBuilder(rayon::ThreadPoolBuilder);

impl ThreadPoolBuilder {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn num_threads(self, count: usize) -> Self {
        Self(self.0.num_threads(count))
    }

    pub fn stack_size(self, bytes: usize) -> Self {
        Self(self.0.stack_size(bytes))
    }

    pub fn thread_name(self, name: String) -> Self {
        Self(self.0.thread_name(move |index| format!("{name} ({index})")))
    }

    pub fn build(self) -> Result<ThreadPool, ThreadPoolBuildError> {
        self.0.build().map(ThreadPool::from_rayon)
    }
}
