use super::TaskPool;
use crate::{Error, Result};
use std::thread;

/// Configures workers for asynchronous tasks.
#[derive(Default)]
#[must_use]
pub struct TaskPoolBuilder {
    num_threads: Option<usize>,
    thread_name: Option<String>,
    stack_size: Option<usize>,
}

impl TaskPoolBuilder {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn num_threads(mut self, count: usize) -> Self {
        self.num_threads = Some(count);
        self
    }

    pub fn thread_name(mut self, name: String) -> Self {
        self.thread_name = Some(name);
        self
    }

    pub fn stack_size(mut self, bytes: usize) -> Self {
        self.stack_size = Some(bytes);
        self
    }

    pub fn build(self) -> Result<TaskPool> {
        let count = self
            .num_threads
            .unwrap_or_else(|| thread::available_parallelism().map_or(1, usize::from));
        if count == 0 {
            return Err(Error::InvalidPoolLimits);
        }
        let name = self.thread_name.as_deref().unwrap_or("SEC async");
        TaskPool::start(count, name, self.stack_size)
    }
}
