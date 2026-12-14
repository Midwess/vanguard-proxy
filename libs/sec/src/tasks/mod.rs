//! Task handles and executors for CPU work, async work, and thread-local tasks.

pub mod local_pool;
#[cfg(feature = "parallel-pools")]
pub mod task_pool;
#[cfg(feature = "parallel-pools")]
pub mod thread_pool;

#[cfg(feature = "parallel-pools")]
pub use async_executor::Task;
