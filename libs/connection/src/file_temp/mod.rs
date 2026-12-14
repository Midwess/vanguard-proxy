//! Optional anonymous temporary-file leases. The proxy stream does not use them.

mod file;
mod pool;

pub use file::VirTemp;
pub use pool::Pool;
