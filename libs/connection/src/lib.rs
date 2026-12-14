//! Connection metadata and a byte stream that replays an inspected prefix.

mod buffer;
mod entry;
mod request_stream;

#[cfg(feature = "listener")]
pub mod listener;

#[cfg(all(unix, feature = "file-pool"))]
pub mod file_temp;

pub use buffer::ConnectionStorage;
pub use entry::Connection;
