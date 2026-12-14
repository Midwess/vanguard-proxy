use super::Pool;
use std::{fs::File, io, os::unix::fs::FileExt};
use tokio::task::spawn_blocking;

/// A temporary file lease with its own logical length.
pub struct VirTemp {
    pool: Pool,
    lease: Option<Lease>,
}

struct Lease {
    file: File,
    len: u64,
}

impl VirTemp {
    pub(super) fn new(pool: Pool, file: File) -> Self {
        Self {
            pool,
            lease: Some(Lease { file, len: 0 }),
        }
    }

    /// Returns the bytes written during the current lease.
    pub fn logical_len(&self) -> u64 {
        self.lease.as_ref().map_or(0, |lease| lease.len)
    }

    /// Appends the buffer and returns it for reuse.
    pub async fn write_all(&mut self, buffer: Vec<u8>) -> (io::Result<()>, Vec<u8>) {
        let offset = self.logical_len();
        let Some(end) = offset.checked_add(buffer.len() as u64) else {
            return (Err(io::ErrorKind::InvalidInput.into()), buffer);
        };
        // The blocking task owns the file until completion, so cancellation cannot recycle it early.
        let Some(lease) = self.lease.take() else {
            return (Err(unavailable()), buffer);
        };
        match spawn_blocking(move || {
            let result = lease.file.write_all_at(&buffer, offset);
            (result, lease.file, buffer)
        })
        .await
        {
            Ok((result, file, buffer)) => {
                if result.is_ok() {
                    self.lease = Some(Lease { file, len: end });
                }
                (result, buffer)
            }
            Err(error) => (Err(io::Error::other(error)), Vec::new()),
        }
    }

    /// Reads into the buffer up to its capacity or the lease's logical end.
    pub async fn read_at(
        &mut self,
        mut buffer: Vec<u8>,
        offset: u64,
    ) -> (io::Result<usize>, Vec<u8>) {
        let Some(lease) = self.lease.take() else {
            return (Err(unavailable()), buffer);
        };
        buffer.clear();
        let count = lease
            .len
            .saturating_sub(offset)
            .min(buffer.capacity() as u64) as usize;
        if count == 0 {
            self.lease = Some(lease);
            return (Ok(0), buffer);
        }

        match spawn_blocking(move || {
            buffer.resize(count, 0);
            let result = lease.file.read_at(&mut buffer, offset);
            buffer.truncate(result.as_ref().copied().unwrap_or(0));
            (result, lease, buffer)
        })
        .await
        {
            Ok((result, lease, buffer)) => {
                self.lease = Some(lease);
                (result, buffer)
            }
            Err(error) => (Err(io::Error::other(error)), Vec::new()),
        }
    }
}

impl Drop for VirTemp {
    fn drop(&mut self) {
        if let Some(lease) = self.lease.take() {
            self.pool.release(lease.file);
        }
    }
}

fn unavailable() -> io::Error {
    io::Error::other("temporary file lease is unavailable")
}
