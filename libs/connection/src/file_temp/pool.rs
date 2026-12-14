use super::VirTemp;
use crossbeam_queue::ArrayQueue;
use std::{fs::File, io, sync::Arc};
use tokio::task::spawn_blocking;

const CAPACITY: usize = 16;

/// A shared pool of anonymous temporary files with a bounded idle cache.
#[derive(Clone)]
pub struct Pool {
    files: Arc<ArrayQueue<File>>,
}

impl Default for Pool {
    fn default() -> Self {
        Self {
            files: Arc::new(ArrayQueue::new(CAPACITY)),
        }
    }
}

impl Pool {
    /// Leases a file with a logical length of zero.
    pub async fn retrieve(&self) -> io::Result<VirTemp> {
        if let Some(file) = self.files.pop() {
            return Ok(VirTemp::new(self.clone(), file));
        }

        let file = spawn_blocking(tempfile::tempfile)
            .await
            .map_err(io::Error::other)??;
        Ok(VirTemp::new(self.clone(), file))
    }

    pub(super) fn release(&self, file: File) {
        let _ = self.files.push(file);
    }
}
