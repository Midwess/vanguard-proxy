use super::{Connection, request_stream::RequestStream};
use http::{HeaderMap, Method};
use std::{cell::RefCell, io, mem, net::SocketAddr, rc::Rc};
use tokio::net::TcpStream;

const MAX_IDLE_BUFFER_BYTES: usize = 16 * 1024;
const MAX_IDLE_BUFFERS: usize = 16;

/// Reusable storage for connections accepted on one worker.
#[derive(Default)]
pub struct ConnectionStorage {
    buffers: BufferPool,
}

impl ConnectionStorage {
    /// Maximum size of the bytes already read by the request-head parser.
    pub const MAX_PREFIX_BYTES: usize = 128 * 1024;

    /// Builds a connection from parsed metadata and bytes already read from its TCP stream.
    /// The prefix is replayed before reading the socket. This operation does no I/O.
    pub fn open(
        &self,
        socket: TcpStream,
        peer: SocketAddr,
        method: Method,
        url: String,
        headers: HeaderMap,
        prefix: &[u8],
    ) -> io::Result<Connection> {
        if prefix.len() > Self::MAX_PREFIX_BYTES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "prefetched request bytes exceed the connection prefix limit",
            ));
        }
        let prefix = (!prefix.is_empty()).then(|| self.buffers.copy_prefix(prefix));
        let stream = RequestStream::new(socket, url, headers, prefix);
        Ok(Connection::new(peer, method, stream))
    }
}

#[derive(Clone, Default)]
struct BufferPool(Rc<RefCell<Vec<Vec<u8>>>>);

impl BufferPool {
    fn copy_prefix(&self, prefix: &[u8]) -> Buffer {
        let mut bytes = self.0.borrow_mut().pop().unwrap_or_default();
        bytes.extend_from_slice(prefix);
        Buffer {
            bytes,
            pool: self.clone(),
        }
    }
}

pub(super) struct Buffer {
    pub(super) bytes: Vec<u8>,
    pool: BufferPool,
}

impl Drop for Buffer {
    fn drop(&mut self) {
        if self.bytes.capacity() <= MAX_IDLE_BUFFER_BYTES {
            let mut idle = self.pool.0.borrow_mut();
            if idle.len() < MAX_IDLE_BUFFERS {
                self.bytes.clear();
                idle.push(mem::take(&mut self.bytes));
            }
        }
    }
}
