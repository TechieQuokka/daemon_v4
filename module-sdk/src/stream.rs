//! Stream endpoint handles (DESIGN.md §6, §8). New in V4.
//!
//! When the daemon brokers a 1:1 stream it delivers each module a `/proc` fd path via
//! `DaemonCmd::StreamAttach`. The SDK opens that path (write end for the producer, read end for
//! the consumer), wraps it in an async handle, and hands it to the module's `on_stream` handler —
//! hiding the fd, the `/proc` open, and the attach-ack.

use std::os::unix::fs::OpenOptionsExt;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::unix::pipe;

/// The write end of a stream, given to the producer module. Chunks written here flow through the
/// kernel pipe straight to the consumer — the daemon is not in the data path.
pub struct StreamWriter {
    inner: pipe::Sender,
}

impl StreamWriter {
    /// Write one chunk, fully. Returns `Err` (typically `BrokenPipe`) once the consumer is gone.
    pub async fn write(&mut self, chunk: &[u8]) -> std::io::Result<()> {
        self.inner.write_all(chunk).await
    }

    /// Signal end-of-stream to the consumer by dropping the write end (consumer observes EOF).
    pub async fn close(self) {
        drop(self);
    }
}

/// The read end of a stream, given to the consumer module. Reads return `Ok(0)` at EOF once the
/// producer closes its end.
pub struct StreamReader {
    inner: pipe::Receiver,
}

impl StreamReader {
    /// Read the next chunk into `buf`. Returns the byte count, or `Ok(0)` at end-of-stream.
    pub async fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        self.inner.read(buf).await
    }

    /// Drain the whole stream into `buf` until the producer closes its end.
    pub async fn read_to_end(&mut self, buf: &mut Vec<u8>) -> std::io::Result<usize> {
        self.inner.read_to_end(buf).await
    }
}

/// A freshly attached stream endpoint, dispatched to the `on_stream` handler. The variant tells
/// the module its role and carries the matching directional handle.
pub enum StreamEndpoint {
    Producer(StreamWriter),
    Consumer(StreamReader),
}

/// Open a producer (write) endpoint from a daemon-delivered `/proc` fd path.
pub(crate) fn open_writer(path: &str) -> std::io::Result<StreamWriter> {
    // O_NONBLOCK is required for tokio's async pipe registration; the fd is a fresh dup of the
    // daemon's write end obtained via the /proc path.
    let file = std::fs::OpenOptions::new().write(true).custom_flags(libc::O_NONBLOCK).open(path)?;
    Ok(StreamWriter { inner: pipe::Sender::from_file(file)? })
}

/// Open a consumer (read) endpoint from a daemon-delivered `/proc` fd path.
pub(crate) fn open_reader(path: &str) -> std::io::Result<StreamReader> {
    let file = std::fs::OpenOptions::new().read(true).custom_flags(libc::O_NONBLOCK).open(path)?;
    Ok(StreamReader { inner: pipe::Receiver::from_file(file)? })
}
