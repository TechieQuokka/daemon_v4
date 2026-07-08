//! Shm actor: owns the `ShmSieve` exclusively. Re-derived from V3.

use crate::sieve::shm_sieve::ShmSieve;
use std::os::unix::io::RawFd;
use tokio::sync::{mpsc, oneshot};

pub enum ShmRequest {
    Register { key: String, fd: RawFd },
    Release { key: String },
    GetActive { key: String, reply: oneshot::Sender<Option<(RawFd, String)>> },
    CloseAll,
    Stats { reply: oneshot::Sender<ShmStats> },
}

pub struct ShmStats {
    pub len: usize,
    pub capacity: usize,
    pub active_count: usize,
    pub released_count: usize,
    pub eviction_count: u64,
}

pub async fn run(mut rx: mpsc::Receiver<ShmRequest>, capacity: usize) {
    let mut sieve = ShmSieve::new(capacity);

    while let Some(req) = rx.recv().await {
        match req {
            ShmRequest::Register { key, fd } => sieve.register(key, fd),
            ShmRequest::Release { key } => sieve.release(&key),
            ShmRequest::GetActive { key, reply } => {
                let result = sieve.get_active(&key).map(|slot| {
                    let handle = format!("/proc/{}/fd/{}", std::process::id(), slot.fd);
                    (slot.fd, handle)
                });
                let _ = reply.send(result);
            }
            ShmRequest::CloseAll => sieve.close_all(),
            ShmRequest::Stats { reply } => {
                let _ = reply.send(ShmStats {
                    len: sieve.len(),
                    capacity: sieve.capacity(),
                    active_count: sieve.active_count(),
                    released_count: sieve.released_count(),
                    eviction_count: sieve.eviction_count(),
                });
            }
        }
    }
}

#[derive(Clone)]
pub struct ShmHandle {
    tx: mpsc::Sender<ShmRequest>,
}

impl ShmHandle {
    pub fn new(tx: mpsc::Sender<ShmRequest>) -> Self {
        Self { tx }
    }

    pub async fn register(&self, key: String, fd: RawFd) {
        let _ = self.tx.send(ShmRequest::Register { key, fd }).await;
    }

    pub async fn release(&self, key: &str) {
        let _ = self.tx.send(ShmRequest::Release { key: key.to_string() }).await;
    }

    pub async fn get_active(&self, key: &str) -> Option<(RawFd, String)> {
        let (reply, rx) = oneshot::channel();
        let _ = self.tx.send(ShmRequest::GetActive { key: key.to_string(), reply }).await;
        rx.await.ok().flatten()
    }

    pub async fn close_all(&self) {
        let _ = self.tx.send(ShmRequest::CloseAll).await;
    }

    pub async fn stats(&self) -> ShmStats {
        let (reply, rx) = oneshot::channel();
        let _ = self.tx.send(ShmRequest::Stats { reply }).await;
        rx.await.unwrap_or(ShmStats { len: 0, capacity: 0, active_count: 0, released_count: 0, eviction_count: 0 })
    }
}
