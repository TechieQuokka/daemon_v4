//! Stream actor: owns the `StreamRegistry` exclusively and performs the fd closes the registry
//! defers to it (DESIGN.md §6). New in V4.

use crate::stream::{AttachOutcome, CloseByOwner, StreamRegistry, StreamState};
use crate::types::StreamRole;
use std::os::unix::io::RawFd;
use tokio::sync::{mpsc, oneshot};

pub struct StreamEndpoints {
    pub producer: String,
    pub consumer: String,
    pub state: StreamState,
}

/// (stream_id, peer_module) pairs returned when streams are torn down by module removal.
pub type TornDownStreams = Vec<(String, String)>;

/// (stream_id, producer, consumer) triples returned when a controller's streams are torn down on
/// its disconnect. Both peers survive (the controller, not a module, is gone) so both are notified.
pub type OwnerTornDownStreams = Vec<(String, String, String)>;

/// Result of an ownership-checked close request. `Closed` carries the two peers to notify.
pub enum CloseResult {
    NotFound,
    Denied,
    Closed { producer: String, consumer: String },
}

pub enum StreamRequest {
    Open {
        stream_id: String,
        owner: String,
        producer: String,
        consumer: String,
        read_fd: RawFd,
        write_fd: RawFd,
        reply: oneshot::Sender<bool>,
    },
    Attach {
        stream_id: String,
        role: StreamRole,
        reply: oneshot::Sender<Option<bool>>,
    },
    Close {
        stream_id: String,
        owner: String,
        reply: oneshot::Sender<CloseResult>,
    },
    RemoveByModule {
        module_id: String,
        reply: oneshot::Sender<TornDownStreams>,
    },
    RemoveByOwner {
        owner: String,
        reply: oneshot::Sender<OwnerTornDownStreams>,
    },
    GetEndpoints {
        stream_id: String,
        reply: oneshot::Sender<Option<StreamEndpoints>>,
    },
    IsFull {
        reply: oneshot::Sender<bool>,
    },
    Count {
        reply: oneshot::Sender<usize>,
    },
    CloseAll,
}

fn close_pair(fds: (RawFd, RawFd)) {
    unsafe {
        libc::close(fds.0);
        libc::close(fds.1);
    }
}

pub async fn run(mut rx: mpsc::Receiver<StreamRequest>, capacity: usize) {
    let mut registry = StreamRegistry::new(capacity);

    while let Some(req) = rx.recv().await {
        match req {
            StreamRequest::Open { stream_id, owner, producer, consumer, read_fd, write_fd, reply } => {
                let ok = registry.open(stream_id, owner, producer, consumer, read_fd, write_fd);
                let _ = reply.send(ok);
            }
            StreamRequest::Attach { stream_id, role, reply } => {
                let result = match registry.attach(&stream_id, role) {
                    AttachOutcome::NotFound => None,
                    AttachOutcome::Attached { both, close_fds } => {
                        if let Some(fds) = close_fds {
                            close_pair(fds);
                        }
                        Some(both)
                    }
                };
                let _ = reply.send(result);
            }
            StreamRequest::Close { stream_id, owner, reply } => {
                let result = match registry.close_by_owner(&stream_id, &owner) {
                    CloseByOwner::NotFound => CloseResult::NotFound,
                    CloseByOwner::Denied => CloseResult::Denied,
                    CloseByOwner::Closed { producer, consumer, close_fds } => {
                        if let Some(fds) = close_fds {
                            close_pair(fds);
                        }
                        CloseResult::Closed { producer, consumer }
                    }
                };
                let _ = reply.send(result);
            }
            StreamRequest::RemoveByModule { module_id, reply } => {
                let removed = registry.remove_by_module(&module_id);
                let mut torn_down = Vec::with_capacity(removed.len());
                for r in removed {
                    if let Some(fds) = r.close_fds {
                        close_pair(fds);
                    }
                    torn_down.push((r.stream_id, r.peer));
                }
                let _ = reply.send(torn_down);
            }
            StreamRequest::RemoveByOwner { owner, reply } => {
                let removed = registry.remove_by_owner(&owner);
                let mut torn_down = Vec::with_capacity(removed.len());
                for r in removed {
                    if let Some(fds) = r.close_fds {
                        close_pair(fds);
                    }
                    torn_down.push((r.stream_id, r.producer, r.consumer));
                }
                let _ = reply.send(torn_down);
            }
            StreamRequest::GetEndpoints { stream_id, reply } => {
                let ep = registry.get(&stream_id).map(|r| StreamEndpoints { producer: r.producer.clone(), consumer: r.consumer.clone(), state: r.state() });
                let _ = reply.send(ep);
            }
            StreamRequest::IsFull { reply } => {
                let _ = reply.send(registry.is_full());
            }
            StreamRequest::Count { reply } => {
                let _ = reply.send(registry.len());
            }
            StreamRequest::CloseAll => {
                for id in registry.all_ids() {
                    if let Some(fds) = registry.close(&id) {
                        close_pair(fds);
                    }
                }
            }
        }
    }
}

#[derive(Clone)]
pub struct StreamHandle {
    tx: mpsc::Sender<StreamRequest>,
}

impl StreamHandle {
    pub fn new(tx: mpsc::Sender<StreamRequest>) -> Self {
        Self { tx }
    }

    pub async fn open(&self, stream_id: String, owner: String, producer: String, consumer: String, read_fd: RawFd, write_fd: RawFd) -> bool {
        let (reply, rx) = oneshot::channel();
        let _ = self.tx.send(StreamRequest::Open { stream_id, owner, producer, consumer, read_fd, write_fd, reply }).await;
        rx.await.unwrap_or(false)
    }

    /// Returns `None` if the stream is unknown, else `Some(both_attached)`.
    pub async fn attach(&self, stream_id: &str, role: StreamRole) -> Option<bool> {
        let (reply, rx) = oneshot::channel();
        let _ = self.tx.send(StreamRequest::Attach { stream_id: stream_id.into(), role, reply }).await;
        rx.await.ok().flatten()
    }

    /// Close a stream on behalf of `owner`. A stream owned by another controller is reported as
    /// [`CloseResult::Denied`]; a missing one as [`CloseResult::NotFound`].
    pub async fn close_by_owner(&self, stream_id: &str, owner: &str) -> CloseResult {
        let (reply, rx) = oneshot::channel();
        let _ = self.tx.send(StreamRequest::Close { stream_id: stream_id.into(), owner: owner.into(), reply }).await;
        rx.await.unwrap_or(CloseResult::NotFound)
    }

    pub async fn remove_by_module(&self, module_id: &str) -> TornDownStreams {
        let (reply, rx) = oneshot::channel();
        let _ = self.tx.send(StreamRequest::RemoveByModule { module_id: module_id.into(), reply }).await;
        rx.await.unwrap_or_default()
    }

    /// Tear down every stream opened by `owner` (its controller disconnected). Returns
    /// (stream_id, producer, consumer) triples so both surviving peers can be notified.
    pub async fn remove_by_owner(&self, owner: &str) -> OwnerTornDownStreams {
        let (reply, rx) = oneshot::channel();
        let _ = self.tx.send(StreamRequest::RemoveByOwner { owner: owner.into(), reply }).await;
        rx.await.unwrap_or_default()
    }

    pub async fn get_endpoints(&self, stream_id: &str) -> Option<StreamEndpoints> {
        let (reply, rx) = oneshot::channel();
        let _ = self.tx.send(StreamRequest::GetEndpoints { stream_id: stream_id.into(), reply }).await;
        rx.await.ok().flatten()
    }

    pub async fn is_full(&self) -> bool {
        let (reply, rx) = oneshot::channel();
        let _ = self.tx.send(StreamRequest::IsFull { reply }).await;
        rx.await.unwrap_or(false)
    }

    pub async fn count(&self) -> usize {
        let (reply, rx) = oneshot::channel();
        let _ = self.tx.send(StreamRequest::Count { reply }).await;
        rx.await.unwrap_or(0)
    }

    pub async fn close_all(&self) {
        let _ = self.tx.send(StreamRequest::CloseAll).await;
    }
}
