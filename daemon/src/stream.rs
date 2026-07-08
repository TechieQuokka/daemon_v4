//! Stream registry (DESIGN.md §6). 1:1 unidirectional streams brokered via anonymous pipes.
//!
//! NOT SIEVE-managed — a stream is a live connection, not a cacheable resource. This is a plain
//! registry with a concurrent-count cap. It is pure/side-effect-free: it tracks fd ownership and
//! *returns* the fds the daemon must close, but never calls `close` itself (the actor does that).
//!
//! Handshake: the daemon holds both pipe fds until BOTH endpoints have attached (opened their
//! `/proc` path), then closes its copies so the producer's EOF can reach the consumer.

use std::collections::HashMap;
use std::os::unix::io::RawFd;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamRole {
    Producer,
    Consumer,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamState {
    /// Waiting for one or both endpoints to attach.
    Pending,
    /// Both endpoints attached; the daemon has left the data path.
    Open,
}

pub struct StreamRecord {
    pub producer: String,
    pub consumer: String,
    read_fd: RawFd,
    write_fd: RawFd,
    producer_attached: bool,
    consumer_attached: bool,
    daemon_holds_fds: bool,
}

impl StreamRecord {
    pub fn state(&self) -> StreamState {
        if self.producer_attached && self.consumer_attached {
            StreamState::Open
        } else {
            StreamState::Pending
        }
    }
}

/// Outcome of an [`StreamRegistry::attach`] call.
pub enum AttachOutcome {
    NotFound,
    Attached {
        /// True once both endpoints are attached.
        both: bool,
        /// Daemon fds to close (present exactly once, when the second endpoint attaches).
        close_fds: Option<(RawFd, RawFd)>,
    },
}

/// A stream removed by [`StreamRegistry::remove_by_module`].
pub struct RemovedStream {
    pub stream_id: String,
    pub peer: String,
    pub close_fds: Option<(RawFd, RawFd)>,
}

#[derive(Default)]
pub struct StreamRegistry {
    streams: HashMap<String, StreamRecord>,
    capacity: usize,
}

impl StreamRegistry {
    pub fn new(capacity: usize) -> Self {
        Self { streams: HashMap::new(), capacity }
    }

    pub fn len(&self) -> usize {
        self.streams.len()
    }

    pub fn is_empty(&self) -> bool {
        self.streams.is_empty()
    }

    pub fn capacity(&self) -> usize {
        self.capacity
    }

    pub fn is_full(&self) -> bool {
        self.streams.len() >= self.capacity
    }

    pub fn get(&self, stream_id: &str) -> Option<&StreamRecord> {
        self.streams.get(stream_id)
    }

    pub fn all_ids(&self) -> Vec<String> {
        self.streams.keys().cloned().collect()
    }

    /// Register a new pending stream. Returns `false` if at capacity.
    pub fn open(&mut self, stream_id: String, producer: String, consumer: String, read_fd: RawFd, write_fd: RawFd) -> bool {
        if self.is_full() {
            return false;
        }
        self.streams.insert(
            stream_id,
            StreamRecord { producer, consumer, read_fd, write_fd, producer_attached: false, consumer_attached: false, daemon_holds_fds: true },
        );
        true
    }

    /// Mark an endpoint attached. When both are attached, returns the daemon fds to close (once).
    pub fn attach(&mut self, stream_id: &str, role: StreamRole) -> AttachOutcome {
        let Some(rec) = self.streams.get_mut(stream_id) else {
            return AttachOutcome::NotFound;
        };
        match role {
            StreamRole::Producer => rec.producer_attached = true,
            StreamRole::Consumer => rec.consumer_attached = true,
        }
        let both = rec.producer_attached && rec.consumer_attached;
        let close_fds = if both && rec.daemon_holds_fds {
            rec.daemon_holds_fds = false;
            Some((rec.read_fd, rec.write_fd))
        } else {
            None
        };
        AttachOutcome::Attached { both, close_fds }
    }

    /// Remove a stream. Returns any fds the daemon still holds (to be closed by the caller).
    pub fn close(&mut self, stream_id: &str) -> Option<(RawFd, RawFd)> {
        let rec = self.streams.remove(stream_id)?;
        rec.daemon_holds_fds.then_some((rec.read_fd, rec.write_fd))
    }

    /// Remove every stream involving `module_id` (as producer or consumer), e.g. on crash.
    pub fn remove_by_module(&mut self, module_id: &str) -> Vec<RemovedStream> {
        let ids: Vec<String> = self
            .streams
            .iter()
            .filter(|(_, r)| r.producer == module_id || r.consumer == module_id)
            .map(|(id, _)| id.clone())
            .collect();

        ids.into_iter()
            .filter_map(|id| {
                let rec = self.streams.remove(&id)?;
                let peer = if rec.producer == module_id { rec.consumer.clone() } else { rec.producer.clone() };
                let close_fds = rec.daemon_holds_fds.then_some((rec.read_fd, rec.write_fd));
                Some(RemovedStream { stream_id: id, peer, close_fds })
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn open_stream(reg: &mut StreamRegistry, id: &str) -> bool {
        reg.open(id.into(), "prod".into(), "cons".into(), 100, 101)
    }

    #[test]
    fn open_respects_capacity() {
        let mut reg = StreamRegistry::new(1);
        assert!(open_stream(&mut reg, "s1"));
        assert!(reg.is_full());
        assert!(!open_stream(&mut reg, "s2"));
        assert_eq!(reg.len(), 1);
    }

    #[test]
    fn attach_closes_fds_once_when_both_attached() {
        let mut reg = StreamRegistry::new(4);
        open_stream(&mut reg, "s1");
        assert_eq!(reg.get("s1").unwrap().state(), StreamState::Pending);

        match reg.attach("s1", StreamRole::Producer) {
            AttachOutcome::Attached { both, close_fds } => {
                assert!(!both);
                assert!(close_fds.is_none());
            }
            AttachOutcome::NotFound => panic!("should exist"),
        }

        match reg.attach("s1", StreamRole::Consumer) {
            AttachOutcome::Attached { both, close_fds } => {
                assert!(both);
                assert_eq!(close_fds, Some((100, 101)));
            }
            AttachOutcome::NotFound => panic!("should exist"),
        }
        assert_eq!(reg.get("s1").unwrap().state(), StreamState::Open);
    }

    #[test]
    fn attach_missing_stream() {
        let mut reg = StreamRegistry::new(4);
        assert!(matches!(reg.attach("nope", StreamRole::Producer), AttachOutcome::NotFound));
    }

    #[test]
    fn close_pending_returns_fds() {
        let mut reg = StreamRegistry::new(4);
        open_stream(&mut reg, "s1");
        assert_eq!(reg.close("s1"), Some((100, 101)));
        assert!(reg.is_empty());
    }

    #[test]
    fn close_open_returns_no_fds() {
        let mut reg = StreamRegistry::new(4);
        open_stream(&mut reg, "s1");
        reg.attach("s1", StreamRole::Producer);
        reg.attach("s1", StreamRole::Consumer); // daemon fds already closed here
        assert_eq!(reg.close("s1"), None);
    }

    #[test]
    fn remove_by_module_matches_both_roles() {
        let mut reg = StreamRegistry::new(8);
        reg.open("s1".into(), "a".into(), "b".into(), 10, 11);
        reg.open("s2".into(), "c".into(), "a".into(), 12, 13);
        reg.open("s3".into(), "c".into(), "d".into(), 14, 15);

        let removed = reg.remove_by_module("a");
        assert_eq!(removed.len(), 2);
        assert!(removed.iter().all(|r| r.close_fds.is_some()));
        assert_eq!(reg.len(), 1);
        assert!(reg.get("s3").is_some());
    }
}
