//! Per-module bounded pending queue for commands arriving during (re)spawn (base spec §5.1).
//! Re-derived from V3. Each entry stores the originating controller id so error responses can
//! be routed on init failure without an id->controller mapping.

use crate::protocol::proto_a::Envelope;
use std::collections::VecDeque;

pub const MAX_PENDING: usize = 64;

pub struct PendingEntry {
    pub controller_id: String,
    pub envelope: Envelope,
}

#[derive(Default)]
pub struct PendingQueue(VecDeque<PendingEntry>);

impl PendingQueue {
    pub fn new() -> Self {
        Self::default()
    }

    /// Push an entry. Returns `false` (rejected) if the queue is at capacity.
    pub fn push(&mut self, entry: PendingEntry) -> bool {
        if self.0.len() >= MAX_PENDING {
            return false;
        }
        self.0.push_back(entry);
        true
    }

    pub fn drain(&mut self) -> Vec<PendingEntry> {
        self.0.drain(..).collect()
    }

    pub fn len(&self) -> usize {
        self.0.len()
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::proto_a::{Envelope, MessageType};

    fn make_entry(id: &str) -> PendingEntry {
        PendingEntry {
            controller_id: "ctrl-1".to_string(),
            envelope: Envelope {
                v: 1,
                msg_type: MessageType::Command,
                from: "ctrl-1".to_string(),
                to: Some("calc".to_string()),
                id: Some(id.to_string()),
                topic: None,
                error: None,
                payload: None,
            },
        }
    }

    #[test]
    fn push_and_drain() {
        let mut q = PendingQueue::new();
        assert!(q.push(make_entry("1")));
        assert!(q.push(make_entry("2")));
        assert_eq!(q.len(), 2);
        let entries = q.drain();
        assert_eq!(entries.len(), 2);
        assert_eq!(q.len(), 0);
    }

    #[test]
    fn bounded_at_64() {
        let mut q = PendingQueue::new();
        for i in 0..MAX_PENDING {
            assert!(q.push(make_entry(&i.to_string())));
        }
        assert_eq!(q.len(), MAX_PENDING);
        assert!(!q.push(make_entry("overflow")));
        assert_eq!(q.len(), MAX_PENDING);
    }

    #[test]
    fn drain_empty() {
        let mut q = PendingQueue::new();
        let entries = q.drain();
        assert!(entries.is_empty());
    }
}
