//! Message bus: Channel-2 pub/sub with two-phase publish (base spec §8). Re-derived from V3.
//!
//! Two-phase publish keeps I/O out of the actor: [`Bus::publish`] only matches subscribers and
//! formats messages, returning [`delivery::DeliveryTask`]s that a separate delivery task sends.
//! (V3 problem #5 was a synchronous bus that did I/O while holding the bus; this is the fix.)

pub mod delivery;

use crate::protocol::transform;
use crate::topic;
use delivery::DeliveryTask;
use serde_json::Value;
use std::collections::HashMap;
use std::collections::VecDeque;
use tokio::sync::mpsc;

#[derive(Debug, Clone)]
pub struct BusEvent {
    pub topic: String,
    pub data: Option<Value>,
    pub publisher: String,
    pub timestamp: u64,
}

/// Delivery route for a subscriber, distinguished by prefix (base spec §5.2):
/// `Tcp` for `controller:*`, `Pipe` for `module:*`.
#[derive(Clone)]
pub enum SubscriberSender {
    Tcp(mpsc::Sender<String>),
    Pipe(mpsc::Sender<String>),
}

struct RingBuffer {
    inner: VecDeque<BusEvent>,
    capacity: usize,
    drop_count: u64,
}

impl RingBuffer {
    fn new(capacity: usize) -> Self {
        Self { inner: VecDeque::with_capacity(capacity), capacity, drop_count: 0 }
    }

    /// §8.4: on overflow drop the oldest (head), insert at tail, bump the drop counter.
    fn push(&mut self, event: BusEvent) {
        if self.inner.len() >= self.capacity {
            self.inner.pop_front();
            self.drop_count += 1;
        }
        self.inner.push_back(event);
    }

    fn drain(&mut self) -> Vec<BusEvent> {
        self.inner.drain(..).collect()
    }

    fn len(&self) -> usize {
        self.inner.len()
    }
}

pub struct BusSubscriber {
    pub patterns: Vec<String>,
    buffer: RingBuffer,
    pub sender: SubscriberSender,
}

pub struct Bus {
    subscribers: HashMap<String, BusSubscriber>,
    queue_capacity: usize,
}

impl Bus {
    pub fn new(queue_capacity: usize) -> Self {
        Self { subscribers: HashMap::new(), queue_capacity }
    }

    pub fn subscribe(&mut self, subscriber_id: String, pattern: String, sender: SubscriberSender) {
        let entry = self.subscribers.entry(subscriber_id).or_insert_with(|| BusSubscriber {
            patterns: Vec::new(),
            buffer: RingBuffer::new(self.queue_capacity),
            sender,
        });
        if !entry.patterns.contains(&pattern) {
            entry.patterns.push(pattern);
        }
    }

    pub fn unsubscribe_pattern(&mut self, subscriber_id: &str, pattern: &str) {
        if let Some(sub) = self.subscribers.get_mut(subscriber_id) {
            sub.patterns.retain(|p| p != pattern);
            if sub.patterns.is_empty() {
                self.subscribers.remove(subscriber_id);
            }
        }
    }

    pub fn remove_subscriber(&mut self, subscriber_id: &str) {
        self.subscribers.remove(subscriber_id);
    }

    /// Remove all subscribers whose id starts with the given prefix (auto-cleanup, §5.2).
    pub fn remove_by_prefix(&mut self, prefix: &str) {
        self.subscribers.retain(|id, _| !id.starts_with(prefix));
    }

    /// Two-phase publish: match subscribers and produce delivery tasks. Performs NO I/O —
    /// the caller forwards the tasks to the delivery channel.
    pub fn publish(&mut self, event: BusEvent) -> Vec<DeliveryTask> {
        let matching: Vec<String> = self
            .subscribers
            .iter()
            .filter(|(_, sub)| sub.patterns.iter().any(|p| topic::matches(p, &event.topic)))
            .map(|(id, _)| id.clone())
            .collect();

        let mut tasks = Vec::new();
        for sub_id in matching {
            if let Some(sub) = self.subscribers.get_mut(&sub_id) {
                sub.buffer.push(event.clone());
                for ev in sub.buffer.drain() {
                    let line = match &sub.sender {
                        SubscriberSender::Tcp(_) => {
                            transform::publish_to_tcp_event(&ev.publisher, &ev.topic, ev.data.clone()).serialize_line()
                        }
                        SubscriberSender::Pipe(_) => {
                            transform::publish_to_pipe_event(&ev.publisher, &ev.topic, ev.data.clone(), ev.timestamp).serialize_line()
                        }
                    };
                    tasks.push(DeliveryTask { line, sender: sub.sender.clone(), subscriber_id: sub_id.clone() });
                }
            }
        }
        tasks
    }

    pub fn subscriber_count(&self) -> usize {
        self.subscribers.len()
    }

    /// Per-subscriber (id, current queue length, total drop count) for status.query.
    pub fn subscriber_stats(&self) -> Vec<(String, usize, u64)> {
        self.subscribers
            .iter()
            .map(|(id, sub)| (id.clone(), sub.buffer.len(), sub.buffer.drop_count))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_sender() -> (SubscriberSender, mpsc::Receiver<String>) {
        let (tx, rx) = mpsc::channel(64);
        (SubscriberSender::Tcp(tx), rx)
    }

    #[test]
    fn subscribe_and_publish() {
        let mut bus = Bus::new(1024);
        let (sender, _rx) = make_sender();
        bus.subscribe("ctrl:test".into(), "calc.*".into(), sender);

        let tasks = bus.publish(BusEvent { topic: "calc.result".into(), data: None, publisher: "calc".into(), timestamp: 100 });
        assert_eq!(tasks.len(), 1);
    }

    #[test]
    fn no_match_no_tasks() {
        let mut bus = Bus::new(1024);
        let (sender, _rx) = make_sender();
        bus.subscribe("ctrl:test".into(), "payment.*".into(), sender);

        let tasks = bus.publish(BusEvent { topic: "calc.result".into(), data: None, publisher: "calc".into(), timestamp: 100 });
        assert!(tasks.is_empty());
    }

    #[test]
    fn unsubscribe_pattern() {
        let mut bus = Bus::new(1024);
        let (sender, _rx) = make_sender();
        bus.subscribe("ctrl:test".into(), "calc.*".into(), sender);
        bus.unsubscribe_pattern("ctrl:test", "calc.*");
        assert_eq!(bus.subscriber_count(), 0);
    }

    #[test]
    fn remove_by_prefix() {
        let mut bus = Bus::new(1024);
        let (s1, _r1) = make_sender();
        let (s2, _r2) = make_sender();
        bus.subscribe("controller:pos:abc".into(), "#".into(), s1);
        bus.subscribe("controller:kiosk:def".into(), "#".into(), s2);
        bus.remove_by_prefix("controller:pos:");
        assert_eq!(bus.subscriber_count(), 1);
    }
}
