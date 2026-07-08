//! Bus actor: owns the `Bus` exclusively. Also drains the delivery-cleanup channel so dead
//! subscribers are removed (base spec §8.4). Re-derived from V3.

use crate::bus::delivery::DeliveryTask;
use crate::bus::{Bus, BusEvent, SubscriberSender};
use tokio::sync::{mpsc, oneshot};

pub enum BusRequest {
    Subscribe { subscriber_id: String, pattern: String, sender: SubscriberSender },
    UnsubscribePattern { subscriber_id: String, pattern: String },
    RemoveSubscriber { subscriber_id: String },
    RemoveByPrefix { prefix: String },
    Publish { event: BusEvent },
    SubscriberCount { reply: oneshot::Sender<usize> },
    Stats { reply: oneshot::Sender<Vec<(String, usize, u64)>> },
}

pub async fn run(
    mut rx: mpsc::Receiver<BusRequest>,
    delivery_tx: mpsc::Sender<DeliveryTask>,
    mut cleanup_rx: mpsc::Receiver<String>,
    queue_capacity: usize,
) {
    let mut bus = Bus::new(queue_capacity);

    loop {
        tokio::select! {
            req = rx.recv() => {
                let Some(req) = req else { break };
                handle(&mut bus, req, &delivery_tx);
            }
            // §8.4: auto-cleanup dead subscribers reported by the delivery task.
            sub_id = cleanup_rx.recv() => {
                if let Some(sub_id) = sub_id {
                    bus.remove_subscriber(&sub_id);
                    tracing::info!(subscriber = %sub_id, "bus subscriber auto-cleaned (delivery failure)");
                }
            }
        }
    }
}

fn handle(bus: &mut Bus, req: BusRequest, delivery_tx: &mpsc::Sender<DeliveryTask>) {
    match req {
        BusRequest::Subscribe { subscriber_id, pattern, sender } => bus.subscribe(subscriber_id, pattern, sender),
        BusRequest::UnsubscribePattern { subscriber_id, pattern } => bus.unsubscribe_pattern(&subscriber_id, &pattern),
        BusRequest::RemoveSubscriber { subscriber_id } => bus.remove_subscriber(&subscriber_id),
        BusRequest::RemoveByPrefix { prefix } => bus.remove_by_prefix(&prefix),
        BusRequest::Publish { event } => {
            for task in bus.publish(event) {
                let _ = delivery_tx.try_send(task);
            }
        }
        BusRequest::SubscriberCount { reply } => {
            let _ = reply.send(bus.subscriber_count());
        }
        BusRequest::Stats { reply } => {
            let _ = reply.send(bus.subscriber_stats());
        }
    }
}

#[derive(Clone)]
pub struct BusHandle {
    tx: mpsc::Sender<BusRequest>,
}

impl BusHandle {
    pub fn new(tx: mpsc::Sender<BusRequest>) -> Self {
        Self { tx }
    }

    pub async fn subscribe(&self, subscriber_id: String, pattern: String, sender: SubscriberSender) {
        let _ = self.tx.send(BusRequest::Subscribe { subscriber_id, pattern, sender }).await;
    }

    pub async fn unsubscribe_pattern(&self, subscriber_id: &str, pattern: &str) {
        let _ = self
            .tx
            .send(BusRequest::UnsubscribePattern { subscriber_id: subscriber_id.into(), pattern: pattern.into() })
            .await;
    }

    pub async fn remove_subscriber(&self, subscriber_id: &str) {
        let _ = self.tx.send(BusRequest::RemoveSubscriber { subscriber_id: subscriber_id.into() }).await;
    }

    pub async fn remove_by_prefix(&self, prefix: &str) {
        let _ = self.tx.send(BusRequest::RemoveByPrefix { prefix: prefix.into() }).await;
    }

    pub async fn publish(&self, event: BusEvent) {
        let _ = self.tx.send(BusRequest::Publish { event }).await;
    }

    pub async fn subscriber_count(&self) -> usize {
        let (reply, rx) = oneshot::channel();
        let _ = self.tx.send(BusRequest::SubscriberCount { reply }).await;
        rx.await.unwrap_or(0)
    }

    pub async fn stats(&self) -> Vec<(String, usize, u64)> {
        let (reply, rx) = oneshot::channel();
        let _ = self.tx.send(BusRequest::Stats { reply }).await;
        rx.await.unwrap_or_default()
    }
}
