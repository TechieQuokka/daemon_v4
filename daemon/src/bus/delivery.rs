//! Async bus delivery task (base spec §8.4). Re-derived from V3.
//!
//! Receives pre-formatted lines and sends them to subscribers. On a *closed* channel (dead
//! subscriber) it signals auto-cleanup; on a *full* channel it silently drops (at-most-once).

use crate::bus::SubscriberSender;
use tokio::sync::mpsc;

pub struct DeliveryTask {
    pub line: String,
    pub sender: SubscriberSender,
    pub subscriber_id: String,
}

pub async fn run(mut rx: mpsc::Receiver<DeliveryTask>, cleanup_tx: mpsc::Sender<String>) {
    while let Some(task) = rx.recv().await {
        let result = match &task.sender {
            SubscriberSender::Tcp(tx) => tx.try_send(task.line),
            SubscriberSender::Pipe(tx) => tx.try_send(task.line),
        };
        if let Err(mpsc::error::TrySendError::Closed(_)) = result {
            // Dead subscriber — request auto-cleanup. A full channel is a transient
            // at-most-once drop and needs no action.
            let _ = cleanup_tx.try_send(task.subscriber_id);
        }
    }
}
