//! Channel 2 — event publish (base spec §3, §8.3). Re-derived from V3.
//!
//! Namespace validation already happened in `process.rs` before the publish entered ch2, so this
//! task only wraps it as a `BusEvent` and hands it to the bus (two-phase delivery).

use crate::actor::Handles;
use crate::bus::BusEvent;
use crate::channel::{ChannelMessage, now_ts};
use crate::protocol::proto_b::ModuleMsg;
use tokio::sync::mpsc;

pub async fn ch2_task(mut rx: mpsc::Receiver<ChannelMessage>, handles: Handles) {
    while let Some(msg) = rx.recv().await {
        if let ChannelMessage::FromModule { module_id, msg } = msg {
            handle_from_module(module_id, msg, &handles).await;
        }
    }
}

async fn handle_from_module(module_id: String, msg: ModuleMsg, handles: &Handles) {
    match msg {
        ModuleMsg::Publish { topic, metadata } => {
            tracing::info!(module = %module_id, topic = %topic, "event published");
            let event = BusEvent { topic, data: metadata, publisher: module_id, timestamp: now_ts() };
            handles.bus.publish(event).await;
        }
        _ => tracing::warn!(module = %module_id, "unexpected message type on ch2 from module"),
    }
}
