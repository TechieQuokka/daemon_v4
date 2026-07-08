//! Three-channel pipeline (base spec §3). Re-derived from V3.
//!
//! ch0 = system, ch1 = command/response, ch2 = event. Each runs as an independent task with its
//! own bounded queue; serialized within a channel, parallel across channels.

pub mod ch0;
pub mod ch1;
pub mod ch2;

use crate::actor::Handles;
use crate::protocol::proto_a::Envelope;
use crate::protocol::proto_b::ModuleMsg;
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::sync::mpsc;

/// Demand-module cold-start timeout (base spec §5.1, error `MODULE_COLD_START_TIMEOUT`).
pub const COLD_START_TIMEOUT_SECS: u64 = 30;

/// A message flowing into one of the three channel queues.
pub enum ChannelMessage {
    FromController { controller_id: String, envelope: Envelope },
    FromModule { module_id: String, msg: ModuleMsg },
    ModuleCrashed { module_id: String, pid: u32 },
    ModuleInitTimeout { module_id: String, pid: u32 },
    ControllerDisconnected { controller_id: String },
    HeartbeatTick,
}

pub fn now_ts() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_secs()
}

/// Arm the demand-module cold-start timeout: fire `ModuleInitTimeout` onto ch0 after the
/// deadline. Shared by `module.start` and ch1 auto-respawn so the two paths can't drift.
pub(crate) fn arm_cold_start_timeout(ch0_tx: mpsc::Sender<ChannelMessage>, module_id: String, pid: u32) {
    tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_secs(COLD_START_TIMEOUT_SECS)).await;
        let _ = ch0_tx.send(ChannelMessage::ModuleInitTimeout { module_id, pid }).await;
    });
}

/// Send a response envelope directly to a controller's TCP writer.
pub async fn send_to_controller(handles: &Handles, controller_id: &str, envelope: Envelope) {
    if let Some(tx) = handles.controllers.get_tcp_tx(controller_id).await {
        let _ = tx.try_send(envelope.serialize_line());
    }
}
