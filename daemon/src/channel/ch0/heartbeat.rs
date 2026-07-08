//! Heartbeat tick: push liveness to all controllers (TCP) and running modules (stdin)
//! (base spec §13.4). Re-derived from V3.

use crate::actor::Handles;
use crate::channel::now_ts;
use crate::module::ModuleStatus;
use crate::protocol::proto_a::{Envelope, MessageType};
use crate::protocol::proto_b::DaemonCmd;

pub async fn handle_heartbeat_tick(handles: &Handles) {
    let ts = now_ts();
    let uptime = handles.started_at.elapsed().as_secs();

    let (module_snapshot, _) = handles.modules.status_snapshot().await;
    let active_module_count = module_snapshot.iter().filter(|s| s.status == ModuleStatus::Running).count();

    let controller_ids = handles.controllers.all_ids().await;
    let connected_controller_count = controller_ids.len();

    for ctrl_id in &controller_ids {
        let hb = Envelope {
            v: 1,
            msg_type: MessageType::System,
            from: "daemon".to_string(),
            to: None,
            id: None,
            topic: None,
            error: None,
            payload: Some(serde_json::json!({
                "action": "heartbeat",
                "timestamp": ts,
                "daemon_uptime": uptime,
                "active_module_count": active_module_count,
                "connected_controller_count": connected_controller_count,
            })),
        };
        if let Some(tx) = handles.controllers.get_tcp_tx(ctrl_id).await {
            let _ = tx.try_send(hb.serialize_line());
        }
    }

    for name in handles.modules.all_names().await {
        if let Some(rec) = handles.modules.get_record(&name).await
            && rec.status == ModuleStatus::Running
            && let Some(tx) = rec.stdin_tx
        {
            let cmd = DaemonCmd::Heartbeat { timestamp: ts, daemon_uptime: uptime, active_module_count, connected_controller_count };
            let _ = tx.try_send(cmd.serialize_line());
        }
    }
}
