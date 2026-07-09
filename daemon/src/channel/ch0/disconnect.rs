//! Controller-disconnect auto-cleanup (base spec §5.2, §14.3). Re-derived from V3.
//! Module subscriptions, bus subscriptions, and streams are cleaned independently.

use crate::actor::Handles;
use crate::protocol::proto_b::DaemonCmd;

pub async fn handle_controller_disconnected(controller_id: &str, handles: &Handles) {
    let Some(rec) = handles.controllers.remove(controller_id).await else {
        return;
    };

    tracing::info!(controller = %controller_id, name = %rec.name, modules = rec.subscribed_modules.len(), "controller disconnected");

    // Decrement demand-module reference counts for every module this controller was subscribed to.
    for module_name in &rec.subscribed_modules {
        handles.modules.decrement_ref(module_name).await;
    }

    // Remove bus subscriptions using the correct subscriber_id format (§5.2).
    let sub_id = format!("controller:{}:{}", rec.name, controller_id);
    handles.bus.remove_subscriber(&sub_id).await;

    // Tear down every stream this controller opened; otherwise its streams would leak until one of
    // the peer modules happens to crash. Both peers survive, so both are notified to release fds.
    tear_down_owned_streams(controller_id, handles).await;
}

/// Close every stream owned by the disconnecting controller and tell both peers to release their
/// fds (base spec: a disconnected controller's resources are reclaimed — DESIGN.md §6, §11).
async fn tear_down_owned_streams(controller_id: &str, handles: &Handles) {
    for (stream_id, producer, consumer) in handles.streams.remove_by_owner(controller_id).await {
        for peer in [&producer, &consumer] {
            if let Some(tx) = handles.modules.get_stdin_tx(peer).await {
                let _ = tx.try_send(DaemonCmd::StreamClosed { stream_id: stream_id.clone(), reason: "controller_disconnected".into() }.serialize_line());
            }
        }
        tracing::info!(stream_id = %stream_id, controller = %controller_id, %producer, %consumer, "stream torn down (controller disconnected)");
    }
}
