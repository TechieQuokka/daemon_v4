//! `daemon.shutdown` system action (base spec §7.3). Re-derived from V3.

use crate::actor::Handles;
use crate::channel::send_to_controller;
use crate::error::ErrorCode;
use crate::protocol::proto_a::Envelope;
use std::sync::atomic::Ordering;

pub async fn handle_daemon_shutdown(controller_id: &str, envelope: &Envelope, handles: &Handles) {
    tracing::info!(controller = %controller_id, "daemon shutdown requested");
    handles.shutting_down.store(true, Ordering::Relaxed);
    let _ = handles.shutdown_tx.send(());

    for id in handles.controllers.all_ids().await {
        send_to_controller(handles, &id, Envelope::error_response(id.clone(), None, &ErrorCode::DaemonShuttingDown.to_string(), "daemon is shutting down")).await;
    }

    send_to_controller(handles, controller_id, Envelope::ok_response(controller_id.to_string(), envelope.id.clone(), None)).await;
}
