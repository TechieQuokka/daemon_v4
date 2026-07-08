//! Channel 1 — command delivery + response routing (base spec §3, §5.3, §6). Re-derived from V3.

use crate::actor::Handles;
use crate::channel::{ChannelMessage, arm_cold_start_timeout, send_to_controller};
use crate::error::ErrorCode;
use crate::module::ModuleStatus;
use crate::module::pending::PendingEntry;
use crate::module::process::spawn_module;
use crate::module::state_machine::Transition;
use crate::protocol::proto_a::Envelope;
use crate::protocol::proto_b::{DaemonCmd, ModuleMsg};
use crate::protocol::transform::{envelope_to_pipe_cmd, pipe_error_to_envelope, pipe_response_to_envelope};
use std::sync::atomic::Ordering;
use tokio::sync::mpsc;

pub async fn ch1_task(mut rx: mpsc::Receiver<ChannelMessage>, handles: Handles) {
    while let Some(msg) = rx.recv().await {
        match msg {
            ChannelMessage::FromController { controller_id, envelope } => handle_from_controller(controller_id, envelope, &handles).await,
            ChannelMessage::FromModule { module_id, msg } => handle_from_module(module_id, msg, &handles).await,
            _ => {} // Lifecycle events are handled by ch0.
        }
    }
}

async fn handle_from_controller(controller_id: String, envelope: Envelope, handles: &Handles) {
    if handles.shutting_down.load(Ordering::Relaxed) {
        reply_err(handles, &controller_id, &envelope, &ErrorCode::DaemonShuttingDown, "daemon is shutting down").await;
        return;
    }
    if !handles.controllers.is_authenticated(&controller_id).await {
        reply_err(handles, &controller_id, &envelope, &ErrorCode::Unauthorized, "not authenticated").await;
        return;
    }
    // §6.3: a command needs a non-empty id for the id->controller mapping.
    if envelope.id.as_deref().is_none_or(str::is_empty) {
        reply_err(handles, &controller_id, &envelope, &ErrorCode::InvalidEnvelope, "missing or empty 'id' field").await;
        return;
    }
    let Some(target) = envelope.to.clone() else {
        reply_err(handles, &controller_id, &envelope, &ErrorCode::InvalidEnvelope, "missing 'to' field").await;
        return;
    };
    let Some(status) = handles.modules.get_status(&target).await else {
        reply_err(handles, &controller_id, &envelope, &ErrorCode::ModuleNotFound, "module not found").await;
        return;
    };
    if !handles.controllers.is_subscribed(&controller_id, &target).await {
        reply_err(handles, &controller_id, &envelope, &ErrorCode::ModuleNotSubscribed, "not subscribed to module").await;
        return;
    }

    match status {
        ModuleStatus::Running => deliver_running(controller_id, envelope, target, handles).await,
        ModuleStatus::Starting | ModuleStatus::Suspended => queue_pending(controller_id, envelope, target, status, handles).await,
        ModuleStatus::Stopped | ModuleStatus::Error | ModuleStatus::Stopping => {
            reply_err(handles, &controller_id, &envelope, &ErrorCode::ModuleNotRunning, "module is not running").await;
        }
    }
}

async fn deliver_running(controller_id: String, envelope: Envelope, target: String, handles: &Handles) {
    let Some(tx) = handles.modules.get_stdin_tx(&target).await else {
        reply_err(handles, &controller_id, &envelope, &ErrorCode::ModuleNotRunning, "module stdin unavailable").await;
        return;
    };
    let msg_id = envelope.id.clone().expect("id validated non-empty");
    let action = envelope.payload.as_ref().and_then(|p| p.get("action")).and_then(|v| v.as_str()).unwrap_or("unknown");
    let _ = tx.try_send(envelope_to_pipe_cmd(&envelope).serialize_line());
    tracing::info!(module = %target, id = %msg_id, action = %action, "command delivered");
    handles.id_map.insert(msg_id, controller_id, target).await;
}

async fn queue_pending(controller_id: String, envelope: Envelope, target: String, status: ModuleStatus, handles: &Handles) {
    let pushed = handles
        .modules
        .push_pending(&target, PendingEntry { controller_id: controller_id.clone(), envelope: envelope.clone() })
        .await;
    if !pushed {
        reply_err(handles, &controller_id, &envelope, &ErrorCode::ChannelBusy, "pending queue full").await;
        return;
    }
    tracing::info!(module = %target, status = ?status, "command queued (pending)");

    // §5.1: a command to a suspended demand module triggers auto-respawn.
    if status == ModuleStatus::Suspended {
        respawn(target, handles).await;
    }
}

async fn respawn(target: String, handles: &Handles) {
    tracing::info!(module = %target, "auto-respawn triggered (suspended)");
    let Some(rec) = handles.modules.get_record(&target).await else {
        return;
    };

    let spawn_result = spawn_module(
        target.clone(),
        &rec.path,
        handles.platform.clone(),
        handles.ch0_tx.clone(),
        handles.ch1_tx.clone(),
        handles.ch2_tx.clone(),
    )
    .await;

    match spawn_result {
        Ok((pid, stdin_tx)) => {
            if let Err(e) = handles.modules.apply_transition(&target, Transition::Start { pid, stdin_tx: stdin_tx.clone() }).await {
                tracing::error!(module = %target, "auto-respawn transition failed: {e}");
                drain_pending_with_error(&target, handles, &ErrorCode::ModuleNotRunning, "auto-respawn transition failed").await;
                return;
            }
            tracing::info!(module = %target, pid, "module auto-respawning");
            let _ = stdin_tx.try_send(DaemonCmd::Init { module_name: target.clone(), config: rec.config.clone() }.serialize_line());
            arm_cold_start_timeout(handles.ch0_tx.clone(), target, pid);
        }
        Err(e) => {
            tracing::error!(module = %target, "auto-respawn failed: {e}");
            drain_pending_with_error(&target, handles, &ErrorCode::ModuleNotRunning, "auto-respawn spawn failed").await;
        }
    }
}

async fn handle_from_module(module_id: String, msg: ModuleMsg, handles: &Handles) {
    match msg {
        ModuleMsg::Response { id, data } => {
            if let Some(m) = handles.id_map.consume(&id).await {
                tracing::info!(module = %module_id, id = %id, controller = %m.controller_id, "response forwarded");
                let env = pipe_response_to_envelope(&module_id, &m.controller_id, &id, data);
                send_to_controller(handles, &m.controller_id, env).await;
            }
        }
        ModuleMsg::Error { id, code, message } => {
            if let Some(m) = handles.id_map.consume(&id).await {
                tracing::warn!(module = %module_id, id = %id, code = %code, controller = %m.controller_id, "error response forwarded: {message}");
                let env = pipe_error_to_envelope(&module_id, &m.controller_id, &id, &code, &message);
                send_to_controller(handles, &m.controller_id, env).await;
            }
        }
        _ => tracing::warn!(module = %module_id, "unexpected message type on ch1 from module"),
    }
}

async fn drain_pending_with_error(module_id: &str, handles: &Handles, code: &ErrorCode, message: &str) {
    for entry in handles.modules.drain_pending(module_id).await {
        let env = Envelope::error_response(entry.controller_id.clone(), entry.envelope.id.clone(), &code.to_string(), message);
        send_to_controller(handles, &entry.controller_id, env).await;
    }
}

async fn reply_err(handles: &Handles, controller_id: &str, envelope: &Envelope, code: &ErrorCode, message: &str) {
    send_to_controller(handles, controller_id, Envelope::error_response(controller_id.to_string(), envelope.id.clone(), &code.to_string(), message)).await;
}
