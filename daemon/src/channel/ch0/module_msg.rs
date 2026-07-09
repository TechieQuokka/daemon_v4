//! Module -> Daemon ch0 messages: init_complete, log, shm ops, bus sub/unsub requests
//! (base spec §6.3, §8.5, §10). Re-derived from V3.

use crate::actor::Handles;
use crate::bus::SubscriberSender;
use crate::channel::send_to_controller;
use crate::error::ErrorCode;
use crate::module::state_machine::Transition;
use crate::protocol::proto_a::Envelope;
use crate::protocol::proto_b::{DaemonCmd, LogLevel};
use crate::protocol::transform::envelope_to_pipe_cmd;

pub async fn handle_init_complete(module_id: &str, handles: &Handles) {
    if let Err(e) = handles.modules.apply_transition(module_id, Transition::InitComplete).await {
        tracing::warn!(module = %module_id, "InitComplete transition failed: {e}");
        return;
    }

    let pending_entries = handles.modules.drain_pending(module_id).await;
    tracing::info!(module = %module_id, pending = pending_entries.len(), "module running");

    for entry in pending_entries {
        if let Some(tx) = handles.modules.get_stdin_tx(module_id).await {
            let cmd = envelope_to_pipe_cmd(&entry.envelope);
            let _ = tx.try_send(cmd.serialize_line());
            // id is guaranteed non-empty: validated before entering the pending queue (ch1).
            if let Some(msg_id) = entry.envelope.id.clone() {
                handles.id_map.insert(msg_id, entry.controller_id, module_id.to_string()).await;
            }
        } else {
            send_to_controller(handles, &entry.controller_id, Envelope::error_response(entry.controller_id.clone(), entry.envelope.id.clone(), &ErrorCode::ModuleNotRunning.to_string(), "module stdin unavailable after init")).await;
        }
    }
}

pub fn handle_log(module_id: &str, level: LogLevel, message: &str) {
    match level {
        LogLevel::Error => tracing::error!(module = %module_id, "{message}"),
        LogLevel::Warn => tracing::warn!(module = %module_id, "{message}"),
        LogLevel::Info => tracing::info!(module = %module_id, "{message}"),
    }
}

pub async fn handle_shm_create(module_id: &str, id: &str, size: u64, handles: &Handles) {
    let stdin_tx = handles.modules.get_stdin_tx(module_id).await;

    let max = handles.config.sieve.shm_max_size;
    if size > max {
        tracing::warn!(module = %module_id, error = %ErrorCode::ShmSizeExceeded, "shm_create rejected: size {size} exceeds max {max}");
        if let Some(tx) = stdin_tx {
            let cmd = DaemonCmd::ShmError { id: id.to_string(), key: String::new(), code: ErrorCode::ShmSizeExceeded.to_string(), message: format!("requested size {size} exceeds max {max}") };
            let _ = tx.try_send(cmd.serialize_line());
        }
        return;
    }

    match handles.platform.shm_create(size) {
        Ok((fd, handle)) => {
            let key = uuid::Uuid::new_v4().to_string();
            handles.shm.register(key.clone(), fd).await;
            if let Some(tx) = stdin_tx {
                let _ = tx.try_send(DaemonCmd::ShmCreated { id: id.to_string(), key, handle }.serialize_line());
            }
        }
        Err(e) => {
            tracing::error!(module = %module_id, "shm_create failed: {e}");
            if let Some(tx) = stdin_tx {
                let cmd = DaemonCmd::ShmError { id: id.to_string(), key: String::new(), code: "SHM_CREATE_FAILED".to_string(), message: e.to_string() };
                let _ = tx.try_send(cmd.serialize_line());
            }
        }
    }
}

pub async fn handle_shm_open(module_id: &str, id: &str, key: &str, handles: &Handles) {
    let handle_opt = handles.shm.get_active(key).await.map(|(_, handle)| handle);
    let stdin_tx = handles.modules.get_stdin_tx(module_id).await;
    match handle_opt {
        Some(handle) => {
            if let Some(tx) = stdin_tx {
                let _ = tx.try_send(DaemonCmd::ShmFd { id: id.to_string(), key: key.to_string(), handle }.serialize_line());
            }
        }
        None => {
            tracing::warn!(module = %module_id, error = %ErrorCode::ShmKeyNotFound, "shm_open: key '{key}' not found or released");
            if let Some(tx) = stdin_tx {
                let cmd = DaemonCmd::ShmError { id: id.to_string(), key: key.to_string(), code: ErrorCode::ShmKeyNotFound.to_string(), message: "shared memory key not found or released".to_string() };
                let _ = tx.try_send(cmd.serialize_line());
            }
        }
    }
}

pub async fn handle_shm_release(key: &str, handles: &Handles) {
    handles.shm.release(key).await;
}

pub async fn handle_subscribe_request(module_id: &str, topic: &str, handles: &Handles) {
    // §8.5: first segment must be the module's own id or "system".
    let first_seg = topic.split('.').next().unwrap_or("");
    if first_seg != module_id && first_seg != "system" {
        tracing::warn!(module = %module_id, "bus subscribe rejected: topic '{topic}' not in module namespace");
        return;
    }
    if let Some(tx) = handles.modules.get_stdin_tx(module_id).await {
        let sub_id = format!("module:{module_id}");
        handles.bus.subscribe(sub_id, topic.to_string(), SubscriberSender::Pipe(tx)).await;
    }
}

pub async fn handle_unsubscribe_request(module_id: &str, topic: &str, handles: &Handles) {
    let sub_id = format!("module:{module_id}");
    handles.bus.unsubscribe_pattern(&sub_id, topic).await;
}
