//! Module lifecycle system actions: `module.start`, `module.stop`, `module.set_type`
//! (base spec §5.3). Re-derived from V3.

use crate::actor::Handles;
use crate::channel::{arm_cold_start_timeout, send_to_controller};
use crate::error::ErrorCode;
use crate::module::ModuleStatus;
use crate::module::process::spawn_module;
use crate::module::state_machine::Transition;
use crate::protocol::proto_a::Envelope;
use crate::protocol::proto_b::DaemonCmd;
use crate::types::ModuleType;
use serde_json::Value;

#[allow(clippy::too_many_arguments)]
pub async fn handle_module_start(
    controller_id: &str,
    envelope: &Envelope,
    name: String,
    path: Option<String>,
    module_type: Option<ModuleType>,
    config: Option<Value>,
    handles: &Handles,
) {
    // §5.3: module.start is valid only from stopped/suspended/error (and a non-existent record).
    if matches!(handles.modules.get_status(&name).await, Some(ModuleStatus::Running | ModuleStatus::Starting)) {
        reply_err(handles, controller_id, envelope, &ErrorCode::ModuleAlreadyRunning, "module already running").await;
        return;
    }

    // Resolve path/type/config from the existing record or the request params.
    let (resolved_path, resolved_type, resolved_config) = if let Some(rec) = handles.modules.get_record(&name).await {
        (path.unwrap_or(rec.path), module_type.unwrap_or(rec.module_type), config.unwrap_or(rec.config))
    } else {
        let Some(p) = path else {
            reply_err(handles, controller_id, envelope, &ErrorCode::ModuleNotFound, "module not found and no path provided").await;
            return;
        };
        (p, module_type.unwrap_or(ModuleType::Demand), config.unwrap_or(Value::Null))
    };

    handles.modules.ensure_record(name.clone(), resolved_path.clone(), resolved_type, resolved_config.clone()).await;

    // SIEVE capacity: evict an LRU demand module if full (§14.4).
    if handles.modules.sieve_is_full().await
        && let Some((evicted, stdin_tx)) = handles.modules.try_evict_demand().await
    {
        if let Some(tx) = stdin_tx {
            let _ = tx.try_send(DaemonCmd::Shutdown { force: false, timeout: 5 }.serialize_line());
        }
        tracing::info!(module = %evicted, "demand module evicted by SIEVE");
    }

    let spawn_result = spawn_module(
        name.clone(),
        &resolved_path,
        handles.platform.clone(),
        handles.ch0_tx.clone(),
        handles.ch1_tx.clone(),
        handles.ch2_tx.clone(),
    )
    .await;

    match spawn_result {
        Ok((pid, stdin_tx)) => {
            if let Err(e) = handles.modules.apply_transition(&name, Transition::Start { pid, stdin_tx: stdin_tx.clone() }).await {
                tracing::error!(module = %name, "failed to apply Start transition: {e}");
                reply_err(handles, controller_id, envelope, &ErrorCode::ModuleInitFailed, &e.to_string()).await;
                return;
            }
            tracing::info!(module = %name, pid, "module starting");
            let _ = stdin_tx.try_send(DaemonCmd::Init { module_name: name.clone(), config: resolved_config }.serialize_line());
            arm_cold_start_timeout(handles.ch0_tx.clone(), name.clone(), pid);
            send_to_controller(handles, controller_id, Envelope::ok_response(controller_id.to_string(), envelope.id.clone(), Some(serde_json::json!({ "module": name, "pid": pid })))).await;
        }
        Err(e) => {
            tracing::error!(module = %name, "spawn failed: {e}");
            reply_err(handles, controller_id, envelope, &ErrorCode::ModuleInitFailed, &e.to_string()).await;
        }
    }
}

pub async fn handle_module_stop(controller_id: &str, envelope: &Envelope, name: &str, handles: &Handles) {
    match handles.modules.get_status(name).await {
        Some(ModuleStatus::Running) => {
            if let Some(tx) = handles.modules.get_stdin_tx(name).await {
                let _ = tx.try_send(DaemonCmd::Shutdown { force: false, timeout: 5 }.serialize_line());
            }
            if let Err(e) = handles.modules.apply_transition(name, Transition::Stop).await {
                tracing::error!(module = %name, "failed to apply Stop transition: {e}");
            }
            tracing::info!(module = %name, "module stopping");
            reply_ok(handles, controller_id, envelope).await;
        }
        Some(ModuleStatus::Starting) => {
            // §5.3: cancel init, force-kill.
            if let Some(rec) = handles.modules.get_record(name).await
                && let Some(pid) = rec.pid
            {
                handles.platform.kill_process(pid);
            }
            let _ = handles.modules.apply_transition(name, Transition::ForceStop).await;
            tracing::info!(module = %name, "module force-stopped (was starting)");
            reply_ok(handles, controller_id, envelope).await;
        }
        Some(ModuleStatus::Error) => {
            // §5.3: no process to stop, cleanup only.
            let _ = handles.modules.apply_transition(name, Transition::Stop).await;
            reply_ok(handles, controller_id, envelope).await;
        }
        Some(ModuleStatus::Suspended) => {
            let _ = handles.modules.apply_transition(name, Transition::Stop).await;
            tracing::info!(module = %name, "module stopped (was suspended)");
            reply_ok(handles, controller_id, envelope).await;
        }
        Some(ModuleStatus::Stopped | ModuleStatus::Stopping) => reply_ok(handles, controller_id, envelope).await,
        None => reply_err(handles, controller_id, envelope, &ErrorCode::ModuleNotFound, "module not found").await,
    }
}

pub async fn handle_module_set_type(controller_id: &str, envelope: &Envelope, name: &str, module_type: ModuleType, handles: &Handles) {
    if handles.modules.get_status(name).await.is_none() {
        reply_err(handles, controller_id, envelope, &ErrorCode::ModuleNotFound, "module not found").await;
        return;
    }
    handles.modules.set_module_type(name, module_type).await;
    reply_ok(handles, controller_id, envelope).await;
}

async fn reply_ok(handles: &Handles, controller_id: &str, envelope: &Envelope) {
    send_to_controller(handles, controller_id, Envelope::ok_response(controller_id.to_string(), envelope.id.clone(), None)).await;
}

async fn reply_err(handles: &Handles, controller_id: &str, envelope: &Envelope, code: &ErrorCode, message: &str) {
    send_to_controller(handles, controller_id, Envelope::error_response(controller_id.to_string(), envelope.id.clone(), &code.to_string(), message)).await;
}
