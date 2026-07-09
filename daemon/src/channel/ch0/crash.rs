//! Module crash + cold-start-timeout handling (base spec §14.2). Re-derived from V3.
//!
//! Both handlers guard against a stale event (pid mismatch) from an already-replaced process.

use crate::actor::Handles;
use crate::channel::send_to_controller;
use crate::error::ErrorCode;
use crate::module::ModuleStatus;
use crate::module::state_machine::Transition;
use crate::protocol::proto_a::Envelope;
use crate::protocol::proto_b::DaemonCmd;
use std::collections::HashSet;

pub async fn handle_module_crashed(module_id: &str, pid: u32, handles: &Handles) {
    let Some(rec) = handles.modules.get_record(module_id).await else {
        return;
    };
    // Ignore a crash reported by an old (already-replaced) process.
    if rec.pid != Some(pid) {
        return;
    }

    // Tear down any streams this module was part of and tell the surviving peers to release their
    // fds (the OS already closed the dead side's end; this just cleans the registry + notifies).
    tear_down_streams(module_id, handles).await;

    match rec.status {
        ModuleStatus::Stopping => {
            let _ = handles.modules.apply_transition(module_id, Transition::Crash { message: "exit".into(), exit_code: Some(0) }).await;
            tracing::info!(module = %module_id, "module stopped");
        }

        ModuleStatus::Starting => {
            tracing::warn!(module = %module_id, "module crashed during init");
            let pending_entries = handles.modules.drain_pending(module_id).await;
            let _ = handles.modules.apply_transition(module_id, Transition::Crash { message: "module crashed during init".into(), exit_code: None }).await;
            for entry in pending_entries {
                let env = Envelope::error_response(entry.controller_id.clone(), entry.envelope.id.clone(), &ErrorCode::ModuleInitFailed.to_string(), "module crashed during initialization");
                send_to_controller(handles, &entry.controller_id, env).await;
            }
        }

        ModuleStatus::Running => {
            tracing::warn!(module = %module_id, "module crashed");
            // Bulk-delete id_map entries and notify each affected controller (MODULE_CRASHED).
            let affected = handles.id_map.remove_by_module(module_id).await;
            let _ = handles.modules.apply_transition(module_id, Transition::Crash { message: "module crashed".into(), exit_code: None }).await;

            let mut notified: HashSet<String> = HashSet::new();
            for mapping in &affected {
                notify_crashed(handles, &mapping.controller_id, module_id).await;
                notified.insert(mapping.controller_id.clone());
            }
            // Also notify subscribers that had no in-flight command.
            for ctrl_id in handles.controllers.subscribers_of(module_id).await {
                if !notified.contains(&ctrl_id) {
                    notify_crashed(handles, &ctrl_id, module_id).await;
                }
            }

            // Clean this module's bus subscriptions (§5.2).
            handles.bus.remove_subscriber(&format!("module:{module_id}")).await;
        }

        _ => {
            let _ = handles.modules.apply_transition(module_id, Transition::Crash { message: "unexpected process exit".into(), exit_code: None }).await;
        }
    }
}

pub async fn handle_module_init_timeout(module_id: &str, pid: u32, handles: &Handles) {
    match handles.modules.get_record(module_id).await {
        Some(rec) if rec.pid == Some(pid) && rec.status == ModuleStatus::Starting => {}
        _ => return, // Stale (pid changed) or no longer starting.
    }

    tracing::warn!(module = %module_id, "module cold-start timeout: init did not complete in time");
    for entry in handles.modules.drain_pending(module_id).await {
        let env = Envelope::error_response(entry.controller_id.clone(), entry.envelope.id.clone(), &ErrorCode::ModuleColdStartTimeout.to_string(), "module cold-start timeout: init did not complete");
        send_to_controller(handles, &entry.controller_id, env).await;
    }
    let _ = handles.modules.apply_transition(module_id, Transition::InitTimeout).await;
}

async fn notify_crashed(handles: &Handles, controller_id: &str, module_id: &str) {
    let env = Envelope::error_response(controller_id.to_string(), None, &ErrorCode::ModuleCrashed.to_string(), &format!("module '{module_id}' crashed"));
    send_to_controller(handles, controller_id, env).await;
}

/// Remove every stream the module was part of; notify each surviving peer to release its fd.
async fn tear_down_streams(module_id: &str, handles: &Handles) {
    for (stream_id, peer) in handles.streams.remove_by_module(module_id).await {
        if let Some(tx) = handles.modules.get_stdin_tx(&peer).await {
            let _ = tx.try_send(DaemonCmd::StreamClosed { stream_id: stream_id.clone(), reason: "peer_crashed".into() }.serialize_line());
        }
        tracing::info!(stream_id = %stream_id, crashed = %module_id, peer = %peer, "stream torn down (peer crashed)");
    }
}
