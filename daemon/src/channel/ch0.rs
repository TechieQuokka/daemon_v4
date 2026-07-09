//! Channel 0 — system traffic (base spec §3.1). Re-derived from V3.
//!
//! Dispatches controller system actions (after an auth gate) and module ch0 messages, plus the
//! lifecycle events (crash, init-timeout, disconnect, heartbeat). Split into one file per concern
//! (V3's god-file fix).

pub mod auth;
pub mod crash;
pub mod disconnect;
pub mod heartbeat;
pub mod module_lifecycle;
pub mod module_msg;
pub mod status;
pub mod stream;
pub mod subscription;

use crate::actor::Handles;
use crate::channel::{ChannelMessage, send_to_controller};
use crate::error::ErrorCode;
use crate::protocol::proto_a::{Envelope, MessageType, SystemAction};
use crate::protocol::proto_b::ModuleMsg;
use tokio::sync::mpsc;

pub mod shutdown;

pub async fn ch0_task(mut rx: mpsc::Receiver<ChannelMessage>, handles: Handles) {
    while let Some(msg) = rx.recv().await {
        handle_ch0(msg, &handles).await;
    }
}

async fn handle_ch0(msg: ChannelMessage, handles: &Handles) {
    match msg {
        ChannelMessage::FromController { controller_id, envelope } => {
            handle_from_controller(controller_id, envelope, handles).await;
        }
        ChannelMessage::FromModule { module_id, msg } => {
            handle_from_module(module_id, msg, handles).await;
        }
        ChannelMessage::ModuleCrashed { module_id, pid } => {
            crash::handle_module_crashed(&module_id, pid, handles).await;
        }
        ChannelMessage::ModuleInitTimeout { module_id, pid } => {
            crash::handle_module_init_timeout(&module_id, pid, handles).await;
        }
        ChannelMessage::ControllerDisconnected { controller_id } => {
            disconnect::handle_controller_disconnected(&controller_id, handles).await;
        }
        ChannelMessage::HeartbeatTick => {
            heartbeat::handle_heartbeat_tick(handles).await;
        }
    }
}

async fn handle_from_controller(controller_id: String, envelope: Envelope, handles: &Handles) {
    let is_system_to_daemon =
        envelope.msg_type == MessageType::System && envelope.to.as_deref() == Some("daemon");
    if !is_system_to_daemon {
        return;
    }

    let Some(payload) = envelope.payload.clone() else {
        send_to_controller(
            handles,
            &controller_id,
            Envelope::error_response(controller_id.clone(), envelope.id.clone(), &ErrorCode::InvalidEnvelope.to_string(), "missing payload"),
        )
        .await;
        return;
    };

    let action: SystemAction = match serde_json::from_value(payload) {
        Ok(a) => a,
        Err(_) => {
            send_to_controller(
                handles,
                &controller_id,
                Envelope::error_response(controller_id.clone(), envelope.id.clone(), &ErrorCode::InvalidEnvelope.to_string(), "invalid system action"),
            )
            .await;
            return;
        }
    };

    // Auth gate: every action except Auth itself requires authentication (§6.5).
    if !matches!(action, SystemAction::Auth { .. }) && !handles.controllers.is_authenticated(&controller_id).await {
        send_to_controller(
            handles,
            &controller_id,
            Envelope::error_response(controller_id.clone(), envelope.id.clone(), &ErrorCode::Unauthorized.to_string(), "not authenticated"),
        )
        .await;
        return;
    }

    match action {
        SystemAction::Auth { name, token } => {
            auth::handle_auth(&controller_id, &envelope, name, token, handles).await;
        }
        SystemAction::ModuleStart { name, path, module_type, config } => {
            module_lifecycle::handle_module_start(&controller_id, &envelope, name, path, module_type, config, handles).await;
        }
        SystemAction::ModuleStop { name } => {
            module_lifecycle::handle_module_stop(&controller_id, &envelope, &name, handles).await;
        }
        SystemAction::ModuleSetType { name, module_type } => {
            module_lifecycle::handle_module_set_type(&controller_id, &envelope, &name, module_type, handles).await;
        }
        SystemAction::Subscribe { module } => {
            subscription::handle_subscribe(&controller_id, &envelope, &module, handles).await;
        }
        SystemAction::Unsubscribe { module } => {
            subscription::handle_unsubscribe(&controller_id, &envelope, &module, handles).await;
        }
        SystemAction::BusSubscribe { topic } => {
            subscription::handle_bus_subscribe(&controller_id, &envelope, &topic, handles).await;
        }
        SystemAction::BusUnsubscribe { topic } => {
            subscription::handle_bus_unsubscribe(&controller_id, &envelope, &topic, handles).await;
        }
        SystemAction::StatusQuery => {
            status::handle_status_query(&controller_id, &envelope, handles).await;
        }
        SystemAction::DaemonShutdown => {
            shutdown::handle_daemon_shutdown(&controller_id, &envelope, handles).await;
        }
        SystemAction::StreamOpen { producer, consumer } => {
            stream::handle_stream_open(&controller_id, &envelope, producer, consumer, handles).await;
        }
        SystemAction::StreamClose { stream_id } => {
            stream::handle_stream_close(&controller_id, &envelope, &stream_id, handles).await;
        }
    }
}

async fn handle_from_module(module_id: String, msg: ModuleMsg, handles: &Handles) {
    match msg {
        ModuleMsg::InitComplete => module_msg::handle_init_complete(&module_id, handles).await,
        ModuleMsg::Ack { .. } => {} // Daemon-internal acknowledgement — not forwarded.
        ModuleMsg::Log { level, message } => module_msg::handle_log(&module_id, level, &message),
        ModuleMsg::ShmCreate { id, size } => module_msg::handle_shm_create(&module_id, &id, size, handles).await,
        ModuleMsg::ShmOpen { id, key } => module_msg::handle_shm_open(&module_id, &id, &key, handles).await,
        ModuleMsg::ShmRelease { key } => module_msg::handle_shm_release(&key, handles).await,
        ModuleMsg::SubscribeRequest { topic } => module_msg::handle_subscribe_request(&module_id, &topic, handles).await,
        ModuleMsg::UnsubscribeRequest { topic } => module_msg::handle_unsubscribe_request(&module_id, &topic, handles).await,
        ModuleMsg::StreamAttached { stream_id } => stream::handle_stream_attached(&module_id, &stream_id, handles).await,
        _ => tracing::warn!(module = %module_id, "unexpected message type on ch0 from module"),
    }
}
