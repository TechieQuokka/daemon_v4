//! Subscription system actions: module access-control + bus topic subscription (base spec §5.2).
//! Re-derived from V3. The two registries are orthogonal.

use crate::actor::Handles;
use crate::bus::SubscriberSender;
use crate::channel::send_to_controller;
use crate::error::ErrorCode;
use crate::protocol::proto_a::Envelope;

pub async fn handle_subscribe(controller_id: &str, envelope: &Envelope, module: &str, handles: &Handles) {
    match handles.modules.get_status(module).await {
        None => {
            send_to_controller(handles, controller_id, Envelope::error_response(controller_id.to_string(), envelope.id.clone(), &ErrorCode::ModuleNotFound.to_string(), "module not found")).await;
        }
        Some(status) => {
            handles.controllers.add_subscription(controller_id, module.to_string()).await;
            handles.modules.increment_ref(module).await;
            let status_str = format!("{status:?}").to_lowercase();
            tracing::info!(controller = %controller_id, module = %module, module_status = %status_str, "subscribed to module");
            // §5.2: subscribe response includes current module_status so the controller can judge.
            send_to_controller(handles, controller_id, Envelope::ok_response(controller_id.to_string(), envelope.id.clone(), Some(serde_json::json!({ "module": module, "status": status_str })))).await;
        }
    }
}

pub async fn handle_unsubscribe(controller_id: &str, envelope: &Envelope, module: &str, handles: &Handles) {
    if handles.controllers.is_subscribed(controller_id, module).await {
        handles.controllers.remove_subscription(controller_id, module.to_string()).await;
        handles.modules.decrement_ref(module).await;
        tracing::info!(controller = %controller_id, module = %module, "unsubscribed from module");
    }
    send_to_controller(handles, controller_id, Envelope::ok_response(controller_id.to_string(), envelope.id.clone(), None)).await;
}

pub async fn handle_bus_subscribe(controller_id: &str, envelope: &Envelope, topic: &str, handles: &Handles) {
    if let Some(tx) = handles.controllers.get_tcp_tx(controller_id).await {
        let controller_name = handles.controllers.get_name(controller_id).await.unwrap_or_default();
        let sub_id = format!("controller:{controller_name}:{controller_id}");
        handles.bus.subscribe(sub_id, topic.to_string(), SubscriberSender::Tcp(tx)).await;
    }
    tracing::info!(controller = %controller_id, topic = %topic, "bus subscribed");
    send_to_controller(handles, controller_id, Envelope::ok_response(controller_id.to_string(), envelope.id.clone(), None)).await;
}

pub async fn handle_bus_unsubscribe(controller_id: &str, envelope: &Envelope, topic: &str, handles: &Handles) {
    let controller_name = handles.controllers.get_name(controller_id).await.unwrap_or_default();
    let sub_id = format!("controller:{controller_name}:{controller_id}");
    handles.bus.unsubscribe_pattern(&sub_id, topic).await;
    tracing::info!(controller = %controller_id, topic = %topic, "bus unsubscribed");
    send_to_controller(handles, controller_id, Envelope::ok_response(controller_id.to_string(), envelope.id.clone(), None)).await;
}
