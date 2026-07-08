//! `auth` system action (base spec §6.5, §12.3). Re-derived from V3.

use crate::actor::Handles;
use crate::channel::send_to_controller;
use crate::error::ErrorCode;
use crate::protocol::proto_a::Envelope;

pub async fn handle_auth(
    controller_id: &str,
    envelope: &Envelope,
    name: String,
    token: Option<String>,
    handles: &Handles,
) {
    if handles.controllers.is_authenticated(controller_id).await {
        send_to_controller(handles, controller_id, Envelope::ok_response(controller_id.to_string(), envelope.id.clone(), None)).await;
        return;
    }

    // §12.3: name is always required, even when auth is disabled.
    if name.is_empty() {
        tracing::warn!(controller_id = %controller_id, "auth failed: name is required");
        send_to_controller(handles, controller_id, Envelope::error_response(controller_id.to_string(), envelope.id.clone(), &ErrorCode::AuthFailed.to_string(), "name is required")).await;
        disconnect(controller_id, handles).await;
        return;
    }

    if handles.config.auth.enabled {
        let provided = token.as_deref().unwrap_or("");
        let valid = handles.config.auth.tokens.iter().any(|t| t.name == name && t.token == provided);
        if !valid {
            tracing::warn!(controller_id = %controller_id, "auth failed: token mismatch");
            send_to_controller(handles, controller_id, Envelope::error_response(controller_id.to_string(), envelope.id.clone(), &ErrorCode::AuthFailed.to_string(), "authentication failed")).await;
            disconnect(controller_id, handles).await; // §6.7: auth failure -> disconnect.
            return;
        }
    }

    handles.controllers.set_authenticated(controller_id, name.clone()).await;
    tracing::info!(controller = %name, id = %controller_id, "controller authenticated");
    send_to_controller(handles, controller_id, Envelope::ok_response(controller_id.to_string(), envelope.id.clone(), None)).await;
}

async fn disconnect(controller_id: &str, handles: &Handles) {
    if let Some(tx) = handles.controllers.get_disconnect_tx(controller_id).await {
        let _ = tx.send(());
    }
}
