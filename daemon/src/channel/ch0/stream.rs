//! Stream system actions + attach-ack (DESIGN.md §6). New in V4.
//!
//! `stream.open` brokers an anonymous pipe between two running modules: the daemon creates the
//! pipe, registers it, and delivers each `/proc` handle to the two modules. It holds both fds
//! until BOTH modules ack (`StreamAttached`), then the stream actor closes the daemon's copies so
//! the producer's EOF can reach the consumer. The daemon never touches the payload bytes.

use crate::actor::Handles;
use crate::actor::stream_actor::CloseResult;
use crate::channel::send_to_controller;
use crate::error::ErrorCode;
use crate::module::ModuleStatus;
use crate::protocol::proto_a::Envelope;
use crate::protocol::proto_b::DaemonCmd;
use crate::types::StreamRole;
use serde_json::json;

pub async fn handle_stream_open(controller_id: &str, envelope: &Envelope, producer: String, consumer: String, handles: &Handles) {
    // Both endpoints must be running (a stream wires live processes, not metadata records).
    if !is_running(handles, &producer).await || !is_running(handles, &consumer).await {
        reply_err(handles, controller_id, envelope, &ErrorCode::StreamPeerNotRunning, "producer and consumer must both be running").await;
        return;
    }
    // The controller may only wire modules it has visibility into (same invariant as `call`), so
    // it also receives their crash notifications while the stream is live.
    if !handles.controllers.is_subscribed(controller_id, &producer).await || !handles.controllers.is_subscribed(controller_id, &consumer).await {
        reply_err(handles, controller_id, envelope, &ErrorCode::ModuleNotSubscribed, "not subscribed to both stream endpoints").await;
        return;
    }
    // Fast pre-check; the registry re-checks capacity atomically at insert time below.
    if handles.streams.is_full().await {
        reply_err(handles, controller_id, envelope, &ErrorCode::StreamLimitReached, "stream capacity reached").await;
        return;
    }

    // Grab both stdin senders before creating the pipe so a vanished endpoint costs no fd churn.
    let (Some(prod_tx), Some(cons_tx)) = (handles.modules.get_stdin_tx(&producer).await, handles.modules.get_stdin_tx(&consumer).await) else {
        reply_err(handles, controller_id, envelope, &ErrorCode::StreamPeerNotRunning, "stream endpoint stdin unavailable").await;
        return;
    };

    let pipe = match handles.platform.pipe_create() {
        Ok(p) => p,
        Err(e) => {
            tracing::error!(%producer, %consumer, "pipe_create failed: {e}");
            reply_err(handles, controller_id, envelope, &ErrorCode::StreamLimitReached, &format!("pipe creation failed: {e}")).await;
            return;
        }
    };

    let stream_id = uuid::Uuid::new_v4().to_string();
    if !handles.streams.open(stream_id.clone(), controller_id.to_string(), producer.clone(), consumer.clone(), pipe.read_fd, pipe.write_fd).await {
        // Lost the capacity race between the pre-check and insert; the daemon still holds these
        // fds (not registered), so it must close them itself here.
        close_unregistered(pipe.read_fd, pipe.write_fd);
        reply_err(handles, controller_id, envelope, &ErrorCode::StreamLimitReached, "stream capacity reached").await;
        return;
    }

    // Producer writes → write end; consumer reads → read end.
    let _ = prod_tx.try_send(DaemonCmd::StreamAttach { stream_id: stream_id.clone(), role: StreamRole::Producer, handle: pipe.write_handle }.serialize_line());
    let _ = cons_tx.try_send(DaemonCmd::StreamAttach { stream_id: stream_id.clone(), role: StreamRole::Consumer, handle: pipe.read_handle }.serialize_line());

    tracing::info!(%producer, %consumer, stream_id = %stream_id, "stream opened");
    send_to_controller(handles, controller_id, Envelope::ok_response(controller_id.to_string(), envelope.id.clone(), Some(json!({ "stream_id": stream_id })))).await;
}

pub async fn handle_stream_close(controller_id: &str, envelope: &Envelope, stream_id: &str, handles: &Handles) {
    // Only the controller that opened the stream may close it. A stream owned by another controller
    // is reported as "not found" — a controller cannot even confirm another's stream ids exist.
    match handles.streams.close_by_owner(stream_id, controller_id).await {
        CloseResult::NotFound | CloseResult::Denied => {
            reply_err(handles, controller_id, envelope, &ErrorCode::StreamNotFound, "stream not found").await;
        }
        CloseResult::Closed { producer, consumer } => {
            notify_peer_closed(handles, &producer, stream_id, "closed").await;
            notify_peer_closed(handles, &consumer, stream_id, "closed").await;
            tracing::info!(stream_id = %stream_id, "stream closed by controller");
            send_to_controller(handles, controller_id, Envelope::ok_response(controller_id.to_string(), envelope.id.clone(), None)).await;
        }
    }
}

/// A module acked that it opened its stream endpoint. The stream actor closes the daemon's fds
/// once both endpoints have attached (DESIGN.md §6.2 step 3).
pub async fn handle_stream_attached(module_id: &str, stream_id: &str, handles: &Handles) {
    let Some(ep) = handles.streams.get_endpoints(stream_id).await else {
        tracing::warn!(module = %module_id, stream_id = %stream_id, "stream_attached for unknown stream");
        return;
    };
    let role = if ep.producer == module_id {
        StreamRole::Producer
    } else if ep.consumer == module_id {
        StreamRole::Consumer
    } else {
        tracing::warn!(module = %module_id, stream_id = %stream_id, "stream_attached from a module that is not an endpoint");
        return;
    };
    match handles.streams.attach(stream_id, role).await {
        Some(true) => tracing::info!(stream_id = %stream_id, "stream fully attached; daemon left the data path"),
        Some(false) => tracing::debug!(module = %module_id, stream_id = %stream_id, "stream endpoint attached; awaiting peer"),
        None => tracing::warn!(module = %module_id, stream_id = %stream_id, "stream_attached but stream vanished"),
    }
}

async fn is_running(handles: &Handles, module_id: &str) -> bool {
    handles.modules.get_status(module_id).await == Some(ModuleStatus::Running)
}

async fn notify_peer_closed(handles: &Handles, module_id: &str, stream_id: &str, reason: &str) {
    if let Some(tx) = handles.modules.get_stdin_tx(module_id).await {
        let _ = tx.try_send(DaemonCmd::StreamClosed { stream_id: stream_id.to_string(), reason: reason.to_string() }.serialize_line());
    }
}

/// Close a pipe pair the daemon created but never registered (so the stream actor is unaware of
/// it). Registered streams are always closed by the stream actor instead.
fn close_unregistered(read_fd: std::os::unix::io::RawFd, write_fd: std::os::unix::io::RawFd) {
    unsafe {
        libc::close(read_fd);
        libc::close(write_fd);
    }
}

async fn reply_err(handles: &Handles, controller_id: &str, envelope: &Envelope, code: &ErrorCode, message: &str) {
    send_to_controller(handles, controller_id, Envelope::error_response(controller_id.to_string(), envelope.id.clone(), &code.to_string(), message)).await;
}
