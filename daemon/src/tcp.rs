//! TCP listener + per-connection reader/writer (base spec §3.4, §6.5, §12). Re-derived from V3.
//!
//! Binds localhost only (§12.2). Each connection gets a bounded writer task (with flush) and a
//! reader loop that parses envelopes and routes them by type: system -> ch0 (backpressure),
//! command -> ch1 (`try_send`, CHANNEL_BUSY on full). Response/event from a controller are invalid.

use crate::actor::Handles;
use crate::channel::ChannelMessage;
use crate::controller::ControllerRecord;
use crate::error::ErrorCode;
use crate::protocol::proto_a::{Envelope, MessageType};
use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Semaphore, mpsc, oneshot};
use uuid::Uuid;

pub async fn run_tcp_listener(handles: Handles, semaphore: Arc<Semaphore>) -> std::io::Result<()> {
    let addr = format!("127.0.0.1:{}", handles.config.infrastructure.port);
    let listener = TcpListener::bind(&addr).await?;
    tracing::info!(port = handles.config.infrastructure.port, "TCP listener open");

    let mut shutdown_rx = handles.shutdown_tx.subscribe();

    loop {
        tokio::select! {
            result = listener.accept() => {
                match result {
                    Ok((stream, addr)) => {
                        if handles.shutting_down.load(Ordering::Relaxed) {
                            break;
                        }
                        let Ok(permit) = semaphore.clone().try_acquire_owned() else {
                            tracing::warn!(%addr, "connection rejected: max_connections reached");
                            drop(stream);
                            continue;
                        };
                        tracing::info!(%addr, "controller connected");
                        let h = handles.clone();
                        tokio::spawn(async move {
                            handle_connection(stream, h).await;
                            drop(permit);
                        });
                    }
                    Err(e) => {
                        tracing::error!("accept error: {e}");
                        if handles.shutting_down.load(Ordering::Relaxed) {
                            break;
                        }
                    }
                }
            }
            _ = tokio::signal::ctrl_c() => {
                tracing::info!("shutdown signal received");
                handles.shutting_down.store(true, Ordering::Relaxed);
                let _ = handles.shutdown_tx.send(());
                break;
            }
            _ = shutdown_rx.recv() => break,
        }
    }
    Ok(())
}

async fn handle_connection(stream: TcpStream, handles: Handles) {
    let connection_id = Uuid::new_v4().to_string();
    let (read_half, write_half) = stream.into_split();

    let (tcp_tx, mut tcp_rx) = mpsc::channel::<String>(256);
    let (disconnect_tx, mut disconnect_rx) = oneshot::channel::<()>();

    handles
        .controllers
        .add(
            connection_id.clone(),
            ControllerRecord {
                name: connection_id.clone(),
                authenticated: false,
                tcp_tx: tcp_tx.clone(),
                subscribed_modules: HashSet::new(),
                disconnect_tx: Some(disconnect_tx),
            },
        )
        .await;

    // Writer task: flush after every line so responses are never buffered indefinitely.
    let conn_id_w = connection_id.clone();
    tokio::spawn(async move {
        let mut write_half = write_half;
        while let Some(line) = tcp_rx.recv().await {
            if write_half.write_all(line.as_bytes()).await.is_err() || write_half.flush().await.is_err() {
                break;
            }
        }
        tracing::info!(controller_id = %conn_id_w, "writer task ended");
    });

    // Reader loop.
    let mut lines = BufReader::new(read_half).lines();
    loop {
        tokio::select! {
            result = lines.next_line() => {
                match result {
                    Ok(Some(line)) => {
                        if line.trim().is_empty() {
                            continue;
                        }
                        match serde_json::from_str::<Envelope>(&line) {
                            Ok(envelope) => route_envelope(envelope, &connection_id, &handles, &tcp_tx).await,
                            Err(_) => {
                                let err = Envelope::error_response(connection_id.clone(), None, &ErrorCode::InvalidEnvelope.to_string(), "malformed envelope");
                                let _ = tcp_tx.try_send(err.serialize_line());
                            }
                        }
                    }
                    Ok(None) | Err(_) => break,
                }
            }
            _ = &mut disconnect_rx => break, // §6.7 auth-failure disconnect.
        }
    }

    let _ = handles.ch0_tx.send(ChannelMessage::ControllerDisconnected { controller_id: connection_id.clone() }).await;
    tracing::info!(controller_id = %connection_id, "controller disconnected");
}

async fn route_envelope(envelope: Envelope, connection_id: &str, handles: &Handles, tcp_tx: &mpsc::Sender<String>) {
    if handles.shutting_down.load(Ordering::Relaxed) {
        let err = Envelope::error_response(connection_id.to_string(), envelope.id.clone(), &ErrorCode::DaemonShuttingDown.to_string(), "daemon is shutting down");
        let _ = tcp_tx.try_send(err.serialize_line());
        return;
    }

    match envelope.msg_type {
        // Channel 0: system traffic uses backpressure (await send) — §3.3.
        MessageType::System => {
            let _ = handles.ch0_tx.send(ChannelMessage::FromController { controller_id: connection_id.to_string(), envelope }).await;
        }
        // Channel 1: non-blocking; CHANNEL_BUSY on a full queue — §3.3.
        MessageType::Command => {
            let cm = ChannelMessage::FromController { controller_id: connection_id.to_string(), envelope: envelope.clone() };
            if handles.ch1_tx.try_send(cm).is_err() {
                let err = Envelope::error_response(connection_id.to_string(), envelope.id, &ErrorCode::ChannelBusy.to_string(), "channel 1 is busy");
                let _ = tcp_tx.try_send(err.serialize_line());
            }
        }
        // Controllers cannot send response/event to the daemon.
        MessageType::Response | MessageType::Event => {
            tracing::warn!(controller_id = %connection_id, "received invalid message type from controller");
            let err = Envelope::error_response(connection_id.to_string(), envelope.id, &ErrorCode::InvalidEnvelope.to_string(), "controllers cannot send response or event messages");
            let _ = tcp_tx.try_send(err.serialize_line());
        }
    }
}
