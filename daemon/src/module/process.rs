//! Module process spawning + stdio pumps (base spec §2.6, §3.5). Re-derived from V3.
//!
//! Spawns the child with stdin/stdout piped, a stdin writer task (mpsc -> child stdin), and a
//! stdout reader task that parses each line, applies §8.3 publish namespace validation, and
//! routes the message to the correct channel. On stdout EOF it reports `ModuleCrashed`.

use crate::channel::ChannelMessage;
use crate::platform::Platform;
use crate::protocol::proto_b::{ModuleMsg, module_msg_channel};
use std::sync::Arc;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::Command;
use tokio::sync::mpsc;

#[derive(Debug, thiserror::Error)]
#[error("spawn error: {0}")]
pub struct SpawnError(pub String);

pub async fn spawn_module(
    name: String,
    path: &str,
    platform: Arc<dyn Platform>,
    ch0_tx: mpsc::Sender<ChannelMessage>,
    ch1_tx: mpsc::Sender<ChannelMessage>,
    ch2_tx: mpsc::Sender<ChannelMessage>,
) -> Result<(u32, mpsc::Sender<String>), SpawnError> {
    let mut cmd = Command::new(path);
    cmd.stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::inherit());

    platform.configure_child(&mut cmd);

    let mut child = cmd.spawn().map_err(|e| SpawnError(e.to_string()))?;
    let pid = child.id().ok_or_else(|| SpawnError("no pid".to_string()))?;
    let stdin = child.stdin.take().ok_or_else(|| SpawnError("no stdin".to_string()))?;
    let stdout = child.stdout.take().ok_or_else(|| SpawnError("no stdout".to_string()))?;

    let (stdin_tx, mut stdin_rx) = mpsc::channel::<String>(64);

    // Stdin writer task.
    tokio::spawn(async move {
        let mut stdin = stdin;
        while let Some(line) = stdin_rx.recv().await {
            if stdin.write_all(line.as_bytes()).await.is_err() {
                break;
            }
        }
    });

    // Stdout reader task.
    let module_name = name;
    tokio::spawn(async move {
        // Keep the child handle alive for the lifetime of the reader.
        let _child = child;
        let mut lines = BufReader::new(stdout).lines();
        // Loop ends on EOF (`Ok(None)`) or a read error — both mean the process is gone.
        while let Ok(Some(line)) = lines.next_line().await {
            let msg = match serde_json::from_str::<ModuleMsg>(&line) {
                Ok(m) => m,
                Err(e) => {
                    tracing::warn!(module = %module_name, "failed to parse module message: {e}");
                    continue;
                }
            };
            // §8.3: namespace validation BEFORE routing a publish into ch2.
            if let ModuleMsg::Publish { ref topic, .. } = msg {
                let first_seg = topic.split('.').next().unwrap_or("");
                if first_seg != module_name {
                    tracing::warn!(module = %module_name, "publish rejected: topic '{topic}' does not start with module_id");
                    continue;
                }
            }
            let channel = module_msg_channel(&msg);
            let cm = ChannelMessage::FromModule { module_id: module_name.clone(), msg };
            match channel {
                0 => {
                    let _ = ch0_tx.send(cm).await;
                }
                1 => {
                    let _ = ch1_tx.try_send(cm);
                }
                2 => {
                    let _ = ch2_tx.try_send(cm);
                }
                _ => {}
            }
        }
        let _ = ch0_tx.send(ChannelMessage::ModuleCrashed { module_id: module_name, pid }).await;
    });

    Ok((pid, stdin_tx))
}
