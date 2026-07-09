//! Protocol B — Pipe flat JSON between Daemon and Module (base spec §6.3). Ported from V3.
//! V4 adds the stream-attach handshake (DESIGN.md §6).

use crate::types::StreamRole;
use serde::{Deserialize, Serialize};
use serde_json::Value;

// Daemon -> Module (written to Module stdin)
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "cmd", rename_all = "snake_case")]
pub enum DaemonCmd {
    Init {
        module_name: String,
        config: Value,
    },
    Command {
        id: String,
        from: String,
        action: String,
        #[serde(flatten)]
        payload: Value,
    },
    Event {
        topic: String,
        data: Value,
        publisher: String,
        timestamp: u64,
    },
    /// Reply to `ModuleMsg::ShmCreate`; `id` echoes the request so the Module SDK can resolve the
    /// awaiting `shm_create` caller (symmetric with the Controller SDK's id-correlation).
    ShmCreated {
        id: String,
        key: String,
        handle: String,
    },
    /// Reply to `ModuleMsg::ShmOpen`; `id` echoes the request (see [`DaemonCmd::ShmCreated`]).
    ShmFd {
        id: String,
        key: String,
        handle: String,
    },
    Heartbeat {
        timestamp: u64,
        daemon_uptime: u64,
        active_module_count: usize,
        connected_controller_count: usize,
    },
    Shutdown {
        force: bool,
        timeout: u64,
    },
    /// Failure reply to `ShmCreate`/`ShmOpen`; `id` echoes the request so the caller's future
    /// resolves with the error. `id` is empty for a create failure that has no key yet.
    ShmError {
        id: String,
        key: String,
        code: String,
        message: String,
    },
    /// Deliver a stream endpoint: the module opens `handle` (a `/proc` fd path) for its `role`
    /// (producer → write end, consumer → read end), then acks with `ModuleMsg::StreamAttached`.
    StreamAttach {
        stream_id: String,
        role: StreamRole,
        handle: String,
    },
    /// Tell a module its stream is gone (peer crashed, or `stream.close`) so it releases its fd.
    StreamClosed {
        stream_id: String,
        reason: String,
    },
}

impl DaemonCmd {
    pub fn serialize_line(&self) -> String {
        let mut s = match serde_json::to_string(self) {
            Ok(json) => json,
            Err(e) => {
                tracing::error!("DaemonCmd serialization failed: {}", e);
                r#"{"cmd":"shutdown","force":true,"timeout":0}"#.to_string()
            }
        };
        s.push('\n');
        s
    }
}

// Module -> Daemon (read from Module stdout)
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ModuleMsg {
    InitComplete,
    Ack { id: String },
    Error { id: String, code: String, message: String },
    Response { id: String, data: Option<Value> },
    Publish { topic: String, metadata: Option<Value> },
    SubscribeRequest { topic: String },
    UnsubscribeRequest { topic: String },
    Log { level: LogLevel, message: String },
    /// Request a new shm segment; `id` correlates the eventual `DaemonCmd::ShmCreated` reply.
    ShmCreate { id: String, size: u64 },
    /// Open an existing shm segment by key; `id` correlates the `DaemonCmd::ShmFd` reply.
    ShmOpen { id: String, key: String },
    /// Release a shm segment. Fire-and-forget — no reply, so no correlation id.
    ShmRelease { key: String },
    /// Ack that the module has opened its stream endpoint fd (DESIGN.md §6.2 step 3).
    StreamAttached { stream_id: String },
}

impl ModuleMsg {
    /// Serialize to a newline-terminated JSON line for the module's stdout. Mirror of
    /// [`DaemonCmd::serialize_line`]; used by the Module SDK's writer task.
    pub fn serialize_line(&self) -> String {
        let mut s = match serde_json::to_string(self) {
            Ok(json) => json,
            Err(e) => {
                tracing::error!("ModuleMsg serialization failed: {}", e);
                r#"{"type":"error","id":"_internal","code":"SERIALIZE_ERROR","message":"serialization failed"}"#.to_string()
            }
        };
        s.push('\n');
        s
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum LogLevel {
    Error,
    Warn,
    Info,
}

impl std::fmt::Display for LogLevel {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Error => write!(f, "error"),
            Self::Warn => write!(f, "warn"),
            Self::Info => write!(f, "info"),
        }
    }
}

// Channel routing: which channel does a Module message belong to?
pub fn module_msg_channel(msg: &ModuleMsg) -> u8 {
    match msg {
        ModuleMsg::InitComplete
        | ModuleMsg::Ack { .. }
        | ModuleMsg::Log { .. }
        | ModuleMsg::ShmCreate { .. }
        | ModuleMsg::ShmOpen { .. }
        | ModuleMsg::ShmRelease { .. }
        | ModuleMsg::StreamAttached { .. }
        | ModuleMsg::SubscribeRequest { .. }
        | ModuleMsg::UnsubscribeRequest { .. } => 0,
        ModuleMsg::Response { .. } | ModuleMsg::Error { .. } => 1,
        ModuleMsg::Publish { .. } => 2,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn daemon_cmd_serialize_roundtrip() {
        let cmd = DaemonCmd::Init {
            module_name: "calc".into(),
            config: json!({"key": "val"}),
        };
        let line = cmd.serialize_line();
        assert!(line.ends_with('\n'));
        assert!(line.contains("\"cmd\":\"init\""));
        assert!(line.contains("\"module_name\":\"calc\""));
    }

    #[test]
    fn daemon_cmd_command_deserialize_flatten_payload() {
        // The Module SDK reads DaemonCmd off stdin; the flattened `payload` must round-trip so the
        // handler receives the command args. Guards the internal-tag + `#[serde(flatten)]` combo.
        let cmd = DaemonCmd::Command { id: "id-1".into(), from: "ctrl".into(), action: "add".into(), payload: json!({"a": 1, "b": 2}) };
        let line = cmd.serialize_line();
        let parsed: DaemonCmd = serde_json::from_str(line.trim()).unwrap();
        match parsed {
            DaemonCmd::Command { id, from, action, payload } => {
                assert_eq!(id, "id-1");
                assert_eq!(from, "ctrl");
                assert_eq!(action, "add");
                assert_eq!(payload["a"], 1);
                assert_eq!(payload["b"], 2);
                // The tag/id/from/action keys must NOT leak into the flattened payload.
                assert!(payload.get("cmd").is_none());
                assert!(payload.get("action").is_none());
            }
            _ => panic!("expected Command"),
        }
    }

    #[test]
    fn daemon_cmd_stream_attach_deserialize() {
        let parsed: DaemonCmd = serde_json::from_str(r#"{"cmd":"stream_attach","stream_id":"s-1","role":"consumer","handle":"/proc/1/fd/9"}"#).unwrap();
        match parsed {
            DaemonCmd::StreamAttach { stream_id, role, handle } => {
                assert_eq!(stream_id, "s-1");
                assert_eq!(role, crate::types::StreamRole::Consumer);
                assert_eq!(handle, "/proc/1/fd/9");
            }
            _ => panic!("expected StreamAttach"),
        }
    }

    #[test]
    fn daemon_cmd_command_serialize() {
        let cmd = DaemonCmd::Command {
            id: "id-1".into(),
            from: "ctrl-1".into(),
            action: "add".into(),
            payload: json!({"a": 1, "b": 2}),
        };
        let line = cmd.serialize_line();
        assert!(line.contains("\"cmd\":\"command\""));
        assert!(line.contains("\"action\":\"add\""));
    }

    #[test]
    fn module_msg_parse_init_complete() {
        let msg: ModuleMsg = serde_json::from_str(r#"{"type":"init_complete"}"#).unwrap();
        assert!(matches!(msg, ModuleMsg::InitComplete));
        assert_eq!(module_msg_channel(&msg), 0);
    }

    #[test]
    fn module_msg_parse_response() {
        let msg: ModuleMsg = serde_json::from_str(r#"{"type":"response","id":"x","data":{"r":1}}"#).unwrap();
        assert!(matches!(msg, ModuleMsg::Response { .. }));
        assert_eq!(module_msg_channel(&msg), 1);
    }

    #[test]
    fn module_msg_parse_error() {
        let msg: ModuleMsg = serde_json::from_str(
            r#"{"type":"error","id":"x","code":"HANDLER_ERROR","message":"oops"}"#
        ).unwrap();
        assert!(matches!(msg, ModuleMsg::Error { .. }));
        assert_eq!(module_msg_channel(&msg), 1);
    }

    #[test]
    fn module_msg_parse_publish() {
        let msg: ModuleMsg = serde_json::from_str(
            r#"{"type":"publish","topic":"calc.result","metadata":{"v":1}}"#
        ).unwrap();
        assert!(matches!(msg, ModuleMsg::Publish { .. }));
        assert_eq!(module_msg_channel(&msg), 2);
    }

    #[test]
    fn module_msg_channel_routing_ch0() {
        let ch0_msgs = vec![
            ModuleMsg::InitComplete,
            ModuleMsg::Ack { id: "x".into() },
            ModuleMsg::Log { level: LogLevel::Info, message: "hi".into() },
            ModuleMsg::ShmCreate { id: "r1".into(), size: 100 },
            ModuleMsg::ShmOpen { id: "r2".into(), key: "k".into() },
            ModuleMsg::ShmRelease { key: "k".into() },
            ModuleMsg::SubscribeRequest { topic: "t".into() },
            ModuleMsg::UnsubscribeRequest { topic: "t".into() },
            ModuleMsg::StreamAttached { stream_id: "s".into() },
        ];
        for msg in ch0_msgs {
            assert_eq!(module_msg_channel(&msg), 0, "expected ch0 for {:?}", msg);
        }
    }

    #[test]
    fn daemon_cmd_stream_attach_serialize() {
        use crate::types::StreamRole;
        let cmd = DaemonCmd::StreamAttach { stream_id: "s-1".into(), role: StreamRole::Producer, handle: "/proc/1/fd/7".into() };
        let line = cmd.serialize_line();
        assert!(line.contains("\"cmd\":\"stream_attach\""));
        assert!(line.contains("\"role\":\"producer\""));
        assert!(line.contains("\"handle\":\"/proc/1/fd/7\""));
    }

    #[test]
    fn shm_create_reply_id_roundtrip() {
        // The request id must survive to the reply so the Module SDK can resolve the awaiting caller.
        let req = ModuleMsg::ShmCreate { id: "req-7".into(), size: 4096 };
        let line = req.serialize_line();
        assert!(line.contains("\"id\":\"req-7\""));
        let reply: DaemonCmd =
            serde_json::from_str(r#"{"cmd":"shm_created","id":"req-7","key":"k-1","handle":"/proc/1/fd/5"}"#).unwrap();
        match reply {
            DaemonCmd::ShmCreated { id, key, handle } => {
                assert_eq!(id, "req-7");
                assert_eq!(key, "k-1");
                assert_eq!(handle, "/proc/1/fd/5");
            }
            _ => panic!("expected ShmCreated"),
        }
    }

    #[test]
    fn module_msg_parse_stream_attached() {
        let msg: ModuleMsg = serde_json::from_str(r#"{"type":"stream_attached","stream_id":"s-1"}"#).unwrap();
        assert!(matches!(msg, ModuleMsg::StreamAttached { .. }));
    }
}
