//! Protocol B — Pipe flat JSON between Daemon and Module (base spec §6.3). Ported from V3.

use serde::{Deserialize, Serialize};
use serde_json::Value;

// Daemon -> Module (written to Module stdin)
#[derive(Debug, Clone, Serialize)]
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
    ShmCreated {
        key: String,
        handle: String,
    },
    ShmFd {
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
    ShmError {
        key: String,
        code: String,
        message: String,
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
#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ModuleMsg {
    InitComplete,
    Ack { #[allow(dead_code)] id: String },
    Error { id: String, code: String, message: String },
    Response { id: String, data: Option<Value> },
    Publish { topic: String, metadata: Option<Value> },
    SubscribeRequest { topic: String },
    UnsubscribeRequest { topic: String },
    Log { level: LogLevel, message: String },
    ShmCreate { size: u64 },
    ShmOpen { key: String },
    ShmRelease { key: String },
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
            ModuleMsg::ShmCreate { size: 100 },
            ModuleMsg::ShmOpen { key: "k".into() },
            ModuleMsg::ShmRelease { key: "k".into() },
            ModuleMsg::SubscribeRequest { topic: "t".into() },
            ModuleMsg::UnsubscribeRequest { topic: "t".into() },
        ];
        for msg in ch0_msgs {
            assert_eq!(module_msg_channel(&msg), 0, "expected ch0 for {:?}", msg);
        }
    }
}
