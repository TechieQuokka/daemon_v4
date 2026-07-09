//! Protocol A — TCP envelope between Controller and Daemon (base spec §6.2).
//! Ported from V3; the only change is `ModuleType` now comes from `crate::types`.

use crate::types::ModuleType;
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Envelope {
    pub v: u8,
    #[serde(rename = "type")]
    pub msg_type: MessageType,
    pub from: String,
    pub to: Option<String>,
    pub id: Option<String>,
    pub topic: Option<String>,
    pub error: Option<ErrorInfo>,
    pub payload: Option<Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum MessageType {
    System,
    Command,
    Response,
    Event,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ErrorInfo {
    pub code: String,
    pub message: String,
}

impl Envelope {
    pub fn error_response(to: String, id: Option<String>, code: &str, message: &str) -> Self {
        Envelope {
            v: 1,
            msg_type: MessageType::Response,
            from: "daemon".to_string(),
            to: Some(to),
            id,
            topic: None,
            error: Some(ErrorInfo { code: code.to_string(), message: message.to_string() }),
            payload: None,
        }
    }

    pub fn ok_response(to: String, id: Option<String>, payload: Option<Value>) -> Self {
        Envelope {
            v: 1,
            msg_type: MessageType::Response,
            from: "daemon".to_string(),
            to: Some(to),
            id,
            topic: None,
            error: None,
            payload,
        }
    }

    pub fn event(from: String, topic: String, payload: Option<Value>) -> Self {
        Envelope {
            v: 1,
            msg_type: MessageType::Event,
            from,
            to: None,
            id: None,
            topic: Some(topic),
            error: None,
            payload,
        }
    }

    pub fn serialize_line(&self) -> String {
        let mut s = match serde_json::to_string(self) {
            Ok(json) => json,
            Err(e) => {
                tracing::error!("envelope serialization failed: {}", e);
                r#"{"v":1,"type":"response","from":"daemon","error":{"code":"INTERNAL_ERROR","message":"serialization failed"}}"#.to_string()
            }
        };
        s.push('\n');
        s
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case")]
pub enum SystemAction {
    Auth {
        name: String,
        token: Option<String>,
    },
    #[serde(rename = "module.start")]
    ModuleStart {
        name: String,
        path: Option<String>,
        #[serde(rename = "type")]
        module_type: Option<ModuleType>,
        config: Option<Value>,
    },
    #[serde(rename = "module.stop")]
    ModuleStop { name: String },
    #[serde(rename = "module.set_type")]
    ModuleSetType {
        name: String,
        #[serde(rename = "type")]
        module_type: ModuleType,
    },
    Subscribe { module: String },
    Unsubscribe { module: String },
    #[serde(rename = "bus.subscribe")]
    BusSubscribe { topic: String },
    #[serde(rename = "bus.unsubscribe")]
    BusUnsubscribe { topic: String },
    #[serde(rename = "status.query")]
    StatusQuery,
    #[serde(rename = "daemon.shutdown")]
    DaemonShutdown,
    #[serde(rename = "stream.open")]
    StreamOpen { producer: String, consumer: String },
    #[serde(rename = "stream.close")]
    StreamClose { stream_id: String },
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn envelope_roundtrip() {
        let env = Envelope {
            v: 1,
            msg_type: MessageType::Command,
            from: "ctrl".to_string(),
            to: Some("calc".to_string()),
            id: Some("id-1".to_string()),
            topic: None,
            error: None,
            payload: Some(json!({"action": "add"})),
        };
        let line = env.serialize_line();
        assert!(line.ends_with('\n'));
        let parsed: Envelope = serde_json::from_str(line.trim()).unwrap();
        assert_eq!(parsed.msg_type, MessageType::Command);
        assert_eq!(parsed.from, "ctrl");
        assert_eq!(parsed.to.as_deref(), Some("calc"));
    }

    #[test]
    fn error_response_shape() {
        let env = Envelope::error_response("ctrl".into(), Some("id-1".into()), "AUTH_FAILED", "bad token");
        assert_eq!(env.msg_type, MessageType::Response);
        assert_eq!(env.from, "daemon");
        let err = env.error.unwrap();
        assert_eq!(err.code, "AUTH_FAILED");
        assert_eq!(err.message, "bad token");
    }

    #[test]
    fn ok_response_shape() {
        let env = Envelope::ok_response("ctrl".into(), None, Some(json!({"ok": true})));
        assert_eq!(env.msg_type, MessageType::Response);
        assert!(env.error.is_none());
        assert_eq!(env.payload.unwrap()["ok"], true);
    }

    #[test]
    fn system_action_parse_auth() {
        let v: serde_json::Value = json!({"action": "auth", "name": "pos", "token": "secret"});
        let action: SystemAction = serde_json::from_value(v).unwrap();
        match action {
            SystemAction::Auth { name, token } => {
                assert_eq!(name, "pos");
                assert_eq!(token.as_deref(), Some("secret"));
            }
            _ => panic!("expected Auth"),
        }
    }

    #[test]
    fn system_action_parse_module_start() {
        let v = json!({"action": "module.start", "name": "calc", "path": "/bin/calc", "type": "demand"});
        let action: SystemAction = serde_json::from_value(v).unwrap();
        match action {
            SystemAction::ModuleStart { name, path, module_type, .. } => {
                assert_eq!(name, "calc");
                assert_eq!(path.as_deref(), Some("/bin/calc"));
                assert_eq!(module_type, Some(ModuleType::Demand));
            }
            _ => panic!("expected ModuleStart"),
        }
    }

    #[test]
    fn system_action_parse_all_actions() {
        let cases = vec![
            json!({"action": "module.stop", "name": "calc"}),
            json!({"action": "module.set_type", "name": "calc", "type": "persistent"}),
            json!({"action": "subscribe", "module": "calc"}),
            json!({"action": "unsubscribe", "module": "calc"}),
            json!({"action": "bus.subscribe", "topic": "calc.*"}),
            json!({"action": "bus.unsubscribe", "topic": "calc.*"}),
            json!({"action": "status.query"}),
            json!({"action": "daemon.shutdown"}),
            json!({"action": "stream.open", "producer": "cam", "consumer": "enc"}),
            json!({"action": "stream.close", "stream_id": "s-1"}),
        ];
        for case in cases {
            assert!(serde_json::from_value::<SystemAction>(case.clone()).is_ok(),
                "failed to parse: {}", case);
        }
    }

    #[test]
    fn system_action_parse_stream_open() {
        let v = json!({"action": "stream.open", "producer": "cam", "consumer": "enc"});
        match serde_json::from_value::<SystemAction>(v).unwrap() {
            SystemAction::StreamOpen { producer, consumer } => {
                assert_eq!(producer, "cam");
                assert_eq!(consumer, "enc");
            }
            _ => panic!("expected StreamOpen"),
        }
    }
}
