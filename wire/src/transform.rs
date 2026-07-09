//! Deterministic Protocol A <-> B transformation (base spec §6.4). Ported from V3.
//! Pure functions: no side effects, no conditional business logic.

use crate::proto_a::Envelope;
use crate::proto_b::DaemonCmd;
use serde_json::Value;

// TCP command envelope -> Pipe command (§6.4)
pub fn envelope_to_pipe_cmd(envelope: &Envelope) -> DaemonCmd {
    let mut payload = envelope.payload.clone().unwrap_or(Value::Object(Default::default()));
    let action = payload
        .get("action")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();
    // `action` becomes its own field on the pipe command; strip it from the flattened `payload`
    // so the two never collide on the wire (a duplicate `action` key breaks Module SDK parsing)
    // and the handler receives exactly the command arguments.
    if let Some(obj) = payload.as_object_mut() {
        obj.remove("action");
    }
    DaemonCmd::Command {
        id: envelope.id.clone().unwrap_or_default(),
        from: envelope.from.clone(),
        action,
        payload,
    }
}

// Pipe response -> TCP envelope (from=module_id)
pub fn pipe_response_to_envelope(
    module_id: &str,
    controller_id: &str,
    id: &str,
    data: Option<Value>,
) -> Envelope {
    use crate::proto_a::MessageType;
    Envelope {
        v: 1,
        msg_type: MessageType::Response,
        from: module_id.to_string(),
        to: Some(controller_id.to_string()),
        id: Some(id.to_string()),
        topic: None,
        error: None,
        payload: data,
    }
}

pub fn pipe_error_to_envelope(
    module_id: &str,
    controller_id: &str,
    id: &str,
    code: &str,
    msg: &str,
) -> Envelope {
    use crate::proto_a::{ErrorInfo, MessageType};
    Envelope {
        v: 1,
        msg_type: MessageType::Response,
        from: module_id.to_string(),
        to: Some(controller_id.to_string()),
        id: Some(id.to_string()),
        topic: None,
        error: Some(ErrorInfo { code: code.to_string(), message: msg.to_string() }),
        payload: None,
    }
}

pub fn publish_to_tcp_event(
    publisher: &str,
    topic: &str,
    metadata: Option<Value>,
) -> Envelope {
    Envelope::event(publisher.to_string(), topic.to_string(), metadata)
}

pub fn publish_to_pipe_event(
    publisher: &str,
    topic: &str,
    metadata: Option<Value>,
    ts: u64,
) -> DaemonCmd {
    DaemonCmd::Event {
        topic: topic.to_string(),
        data: metadata.unwrap_or(Value::Null),
        publisher: publisher.to_string(),
        timestamp: ts,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proto_a::{Envelope, MessageType};
    use serde_json::json;

    fn make_command_envelope() -> Envelope {
        Envelope {
            v: 1,
            msg_type: MessageType::Command,
            from: "ctrl-1".to_string(),
            to: Some("calc".to_string()),
            id: Some("msg-42".to_string()),
            topic: None,
            error: None,
            payload: Some(json!({ "action": "add", "a": 1, "b": 2 })),
        }
    }

    #[test]
    fn envelope_to_pipe_extracts_action_and_payload() {
        let env = make_command_envelope();
        let cmd = envelope_to_pipe_cmd(&env);
        match cmd {
            DaemonCmd::Command { id, from, action, payload } => {
                assert_eq!(id, "msg-42");
                assert_eq!(from, "ctrl-1");
                assert_eq!(action, "add");
                assert_eq!(payload["a"], 1);
                assert_eq!(payload["b"], 2);
                // `action` must be stripped from payload so it doesn't duplicate the field on wire.
                assert!(payload.get("action").is_none());
            }
            _ => panic!("expected Command"),
        }
    }

    #[test]
    fn envelope_to_pipe_missing_payload() {
        let mut env = make_command_envelope();
        env.payload = None;
        let cmd = envelope_to_pipe_cmd(&env);
        match cmd {
            DaemonCmd::Command { action, .. } => {
                assert_eq!(action, "");
            }
            _ => panic!("expected Command"),
        }
    }

    #[test]
    fn pipe_response_to_envelope_fields() {
        let env = pipe_response_to_envelope("calc", "ctrl-1", "msg-42", Some(json!({"result": 3})));
        assert_eq!(env.v, 1);
        assert_eq!(env.msg_type, MessageType::Response);
        assert_eq!(env.from, "calc");
        assert_eq!(env.to.as_deref(), Some("ctrl-1"));
        assert_eq!(env.id.as_deref(), Some("msg-42"));
        assert!(env.error.is_none());
        assert_eq!(env.payload.unwrap()["result"], 3);
    }

    #[test]
    fn pipe_error_to_envelope_fields() {
        let env = pipe_error_to_envelope("calc", "ctrl-1", "msg-42", "HANDLER_ERROR", "oops");
        assert_eq!(env.msg_type, MessageType::Response);
        let err = env.error.unwrap();
        assert_eq!(err.code, "HANDLER_ERROR");
        assert_eq!(err.message, "oops");
        assert!(env.payload.is_none());
    }

    #[test]
    fn publish_to_tcp_event_fields() {
        let env = publish_to_tcp_event("calc", "calc.result", Some(json!({"v": 1})));
        assert_eq!(env.msg_type, MessageType::Event);
        assert_eq!(env.from, "calc");
        assert_eq!(env.topic.as_deref(), Some("calc.result"));
        assert_eq!(env.payload.unwrap()["v"], 1);
        assert!(env.to.is_none());
        assert!(env.id.is_none());
    }

    #[test]
    fn publish_to_pipe_event_fields() {
        let cmd = publish_to_pipe_event("calc", "calc.result", Some(json!({"v":1})), 12345);
        match cmd {
            DaemonCmd::Event { topic, data, publisher, timestamp } => {
                assert_eq!(topic, "calc.result");
                assert_eq!(publisher, "calc");
                assert_eq!(timestamp, 12345);
                assert_eq!(data["v"], 1);
            }
            _ => panic!("expected Event"),
        }
    }

    #[test]
    fn publish_to_pipe_event_null_metadata() {
        let cmd = publish_to_pipe_event("calc", "calc.result", None, 0);
        match cmd {
            DaemonCmd::Event { data, .. } => assert!(data.is_null()),
            _ => panic!("expected Event"),
        }
    }
}
