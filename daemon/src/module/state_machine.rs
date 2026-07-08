//! Centralized module state-transition validation (base spec §5.3). Re-derived from V3.
//!
//! This is the ONLY place `ModuleStatus` mutations are decided. Every caller routes through
//! [`apply`]; direct `record.status = ...` assignment is forbidden.

use crate::module::ModuleStatus;
use tokio::sync::mpsc;

/// All possible module state transitions.
#[derive(Debug)]
pub enum Transition {
    Start { pid: u32, stdin_tx: mpsc::Sender<String> },
    InitComplete,
    Stop,
    ForceStop,
    Crash { message: String, exit_code: Option<i32> },
    Suspend,
    InitTimeout,
}

#[derive(Debug, thiserror::Error)]
pub enum TransitionError {
    #[error("invalid transition from {current:?}")]
    Invalid { current: ModuleStatus },
    #[error("module not found")]
    NotFound,
}

/// Validate and apply a state transition on a `ModuleRecord`. Returns the new status.
pub fn apply(record: &mut super::ModuleRecord, transition: Transition) -> Result<ModuleStatus, TransitionError> {
    let err = || TransitionError::Invalid { current: record.status.clone() };

    match (&record.status, transition) {
        // Stopped | Suspended | Error -> Start -> Starting
        (ModuleStatus::Stopped | ModuleStatus::Suspended | ModuleStatus::Error, Transition::Start { pid, stdin_tx }) => {
            record.status = ModuleStatus::Starting;
            record.pid = Some(pid);
            record.started_at = Some(std::time::Instant::now());
            record.stdin_tx = Some(stdin_tx);
            record.last_error = None;
            record.exit_code = None;
            Ok(ModuleStatus::Starting)
        }

        // Starting -> InitComplete -> Running
        (ModuleStatus::Starting, Transition::InitComplete) => {
            record.status = ModuleStatus::Running;
            Ok(ModuleStatus::Running)
        }

        // Running -> Stop -> Stopping
        (ModuleStatus::Running, Transition::Stop) => {
            record.status = ModuleStatus::Stopping;
            Ok(ModuleStatus::Stopping)
        }

        // Starting -> ForceStop -> Stopped
        (ModuleStatus::Starting, Transition::ForceStop) => {
            record.status = ModuleStatus::Stopped;
            record.pid = None;
            record.stdin_tx = None;
            record.started_at = None;
            Ok(ModuleStatus::Stopped)
        }

        // Error -> Stop -> Stopped (cleanup only, process already dead)
        (ModuleStatus::Error, Transition::Stop) => {
            record.status = ModuleStatus::Stopped;
            record.last_error = None;
            record.exit_code = None;
            Ok(ModuleStatus::Stopped)
        }

        // Suspended -> Stop -> Stopped (clear metadata)
        (ModuleStatus::Suspended, Transition::Stop) => {
            record.status = ModuleStatus::Stopped;
            Ok(ModuleStatus::Stopped)
        }

        // Running | Starting -> Crash -> Error
        (ModuleStatus::Running | ModuleStatus::Starting, Transition::Crash { message, exit_code }) => {
            record.status = ModuleStatus::Error;
            record.pid = None;
            record.stdin_tx = None;
            record.started_at = None;
            record.last_error = Some(message);
            record.exit_code = exit_code;
            Ok(ModuleStatus::Error)
        }

        // Stopping -> Crash -> Stopped (graceful stop completed)
        (ModuleStatus::Stopping, Transition::Crash { .. }) => {
            record.status = ModuleStatus::Stopped;
            record.pid = None;
            record.stdin_tx = None;
            record.started_at = None;
            Ok(ModuleStatus::Stopped)
        }

        // Running -> Suspend -> Suspended (SIEVE eviction)
        (ModuleStatus::Running, Transition::Suspend) => {
            record.status = ModuleStatus::Suspended;
            record.pid = None;
            record.stdin_tx = None;
            Ok(ModuleStatus::Suspended)
        }

        // Starting -> InitTimeout -> Error
        //
        // V4 fix: also clear `started_at`. The Error state must be fully clean (matching the
        // Crash transition); V3 left `started_at` set here, and its test asserting the fix
        // never actually checked it. See DESIGN.md §1 (shallow-analysis root cause).
        (ModuleStatus::Starting, Transition::InitTimeout) => {
            record.status = ModuleStatus::Error;
            record.pid = None;
            record.stdin_tx = None;
            record.started_at = None;
            record.last_error = Some("init timeout".to_string());
            Ok(ModuleStatus::Error)
        }

        _ => Err(err()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::module::{ModuleRecord, ModuleStatus};
    use crate::types::ModuleType;

    fn make_record() -> ModuleRecord {
        ModuleRecord::new("test".into(), "/bin/test".into(), ModuleType::Demand, serde_json::Value::Null)
    }

    fn fake_stdin_tx() -> mpsc::Sender<String> {
        mpsc::channel(1).0
    }

    #[test]
    fn stopped_to_starting() {
        let mut rec = make_record();
        let result = apply(&mut rec, Transition::Start { pid: 123, stdin_tx: fake_stdin_tx() });
        assert_eq!(result.unwrap(), ModuleStatus::Starting);
        assert_eq!(rec.pid, Some(123));
    }

    #[test]
    fn starting_to_running() {
        let mut rec = make_record();
        apply(&mut rec, Transition::Start { pid: 1, stdin_tx: fake_stdin_tx() }).unwrap();
        let result = apply(&mut rec, Transition::InitComplete);
        assert_eq!(result.unwrap(), ModuleStatus::Running);
    }

    #[test]
    fn running_to_stopping() {
        let mut rec = make_record();
        apply(&mut rec, Transition::Start { pid: 1, stdin_tx: fake_stdin_tx() }).unwrap();
        apply(&mut rec, Transition::InitComplete).unwrap();
        let result = apply(&mut rec, Transition::Stop);
        assert_eq!(result.unwrap(), ModuleStatus::Stopping);
    }

    #[test]
    fn stopping_crash_becomes_stopped() {
        let mut rec = make_record();
        apply(&mut rec, Transition::Start { pid: 1, stdin_tx: fake_stdin_tx() }).unwrap();
        apply(&mut rec, Transition::InitComplete).unwrap();
        apply(&mut rec, Transition::Stop).unwrap();
        let result = apply(&mut rec, Transition::Crash { message: "exit".into(), exit_code: Some(0) });
        assert_eq!(result.unwrap(), ModuleStatus::Stopped);
    }

    #[test]
    fn running_crash_becomes_error() {
        let mut rec = make_record();
        apply(&mut rec, Transition::Start { pid: 1, stdin_tx: fake_stdin_tx() }).unwrap();
        apply(&mut rec, Transition::InitComplete).unwrap();
        let result = apply(&mut rec, Transition::Crash { message: "segfault".into(), exit_code: Some(11) });
        assert_eq!(result.unwrap(), ModuleStatus::Error);
        assert_eq!(rec.last_error.as_deref(), Some("segfault"));
    }

    #[test]
    fn error_to_start() {
        let mut rec = make_record();
        apply(&mut rec, Transition::Start { pid: 1, stdin_tx: fake_stdin_tx() }).unwrap();
        apply(&mut rec, Transition::Crash { message: "err".into(), exit_code: None }).unwrap();
        let result = apply(&mut rec, Transition::Start { pid: 2, stdin_tx: fake_stdin_tx() });
        assert_eq!(result.unwrap(), ModuleStatus::Starting);
    }

    #[test]
    fn suspended_to_start() {
        let mut rec = make_record();
        apply(&mut rec, Transition::Start { pid: 1, stdin_tx: fake_stdin_tx() }).unwrap();
        apply(&mut rec, Transition::InitComplete).unwrap();
        apply(&mut rec, Transition::Suspend).unwrap();
        let result = apply(&mut rec, Transition::Start { pid: 2, stdin_tx: fake_stdin_tx() });
        assert_eq!(result.unwrap(), ModuleStatus::Starting);
    }

    #[test]
    fn init_timeout() {
        let mut rec = make_record();
        apply(&mut rec, Transition::Start { pid: 1, stdin_tx: fake_stdin_tx() }).unwrap();
        let result = apply(&mut rec, Transition::InitTimeout);
        assert_eq!(result.unwrap(), ModuleStatus::Error);
    }

    #[test]
    fn invalid_transition_rejected() {
        let mut rec = make_record();
        let result = apply(&mut rec, Transition::InitComplete);
        assert!(result.is_err());
    }

    #[test]
    fn double_start_rejected() {
        let mut rec = make_record();
        apply(&mut rec, Transition::Start { pid: 1, stdin_tx: fake_stdin_tx() }).unwrap();
        let result = apply(&mut rec, Transition::Start { pid: 2, stdin_tx: fake_stdin_tx() });
        assert!(result.is_err());
    }

    #[test]
    fn running_crash_clears_started_at() {
        let mut rec = make_record();
        apply(&mut rec, Transition::Start { pid: 1, stdin_tx: fake_stdin_tx() }).unwrap();
        assert!(rec.started_at.is_some());
        apply(&mut rec, Transition::InitComplete).unwrap();
        assert!(rec.started_at.is_some());
        apply(&mut rec, Transition::Crash { message: "segfault".into(), exit_code: Some(11) }).unwrap();
        assert_eq!(rec.status, ModuleStatus::Error);
        assert!(rec.started_at.is_none(), "started_at must be cleared on crash");
        assert!(rec.pid.is_none());
        assert!(rec.stdin_tx.is_none());
    }

    #[test]
    fn starting_crash_clears_started_at() {
        let mut rec = make_record();
        apply(&mut rec, Transition::Start { pid: 1, stdin_tx: fake_stdin_tx() }).unwrap();
        assert!(rec.started_at.is_some());
        apply(&mut rec, Transition::Crash { message: "init fail".into(), exit_code: None }).unwrap();
        assert_eq!(rec.status, ModuleStatus::Error);
        assert!(rec.started_at.is_none(), "started_at must be cleared on crash from Starting");
    }

    #[test]
    fn init_timeout_clears_started_at() {
        let mut rec = make_record();
        apply(&mut rec, Transition::Start { pid: 1, stdin_tx: fake_stdin_tx() }).unwrap();
        assert!(rec.started_at.is_some());
        apply(&mut rec, Transition::InitTimeout).unwrap();
        assert_eq!(rec.status, ModuleStatus::Error);
        // V4 fix: InitTimeout must clear started_at (Error state is fully clean).
        assert!(rec.started_at.is_none(), "started_at must be cleared on init timeout");
        assert!(rec.pid.is_none());
        assert!(rec.stdin_tx.is_none());
    }

    #[test]
    fn force_stop_clears_started_at() {
        let mut rec = make_record();
        apply(&mut rec, Transition::Start { pid: 1, stdin_tx: fake_stdin_tx() }).unwrap();
        assert!(rec.started_at.is_some());
        apply(&mut rec, Transition::ForceStop).unwrap();
        assert_eq!(rec.status, ModuleStatus::Stopped);
        assert!(rec.started_at.is_none());
    }

    #[test]
    fn suspend_only_from_running() {
        let mut rec = make_record();
        assert!(apply(&mut rec, Transition::Suspend).is_err());

        apply(&mut rec, Transition::Start { pid: 1, stdin_tx: fake_stdin_tx() }).unwrap();
        assert!(apply(&mut rec, Transition::Suspend).is_err());

        apply(&mut rec, Transition::InitComplete).unwrap();
        let result = apply(&mut rec, Transition::Suspend);
        assert_eq!(result.unwrap(), ModuleStatus::Suspended);
        assert!(rec.pid.is_none());
        assert!(rec.stdin_tx.is_none());
    }

    #[test]
    fn suspend_clears_process_state() {
        let mut rec = make_record();
        apply(&mut rec, Transition::Start { pid: 42, stdin_tx: fake_stdin_tx() }).unwrap();
        apply(&mut rec, Transition::InitComplete).unwrap();
        assert_eq!(rec.pid, Some(42));
        assert!(rec.stdin_tx.is_some());

        apply(&mut rec, Transition::Suspend).unwrap();
        assert_eq!(rec.status, ModuleStatus::Suspended);
        assert!(rec.pid.is_none());
        assert!(rec.stdin_tx.is_none());
    }

    #[test]
    fn suspended_can_restart() {
        let mut rec = make_record();
        apply(&mut rec, Transition::Start { pid: 1, stdin_tx: fake_stdin_tx() }).unwrap();
        apply(&mut rec, Transition::InitComplete).unwrap();
        apply(&mut rec, Transition::Suspend).unwrap();
        assert_eq!(rec.status, ModuleStatus::Suspended);

        let result = apply(&mut rec, Transition::Start { pid: 2, stdin_tx: fake_stdin_tx() });
        assert_eq!(result.unwrap(), ModuleStatus::Starting);
        assert_eq!(rec.pid, Some(2));
    }

    #[test]
    fn error_state_fully_clean_for_restart() {
        let mut rec = make_record();
        apply(&mut rec, Transition::Start { pid: 1, stdin_tx: fake_stdin_tx() }).unwrap();
        apply(&mut rec, Transition::InitComplete).unwrap();
        apply(&mut rec, Transition::Crash { message: "oom".into(), exit_code: Some(137) }).unwrap();

        assert_eq!(rec.status, ModuleStatus::Error);
        assert!(rec.pid.is_none());
        assert!(rec.stdin_tx.is_none());
        assert!(rec.started_at.is_none());
        assert_eq!(rec.last_error.as_deref(), Some("oom"));
        assert_eq!(rec.exit_code, Some(137));

        apply(&mut rec, Transition::Start { pid: 3, stdin_tx: fake_stdin_tx() }).unwrap();
        assert_eq!(rec.status, ModuleStatus::Starting);
        assert!(rec.last_error.is_none());
        assert!(rec.exit_code.is_none());
        assert!(rec.started_at.is_some());
    }
}
