//! One unified error type (DESIGN.md §7.3). Every module error code (`MODULE_CRASHED`,
//! `MODULE_NOT_RUNNING`, `STREAM_PEER_NOT_RUNNING`, …) and every transport failure collapses into
//! this single enum, so `?` composes naturally across the whole SDK surface.

use std::time::Duration;

#[derive(Debug, Clone, thiserror::Error)]
pub enum DaemonError {
    /// An error response carried back from the daemon or a module (the `error` field of an
    /// envelope). `code` is the wire error code, e.g. `MODULE_NOT_RUNNING`.
    #[error("daemon error [{code}]: {message}")]
    Daemon { code: String, message: String },

    /// The connection to the daemon closed before the response arrived.
    #[error("connection to daemon closed")]
    ConnectionClosed,

    /// No response within the request timeout.
    #[error("request timed out after {0:?}")]
    Timeout(Duration),

    /// Could not establish or use the TCP transport.
    #[error("transport error: {0}")]
    Transport(String),
}

impl DaemonError {
    /// The wire error code if this is a daemon/module error, else `None`.
    pub fn code(&self) -> Option<&str> {
        match self {
            DaemonError::Daemon { code, .. } => Some(code),
            _ => None,
        }
    }

    /// True if this is a daemon/module error carrying the given wire code.
    pub fn is_code(&self, code: &str) -> bool {
        self.code() == Some(code)
    }
}
