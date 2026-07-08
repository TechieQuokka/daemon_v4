//! Infrastructure error codes (base spec §6.6). Ported verbatim from V3.
//!
//! These are the daemon-originated codes carried in a Protocol A envelope's `error` field.
//! V4-specific codes (e.g. streaming) are added in the phase that introduces them.

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ErrorCode {
    #[error("AUTH_FAILED")]           AuthFailed,
    #[error("UNAUTHORIZED")]          Unauthorized,
    #[error("MODULE_NOT_FOUND")]      ModuleNotFound,
    #[error("MODULE_NOT_SUBSCRIBED")] ModuleNotSubscribed,
    #[error("MODULE_ALREADY_RUNNING")] ModuleAlreadyRunning,
    #[error("MODULE_COLD_START_TIMEOUT")] ModuleColdStartTimeout,
    #[error("MODULE_INIT_FAILED")]    ModuleInitFailed,
    #[error("MODULE_NOT_RUNNING")]    ModuleNotRunning,
    #[error("MODULE_CRASHED")]        ModuleCrashed,
    #[error("SHM_KEY_NOT_FOUND")]     ShmKeyNotFound,
    #[error("SHM_SIZE_EXCEEDED")]     ShmSizeExceeded,
    #[error("INVALID_ENVELOPE")]      InvalidEnvelope,
    #[error("CHANNEL_BUSY")]          ChannelBusy,
    #[error("DAEMON_SHUTTING_DOWN")]  DaemonShuttingDown,
    // --- V4 streaming (Phase 2) ---
    #[error("STREAM_NOT_FOUND")]      StreamNotFound,
    #[error("STREAM_LIMIT_REACHED")]  StreamLimitReached,
    #[error("STREAM_PEER_NOT_RUNNING")] StreamPeerNotRunning,
}
