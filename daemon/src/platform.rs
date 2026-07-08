//! OS abstraction layer (base spec §2.2, §4.2). Re-derived from V3.
//!
//! Linux is the primary (and currently only) target. The trait keeps the daemon core
//! platform-neutral so a Windows backend can be added without touching call sites.

pub mod linux;

use std::os::unix::io::RawFd;

#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub struct PlatformError(pub String);

/// The two ends of a freshly created anonymous pipe (DESIGN.md §6). The daemon holds both fds and
/// delivers each `/proc` handle path to a module; once both modules have opened their end, the
/// daemon closes its own fds and leaves the data path.
pub struct PipeEnds {
    pub read_fd: RawFd,
    pub write_fd: RawFd,
    pub read_handle: String,
    pub write_handle: String,
}

pub trait Platform: Send + Sync {
    /// Create anonymous shared memory of `size` bytes. Returns (fd, `/proc` handle path).
    fn shm_create(&self, size: u64) -> Result<(RawFd, String), PlatformError>;
    /// Create an anonymous unidirectional pipe for a 1:1 stream (DESIGN.md §6).
    fn pipe_create(&self) -> Result<PipeEnds, PlatformError>;
    /// Configure a child so it dies with the daemon (process-tree death).
    fn configure_child(&self, cmd: &mut tokio::process::Command);
    /// Force-kill a process by pid.
    fn kill_process(&self, pid: u32);
}
