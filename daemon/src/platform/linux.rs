//! Linux platform backend: memfd_create (shm), prctl PDEATHSIG (process-tree death),
//! SIGKILL (force stop). Re-derived from V3.

use crate::platform::{Platform, PipeEnds, PlatformError};
use std::os::unix::io::RawFd;

pub struct LinuxPlatform;

impl Platform for LinuxPlatform {
    fn configure_child(&self, cmd: &mut tokio::process::Command) {
        // SAFETY: pre_exec runs in the forked child before exec; prctl is async-signal-safe.
        unsafe {
            cmd.pre_exec(|| {
                libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGTERM, 0, 0, 0);
                Ok(())
            });
        }
    }

    fn kill_process(&self, pid: u32) {
        unsafe { libc::kill(pid as i32, libc::SIGKILL) };
    }

    fn shm_create(&self, size: u64) -> Result<(RawFd, String), PlatformError> {
        let fd = unsafe { libc::memfd_create(c"shm".as_ptr(), libc::MFD_CLOEXEC) };
        if fd < 0 {
            let errno = unsafe { *libc::__errno_location() };
            return Err(PlatformError(format!("memfd_create failed: errno {errno}")));
        }
        if unsafe { libc::ftruncate(fd, size as libc::off_t) } < 0 {
            unsafe { libc::close(fd) };
            return Err(PlatformError("ftruncate failed".to_string()));
        }
        let handle = format!("/proc/{}/fd/{}", std::process::id(), fd);
        Ok((fd, handle))
    }

    fn pipe_create(&self) -> Result<PipeEnds, PlatformError> {
        // O_CLOEXEC: modules obtain their own dup by opening the /proc path, never by inheritance.
        let mut fds: [libc::c_int; 2] = [0; 2];
        if unsafe { libc::pipe2(fds.as_mut_ptr(), libc::O_CLOEXEC) } < 0 {
            let errno = unsafe { *libc::__errno_location() };
            return Err(PlatformError(format!("pipe2 failed: errno {errno}")));
        }
        let (read_fd, write_fd) = (fds[0], fds[1]);
        let pid = std::process::id();
        Ok(PipeEnds {
            read_fd,
            write_fd,
            read_handle: format!("/proc/{pid}/fd/{read_fd}"),
            write_handle: format!("/proc/{pid}/fd/{write_fd}"),
        })
    }
}
