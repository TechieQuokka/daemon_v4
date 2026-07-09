//! Shared-memory buffer wrappers (DESIGN.md §8, base spec §9.4). Ported from V3.
//!
//! Both handles mmap the daemon-delivered `/proc` fd path and auto-unmap + close on drop, so a
//! module developer never touches `mmap`/`munmap` ceremony.

/// Writable shared-memory buffer. Unmaps and closes its fd on drop.
///
/// Carries the daemon-issued `key` so a command handler can surface it in its response for the
/// Controller to relay to the consuming module (DESIGN.md §4, §8 — the module-driven shm relay).
pub struct ShmBuffer {
    ptr: *mut u8,
    len: usize,
    fd: libc::c_int,
    key: String,
}

// SAFETY: the buffer owns its mapping exclusively; the raw pointer is only dereferenced through
// `&mut self`, so moving the handle across threads is sound.
unsafe impl Send for ShmBuffer {}

impl ShmBuffer {
    pub fn as_mut_slice(&mut self) -> &mut [u8] {
        // SAFETY: ptr/len come from a successful mmap and stay valid until drop.
        unsafe { std::slice::from_raw_parts_mut(self.ptr, self.len) }
    }

    /// The daemon-issued key identifying this segment; return it to the Controller to relay.
    pub fn key(&self) -> &str {
        &self.key
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }
}

impl Drop for ShmBuffer {
    fn drop(&mut self) {
        // SAFETY: ptr/len/fd are the ones we mapped and opened; dropped exactly once.
        unsafe {
            libc::munmap(self.ptr as *mut libc::c_void, self.len);
            libc::close(self.fd);
        }
    }
}

/// Read-only shared-memory buffer. Unmaps and closes its fd on drop.
pub struct ShmReadBuffer {
    ptr: *const u8,
    len: usize,
    fd: libc::c_int,
    key: String,
}

// SAFETY: see `ShmBuffer` — read-only mapping, dereferenced only through `&self`.
unsafe impl Send for ShmReadBuffer {}

impl ShmReadBuffer {
    pub fn as_slice(&self) -> &[u8] {
        // SAFETY: ptr/len come from a successful mmap and stay valid until drop.
        unsafe { std::slice::from_raw_parts(self.ptr, self.len) }
    }

    /// The key this read buffer was opened with.
    pub fn key(&self) -> &str {
        &self.key
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }
}

impl Drop for ShmReadBuffer {
    fn drop(&mut self) {
        // SAFETY: ptr/len/fd are the ones we mapped and opened; dropped exactly once.
        unsafe {
            libc::munmap(self.ptr as *mut libc::c_void, self.len);
            libc::close(self.fd);
        }
    }
}

pub(crate) fn open_rw(path: &str, key: String) -> Result<ShmBuffer, String> {
    use std::os::unix::io::IntoRawFd;
    let file = std::fs::OpenOptions::new().read(true).write(true).open(path).map_err(|e| e.to_string())?;
    let len = file.metadata().map_err(|e| e.to_string())?.len() as usize;
    if len == 0 {
        return Err("shm size is 0".to_string());
    }
    let fd = file.into_raw_fd();
    // SAFETY: fd is a valid open fd; mmap args are checked below.
    let ptr = unsafe { libc::mmap(std::ptr::null_mut(), len, libc::PROT_READ | libc::PROT_WRITE, libc::MAP_SHARED, fd, 0) };
    if ptr == libc::MAP_FAILED {
        unsafe { libc::close(fd) };
        return Err("mmap failed".to_string());
    }
    Ok(ShmBuffer { ptr: ptr as *mut u8, len, fd, key })
}

pub(crate) fn open_ro(path: &str, key: String) -> Result<ShmReadBuffer, String> {
    use std::os::unix::io::IntoRawFd;
    let file = std::fs::File::open(path).map_err(|e| e.to_string())?;
    let len = file.metadata().map_err(|e| e.to_string())?.len() as usize;
    if len == 0 {
        return Err("shm size is 0".to_string());
    }
    let fd = file.into_raw_fd();
    // SAFETY: fd is a valid open fd; mmap args are checked below.
    let ptr = unsafe { libc::mmap(std::ptr::null_mut(), len, libc::PROT_READ, libc::MAP_SHARED, fd, 0) };
    if ptr == libc::MAP_FAILED {
        unsafe { libc::close(fd) };
        return Err("mmap failed".to_string());
    }
    Ok(ShmReadBuffer { ptr: ptr as *const u8, len, fd, key })
}
