//! Shared-memory-lifecycle SIEVE wrapper (base spec §4.3, §10.2). Re-derived from V3.

use crate::sieve::Sieve;
use std::os::unix::io::RawFd;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ShmState {
    Active,
    Released,
}

pub struct ShmSlot {
    pub fd: RawFd,
    pub state: ShmState,
}

pub struct ShmSieve(pub Sieve<String, ShmSlot>);

impl ShmSieve {
    pub fn new(capacity: usize) -> Self {
        Self(Sieve::new(capacity))
    }

    /// Register a new shared memory slot. Evicts LRU if at active capacity.
    /// §10.2: released slots do NOT count toward capacity.
    pub fn register(&mut self, key: String, fd: RawFd) {
        if self.active_count() >= self.0.capacity() {
            self.evict_lru();
        }
        self.0.insert(key, ShmSlot { fd, state: ShmState::Active });
    }

    /// Mark a slot released and close its fd immediately.
    pub fn release(&mut self, key: &str) {
        if let Some(slot) = self.0.get_mut(&key.to_string())
            && slot.state == ShmState::Active
        {
            unsafe { libc::close(slot.fd) };
            slot.state = ShmState::Released;
        }
    }

    /// Get an active slot.
    pub fn get_active(&self, key: &str) -> Option<&ShmSlot> {
        self.0.get(&key.to_string()).filter(|s| s.state == ShmState::Active)
    }

    /// Close all active handles and clear the sieve.
    pub fn close_all(&mut self) {
        let keys: Vec<String> = self.0.iter().map(|(k, _)| k.clone()).collect();
        for key in keys {
            if let Some(slot) = self.0.get(&key)
                && slot.state == ShmState::Active
            {
                unsafe { libc::close(slot.fd) };
            }
            self.0.remove(&key);
        }
    }

    fn evict_lru(&mut self) {
        if let Some((_, slot)) = self.0.evict_lru_where(|_, _| true)
            && slot.state == ShmState::Active
        {
            unsafe { libc::close(slot.fd) };
        }
    }

    pub fn len(&self) -> usize {
        self.0.len()
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn capacity(&self) -> usize {
        self.0.capacity()
    }

    pub fn eviction_count(&self) -> u64 {
        self.0.eviction_count
    }

    pub fn active_count(&self) -> usize {
        self.0.iter().filter(|(_, s)| s.state == ShmState::Active).count()
    }

    pub fn released_count(&self) -> usize {
        self.0.iter().filter(|(_, s)| s.state == ShmState::Released).count()
    }
}
