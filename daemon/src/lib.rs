//! Daemon V4 library root.
//!
//! Phase 0 ports the well-tested, side-effect-free pieces from V3 (see DESIGN.md §10):
//! protocol transform/envelopes, topic matching, the SIEVE data structure, and error codes.
//! The stateful daemon core (actors, channels, lifecycle) is re-derived in later phases.

pub mod actor;
pub mod bus;
pub mod channel;
pub mod config;
pub mod controller;
pub mod module;
pub mod platform;
pub mod sieve;
pub mod stream;
pub mod tcp;

// The wire protocol lives in the shared `wire` crate (single source of truth for both SDKs).
// Re-exported here so the daemon's internal paths (`crate::error`, `crate::protocol::proto_a`, …)
// stay stable and read as if these modules were local.
pub use wire::{error, topic, types};
pub mod protocol {
    pub use wire::{proto_a, proto_b, transform};
}
