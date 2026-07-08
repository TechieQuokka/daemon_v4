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
pub mod error;
pub mod module;
pub mod platform;
pub mod protocol;
pub mod sieve;
pub mod stream;
pub mod tcp;
pub mod topic;
pub mod types;
