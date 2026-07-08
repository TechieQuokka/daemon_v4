//! Small shared domain types.
//!
//! `ModuleType` lives here (rather than under `config`, as in V3) so that the pure protocol
//! layer can depend on it without pulling in configuration concerns.

use serde::{Deserialize, Serialize};

/// Module eviction-policy type (base spec §5.1).
///
/// - `Persistent`: never evicted by SIEVE; runs until an explicit `module.stop`.
/// - `Demand`: SIEVE-managed (LRU-evictable when idle); auto-respawns on the next command.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ModuleType {
    Persistent,
    Demand,
}

/// A module's role in a 1:1 stream (DESIGN.md §6). Serializable because it travels on the wire
/// (daemon → module stream-attach) as well as being tracked in the internal stream registry.
///
/// - `Producer`: writes chunks to the pipe's write end (M1 in M1→M2).
/// - `Consumer`: reads chunks from the pipe's read end (M2 in M1→M2).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum StreamRole {
    Producer,
    Consumer,
}
