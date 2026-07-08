//! Small shared domain types.
//!
//! `ModuleType` lives here (rather than under `config`, as in V3) so that the pure protocol
//! layer can depend on it without pulling in configuration concerns.

use serde::Deserialize;

/// Module eviction-policy type (base spec §5.1).
///
/// - `Persistent`: never evicted by SIEVE; runs until an explicit `module.stop`.
/// - `Demand`: SIEVE-managed (LRU-evictable when idle); auto-respawns on the next command.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ModuleType {
    Persistent,
    Demand,
}
