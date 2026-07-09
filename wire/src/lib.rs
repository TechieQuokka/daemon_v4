//! Shared wire protocol — single source of truth for both sides of every daemon boundary.
//!
//! - `proto_a`: Protocol A — TCP envelope (Controller <-> Daemon).
//! - `proto_b`: Protocol B — pipe flat JSON (Daemon <-> Module).
//! - `transform`: deterministic, side-effect-free A <-> B conversion (daemon-internal).
//! - `topic`: bus topic pattern matching.
//! - `types`: small shared domain types (`ModuleType`, `StreamRole`).
//! - `error`: daemon-originated infrastructure error codes.
//!
//! Every wire type derives BOTH `Serialize` and `Deserialize` so the daemon and the SDKs can each
//! read and write the same structs — the contract lives in exactly one place.

pub mod error;
pub mod proto_a;
pub mod proto_b;
pub mod topic;
pub mod transform;
pub mod types;
