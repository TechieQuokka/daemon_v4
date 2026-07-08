//! Protocol layer (base spec §6). Ported from V3 unchanged.
//!
//! - `proto_a`: Protocol A — TCP envelope (Controller <-> Daemon).
//! - `proto_b`: Protocol B — Pipe flat JSON (Daemon <-> Module).
//! - `transform`: deterministic, side-effect-free A <-> B conversion.

pub mod proto_a;
pub mod proto_b;
pub mod transform;
