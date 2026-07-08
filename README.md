# Daemon V4

A lock-free, actor-based process daemon: a **pure message router** with zero business logic that
manages child processes ("modules") and routes messages between them and orchestrating clients
("controllers").

```
Module ──stdin/stdout (Protocol B)──▶ Daemon ◀──TCP (Protocol A)── Controller ◀──▶ Frontend
```

V4 is a fresh reimplementation of the V2/V3 architecture. Its focus: fix the usability problems of
V3 (the flow didn't connect organically, especially on the Controller side) **without** compromising
the daemon's purity. The design is captured in [`DESIGN.md`](DESIGN.md) — the single source of truth.

## Highlights

- **Control-plane / data-plane split.** Small control traffic goes over TCP/JSON; bulk data flows
  module→module through an OS primitive (shared memory or an anonymous pipe) that the daemon brokers
  and then withdraws from. The daemon is not just business-logic-free but *data-free*.
- **Explicit transport intent** (`call` / `stream` / shm relay) over hidden size-based magic —
  predictability over flexibility.
- **Actor model.** Each registry is owned by an independent async task and accessed only through
  message channels: no locks, no lock contention, no TOCTOU.
- **Three-channel pipeline** (system / command-response / event) keeping system traffic always
  available under load.

## Status

- **Daemon core: complete and running.** Protocol, domain, bus, actors, the three-channel pipeline,
  TCP listener, config, and the six-phase shutdown are implemented, unit-tested, clippy-clean, and
  smoke-tested end-to-end.
- **Streaming:** primitive/registry foundation in place; the endpoint handshake protocol is in
  progress.
- **SDKs** (Module + the new Controller SDK) are the next milestones.

## Build & run

```bash
cargo build
cargo test
cargo run -p daemon -- --config daemon.toml
```

Configuration lives in [`daemon.toml`](daemon.toml).

## Tech stack

Rust (edition 2024), Tokio, Serde, `toml`, Tracing, thiserror, uuid, libc.

## License

Private / unlicensed for now.
