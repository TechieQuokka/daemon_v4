# Daemon V4 — End-to-End Guide

A hands-on walkthrough: run the daemon, then build a **module** and a **controller** that call it,
exchange events, stream bytes, and share memory. It uses the shipped examples so every command is
runnable, then shows how to write your own.

- New to the architecture? Read the [mental model](#1-mental-model) first.
- Just want to run something? Jump to [Run the shipped demo](#2-run-the-shipped-demo).
- Building your own? See [Write a module](#3-write-a-module) and [Write a controller](#4-write-a-controller).

Reference docs: [Module SDK](../module-sdk/README.md) · [Controller SDK](../controller-sdk/README.md) ·
[Python Module SDK](../python-module-sdk/README.md) · [DESIGN.md](../DESIGN.md).

---

## 1. Mental model

```
Module ──stdin/stdout (Protocol B)──▶ Daemon ◀──TCP (Protocol A)── Controller ◀──▶ Frontend
```

- **Daemon** — a pure message router with zero business logic. It manages module processes and
  routes messages; it never reads your payloads.
- **Module** — a child process the daemon spawns. Talks to the daemon over **stdin/stdout only**
  (newline-delimited JSON, "Protocol B"). Registers async handlers (`on_command`, `on_event`, …).
- **Controller** — your orchestrating app. Connects over **TCP/JSON** ("Protocol A"), starts
  modules, calls them, subscribes to events, and wires streams.

**Two planes.** Small control traffic (commands, events) goes over the pipes/TCP above. **Bulk data**
never does: for a `stream` the daemon brokers an anonymous pipe, and for `shm` it brokers a
shared-memory segment — then it steps out of the data path, so bytes flow module→kernel→module. The
daemon is not just business-logic-free but *data-free*.

**Three verbs, each an explicit intent** (no size-based magic):

| Verb | Transport | Use for |
|---|---|---|
| `call` | Protocol A/B request-response | small RPC |
| `stream` | anonymous pipe | continuous chunks (media, feeds) |
| shm relay | shared memory | one-shot large blob |

---

## 2. Run the shipped demo

Terminal 1 — build and start the daemon (listens on `:9000`, auth token from `daemon.toml`):

```bash
cargo build
cargo run -p daemon -- --config daemon.toml
```

Terminal 2 — build the example module, then run the controller e2e that drives it:

```bash
cargo build --example streamer -p module-sdk
cargo run -p controller-sdk --example e2e -- target/debug/examples/streamer
```

You'll see the controller connect, `ensure` the modules, `call` them, open a `stream`, receive an
`emit`ted event, and do the shm relay — `ALL E2E CHECKS PASSED`. Two other examples:

```bash
cargo run -p controller-sdk --example isolation -- target/debug/examples/streamer   # per-controller stream isolation
cargo run -p controller-sdk --example reconnect -- \
    target/debug/daemon daemon.toml target/debug/examples/streamer                  # survives a daemon bounce
```

> The `isolation` example authenticates as `alice`/`bob` and `reconnect` as `alice` — all three
> tokens ship in `daemon.toml`. The `reconnect` example manages its own daemon process.

To run the **Python** module instead of the Rust one, launch the daemon with `PYTHONPATH` pointing at
the Python SDK (the spawned module inherits it) and pass the Python script's path:

```bash
PYTHONPATH=python-module-sdk/src cargo run -p daemon -- --config daemon.toml   # terminal 1
cargo run -p controller-sdk --example e2e -- python-module-sdk/examples/streamer.py   # terminal 2
```

The Python module is wire-identical to the Rust one — the same controller drives either.

---

## 3. Write a module

A module is an executable the daemon spawns. Register handlers, then `run`.

### Rust

```rust
// src/main.rs of a small bin crate depending on `module-sdk`
use module_sdk::ModuleBuilder;
use serde_json::json;

#[tokio::main]
async fn main() {
    ModuleBuilder::new("calc")               // name must match what the controller starts
        .on_command("add", |_ctx, _id, payload| async move {
            let a = payload["a"].as_i64().unwrap_or(0);
            let b = payload["b"].as_i64().unwrap_or(0);
            Ok(json!({ "sum": a + b }))       // Ok -> response; Err(String) -> HANDLER_ERROR
        })
        .run()
        .await
}
```

Build it to a path the daemon can launch: `cargo build --release` → `target/release/<bin>`.

### Python

```python
#!/usr/bin/env python3
from module_sdk import Module

module = Module("calc")

@module.on_command("add")
async def add(ctx, id, payload):
    return {"sum": payload["a"] + payload["b"]}

module.run()
```

`chmod +x calc.py` (the shebang matters — the daemon runs it as `Command::new(path)`). Ensure the
interpreter can import `module_sdk` (install the package, or set `PYTHONPATH`).

Full handler list: [Module SDK](../module-sdk/README.md) / [Python SDK](../python-module-sdk/README.md).

---

## 4. Write a controller

```rust
use controller_sdk::{Auth, Controller};
use serde_json::json;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let ctrl = Controller::connect("127.0.0.1:9000", Auth::token("my_controller", "secret_token")).await?;

    // Start + subscribe + await-running, so the call is guaranteed to land on a ready module.
    ctrl.ensure("calc", Some("target/release/calc")).await?;

    let r = ctrl.call("calc", "add", json!({ "a": 2, "b": 40 })).await?;
    println!("sum = {}", r["sum"]);          // 42
    Ok(())
}
```

`ensure(name, path)` is the organic entry point: it starts the module (creating its record),
subscribes this controller to it, and waits until it reports `running`. After that, `call` /
`stream` are safe. `path` may be `None` if the module is pre-registered in `daemon.toml`.

---

## 5. Events (publish / subscribe)

A module publishes on its own namespace; a controller subscribes to a pattern and reads an async
stream. Patterns: `*` = one segment, `#` = zero or more.

```rust
// module
.on_command("emit", |ctx, _id, _p| async move {
    ctx.publish("calc.result", Some(json!({ "n": 1 }))).await;   // topic must start with the module name
    Ok(json!({ "ok": true }))
})
```

```rust
// controller
let mut events = ctrl.subscribe("calc.*").await?;
ctrl.call("calc", "emit", json!({})).await?;
if let Some(ev) = events.next().await {
    println!("{} -> {}", ev.topic, ev.payload);   // calc.result -> {"n":1}
}
```

---

## 6. Streaming (module → module)

The controller declares the pipe; the two modules move the bytes. The daemon brokers an anonymous
pipe and leaves the data path.

```rust
// producer & consumer modules share this handler
.on_stream(|_ctx, _id, endpoint| async move {
    match endpoint {
        StreamEndpoint::Producer(mut w) => { w.write(b"hello").await.ok(); w.close().await; }
        StreamEndpoint::Consumer(mut r) => { let mut b = Vec::new(); r.read_to_end(&mut b).await.ok(); }
    }
})
```

```rust
// controller: both modules must be running + subscribed first
ctrl.ensure("prod", Some(path)).await?;
ctrl.ensure("cons", Some(path)).await?;
let stream_id = ctrl.stream("prod", "cons").await?;   // 1:1, unidirectional
```

Streams are owned by the controller that opened them — only that controller can `stream_close` one,
and its streams are reclaimed automatically if it disconnects.

---

## 7. Shared-memory relay (one-shot large blob)

shm is **module-driven**: the producer sizes and creates the segment (it knows the size), returns
the key, and the controller relays that opaque key to the consumer.

```rust
// producer module
.on_command("make_blob", |ctx, _id, payload| async move {
    let text = payload["text"].as_str().unwrap_or("").as_bytes().to_vec();
    let mut buf = ctx.shm_create(text.len() as u64).await?;   // writable, mmap'd
    buf.as_mut_slice().copy_from_slice(&text);
    Ok(json!({ "key": buf.key() }))                            // surface the key
})
// consumer module
.on_command("read_blob", |ctx, _id, payload| async move {
    let key = payload["key"].as_str().ok_or("missing key")?;
    let buf = ctx.shm_open(key).await?;                        // read-only, mmap'd
    let content = String::from_utf8_lossy(buf.as_slice()).to_string();
    ctx.shm_release(key).await;
    Ok(json!({ "content": content }))
})
```

```rust
// controller: just relays the key, never sees the bytes
let made = ctrl.call("prod", "make_blob", json!({ "text": "large blob" })).await?;
let key = made["key"].as_str().unwrap();
let got = ctrl.call("cons", "read_blob", json!({ "key": key })).await?;
```

---

## 8. Resilience: reconnection

A dropped connection loses all your daemon-side state (the daemon treats each connection as a blank
slate). Opt in to transparent recovery with a `ReconnectPolicy`:

```rust
use controller_sdk::ReconnectPolicy;
let ctrl = Controller::connect_with(addr, auth, ReconnectPolicy::new()).await?;
```

On a drop the SDK re-dials, re-authenticates, and restores your bus + module subscriptions, so a held
`Subscription` keeps delivering. Live streams are not restored — re-open them. See the
[Controller SDK reconnection notes](../controller-sdk/README.md#reconnection-opt-in).

---

## `daemon.toml`

The daemon reads one TOML file at startup (immutable at runtime). Minimum: a port and an auth token.

```toml
[infrastructure]
port = 9000

[auth]
enabled = true

[[auth.tokens]]
name = "my_controller"
token = "secret_token"

# Optional: pre-register modules so a controller can `ensure(name, None)`.
# [[modules]]
# name = "calc"
# path = "/path/to/calc"
# type = "persistent"   # or "demand"
```

See the repository [`daemon.toml`](../daemon.toml) for the full set of tunables (channels, sieve
capacities, bus queue, streams).

---

## Troubleshooting

| Symptom | Likely cause |
|---|---|
| `AUTH_FAILED` on connect | The `Auth` name+token don't match an `[[auth.tokens]]` entry. |
| `MODULE_NOT_RUNNING` / `MODULE_NOT_FOUND` on `call` | You didn't `ensure`/`subscribe` the module first, or its path failed to spawn. |
| `MODULE_NOT_SUBSCRIBED` | The controller must `subscribe_module` (or `ensure`) before `call`/`stream`. |
| `STREAM_PEER_NOT_RUNNING` on `stream` | Both endpoints must be running and subscribed by this controller. |
| Python module: `ModuleNotFoundError: module_sdk` | The interpreter can't import the SDK — install it or set `PYTHONPATH`. |
| Python module hangs when run by hand | stdout was a file/terminal, not a pipe — pipe it (`| cat`); under the daemon it's always a pipe. |
