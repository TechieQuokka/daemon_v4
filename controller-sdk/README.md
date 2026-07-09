# Controller SDK (Rust)

The abstraction V3 never had — it turns raw Protocol A (TCP/JSON) into an organic async API. A
`Controller` is a cheap `Clone` handle over **one multiplexed TCP connection**; call it concurrently
from many tasks and responses are demuxed by id for you. It is the structural mirror of the
[Module SDK](../module-sdk) (writer task + reader task + a pending-oneshot map) and shares the
[`wire`](../wire) crate.

A *controller* is the orchestrating client — your application. It starts modules, calls them,
subscribes to bus events, and wires streams. It never spawns processes; it drives the daemon.

## Quickstart

```rust
use controller_sdk::{Auth, Controller};
use serde_json::json;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let ctrl = Controller::connect("127.0.0.1:9000", Auth::token("my_app", "secret_token")).await?;

    // ensure = start + subscribe + await-running, so the call below is guaranteed ready.
    ctrl.ensure("calc", Some("/path/to/calc")).await?;
    let result = ctrl.call("calc", "add", json!({ "a": 2, "b": 3 })).await?;
    println!("sum = {}", result["sum"]);
    Ok(())
}
```

## Surface

| Method | Purpose |
|---|---|
| `Controller::connect(addr, auth)` | Connect + authenticate. A dropped connection is final. |
| `Controller::connect_with(addr, auth, ReconnectPolicy)` | Same, but auto-reconnects (see below). |
| `ensure(module, path)` | `module_start` → `subscribe` → await-running, folded into one call. Use this before `call`/`stream`. `path` may be `None` for a module pre-registered in `daemon.toml`. |
| `call(module, action, params)` | Call a module action, await its typed response. |
| `module_start` / `module_stop` | Explicit lifecycle (`ensure` wraps start+subscribe). |
| `subscribe_module(module)` | Control-plane subscribe (required before `call`/`stream`; enrolls for crash notices). |
| `stream(producer, consumer)` | Wire a 1:1 stream; returns a `stream_id`. Both must be running + subscribed. |
| `stream_close(stream_id)` | Tear down a stream you opened (only the owner may). |
| `subscribe(pattern)` | Returns a `Subscription`, an async stream of matching bus events. |
| `status()` | The daemon's status snapshot. |
| `disconnect()` | Close cleanly (the daemon reclaims your subscriptions + streams). |
| `shutdown()` | Ask the daemon to shut down. |

`Auth::token(name, token)` or `Auth::name_only(name)` (when the daemon has auth disabled — a name
is always required).

## Errors

Every failure — module error codes and transport failures alike — is one `DaemonError`, so `?`
composes across the whole surface:

```rust
match ctrl.call("calc", "divide", json!({ "a": 1, "b": 0 })).await {
    Ok(v) => { /* … */ }
    Err(e) if e.is_code("HANDLER_ERROR") => eprintln!("module rejected it: {e}"),
    Err(e) => return Err(e.into()),
}
```

Variants: `Daemon { code, message }` (use `.is_code("…")` / `.code()`), `ConnectionClosed`,
`Timeout(Duration)`, `Transport(String)`.

## Events

Subscriptions are async streams — compose them with `select!`:

```rust
let mut events = ctrl.subscribe("calc.*").await?;
while let Some(ev) = events.next().await {
    println!("{} -> {}", ev.topic, ev.payload);
}
```

## Streaming & shm relay

```rust
let stream_id = ctrl.stream("producer_mod", "consumer_mod").await?; // daemon brokers a pipe, steps aside

// shm relay: the producing module returns a key; the controller just relays it.
let made = ctrl.call("producer_mod", "make_blob", json!({ "text": "hi" })).await?;
let key = made["key"].as_str().unwrap();
ctrl.call("consumer_mod", "read_blob", json!({ "key": key })).await?;
```

The controller has no shm verb — shm is module-driven; the controller only relays the opaque key.

## Reconnection (opt-in)

`connect` never reconnects. `connect_with` takes a `ReconnectPolicy`; on an unexpected drop the SDK
re-dials with backoff, re-authenticates, and **restores your bus + module subscriptions**, so a held
`Subscription` keeps delivering across a daemon bounce.

```rust
use controller_sdk::ReconnectPolicy;
use std::time::Duration;

let policy = ReconnectPolicy::new()                       // retry forever, 100ms→10s backoff
    .with_backoff(Duration::from_millis(50), Duration::from_secs(5))
    .with_max_retries(20);
let ctrl = Controller::connect_with("127.0.0.1:9000", Auth::token("my_app", "tok"), policy).await?;
```

Not restored (blank-slate on the new connection): live streams and demand-module lifecycle — a
`call` after a reconnect may need a fresh `ensure()`.

## Examples

- `examples/e2e.rs` — every verb against a live daemon (call / stream / events / shm relay).
- `examples/isolation.rs` — two controllers proving per-controller stream isolation.
- `examples/reconnect.rs` — a controller surviving a daemon bounce.

See the [end-to-end guide](../docs/GUIDE.md) for how to run them.
