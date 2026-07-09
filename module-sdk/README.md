# Module SDK (Rust)

Write a daemon **module** as a set of async handlers and call `.run().await`. The SDK owns the
stdin reader / stdout writer tasks and the entire Protocol B ceremony (init/ack, shm mmap, stream
fd open), so you never touch the raw pipe. It is the symmetric twin of the [Controller SDK](../controller-sdk)
and shares the [`wire`](../wire) crate, so a module's view of the protocol can never drift from the
daemon's. A [Python port](../python-module-sdk) speaks the identical wire protocol.

A *module* is a child process the daemon spawns. It talks to the daemon over stdin/stdout only
(newline-delimited JSON); it never opens a socket and never talks to another module directly — bulk
data flows module→module through an OS primitive the daemon brokers (shared memory or a pipe).

## Quickstart

```rust
use module_sdk::ModuleBuilder;
use serde_json::json;

#[tokio::main]
async fn main() {
    ModuleBuilder::new("calc")
        .on_init(|ctx, _config| async move {
            ctx.bus_subscribe("orders.*").await; // re-subscribe here so it survives restart
            Ok(())
        })
        .on_command("add", |_ctx, _id, payload| async move {
            let sum = payload["a"].as_i64().unwrap() + payload["b"].as_i64().unwrap();
            Ok(json!({ "sum": sum }))
        })
        .on_event("orders.*", |ctx, topic, _data| async move {
            ctx.log(module_sdk::LogLevel::Info, &format!("order event: {topic}")).await;
        })
        .run()
        .await
}
```

Build it as an executable the daemon can spawn:

```bash
cargo build --release --example streamer -p module-sdk   # or your own bin
```

The daemon launches a module with `Command::new(path)`, so `path` must be the executable.

## Handler reference

| Builder method | Handler signature | Purpose |
|---|---|---|
| `on_init(f)` | `async (ctx, config) -> Result<(), String>` | Runs once with the config value; return `Err` to fail init (the process exits). |
| `on_command(action, f)` | `async (ctx, id, payload) -> Result<Value, String>` | Handle a command. The `Ok` value becomes the response; `Err(msg)` becomes a `HANDLER_ERROR`. Handlers run concurrently (each is acked immediately, then spawned). |
| `on_event(pattern, f)` | `async (ctx, topic, data) -> ()` | Handle bus events whose topic matches `pattern` (`*` = one segment, `#` = zero or more). |
| `on_stream(f)` | `async (ctx, stream_id, endpoint) -> ()` | Handle a stream endpoint the daemon attaches (see below). |
| `on_shutdown(f)` | `async (ctx) -> ()` | Cleanup before the process exits. |

## `ctx` — ModuleContext

A cheap `Clone` handle; every write is serialized through one stdout writer so output never
interleaves.

- **Replies:** `respond(id, data)`, `error(id, code, message)` — usually unnecessary, since a
  command handler's return value is turned into the reply for you.
- **Bus:** `publish(topic, metadata)` (topic's first segment must equal the module name),
  `bus_subscribe(pattern)`, `bus_unsubscribe(pattern)`.
- **Logs:** `log(LogLevel, message)` (`Error` / `Warn` / `Info`), surfaced in the daemon's stderr.
- **Shared memory (the module-driven relay):**
  `shm_create(size) -> ShmBuffer` (writable, `as_mut_slice()`, carries `.key()`),
  `shm_open(key) -> ShmReadBuffer` (read-only, `as_slice()`), `shm_release(key)`. Both buffers
  unmap + close on drop.

## Streaming

When a controller wires a 1:1 stream, the daemon attaches an endpoint to each side and your
`on_stream` handler receives a directional `StreamEndpoint`:

```rust
.on_stream(|_ctx, _stream_id, endpoint| async move {
    match endpoint {
        StreamEndpoint::Producer(mut w) => { w.write(b"chunk").await.unwrap(); w.close().await; }
        StreamEndpoint::Consumer(mut r) => { let mut buf = Vec::new(); r.read_to_end(&mut buf).await.unwrap(); }
    }
})
```

The data flows module→kernel→module; the daemon is never in the data path.

## Shared-memory relay pattern

shm is **module-driven**: the producer sizes and creates the segment, returns the key in its command
response, and the controller relays that key (via a normal `call`) to the consumer, which opens it.
See `examples/streamer.rs` (`make_blob` / `read_blob`) and the [end-to-end guide](../docs/GUIDE.md).

## Example

`examples/streamer.rs` is the reference module used by the workspace's e2e tests — `ping`, the shm
relay, an `emit` publisher, and a producer/consumer `on_stream`. Run the full flow with the
Controller SDK's `e2e` example (see the [guide](../docs/GUIDE.md)).
