# Python Module SDK (Daemon V4)

The Python twin of the Rust [`module-sdk`](../module-sdk). Write a daemon module as a set
of `async` handlers and call `run()`; the SDK owns the asyncio loop, a single serialized
stdout writer, and the full Protocol B ceremony (init/ack, shm mmap, stream fd open). It
speaks the exact same newline-delimited JSON wire protocol as the daemon, so a Python
module is indistinguishable from a Rust one on the wire — the Rust Controller SDK drives
either without change.

**Pure standard library** (`asyncio`, `mmap`, `os`) — no third-party dependencies.
Requires Python **3.11+**.

## Usage

```python
from module_sdk import Module

module = Module("calc")

@module.on_init
async def init(ctx, config):
    await ctx.bus_subscribe("orders.*")

@module.on_command("add")
async def add(ctx, id, payload):
    return {"sum": payload["a"] + payload["b"]}

@module.on_event("orders.*")
async def on_order(ctx, topic, data):
    await ctx.log("info", f"order event: {topic}")

module.run()
```

The module is launched by the daemon as an executable (`Command::new(path)`), so make the
entrypoint executable and give it a shebang:

```bash
chmod +x calc.py   # with `#!/usr/bin/env python3` on line 1
```

## Handler reference

| Registration | Signature | Purpose |
|---|---|---|
| `@module.on_init` | `async (ctx, config)` | Called once with the config; raise to fail init. |
| `@module.on_command(action)` | `async (ctx, id, payload) -> result` | Handle a command; return value becomes the response, a raised exception becomes `HANDLER_ERROR`. |
| `@module.on_event(pattern)` | `async (ctx, topic, data)` | Handle bus events matching `pattern` (`*` = one segment, `#` = zero or more). |
| `@module.on_stream` | `async (ctx, stream_id, endpoint)` | Handle an attached stream; `endpoint` is a `StreamWriter` (producer) or `StreamReader` (consumer). |
| `@module.on_shutdown` | `async (ctx)` | Cleanup before exit. |

## `ctx` (ModuleContext)

`respond`, `error`, `publish`, `bus_subscribe`, `bus_unsubscribe`, `log`, and the
module-driven shared-memory relay: `shm_create(size) -> ShmBuffer`,
`shm_open(key) -> ShmReadBuffer`, `shm_release(key)`. Command replies are sent for you
from the handler's return value; use `respond`/`error` directly only for out-of-band flows.
