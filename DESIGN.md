# Daemon V4 — Design Document

> Status: **design in progress.** This document is the single source of truth for V4.
> It builds on `../daemon_v3/daemon_v2_architecture.txt` (the base architecture spec) and
> records only what V4 *changes or adds* on top of it. Where this document is silent, the
> base spec still holds.

---

## 1. Motivation — Why V4

Daemon V3 was a faithful, actor-based reimplementation of the V2 architecture. It passed 88
tests and had a clean structure (no god file, lock-free actors, centralized state machine).
And yet it was judged a failure in practice, for reasons that were *not* structural:

1. **Shallow problem analysis** — decisions were made without fully understanding the problem,
   leading to designs that were locally correct but globally awkward.
2. **Many bugs**, several patched mid-development with band-aids rather than root-cause fixes.
3. **Hard to use.** The flow did not connect *organically*. Building a working system on top
   of the daemon required too much manual ceremony — **especially on the Controller side.**

### 1.1 Root cause — asymmetry

V4's central diagnosis is that V3 was **asymmetric**:

| Side       | V3 abstraction                          | Result                                  |
|------------|-----------------------------------------|-----------------------------------------|
| Module     | `ModuleBuilder` SDK (write callbacks)   | Pleasant. `on_command("add", ...)`      |
| Controller | **None. Raw TCP JSON.**                 | Every Controller re-implemented auth, id-matching, subscription tracking, error decoding, and orchestration **by hand.** |

The base spec even advertised this as a feature: *"Controller — near-zero library dependency,
TCP JSON is all it takes."* That was the trap. "TCP JSON is all it takes" means **every
Controller reinvents the orchestration layer**, and orchestration is exactly where the
async, stateful, error-prone complexity lives. The Controller was the problem because the
Controller was the only domain without an SDK.

A second, quieter failure: **streaming was never actually designed.** The base spec mentions
"streaming passthrough" in a single paragraph (§4.1) but defines no stream open/chunk/close
protocol, no backpressure model, and no message types. Large-data transfer was therefore
either the ceremony-heavy shared-memory dance or ad-hoc improvisation.

### 1.2 V4 thesis

- **Keep the daemon pure.** Zero business logic, does not read payload. This is V3's best
  asset and V4 preserves it — in fact V4 makes the daemon *even purer* (see §3).
- **Fix usability in the SDK / ergonomics layer, symmetrically.** Give the Controller a real
  SDK that is the structural mirror of the Module SDK. Do **not** push workflow/automation
  logic into the daemon.
- **Design the data plane properly**, including streaming, as a first-class concern.

---

## 2. Guiding Principles

Inherited from the base architecture, and reaffirmed as the tie-breakers for V4:

1. **Predictability over flexibility.** Every behavior must be foreseeable from the code.
2. **Business logic exists only in Modules.** The daemon manages and routes; nothing more.
3. **Explicit intent over hidden magic.** Where a convenience would make identical code behave
   differently depending on runtime conditions (payload size, module state, …), V4 chooses the
   explicit API instead. This principle is applied consistently across transport selection and
   module readiness (see §4, §7).

---

## 3. Architecture Overview — Control Plane / Data Plane Split

V4's organizing idea. Two planes with different jobs and different transports:

```
CONTROL PLANE  (small, smart)      Controller ──TCP/JSON──▶ Daemon
    "make module X ready", "call this action", "connect M1→M2 with a pipe"

DATA PLANE     (large, dumb)       Module ──kernel primitive──▶ Module
    Bulk bytes flow module→module through an OS primitive (shm or pipe).
    They NEVER pass through daemon memory. The daemon only brokers the
    primitive, then withdraws.
```

- **The Controller is a plumber.** It declares connections and issues small control commands;
  it does not shuttle bulk data by hand.
- **The daemon is a broker, not a conduit.** For bulk data it creates an OS primitive, hands
  the endpoints to the two modules, and *steps out of the data path entirely.*
- **Module-to-module isolation is preserved.** Modules never address each other; the daemon
  always mediates the *setup*. Only the raw bytes flow directly, through a kernel primitive the
  daemon created — the same "controlled exception" status the base spec already grants shared
  memory.

This makes the daemon not just *business-logic-free* but *data-free*.

---

## 4. Transport Taxonomy

Data movement is selected by **explicit intent**, never by an automatic size threshold.
Rationale: a size threshold makes the same code path take shm on one run and inline on the next
depending on payload size near the boundary — unpredictable, and a debugging hazard. Explicit
verbs mean the code tells you exactly which path it takes.

| Intent        | Shape                     | Mechanism                          | Who drives it |
|---------------|---------------------------|------------------------------------|---------------|
| `call`        | small request/response    | Channel 1, payload inline in JSON  | Controller ↔ Module |
| **shm relay** | one large blob, one-shot  | shared memory, module-created      | Module creates, Controller relays key |
| `stream`      | continuous chunks         | anonymous `pipe()`, brokered       | Controller wires two modules |

Note the asymmetry that emerged during design: **`call` and `stream` are Controller verbs, but
shm is module-driven.** The producing module knows the data size, so it owns `shm_create(size)`;
the Controller merely relays the returned key to the consumer via a normal `call`. There is
therefore **no `transfer()` verb on the Controller** — the only Controller data-conduit verb is
`stream`. The Module SDK makes shm ergonomic (see §8).

---

## 5. Data Plane — Broker-and-Step-Aside

Both large-data mechanisms share one philosophy:

> The daemon creates an OS data primitive, delivers the endpoints to the participating modules,
> and then leaves the data path. Bytes flow module → kernel → module directly.

| Mechanism | Primitive          | Endpoint delivery                          | Backpressure       |
|-----------|--------------------|--------------------------------------------|--------------------|
| shm       | `memfd_create`     | `/proc/{daemon_pid}/fd/{n}` path (as V3)   | n/a (random access)|
| stream    | anonymous `pipe()` | `/proc/{daemon_pid}/fd/{n}` path (reused)  | kernel pipe buffer |

Reusing V3's existing `/proc`-path fd-delivery mechanism for streams means **no new IPC
substrate** (no `SCM_RIGHTS`, no Unix-domain-socket migration). shm and streams become two
flavors of the same brokering pattern.

Trade-off accepted: because the daemon is out of the data path, it cannot meter per-chunk
bytes. This is fine — the daemon never inspects payload anyway. Open/close/aggregate accounting
travels on the control plane if needed.

---

## 6. Streaming Primitive (new in V4)

The gap the base spec left open. Fully specified here.

### 6.1 Shape
- **1:1.** Exactly one producer, one consumer. No fan-out, no chains. (Compose higher-order
  topologies at the Controller level if ever needed; the primitive stays 1:1.)
- **Unidirectional.** M1 (producer) → M2 (consumer). Primitive = anonymous `pipe()`.
- **First-class resource**, independent of any command. It has its own `stream_id` and lifecycle.

### 6.2 Lifecycle
```
1. Controller ──stream.open(producer=M1, consumer=M2)──▶ Daemon
2. Daemon: pipe() → (read_fd, write_fd); allocate stream_id; register.
           Deliver write_fd to M1 and read_fd to M2 via /proc path.
3. Both modules open their fds → Daemon closes its own copies → Daemon leaves the data path.
4. Controller ──call(M1, "...", {stream: id})──▶  M1 writes chunks to its fd
   Controller ──call(M2, "...", {stream: id})──▶  M2 reads chunks from its fd
5. Producer closes write end → consumer observes EOF → done.
   (Or Controller ──stream.close(id)──▶ Daemon; or a crash, see below.)
```

The Controller **opens and awaits the stream before** issuing the commands that reference its
`stream_id`. This inherits the same ordering guarantee that makes shared memory safe: setup is
serialized ahead of use by the Controller's own request/response flow.

### 6.3 Management
- Managed by a new **`StreamHandle` actor**, alongside the module / controller / shm actors.
- **NOT SIEVE-managed.** A stream is a live connection, not a cacheable resource; "idle stream"
  is not a meaningful state. No LRU eviction. Instead: a **plain registry with a concurrent
  open-count capacity limit** (states: open / closed).
- **Owned by the controller that opened it.** Each registry record carries the opening
  `controller_id`. This is the unit of isolation across multiple controllers: a `stream_id` is
  meaningful only to its owner. Only the owner may `stream.close` it; another controller asking to
  close it gets `STREAM_NOT_FOUND` — indistinguishable from a genuinely absent id, so a controller
  cannot even probe for another's stream ids. (`stream_id`s are UUIDs, so this is defense in depth,
  not the only barrier.)

### 6.4 Teardown & crash
- Normal: producer closes → consumer sees EOF; both notify daemon or daemon reaps on fd close.
- Explicit: Controller `stream.close(id)` (owner only — see §6.3).
- Crash: the dead side's fd is closed by the OS; the surviving side observes EOF / EPIPE; the
  daemon removes the registry entry. No dangling stream, no leaked fd.
- **Owner disconnect:** when a controller disconnects, the daemon tears down every stream it
  opened (mirroring crash teardown) and sends each surviving peer `StreamClosed`
  (`reason = "controller_disconnected"`). Without this, a stream would leak until one of its peer
  modules happened to crash. This runs in the same disconnect handler that drops the controller's
  module and bus subscriptions.

---

## 7. Controller SDK — V4's Heart

The abstraction V3 never had. It turns raw Protocol A (TCP JSON) into an organic async API and
is the **structural mirror of the Module SDK**, resolving the root-cause asymmetry.

### 7.1 Internal engine (what makes `await` possible)
```
Controller  (cheap Clone handle = Arc<Inner>, usable concurrently from many tasks)
   │
   ├─ writer task   ── mpsc ──▶ TCP write half
   │      Serializes concurrent call() writes so envelopes never interleave.
   │
   ├─ reader task   ◀── TCP read half
   │      Demux incoming envelopes by `type`:
   │        response / error (has id) → resolve the pending future for that id
   │        event                     → route to the matching subscription stream
   │        system response (has id)  → resolve the pending future (same map)
   │
   └─ pending: HashMap<id, oneshot::Sender<Result<Value, DaemonError>>>
```
`call()` = generate id → register a oneshot in `pending` → hand the envelope to the writer →
`await` the oneshot. The reader resolves it when the correlated response arrives. Id-matching
is completely hidden. The same correlation mechanism serves system-action responses (auth,
subscribe, status.query, stream.open).

Because `Controller` is a cheap `Clone` over one multiplexed TCP connection, many tasks can
issue concurrent calls; responses are demuxed by id.

### 7.2 Surface API (sketch)
```rust
let ctrl = Controller::connect(addr, Auth::token("pos", "secret")).await?; // auth hidden
ctrl.ensure("transcoder").await?;                        // subscribe + start + await running
let info = ctrl.call("transcoder", "probe", json!({ /* … */ })).await?;    // await RPC
let pipe = ctrl.stream("decoder", "encoder").await?;     // wire a module→module stream
let mut events = ctrl.subscribe("transcoder.*").await?;  // events as an async stream
while let Some(ev) = events.next().await { /* … */ }
```

### 7.3 Key decisions
- **`ensure()` is explicit; `call()` never auto-starts.** Consistent with §2.3 (explicit intent)
  and with the base invariant that module starts are always explicit. `call()` on a not-ready
  module returns `MODULE_NOT_RUNNING`. `ensure()` itself already folds the
  subscribe → start → await-running dance into one line, which is organic enough.
- **One unified `DaemonError` enum.** All module error codes (`MODULE_CRASHED`,
  `MODULE_NOT_RUNNING`, `CHANNEL_BUSY`, …) plus transport failures (disconnect, timeout) become
  one error type, so `?` composes naturally.
- **Events are an async stream**, not callbacks — composes with `select!`.

### 7.4 Connection lifecycle (disconnect + reconnect)
- **`disconnect()`** closes both socket halves (via a `watch` signal to the supervisor) so the
  daemon runs its disconnect cleanup — dropping this controller's subscriptions and streams (§6.4).
  In-flight calls fail with `ConnectionClosed`; the call is idempotent.
- **Auto-reconnect is opt-in** — `connect` never reconnects; `connect_with(addr, auth, policy)`
  takes a `ReconnectPolicy` (backoff schedule + retry cap). This respects §2.3: reconnect is
  behavior-changing convenience, so it must be asked for, not assumed.
- **What a reconnect restores:** transport + re-auth + the controller's **bus and control-plane
  module subscriptions** (tracked in the SDK, re-issued on the fresh socket). A held `Subscription`
  therefore survives a daemon bounce without the user re-subscribing. What it does **not** restore:
  live streams (§6.4 blank-slate rationale) and demand-module lifecycle — a `call` after reconnect
  may need a fresh `ensure()` if the module was reclaimed. In-flight calls at the drop fail with
  `ConnectionClosed` (retryable); calls issued during the gap wait for the reconnect (bounded by
  the request timeout).
- **Engine shape:** a single **connection supervisor** task owns the socket, runs the read/write
  `select!` session, and on an unexpected drop reconnects per policy. `writer_tx` stays stable
  across reconnects, so `Controller` handles never need to be rebuilt.

---

## 8. Module SDK

Carried over from V3's async `ModuleBuilder`, kept as the symmetric twin of the Controller SDK
(stdin reader task + stdout writer task + per-command spawn). V4's addition is **ergonomic bulk
data**, so a module developer never touches the raw ceremony:

- **shm**: `shm_create(size)` returns a writable buffer handle; the key is surfaced so the
  handler can return it in its response. `shm_open(key)` yields a read-only buffer, auto-closed
  after use. (This is the module-driven half of §4.)
- **stream**: when the daemon delivers a stream endpoint, the SDK hands the handler a
  readable/writable stream handle (`write(chunk)` / `read()`), hiding the fd and the `/proc`
  open.

### 8.1 Python Module SDK (§11 "language priority")

A second Module SDK in Python (`python-module-sdk`, import `module_sdk`), the language twin of
the Rust one. Same design — async handlers, a single serialized stdout writer, per-command
concurrency — expressed in **asyncio**, and **pure standard library** (`asyncio`/`mmap`/`os`, no
third-party deps). It speaks the identical newline-JSON Protocol B, so a Python module is
indistinguishable from a Rust one on the wire: the Rust Controller SDK e2e drives the Python
`streamer` example through call / stream / events / shm-relay unchanged. Handlers are registered
as decorators (`@module.on_command("add")`), shm buffers expose a `memoryview`, and stream
endpoints are asyncio pipes (`StreamWriter`/`StreamReader`). The daemon launches it as any other
module (`Command::new(path)` on an executable script), so nothing daemon-side is Python-aware.

---

## 9. What Carries Over From V3

V3's daemon *core* was structurally sound; the failures were analysis/bugs/ergonomics, not the
core shape. The following are expected to carry forward (subject to the audit in §10):

- Actor model (lock-free registries behind mpsc handles).
- 3-Channel pipeline (ch0 system / ch1 command·response / ch2 event) with the same queue-full
  policies (ch0 backpressure, ch1 `CHANNEL_BUSY`, ch2 drop).
- Dual SIEVE for **module** and **shm** lifecycle (streams are NOT SIEVE-managed — §6.3).
- Two-phase message bus.
- Protocol A ↔ B transform, centralized module state machine, dual-index id→controller map.

New in the daemon core: the **`StreamHandle` actor**, the `stream.open` / `stream.close` system
actions, and the pipe-brokering platform calls.

---

## 10. Build Strategy — Hybrid (decided)

V3's daemon core is reused **selectively**, not wholesale:

- **PORT** the well-tested, side-effect-free pieces (their bugs, if any, are shallow and their
  tests came along): `protocol/transform`, `protocol/proto_a`, `protocol/proto_b`,
  `bus/topic` matching, the SIEVE data structure.
- **RE-DERIVE** from this document + the base spec the stateful orchestration where V3's bugs
  actually lived: actor loops, the `channel/` handlers (ch0/ch1/ch2), module lifecycle + state
  machine wiring, and the crash / shutdown paths. Carefully, from first principles — no blind copy.
- **NEW**: the `StreamHandle` actor, `stream.open` / `stream.close` system actions, and the
  pipe-brokering platform calls (§6).

Rationale: keep what was genuinely correct (pure functions with real tests) and re-think what
was genuinely buggy (stateful flow), avoiding both a slow full rewrite and the "shallow
analysis" trap of copying stateful code we don't fully re-understand.

### Implementation roadmap
- **Phase 0** — Cargo workspace (`edition = 2024`, latest stable crates), skeleton; port the
  pure functions above with their tests.
- **Phase 1** — Re-derive the daemon core: actors, 3-channel pipeline, module lifecycle/state
  machine, crash & shutdown.
- **Phase 2** — New streaming primitive: `StreamHandle` actor, `stream.open`/`stream.close`,
  pipe brokering + platform layer.
- **Phase 3** — Module SDK: port async `ModuleBuilder`; add ergonomic shm + stream handles.
- **Phase 4** — Controller SDK (the heart): engine (writer/reader/pending) + surface API.
- **Phase 5** — End-to-end integration: `call`, `stream`, and shm-relay flows exercised for real.

## 11. Open Questions

- **Language priority — RESOLVED (§8.1).** Rust first (daemon + both SDKs), Python second: the
  Module SDK now also exists in Python (`python-module-sdk`), proven wire-compatible against the
  Rust Controller SDK. A Python *Controller* SDK remains possible future work but is lower value
  (controllers are typically the app being built, not a reusable module).
- **`stream_id` namespacing across multiple Controllers — RESOLVED (§6.3/§6.4).** Streams are owned
  by the opening controller: only the owner may close one, others get `STREAM_NOT_FOUND`, and a
  controller's streams are torn down on its disconnect. `shm` keys are deliberately *not*
  controller-scoped — shm is module-driven (a module creates the segment; the controller only
  relays the opaque key), so its isolation lives at the module/segment level, not per controller.
- **Reconnection in the Controller SDK — RESOLVED (opt-in, §7.4).** The base spec treats every
  connection as a blank slate (recovery = restart from initial state), so reconnect is a pure SDK
  convenience and is therefore **opt-in** (consistent with "explicit intent over hidden magic"):
  `connect` never reconnects; `connect_with(addr, auth, ReconnectPolicy)` does. On an unexpected
  drop the SDK re-dials with exponential backoff, re-authenticates, and **restores its bus + module
  subscriptions** so a held `Subscription` keeps delivering — the user never re-subscribes. In-flight
  calls fail with `ConnectionClosed` (retryable); `disconnect()` cancels any pending reconnect. Live
  *streams* are deliberately NOT restored (they need module fds + fresh `stream_id`s, and the daemon
  is a blank slate on the new connection) — re-open them explicitly. The engine became a single
  **connection supervisor** task (owns the socket, runs a `select!` session, reconnects) so the
  socket can be swapped while `writer_tx` stays stable.
- **Toolchain**: Rust `edition = 2024`; pin latest stable crate versions at implementation time.
```
