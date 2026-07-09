//! Controller SDK (DESIGN.md §7) — the abstraction V3 never had.
//!
//! A [`Controller`] is a cheap `Clone` handle over one multiplexed TCP connection to the daemon.
//! Internally it runs the symmetric twin of the Module SDK engine: a **writer task** (mpsc → TCP,
//! serializing concurrent calls) and a **reader task** (TCP → demux by envelope type) backed by a
//! **pending map** `HashMap<id, oneshot>`. `call()` generates an id, registers a oneshot, hands the
//! envelope to the writer, and awaits — id-matching is completely hidden. Events are delivered as
//! async streams via [`Subscription`].

pub mod error;

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{Map, Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, Lines};
use tokio::net::TcpStream;
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::sync::{mpsc, oneshot, watch};
use uuid::Uuid;

use wire::proto_a::{Envelope, MessageType, MessageType as MT};
use wire::topic;

pub use error::DaemonError;

const DEFAULT_TIMEOUT: Duration = Duration::from_secs(30);
const ENSURE_POLL_INTERVAL: Duration = Duration::from_millis(50);
const ENSURE_TIMEOUT: Duration = Duration::from_secs(35);

/// The line-oriented read side of a daemon connection, preserved across the auth handshake so no
/// buffered bytes are dropped between authenticating and running the session.
type LineReader = Lines<BufReader<OwnedReadHalf>>;

/// Governs whether and how a [`Controller`] transparently reconnects after the connection drops.
///
/// Reconnect is **opt-in** (`connect` never reconnects) — consistent with the project's "explicit
/// intent over hidden magic" principle. When enabled, on an unexpected drop the SDK re-dials with
/// exponential backoff, re-authenticates, and restores its bus + module subscriptions so held
/// [`Subscription`]s keep delivering. Live streams are NOT restored (they involve module fds and
/// fresh `stream_id`s — the daemon treats each connection as a blank slate); re-open them explicitly.
#[derive(Clone)]
pub struct ReconnectPolicy {
    enabled: bool,
    /// `None` = retry forever.
    max_retries: Option<u32>,
    initial_backoff: Duration,
    max_backoff: Duration,
}

impl ReconnectPolicy {
    /// Never reconnect — a dropped connection is final (the default for [`Controller::connect`]).
    pub fn none() -> Self {
        Self { enabled: false, max_retries: Some(0), initial_backoff: Duration::ZERO, max_backoff: Duration::ZERO }
    }

    /// Reconnect forever, backing off from 100ms up to 10s.
    pub fn new() -> Self {
        Self { enabled: true, max_retries: None, initial_backoff: Duration::from_millis(100), max_backoff: Duration::from_secs(10) }
    }

    /// Give up after `n` consecutive failed attempts instead of retrying forever.
    pub fn with_max_retries(mut self, n: u32) -> Self {
        self.max_retries = Some(n);
        self
    }

    /// Override the backoff schedule (first delay after a failure, and the cap it doubles toward).
    pub fn with_backoff(mut self, initial: Duration, max: Duration) -> Self {
        self.initial_backoff = initial;
        self.max_backoff = max;
        self
    }
}

impl Default for ReconnectPolicy {
    fn default() -> Self {
        Self::new()
    }
}

/// Authentication credentials for [`Controller::connect`].
pub struct Auth {
    name: String,
    token: Option<String>,
}

impl Auth {
    /// Name + token (auth enabled on the daemon).
    pub fn token(name: &str, token: &str) -> Self {
        Self { name: name.to_string(), token: Some(token.to_string()) }
    }

    /// Name only (auth disabled on the daemon, but a name is always required — base spec §12.3).
    pub fn name_only(name: &str) -> Self {
        Self { name: name.to_string(), token: None }
    }
}

/// A bus event delivered to a [`Subscription`].
#[derive(Debug, Clone)]
pub struct Event {
    pub topic: String,
    pub payload: Value,
}

/// An async stream of bus events matching a subscribed pattern. Compose it with `select!`.
pub struct Subscription {
    pattern: String,
    rx: mpsc::Receiver<Event>,
}

impl Subscription {
    /// The pattern this subscription was opened with.
    pub fn pattern(&self) -> &str {
        &self.pattern
    }

    /// Await the next event, or `None` once the connection closes.
    pub async fn next(&mut self) -> Option<Event> {
        self.rx.recv().await
    }
}

type PendingMap = Mutex<HashMap<String, oneshot::Sender<Result<Value, DaemonError>>>>;

struct Inner {
    name: String,
    writer_tx: mpsc::Sender<String>,
    pending: PendingMap,
    subscriptions: Mutex<Vec<(String, mpsc::Sender<Event>)>>,
    /// Control-plane module subscriptions, remembered so they can be restored after a reconnect.
    subscribed_modules: Mutex<HashSet<String>>,
    closed: AtomicBool,
    /// Broadcasts a shutdown request to the connection supervisor so the socket drops and the daemon
    /// observes a clean disconnect. See [`Controller::disconnect`].
    close_tx: watch::Sender<bool>,
    timeout: Duration,
}

/// A handle to the daemon. Cheap to `Clone` (shares one connection); usable concurrently from many
/// tasks — responses are demuxed by id.
#[derive(Clone)]
pub struct Controller {
    inner: Arc<Inner>,
}

impl Controller {
    /// Connect and authenticate, returning a ready handle. The auth handshake is hidden: on success
    /// the controller is authenticated; on failure this returns the `AUTH_FAILED` error. A dropped
    /// connection is final — use [`Controller::connect_with`] for automatic reconnection.
    pub async fn connect(addr: &str, auth: Auth) -> Result<Self, DaemonError> {
        Self::connect_with(addr, auth, ReconnectPolicy::none()).await
    }

    /// Like [`Controller::connect`], but the given [`ReconnectPolicy`] governs whether the SDK
    /// transparently reconnects (re-auth + restore subscriptions) after an unexpected drop. The
    /// initial connection is still established synchronously, so auth failures surface here.
    pub async fn connect_with(addr: &str, auth: Auth, policy: ReconnectPolicy) -> Result<Self, DaemonError> {
        // Establish + authenticate the first connection up front so auth errors reach the caller.
        let initial = establish(addr, &auth).await?;

        let (writer_tx, writer_rx) = mpsc::channel::<String>(256);
        let (close_tx, _) = watch::channel(false);
        let inner = Arc::new(Inner {
            name: auth.name.clone(),
            writer_tx,
            pending: Mutex::new(HashMap::new()),
            subscriptions: Mutex::new(Vec::new()),
            subscribed_modules: Mutex::new(HashSet::new()),
            closed: AtomicBool::new(false),
            close_tx,
            timeout: DEFAULT_TIMEOUT,
        });

        // `subscribe()` marks the current value as seen, so `changed()` only fires on a real
        // disconnect request — never spuriously on the initial `false`.
        let close_rx = inner.close_tx.subscribe();
        tokio::spawn(supervisor(addr.to_string(), auth, policy, writer_rx, close_rx, inner.clone(), initial));

        Ok(Controller { inner })
    }

    /// The name this controller authenticated as.
    pub fn name(&self) -> &str {
        &self.inner.name
    }

    /// Call a module action and await its response. The module must be running and this controller
    /// subscribed to it (use [`Controller::ensure`] or [`Controller::subscribe_module`] first);
    /// otherwise the daemon returns `MODULE_NOT_RUNNING` / `MODULE_NOT_SUBSCRIBED`.
    pub async fn call(&self, module: &str, action: &str, params: Value) -> Result<Value, DaemonError> {
        let payload = with_action(action, params);
        self.request(MT::Command, Some(module), payload).await
    }

    /// Subscribe (control plane) to a module — required before calling it or wiring it into a
    /// stream, and enrolls this controller for the module's crash notifications.
    pub async fn subscribe_module(&self, module: &str) -> Result<(), DaemonError> {
        self.system("subscribe", json!({ "module": module })).await?;
        // Remember it so a reconnect can restore the subscription.
        self.inner.subscribed_modules.lock().unwrap().insert(module.to_string());
        Ok(())
    }

    /// Start a module. `path`/`module_type` may be omitted for a module already registered in the
    /// daemon config. `MODULE_ALREADY_RUNNING` is treated as success.
    pub async fn module_start(&self, name: &str, path: Option<&str>, module_type: Option<&str>) -> Result<(), DaemonError> {
        let mut params = Map::new();
        params.insert("name".into(), json!(name));
        if let Some(p) = path {
            params.insert("path".into(), json!(p));
        }
        if let Some(t) = module_type {
            params.insert("type".into(), json!(t));
        }
        match self.system("module.start", Value::Object(params)).await {
            Ok(_) => Ok(()),
            Err(e) if e.is_code("MODULE_ALREADY_RUNNING") => Ok(()),
            Err(e) => Err(e),
        }
    }

    /// Stop a module.
    pub async fn module_stop(&self, name: &str) -> Result<(), DaemonError> {
        self.system("module.stop", json!({ "name": name })).await?;
        // No longer interested — don't resurrect this subscription on a reconnect.
        self.inner.subscribed_modules.lock().unwrap().remove(name);
        Ok(())
    }

    /// Fold subscribe → start → await-running into one call so a subsequent [`Controller::call`] or
    /// [`Controller::stream`] is guaranteed to find the module ready (DESIGN.md §7.3).
    pub async fn ensure(&self, module: &str, path: Option<&str>) -> Result<(), DaemonError> {
        // Start first: `module.start` creates the module record that `subscribe` requires
        // (subscribing a never-started, unregistered module returns MODULE_NOT_FOUND).
        self.module_start(module, path, None).await?;
        self.subscribe_module(module).await?;
        self.await_running(module).await
    }

    /// Poll `status.query` until the module reports `running` (or a timeout elapses).
    async fn await_running(&self, module: &str) -> Result<(), DaemonError> {
        let deadline = tokio::time::Instant::now() + ENSURE_TIMEOUT;
        loop {
            if self.module_is_running(module).await? {
                return Ok(());
            }
            if tokio::time::Instant::now() >= deadline {
                return Err(DaemonError::Timeout(ENSURE_TIMEOUT));
            }
            tokio::time::sleep(ENSURE_POLL_INTERVAL).await;
        }
    }

    async fn module_is_running(&self, module: &str) -> Result<bool, DaemonError> {
        let status = self.status().await?;
        let running = status
            .get("modules")
            .and_then(Value::as_array)
            .is_some_and(|mods| {
                mods.iter().any(|m| {
                    m.get("name").and_then(Value::as_str) == Some(module) && m.get("status").and_then(Value::as_str) == Some("running")
                })
            });
        Ok(running)
    }

    /// Wire a 1:1 stream from `producer` to `consumer` (both must be running and subscribed). The
    /// daemon brokers an anonymous pipe and leaves the data path; returns the `stream_id`.
    pub async fn stream(&self, producer: &str, consumer: &str) -> Result<String, DaemonError> {
        let resp = self.system("stream.open", json!({ "producer": producer, "consumer": consumer })).await?;
        resp.get("stream_id")
            .and_then(Value::as_str)
            .map(str::to_string)
            .ok_or_else(|| DaemonError::Transport("stream.open response missing stream_id".into()))
    }

    /// Tear down a stream by id.
    pub async fn stream_close(&self, stream_id: &str) -> Result<(), DaemonError> {
        self.system("stream.close", json!({ "stream_id": stream_id })).await.map(|_| ())
    }

    /// Subscribe to a bus topic pattern; returns an async [`Subscription`] of matching events.
    pub async fn subscribe(&self, pattern: &str) -> Result<Subscription, DaemonError> {
        let (tx, rx) = mpsc::channel::<Event>(256);
        self.inner.subscriptions.lock().unwrap().push((pattern.to_string(), tx));
        self.system("bus.subscribe", json!({ "topic": pattern })).await?;
        Ok(Subscription { pattern: pattern.to_string(), rx })
    }

    /// Query the daemon's status snapshot.
    pub async fn status(&self) -> Result<Value, DaemonError> {
        self.system("status.query", json!({})).await
    }

    /// Request the daemon shut down.
    pub async fn shutdown(&self) -> Result<(), DaemonError> {
        self.system("daemon.shutdown", json!({})).await.map(|_| ())
    }

    /// Close this controller's connection to the daemon. Both socket halves drop, so the daemon
    /// runs its disconnect cleanup — dropping this controller's subscriptions and tearing down every
    /// stream it opened. In-flight requests fail with [`DaemonError::ConnectionClosed`]. Idempotent;
    /// further calls return `ConnectionClosed`.
    pub fn disconnect(&self) {
        if self.inner.closed.swap(true, Ordering::AcqRel) {
            return;
        }
        let _ = self.inner.close_tx.send(true);
    }

    /// Send a system action to the daemon and await its response.
    async fn system(&self, action: &str, params: Value) -> Result<Value, DaemonError> {
        self.request(MT::System, Some("daemon"), with_action(action, params)).await
    }

    /// Core request path: assign an id, register a oneshot, hand the envelope to the writer, await.
    async fn request(&self, msg_type: MessageType, to: Option<&str>, payload: Value) -> Result<Value, DaemonError> {
        if self.inner.closed.load(Ordering::Acquire) {
            return Err(DaemonError::ConnectionClosed);
        }
        let id = Uuid::new_v4().to_string();
        let env = Envelope {
            v: 1,
            msg_type,
            from: self.inner.name.clone(),
            to: to.map(str::to_string),
            id: Some(id.clone()),
            topic: None,
            error: None,
            payload: Some(payload),
        };

        let (reply_tx, reply_rx) = oneshot::channel();
        self.inner.pending.lock().unwrap().insert(id.clone(), reply_tx);

        if self.inner.writer_tx.send(env.serialize_line()).await.is_err() {
            self.inner.pending.lock().unwrap().remove(&id);
            return Err(DaemonError::ConnectionClosed);
        }

        match tokio::time::timeout(self.inner.timeout, reply_rx).await {
            Ok(Ok(result)) => result,
            Ok(Err(_)) => Err(DaemonError::ConnectionClosed), // reply sender dropped (reader ended)
            Err(_) => {
                self.inner.pending.lock().unwrap().remove(&id);
                Err(DaemonError::Timeout(self.inner.timeout))
            }
        }
    }
}

/// Merge `action` into an object payload (the daemon splits it back out; base spec §6.4).
fn with_action(action: &str, params: Value) -> Value {
    let mut obj = match params {
        Value::Object(m) => m,
        Value::Null => Map::new(),
        other => {
            let mut m = Map::new();
            m.insert("value".into(), other);
            m
        }
    };
    obj.insert("action".into(), json!(action));
    Value::Object(obj)
}

/// How a session ended, deciding whether the supervisor reconnects.
enum SessionEnd {
    /// The user called [`Controller::disconnect`] (or dropped the last handle) — do not reconnect.
    UserClosed,
    /// The connection dropped unexpectedly — reconnect if the policy allows.
    Dropped,
}

/// Owns the connection lifecycle for one [`Controller`]: runs a session, and on an unexpected drop
/// reconnects (re-auth + restore subscriptions) per the [`ReconnectPolicy`]. Replaces the old
/// separate writer/reader tasks so the underlying socket can be swapped while `writer_tx` stays put.
async fn supervisor(
    addr: String,
    auth: Auth,
    policy: ReconnectPolicy,
    mut writer_rx: mpsc::Receiver<String>,
    mut close_rx: watch::Receiver<bool>,
    inner: Arc<Inner>,
    initial: (LineReader, OwnedWriteHalf),
) {
    let mut current = Some(initial);
    loop {
        let (lines, write_half) = match current.take() {
            Some(conn) => conn,
            None => match reconnect(&addr, &auth, &policy, &inner, &mut close_rx).await {
                Some(conn) => conn,
                None => break, // exhausted retries or the user disconnected while we backed off
            },
        };

        match run_session(lines, write_half, &mut writer_rx, &mut close_rx, &inner).await {
            SessionEnd::UserClosed => break,
            SessionEnd::Dropped => {
                // The daemon lost this connection's state; fail in-flight calls so they can retry.
                fail_in_flight(&inner);
                if !policy.enabled {
                    break;
                }
                tracing::warn!("controller: connection dropped; reconnecting");
                // `current` stays `None`, so the next iteration reconnects.
            }
        }
    }
    finalize_closed(&inner);
}

/// Re-dial the daemon with exponential backoff until success, retries are exhausted, or the user
/// disconnects. On success the subscriptions are restored and the fresh connection is returned.
async fn reconnect(
    addr: &str,
    auth: &Auth,
    policy: &ReconnectPolicy,
    inner: &Arc<Inner>,
    close_rx: &mut watch::Receiver<bool>,
) -> Option<(LineReader, OwnedWriteHalf)> {
    let mut backoff = policy.initial_backoff;
    let mut attempt = 0u32;
    loop {
        attempt += 1;
        let result = tokio::select! {
            _ = close_rx.changed() => return None, // disconnect() during a connect attempt
            r = establish(addr, auth) => r,
        };
        match result {
            Ok(conn) => {
                restore_subscriptions(inner);
                tracing::info!(attempt, "controller: reconnected");
                return Some(conn);
            }
            Err(e) => {
                tracing::warn!(attempt, "controller: reconnect failed: {e}");
                if policy.max_retries.is_some_and(|max| attempt >= max) {
                    tracing::error!(attempt, "controller: reconnect exhausted");
                    return None;
                }
                tokio::select! {
                    _ = close_rx.changed() => return None, // disconnect() during backoff
                    _ = tokio::time::sleep(backoff) => {}
                }
                backoff = (backoff * 2).min(policy.max_backoff);
            }
        }
    }
}

/// Drive one connection until it ends. A single `select!` serializes writes (from `writer_rx`) and
/// demuxes reads, and yields promptly on a `disconnect()` so the socket halves drop.
async fn run_session(
    mut lines: LineReader,
    mut write_half: OwnedWriteHalf,
    writer_rx: &mut mpsc::Receiver<String>,
    close_rx: &mut watch::Receiver<bool>,
    inner: &Arc<Inner>,
) -> SessionEnd {
    loop {
        tokio::select! {
            biased;
            _ = close_rx.changed() => return SessionEnd::UserClosed,
            maybe = writer_rx.recv() => match maybe {
                Some(line) => {
                    if write_half.write_all(line.as_bytes()).await.is_err() || write_half.flush().await.is_err() {
                        return SessionEnd::Dropped;
                    }
                }
                None => return SessionEnd::UserClosed, // every handle (and thus writer_tx) was dropped
            },
            res = lines.next_line() => match res {
                Ok(Some(line)) if !line.trim().is_empty() => dispatch_line(line.as_str(), inner),
                Ok(Some(_)) => {}
                Ok(None) | Err(_) => return SessionEnd::Dropped,
            },
        }
    }
}

/// Connect a fresh socket and run the auth handshake inline (the session loop isn't running yet, so
/// [`Controller::request`] can't be used). Returns the line reader — preserving any bytes already
/// buffered past the auth response — and the write half.
async fn establish(addr: &str, auth: &Auth) -> Result<(LineReader, OwnedWriteHalf), DaemonError> {
    let stream = TcpStream::connect(addr).await.map_err(|e| DaemonError::Transport(e.to_string()))?;
    let (read_half, mut write_half) = stream.into_split();

    let id = Uuid::new_v4().to_string();
    let mut payload = Map::new();
    payload.insert("action".into(), json!("auth"));
    payload.insert("name".into(), json!(auth.name));
    if let Some(token) = &auth.token {
        payload.insert("token".into(), json!(token));
    }
    let env = build_system_envelope(&auth.name, id.clone(), Value::Object(payload));
    write_half.write_all(env.serialize_line().as_bytes()).await.map_err(|e| DaemonError::Transport(e.to_string()))?;
    write_half.flush().await.map_err(|e| DaemonError::Transport(e.to_string()))?;

    let mut lines = BufReader::new(read_half).lines();
    loop {
        match lines.next_line().await {
            Ok(Some(line)) if line.trim().is_empty() => continue,
            Ok(Some(line)) => {
                let resp: Envelope = serde_json::from_str(&line).map_err(|e| DaemonError::Transport(format!("bad auth response: {e}")))?;
                if resp.id.as_deref() != Some(id.as_str()) {
                    continue; // ignore anything that isn't our auth reply
                }
                return match resp.error {
                    Some(err) => Err(DaemonError::Daemon { code: err.code, message: err.message }),
                    None => Ok((lines, write_half)),
                };
            }
            Ok(None) => return Err(DaemonError::ConnectionClosed),
            Err(e) => return Err(DaemonError::Transport(e.to_string())),
        }
    }
}

/// Re-issue this controller's bus and module subscriptions on a freshly reconnected socket. Fired
/// into `writer_tx` (best-effort, id-less to callers) so the daemon re-registers them; the responses
/// are acks we don't await. Dead subscriptions (dropped receivers) are skipped.
fn restore_subscriptions(inner: &Arc<Inner>) {
    let patterns: Vec<String> = inner
        .subscriptions
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, tx)| !tx.is_closed())
        .map(|(pattern, _)| pattern.clone())
        .collect();
    for pattern in patterns {
        fire_system(inner, "bus.subscribe", json!({ "topic": pattern }));
    }

    let modules: Vec<String> = inner.subscribed_modules.lock().unwrap().iter().cloned().collect();
    for module in modules {
        fire_system(inner, "subscribe", json!({ "module": module }));
    }
}

/// Queue a system action with no pending correlation (fire-and-forget) onto the writer.
fn fire_system(inner: &Arc<Inner>, action: &str, params: Value) {
    let env = build_system_envelope(&inner.name, Uuid::new_v4().to_string(), with_action(action, params));
    let _ = inner.writer_tx.try_send(env.serialize_line());
}

fn build_system_envelope(name: &str, id: String, payload: Value) -> Envelope {
    Envelope {
        v: 1,
        msg_type: MT::System,
        from: name.to_string(),
        to: Some("daemon".to_string()),
        id: Some(id),
        topic: None,
        error: None,
        payload: Some(payload),
    }
}

/// Fail every in-flight request so awaiters unblock (their responses died with the socket).
fn fail_in_flight(inner: &Arc<Inner>) {
    let drained: Vec<_> = inner.pending.lock().unwrap().drain().collect();
    for (_, tx) in drained {
        let _ = tx.send(Err(DaemonError::ConnectionClosed));
    }
}

/// Permanently close the controller: no further reconnects, in-flight calls fail, streams cleared.
fn finalize_closed(inner: &Arc<Inner>) {
    inner.closed.store(true, Ordering::Release);
    fail_in_flight(inner);
    inner.subscriptions.lock().unwrap().clear();
}

fn dispatch_line(line: &str, inner: &Arc<Inner>) {
    let env: Envelope = match serde_json::from_str(line) {
        Ok(e) => e,
        Err(e) => {
            tracing::warn!("controller: failed to parse envelope: {e}");
            return;
        }
    };

    match env.msg_type {
        MessageType::Response => {
            let result = match env.error {
                Some(e) => Err(DaemonError::Daemon { code: e.code, message: e.message }),
                None => Ok(env.payload.unwrap_or(Value::Null)),
            };
            match env.id {
                // Correlated response → resolve the pending future.
                Some(id) => {
                    if let Some(tx) = inner.pending.lock().unwrap().remove(&id) {
                        let _ = tx.send(result);
                    }
                }
                // Unsolicited notice (crash / shutdown, base spec §14.2) — no pending call.
                None => {
                    if let Err(DaemonError::Daemon { code, message }) = &result {
                        tracing::warn!("controller: daemon notice [{code}]: {message}");
                    }
                }
            }
        }
        MessageType::Event => {
            let topic = env.topic.unwrap_or_default();
            let payload = env.payload.unwrap_or(Value::Null);
            let subs = inner.subscriptions.lock().unwrap();
            for (pattern, tx) in subs.iter() {
                if topic::matches(pattern, &topic) {
                    let _ = tx.try_send(Event { topic: topic.clone(), payload: payload.clone() });
                }
            }
        }
        // A controller never receives system/command messages from the daemon.
        MessageType::System | MessageType::Command => {
            tracing::warn!("controller: unexpected {:?} message from daemon", env.msg_type);
        }
    }
}
