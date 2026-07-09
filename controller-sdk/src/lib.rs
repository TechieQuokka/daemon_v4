//! Controller SDK (DESIGN.md §7) — the abstraction V3 never had.
//!
//! A [`Controller`] is a cheap `Clone` handle over one multiplexed TCP connection to the daemon.
//! Internally it runs the symmetric twin of the Module SDK engine: a **writer task** (mpsc → TCP,
//! serializing concurrent calls) and a **reader task** (TCP → demux by envelope type) backed by a
//! **pending map** `HashMap<id, oneshot>`. `call()` generates an id, registers a oneshot, hands the
//! envelope to the writer, and awaits — id-matching is completely hidden. Events are delivered as
//! async streams via [`Subscription`].

pub mod error;

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{Map, Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio::net::tcp::OwnedWriteHalf;
use tokio::sync::{mpsc, oneshot, watch};
use uuid::Uuid;

use wire::proto_a::{Envelope, MessageType, MessageType as MT};
use wire::topic;

pub use error::DaemonError;

const DEFAULT_TIMEOUT: Duration = Duration::from_secs(30);
const ENSURE_POLL_INTERVAL: Duration = Duration::from_millis(50);
const ENSURE_TIMEOUT: Duration = Duration::from_secs(35);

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
    closed: AtomicBool,
    /// Broadcasts a shutdown request to the reader and writer tasks so both socket halves drop and
    /// the daemon observes a clean disconnect. See [`Controller::disconnect`].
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
    /// Connect, run the auth handshake, and return a ready handle. The handshake is hidden: on
    /// success the controller is authenticated; on failure the daemon disconnects and this returns
    /// the `AUTH_FAILED` error.
    pub async fn connect(addr: &str, auth: Auth) -> Result<Self, DaemonError> {
        let stream = TcpStream::connect(addr).await.map_err(|e| DaemonError::Transport(e.to_string()))?;
        let (read_half, write_half) = stream.into_split();

        let (writer_tx, writer_rx) = mpsc::channel::<String>(256);
        let (close_tx, _) = watch::channel(false);
        let inner = Arc::new(Inner {
            name: auth.name.clone(),
            writer_tx,
            pending: Mutex::new(HashMap::new()),
            subscriptions: Mutex::new(Vec::new()),
            closed: AtomicBool::new(false),
            close_tx,
            timeout: DEFAULT_TIMEOUT,
        });

        // `subscribe()` marks the current value as seen, so `changed()` only fires on a real
        // disconnect request — never spuriously on the initial `false`.
        tokio::spawn(writer_task(writer_rx, write_half, inner.close_tx.subscribe()));
        tokio::spawn(reader_task(read_half, inner.clone(), inner.close_tx.subscribe()));

        let ctrl = Controller { inner };
        ctrl.authenticate(auth).await?;
        Ok(ctrl)
    }

    /// The name this controller authenticated as.
    pub fn name(&self) -> &str {
        &self.inner.name
    }

    async fn authenticate(&self, auth: Auth) -> Result<(), DaemonError> {
        let mut payload = Map::new();
        payload.insert("action".into(), json!("auth"));
        payload.insert("name".into(), json!(auth.name));
        if let Some(token) = auth.token {
            payload.insert("token".into(), json!(token));
        }
        self.request(MT::System, Some("daemon"), Value::Object(payload)).await.map(|_| ())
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
        self.system("subscribe", json!({ "module": module })).await.map(|_| ())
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
        self.system("module.stop", json!({ "name": name })).await.map(|_| ())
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

async fn writer_task(mut rx: mpsc::Receiver<String>, mut write_half: OwnedWriteHalf, mut close_rx: watch::Receiver<bool>) {
    loop {
        tokio::select! {
            maybe = rx.recv() => {
                let Some(line) = maybe else { break };
                if write_half.write_all(line.as_bytes()).await.is_err() || write_half.flush().await.is_err() {
                    break;
                }
            }
            // A `disconnect()` request: stop writing so the write half drops.
            _ = close_rx.changed() => break,
        }
    }
}

async fn reader_task(read_half: tokio::net::tcp::OwnedReadHalf, inner: Arc<Inner>, mut close_rx: watch::Receiver<bool>) {
    let mut lines = BufReader::new(read_half).lines();
    loop {
        tokio::select! {
            res = lines.next_line() => match res {
                Ok(Some(line)) if !line.trim().is_empty() => dispatch_line(&line, &inner),
                Ok(Some(_)) => continue,
                Ok(None) | Err(_) => break,
            },
            // A `disconnect()` request: stop reading so the read half drops and the socket closes.
            _ = close_rx.changed() => break,
        }
    }

    // Connection closed: fail every in-flight request so awaiters unblock.
    inner.closed.store(true, Ordering::Release);
    let drained: Vec<_> = inner.pending.lock().unwrap().drain().collect();
    for (_, tx) in drained {
        let _ = tx.send(Err(DaemonError::ConnectionClosed));
    }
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
