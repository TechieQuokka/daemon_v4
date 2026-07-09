//! Module SDK (DESIGN.md §8) — the symmetric twin of the Controller SDK.
//!
//! A module author registers async handlers via [`ModuleBuilder`] and calls [`ModuleBuilder::run`].
//! The SDK owns a stdin reader task and a stdout writer task, speaks Protocol B (from the shared
//! `wire` crate, so it can never drift from the daemon), and turns the raw pipe ceremony —
//! init/ack, shm mmap, stream fd open — into ergonomic callbacks.

pub mod shm;
pub mod stream;

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};

use serde_json::Value;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::sync::{mpsc, oneshot};

use wire::proto_b::{DaemonCmd, ModuleMsg};
use wire::topic;

pub use shm::{ShmBuffer, ShmReadBuffer};
pub use stream::{StreamEndpoint, StreamReader, StreamWriter};
pub use wire::proto_b::LogLevel;

// ---------------------------------------------------------------------------
// ModuleContext — the async API handed to every handler
// ---------------------------------------------------------------------------

/// Resolved shm reply handed back to an awaiting `shm_create`/`shm_open` caller: `(key, handle)` on
/// success, or the daemon's error text.
type ShmReply = Result<(String, String), String>;
/// Correlation map from a request id to the caller awaiting the daemon's shm reply. Mirrors the
/// Controller SDK's pending-oneshot map (id-correlation is the symmetric pattern across both SDKs).
type ShmPending = Arc<Mutex<HashMap<String, oneshot::Sender<ShmReply>>>>;

/// Cloneable, thread-safe handle a handler uses to talk back to the daemon. Every write is funneled
/// through an internal channel to the single stdout writer task, so output never interleaves.
#[derive(Clone)]
pub struct ModuleContext {
    pub name: String,
    out_tx: mpsc::Sender<String>,
    shm_pending: ShmPending,
}

impl ModuleContext {
    pub async fn respond(&self, id: &str, data: Value) {
        self.write(&ModuleMsg::Response { id: id.to_string(), data: Some(data) }).await;
    }

    pub async fn error(&self, id: &str, code: &str, message: &str) {
        self.write(&ModuleMsg::Error { id: id.to_string(), code: code.to_string(), message: message.to_string() }).await;
    }

    pub async fn publish(&self, topic: &str, metadata: Option<Value>) {
        self.write(&ModuleMsg::Publish { topic: topic.to_string(), metadata }).await;
    }

    /// Subscribe to a bus topic pattern. Convention (base spec §9.7): call from `on_init` so
    /// subscriptions are re-established on restart.
    pub async fn bus_subscribe(&self, pattern: &str) {
        self.write(&ModuleMsg::SubscribeRequest { topic: pattern.to_string() }).await;
    }

    pub async fn bus_unsubscribe(&self, pattern: &str) {
        self.write(&ModuleMsg::UnsubscribeRequest { topic: pattern.to_string() }).await;
    }

    /// Create a shared-memory segment and await the daemon's reply, yielding a writable buffer
    /// mapped and ready. The returned [`ShmBuffer`] carries its `key()` so the handler can put it in
    /// its command response for the Controller to relay to the consumer (DESIGN.md §4, §8). The fd is
    /// auto-unmapped and closed on drop. Returns the daemon's error text on failure so `?` composes
    /// with a handler's `Result<Value, String>`.
    pub async fn shm_create(&self, size: u64) -> Result<ShmBuffer, String> {
        let (key, handle) = self.shm_request(ModuleMsg::ShmCreate { id: String::new(), size }).await?;
        shm::open_rw(&handle, key)
    }

    /// Open an existing shared-memory segment by key and await the daemon's reply, yielding a
    /// read-only buffer. Auto-closed on drop. Error text on failure (unknown/released key).
    pub async fn shm_open(&self, key: &str) -> Result<ShmReadBuffer, String> {
        let (key, handle) = self.shm_request(ModuleMsg::ShmOpen { id: String::new(), key: key.to_string() }).await?;
        shm::open_ro(&handle, key)
    }

    /// Release a shared-memory segment. Fire-and-forget — the daemon sends no reply.
    pub async fn shm_release(&self, key: &str) {
        self.write(&ModuleMsg::ShmRelease { key: key.to_string() }).await;
    }

    /// Register a oneshot under a fresh id, stamp that id into the request, send it, and await the
    /// daemon's `(key, handle)` reply. Shared by `shm_create` and `shm_open`.
    async fn shm_request(&self, mut msg: ModuleMsg) -> ShmReply {
        let id = uuid::Uuid::new_v4().to_string();
        match &mut msg {
            ModuleMsg::ShmCreate { id: slot, .. } | ModuleMsg::ShmOpen { id: slot, .. } => *slot = id.clone(),
            _ => return Err("shm_request: unexpected message type".to_string()),
        }
        let (tx, rx) = oneshot::channel();
        self.shm_pending.lock().unwrap().insert(id, tx);
        self.write(&msg).await;
        match rx.await {
            Ok(reply) => reply,
            Err(_) => Err("shm: daemon closed before reply".to_string()),
        }
    }

    pub async fn log(&self, level: LogLevel, message: &str) {
        self.write(&ModuleMsg::Log { level, message: message.to_string() }).await;
    }

    async fn write(&self, msg: &ModuleMsg) {
        let _ = self.out_tx.send(msg.serialize_line()).await;
    }
}

// ---------------------------------------------------------------------------
// Handler types — async closures boxed into futures
// ---------------------------------------------------------------------------

type BoxFuture = Pin<Box<dyn Future<Output = ()> + Send>>;

type InitHandler = Box<dyn Fn(Arc<ModuleContext>, Value) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send>> + Send + Sync>;
type CommandHandler = Box<dyn Fn(Arc<ModuleContext>, String, Value) -> Pin<Box<dyn Future<Output = Result<Value, String>> + Send>> + Send + Sync>;
type EventHandler = Box<dyn Fn(Arc<ModuleContext>, String, Value) -> BoxFuture + Send + Sync>;
type ShutdownHandler = Box<dyn Fn(Arc<ModuleContext>) -> BoxFuture + Send + Sync>;
type StreamHandler = Box<dyn Fn(Arc<ModuleContext>, String, StreamEndpoint) -> BoxFuture + Send + Sync>;

// ---------------------------------------------------------------------------
// ModuleBuilder — builder + async run()
// ---------------------------------------------------------------------------

#[derive(Default)]
pub struct ModuleBuilder {
    name: String,
    on_init: Option<InitHandler>,
    on_shutdown: Option<ShutdownHandler>,
    command_handlers: HashMap<String, Arc<CommandHandler>>,
    event_handlers: Vec<(String, Arc<EventHandler>)>,
    on_stream: Option<Arc<StreamHandler>>,
}

impl ModuleBuilder {
    pub fn new(name: &str) -> Self {
        Self { name: name.to_string(), ..Default::default() }
    }

    pub fn on_init<F, Fut>(mut self, f: F) -> Self
    where
        F: Fn(Arc<ModuleContext>, Value) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), String>> + Send + 'static,
    {
        self.on_init = Some(Box::new(move |ctx, val| Box::pin(f(ctx, val))));
        self
    }

    pub fn on_command<F, Fut>(mut self, action: &str, f: F) -> Self
    where
        F: Fn(Arc<ModuleContext>, String, Value) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Value, String>> + Send + 'static,
    {
        let handler: CommandHandler = Box::new(move |ctx, id, payload| Box::pin(f(ctx, id, payload)));
        self.command_handlers.insert(action.to_string(), Arc::new(handler));
        self
    }

    pub fn on_event<F, Fut>(mut self, pattern: &str, f: F) -> Self
    where
        F: Fn(Arc<ModuleContext>, String, Value) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        let handler: EventHandler = Box::new(move |ctx, topic, data| Box::pin(f(ctx, topic, data)));
        self.event_handlers.push((pattern.to_string(), Arc::new(handler)));
        self
    }

    pub fn on_shutdown<F, Fut>(mut self, f: F) -> Self
    where
        F: Fn(Arc<ModuleContext>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        self.on_shutdown = Some(Box::new(move |ctx| Box::pin(f(ctx))));
        self
    }

    /// Register the handler invoked when the daemon attaches a stream endpoint (DESIGN.md §6).
    /// The SDK opens the fd, acks the daemon, then hands the handler a directional [`StreamEndpoint`].
    pub fn on_stream<F, Fut>(mut self, f: F) -> Self
    where
        F: Fn(Arc<ModuleContext>, String, StreamEndpoint) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        let handler: StreamHandler = Box::new(move |ctx, stream_id, endpoint| Box::pin(f(ctx, stream_id, endpoint)));
        self.on_stream = Some(Arc::new(handler));
        self
    }

    /// Start the async message loop. Runs until the daemon sends `shutdown` or stdin closes.
    pub async fn run(self) -> ! {
        let (out_tx, mut out_rx) = mpsc::channel::<String>(256);
        let ctx = Arc::new(ModuleContext { name: self.name.clone(), out_tx, shm_pending: ShmPending::default() });

        // Stdout writer task — the single point through which all module output is serialized.
        tokio::spawn(async move {
            let mut stdout = tokio::io::stdout();
            while let Some(line) = out_rx.recv().await {
                if stdout.write_all(line.as_bytes()).await.is_err() {
                    break;
                }
                let _ = stdout.flush().await;
            }
        });

        let command_handlers = Arc::new(self.command_handlers);
        let event_handlers = Arc::new(self.event_handlers);
        let on_stream = self.on_stream;
        let on_shutdown: Option<Arc<ShutdownHandler>> = self.on_shutdown.map(Arc::new);

        let mut lines = BufReader::new(tokio::io::stdin()).lines();

        loop {
            let line = match lines.next_line().await {
                Ok(Some(l)) => l,
                // stdin closed (daemon gone): run on_shutdown, then exit (base spec §9.3/§9.5).
                Ok(None) | Err(_) => shutdown_and_exit(&on_shutdown, &ctx, 0).await,
            };
            if line.trim().is_empty() {
                continue;
            }

            let cmd: DaemonCmd = match serde_json::from_str(&line) {
                Ok(c) => c,
                Err(e) => {
                    ctx.log(LogLevel::Warn, &format!("failed to parse daemon cmd: {e}")).await;
                    continue;
                }
            };

            match cmd {
                DaemonCmd::Init { config, .. } => {
                    match &self.on_init {
                        Some(f) => match f(ctx.clone(), config).await {
                            Ok(()) => ctx.write(&ModuleMsg::InitComplete).await,
                            Err(e) => {
                                ctx.write(&ModuleMsg::Error { id: String::new(), code: "INIT_FAILED".to_string(), message: format!("init failed: {e}") }).await;
                                // Give the writer task a moment to flush before exit.
                                tokio::task::yield_now().await;
                                std::process::exit(1);
                            }
                        },
                        None => ctx.write(&ModuleMsg::InitComplete).await,
                    }
                }

                // Ack immediately, then run the matching handler in its own task (concurrency).
                DaemonCmd::Command { id, action, payload, .. } => {
                    ctx.write(&ModuleMsg::Ack { id: id.clone() }).await;
                    match command_handlers.get(&action) {
                        Some(handler) => {
                            let (handler, ctx, id) = (handler.clone(), ctx.clone(), id.clone());
                            tokio::spawn(async move {
                                match handler(ctx.clone(), id.clone(), payload).await {
                                    Ok(data) => ctx.write(&ModuleMsg::Response { id, data: Some(data) }).await,
                                    Err(msg) => ctx.write(&ModuleMsg::Error { id, code: "HANDLER_ERROR".to_string(), message: msg }).await,
                                }
                            });
                        }
                        None => ctx.write(&ModuleMsg::Error { id, code: "UNKNOWN_ACTION".to_string(), message: format!("unknown action: {action}") }).await,
                    }
                }

                // Run every matching event handler; a panicking handler warns but stays alive.
                DaemonCmd::Event { topic, data, .. } => {
                    for (pattern, handler) in event_handlers.iter() {
                        if topic::matches(pattern, &topic) {
                            let (handler, ctx, topic, data, pattern) = (handler.clone(), ctx.clone(), topic.clone(), data.clone(), pattern.clone());
                            tokio::spawn(async move {
                                let inner = tokio::spawn({
                                    let ctx = ctx.clone();
                                    async move { handler(ctx, topic, data).await }
                                });
                                if let Err(e) = inner.await
                                    && e.is_panic()
                                {
                                    ctx.log(LogLevel::Warn, &format!("event handler for '{pattern}' panicked")).await;
                                }
                            });
                        }
                    }
                }

                DaemonCmd::Heartbeat { .. } => {}

                // Resolve the awaiting `shm_create`/`shm_open` caller by correlation id. The caller
                // performs the mmap (it knows rw vs ro); the run loop just delivers (key, handle).
                DaemonCmd::ShmCreated { id, key, handle } | DaemonCmd::ShmFd { id, key, handle } => {
                    if let Some(tx) = ctx.shm_pending.lock().unwrap().remove(&id) {
                        let _ = tx.send(Ok((key, handle)));
                    }
                }

                DaemonCmd::ShmError { id, key, code, message } => {
                    let waiter = ctx.shm_pending.lock().unwrap().remove(&id);
                    match waiter {
                        Some(tx) => {
                            let _ = tx.send(Err(format!("{code}: {message}")));
                        }
                        None => ctx.log(LogLevel::Warn, &format!("shm error [key='{key}']: {code} - {message}")).await,
                    }
                }

                DaemonCmd::Shutdown { .. } => shutdown_and_exit(&on_shutdown, &ctx, 0).await,

                // Open the stream fd, ack the daemon (§6.2 step 3), then dispatch to on_stream.
                DaemonCmd::StreamAttach { stream_id, role, handle } => {
                    handle_stream_attach(&on_stream, &ctx, stream_id, role, &handle).await;
                }

                DaemonCmd::StreamClosed { stream_id, reason } => {
                    ctx.log(LogLevel::Info, &format!("stream '{stream_id}' closed: {reason}")).await;
                }
            }
        }
    }
}

/// Open the delivered endpoint, ack, and spawn the module's stream handler. If no handler is
/// registered the ack is still sent so the daemon isn't left waiting on a half-open stream.
async fn handle_stream_attach(on_stream: &Option<Arc<StreamHandler>>, ctx: &Arc<ModuleContext>, stream_id: String, role: wire::types::StreamRole, handle: &str) {
    use wire::types::StreamRole;
    let endpoint = match role {
        StreamRole::Producer => stream::open_writer(handle).map(StreamEndpoint::Producer),
        StreamRole::Consumer => stream::open_reader(handle).map(StreamEndpoint::Consumer),
    };
    match endpoint {
        Ok(endpoint) => {
            // Ack only after the fd is open, so the daemon closes its copies at the right time.
            ctx.write(&ModuleMsg::StreamAttached { stream_id: stream_id.clone() }).await;
            if let Some(f) = on_stream {
                let (f, ctx) = (f.clone(), ctx.clone());
                tokio::spawn(async move { f(ctx, stream_id, endpoint).await });
            }
        }
        Err(e) => ctx.log(LogLevel::Warn, &format!("stream_attach: failed to open '{handle}': {e}")).await,
    }
}

/// Run `on_shutdown` (ignoring panics per §9.5), then terminate the process.
async fn shutdown_and_exit(on_shutdown: &Option<Arc<ShutdownHandler>>, ctx: &Arc<ModuleContext>, code: i32) -> ! {
    if let Some(f) = on_shutdown.clone() {
        let ctx = ctx.clone();
        let _ = tokio::spawn(async move { f(ctx).await }).await;
    }
    std::process::exit(code);
}
