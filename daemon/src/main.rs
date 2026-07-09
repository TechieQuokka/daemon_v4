//! Daemon V4 binary entry point (base spec §7). Re-derived from V3.
//!
//! Start: core init (channels, actors, bus) + TCP listener. Shutdown: the 6-phase sequence,
//! every actor await wrapped in a timeout so a stuck actor can't hang the process.

use daemon::actor::{self, Handles};
use daemon::channel::{self, ChannelMessage};
use daemon::config;
use daemon::error::ErrorCode;
use daemon::module::ModuleStatus;
use daemon::module::state_machine::Transition;
use daemon::platform::linux::LinuxPlatform;
use daemon::protocol::proto_a::Envelope;
use daemon::protocol::proto_b::DaemonCmd;
use daemon::tcp;
use daemon::types::ModuleType;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::{Semaphore, broadcast, mpsc};
use tracing_subscriber::EnvFilter;

const DEFAULT_CONFIG_PATH: &str = "daemon.toml";
const SHUTDOWN_ACTOR_TIMEOUT: Duration = Duration::from_secs(5);

#[tokio::main]
async fn main() {
    let args: Vec<String> = std::env::args().collect();
    if args.iter().any(|a| a == "--help" || a == "-h") {
        println!("Usage: daemon [--config <PATH>]");
        println!();
        println!("Options:");
        println!("  --config <PATH>   Path to the TOML config file (default: {DEFAULT_CONFIG_PATH})");
        println!("  --help, -h        Print this help message");
        return;
    }

    let config_path = args
        .iter()
        .position(|a| a == "--config")
        .and_then(|i| args.get(i + 1))
        .map_or(DEFAULT_CONFIG_PATH, String::as_str);

    let config = match config::load(config_path) {
        Ok(c) => Arc::new(c),
        Err(e) => {
            eprintln!("failed to load config: {e}");
            std::process::exit(1);
        }
    };

    // Structured JSON logs to stderr (§13.2).
    tracing_subscriber::fmt()
        .json()
        .with_writer(std::io::stderr)
        .with_env_filter(EnvFilter::new(&config.infrastructure.log_level))
        .init();
    tracing::info!("daemon starting");

    // Phase 1: core init — channel queues, actors, bus.
    let (ch0_tx, ch0_rx) = mpsc::channel::<ChannelMessage>(config.channels.channel_0_capacity);
    let (ch1_tx, ch1_rx) = mpsc::channel::<ChannelMessage>(config.channels.channel_1_capacity);
    let (ch2_tx, ch2_rx) = mpsc::channel::<ChannelMessage>(config.channels.channel_2_capacity);
    let (shutdown_tx, _) = broadcast::channel::<()>(4);

    let actors = actor::spawn_actors(&config);
    // Seed the module registry from config (metadata only — no spawn, §7.1).
    actors.modules.seed_from_config(config.modules.clone()).await;

    let handles = Handles {
        config: config.clone(),
        modules: actors.modules,
        controllers: actors.controllers,
        id_map: actors.id_map,
        bus: actors.bus,
        shm: actors.shm,
        streams: actors.streams,
        platform: Arc::new(LinuxPlatform),
        shutting_down: Arc::new(AtomicBool::new(false)),
        shutdown_tx: shutdown_tx.clone(),
        ch0_tx: ch0_tx.clone(),
        ch1_tx: ch1_tx.clone(),
        ch2_tx: ch2_tx.clone(),
        started_at: Instant::now(),
    };

    // Three independent channel tasks (§3.3).
    tokio::spawn(channel::ch0::ch0_task(ch0_rx, handles.clone()));
    tokio::spawn(channel::ch1::ch1_task(ch1_rx, handles.clone()));
    tokio::spawn(channel::ch2::ch2_task(ch2_rx, handles.clone()));

    spawn_heartbeat(handles.clone());

    // Phase 2: TCP listener — blocks until shutdown.
    let semaphore = Arc::new(Semaphore::new(config.infrastructure.max_connections));
    if let Err(e) = tcp::run_tcp_listener(handles.clone(), semaphore).await {
        tracing::error!("TCP listener error: {e}");
    }

    tracing::info!("shutdown sequence starting");
    run_shutdown(&handles).await;
    tracing::info!("daemon stopped");
}

fn spawn_heartbeat(handles: Handles) {
    let interval_secs = handles.config.infrastructure.heartbeat_interval;
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(interval_secs));
        loop {
            interval.tick().await;
            if handles.shutting_down.load(Ordering::Relaxed) {
                break;
            }
            let _ = handles.ch0_tx.send(ChannelMessage::HeartbeatTick).await;
        }
    });
}

/// Await a future with the shutdown actor timeout; returns None (and warns) on timeout.
async fn with_timeout<T>(fut: impl Future<Output = T>, label: &str) -> Option<T> {
    match tokio::time::timeout(SHUTDOWN_ACTOR_TIMEOUT, fut).await {
        Ok(v) => Some(v),
        Err(_) => {
            tracing::warn!("shutdown: {label} timed out");
            None
        }
    }
}

/// The 6-phase shutdown sequence (§7.3).
async fn run_shutdown(handles: &Handles) {
    handles.shutting_down.store(true, Ordering::Relaxed);
    let graceful = handles.config.infrastructure.shutdown_timeout;

    // Phase 1: notify all controllers.
    let controller_ids = with_timeout(handles.controllers.all_ids(), "all_ids").await.unwrap_or_default();
    for id in &controller_ids {
        if let Some(Some(tx)) = with_timeout(handles.controllers.get_tcp_tx(id), "get_tcp_tx").await {
            let notice = Envelope::error_response(id.clone(), None, &ErrorCode::DaemonShuttingDown.to_string(), "daemon is shutting down");
            let _ = tx.try_send(notice.serialize_line());
        }
    }
    tracing::info!("shutdown phase 1: controllers notified");

    // Phase 2: drain in-flight within the graceful window.
    tokio::time::sleep(Duration::from_secs(graceful.min(10))).await;
    tracing::info!("shutdown phase 2: drain complete");

    // Phase 3: disconnect controllers.
    for id in &controller_ids {
        with_timeout(handles.controllers.remove(id), "remove controller").await;
    }
    tracing::info!("shutdown phase 3: controllers disconnected");

    // Phase 4: close all shared memory + streams (data-plane resources).
    with_timeout(handles.shm.close_all(), "shm close_all").await;
    with_timeout(handles.streams.close_all(), "streams close_all").await;
    tracing::info!("shutdown phase 4: shm + streams closed");

    // Phase 5: stop modules — demand first, then persistent (§7.3).
    stop_modules(handles).await;
    tracing::info!("shutdown phase 5: modules stopped");

    tracing::info!("shutdown phase 6: complete");
}

async fn stop_modules(handles: &Handles) {
    let names = with_timeout(handles.modules.all_names(), "all_names").await.unwrap_or_default();

    let mut demand = Vec::new();
    let mut persistent = Vec::new();
    for name in &names {
        if let Some(Some(rec)) = with_timeout(handles.modules.get_record(name), "get_record").await {
            if rec.module_type == ModuleType::Demand {
                demand.push(name.clone());
            } else {
                persistent.push(name.clone());
            }
        }
    }

    // Graceful shutdown, demand before persistent.
    for name in demand.iter().chain(persistent.iter()) {
        if let Some(Some(rec)) = with_timeout(handles.modules.get_record(name), "get_record").await
            && matches!(rec.status, ModuleStatus::Running | ModuleStatus::Starting)
            && let Some(tx) = rec.stdin_tx
        {
            let _ = tx.try_send(DaemonCmd::Shutdown { force: false, timeout: 5 }.serialize_line());
        }
    }

    tokio::time::sleep(Duration::from_secs(5)).await;

    // Force-kill anything still alive.
    for name in demand.iter().chain(persistent.iter()) {
        if let Some(Some(rec)) = with_timeout(handles.modules.get_record(name), "get_record").await
            && matches!(rec.status, ModuleStatus::Running | ModuleStatus::Starting | ModuleStatus::Stopping)
        {
            if let Some(pid) = rec.pid {
                handles.platform.kill_process(pid);
            }
            with_timeout(
                handles.modules.apply_transition(name, Transition::Crash { message: "daemon shutdown".to_string(), exit_code: None }),
                "apply_transition crash",
            )
            .await;
        }
    }
}
