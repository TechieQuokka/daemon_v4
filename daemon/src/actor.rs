//! Actor layer (base spec §2.2 internal components). Re-derived from V3.
//!
//! Each registry is owned exclusively by an independent tokio task and accessed only through
//! an mpsc request channel — no `Arc<Mutex>`, no lock contention, no TOCTOU. `Handles` replaces
//! V2's `SharedState`.

pub mod bus_actor;
pub mod controller_actor;
pub mod mapping_actor;
pub mod module_actor;
pub mod shm_actor;
pub mod stream_actor;

use crate::bus::delivery;
use crate::channel::ChannelMessage;
use crate::config::Config;
use crate::platform::Platform;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use tokio::sync::{broadcast, mpsc};

pub use bus_actor::BusHandle;
pub use controller_actor::ControllerHandle;
pub use mapping_actor::MappingHandle;
pub use module_actor::ModuleHandle;
pub use shm_actor::ShmHandle;
pub use stream_actor::StreamHandle;

/// Shared handles to all actors and channels. Cloneable; no locks.
#[derive(Clone)]
pub struct Handles {
    pub config: Arc<Config>,
    pub modules: ModuleHandle,
    pub controllers: ControllerHandle,
    pub id_map: MappingHandle,
    pub bus: BusHandle,
    pub shm: ShmHandle,
    pub streams: StreamHandle,
    pub platform: Arc<dyn Platform>,
    pub shutting_down: Arc<AtomicBool>,
    pub shutdown_tx: broadcast::Sender<()>,
    pub ch0_tx: mpsc::Sender<ChannelMessage>,
    pub ch1_tx: mpsc::Sender<ChannelMessage>,
    pub ch2_tx: mpsc::Sender<ChannelMessage>,
    pub started_at: std::time::Instant,
}

/// The five actor handles produced by [`spawn_actors`].
pub struct ActorHandles {
    pub modules: ModuleHandle,
    pub controllers: ControllerHandle,
    pub id_map: MappingHandle,
    pub bus: BusHandle,
    pub shm: ShmHandle,
    pub streams: StreamHandle,
}

/// Spawn all actor tasks (plus the bus delivery task) and return their handles.
pub fn spawn_actors(config: &Config) -> ActorHandles {
    const ACTOR_CAPACITY: usize = 256;

    let (mod_tx, mod_rx) = mpsc::channel(ACTOR_CAPACITY);
    tokio::spawn(module_actor::run(mod_rx, config.sieve.module_capacity));
    let modules = ModuleHandle::new(mod_tx);

    let (ctrl_tx, ctrl_rx) = mpsc::channel(ACTOR_CAPACITY);
    tokio::spawn(controller_actor::run(ctrl_rx));
    let controllers = ControllerHandle::new(ctrl_tx);

    let (map_tx, map_rx) = mpsc::channel(ACTOR_CAPACITY);
    tokio::spawn(mapping_actor::run(map_rx));
    let id_map = MappingHandle::new(map_tx);

    // Bus actor + delivery task + cleanup channel (§8.4).
    let (bus_tx, bus_rx) = mpsc::channel(ACTOR_CAPACITY);
    let (delivery_tx, delivery_rx) = mpsc::channel(config.channels.channel_2_capacity);
    let (cleanup_tx, cleanup_rx) = mpsc::channel::<String>(64);
    tokio::spawn(bus_actor::run(bus_rx, delivery_tx, cleanup_rx, config.bus.queue_capacity));
    tokio::spawn(delivery::run(delivery_rx, cleanup_tx));
    let bus = BusHandle::new(bus_tx);

    let (shm_tx, shm_rx) = mpsc::channel(ACTOR_CAPACITY);
    tokio::spawn(shm_actor::run(shm_rx, config.sieve.shm_capacity));
    let shm = ShmHandle::new(shm_tx);

    let (stream_tx, stream_rx) = mpsc::channel(ACTOR_CAPACITY);
    tokio::spawn(stream_actor::run(stream_rx, config.streams.max_concurrent));
    let streams = StreamHandle::new(stream_tx);

    ActorHandles { modules, controllers, id_map, bus, shm, streams }
}
