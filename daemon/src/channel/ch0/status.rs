//! `status.query` system action (base spec §13.4). Re-derived from V3.
//! Pure snapshot of internal state the daemon already maintains.

use crate::actor::Handles;
use crate::channel::send_to_controller;
use crate::module::ModuleStatus;
use crate::protocol::proto_a::Envelope;
use serde_json::{Value, json};

pub async fn handle_status_query(controller_id: &str, envelope: &Envelope, handles: &Handles) {
    let (snapshot, sieve_stats) = handles.modules.status_snapshot().await;
    let modules_json: Vec<Value> = snapshot
        .iter()
        .map(|s| {
            json!({
                "name": s.name,
                "status": format!("{:?}", s.status).to_lowercase(),
                "pid": s.pid,
                "uptime_secs": s.uptime_secs,
                "subscriber_count": s.subscriber_count,
            })
        })
        .collect();

    let controller_snapshot = handles.controllers.snapshot().await;
    let connections_json: Vec<Value> = controller_snapshot
        .iter()
        .map(|c| {
            let subscribed: Vec<&str> = c.subscribed_modules.iter().map(String::as_str).collect();
            json!({ "id": c.id, "name": c.name, "subscribed_modules": subscribed })
        })
        .collect();

    let shm_stats = handles.shm.stats().await;
    let stream_count = handles.streams.count().await;
    let bus_subscriber_count = handles.bus.subscriber_count().await;
    let bus_stats = handles.bus.stats().await;
    let bus_queue_sizes: Vec<Value> = bus_stats.iter().map(|(id, size, _)| json!({ "id": id, "size": size })).collect();
    let bus_drop_counts: Vec<Value> = bus_stats.iter().map(|(id, _, drops)| json!({ "id": id, "drops": drops })).collect();

    let active_module_count = snapshot.iter().filter(|s| s.status == ModuleStatus::Running).count();

    let payload = json!({
        "modules": modules_json,
        "module_sieve": {
            "usage": sieve_stats.len,
            "capacity": sieve_stats.capacity,
            "suspended_count": sieve_stats.suspended_count,
            "eviction_count": sieve_stats.eviction_count,
        },
        "connections": connections_json,
        "shm_sieve": {
            "usage": shm_stats.len,
            "capacity": shm_stats.capacity,
            "active_count": shm_stats.active_count,
            "released_count": shm_stats.released_count,
            "eviction_count": shm_stats.eviction_count,
        },
        "bus": {
            "subscriber_count": bus_subscriber_count,
            "queue_sizes": bus_queue_sizes,
            "drop_counts": bus_drop_counts,
        },
        "streams": {
            "count": stream_count,
            "capacity": handles.config.streams.max_concurrent,
        },
        "daemon": {
            "uptime_secs": handles.started_at.elapsed().as_secs(),
            "active_module_count": active_module_count,
            "connected_controller_count": controller_snapshot.len(),
        },
    });

    send_to_controller(handles, controller_id, Envelope::ok_response(controller_id.to_string(), envelope.id.clone(), Some(payload))).await;
}
