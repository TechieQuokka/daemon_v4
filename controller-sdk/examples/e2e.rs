//! End-to-end dogfood of the Controller SDK against a live daemon (DESIGN.md §7, §11 "Rust first").
//!
//! Exercises every Controller verb: connect+auth, ensure (subscribe→start→await-running), call,
//! stream (module→module pipe), and subscribe (events as an async stream). Run with the path to
//! the built `streamer` example module as argv[1]; expects a daemon already listening on :9000.

use controller_sdk::{Auth, Controller};
use serde_json::json;
use std::time::Duration;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let streamer = std::env::args().nth(1).expect("usage: e2e <path-to-streamer>");

    let ctrl = Controller::connect("127.0.0.1:9000", Auth::token("my_controller", "secret_token")).await?;
    println!("connected + authed as {}", ctrl.name());

    // ensure = subscribe + start + await-running, so the calls below are guaranteed ready.
    ctrl.ensure("prod", Some(&streamer)).await?;
    ctrl.ensure("cons", Some(&streamer)).await?;
    ctrl.ensure("streamer", Some(&streamer)).await?;
    println!("ensured prod, cons, streamer");

    // 1. call path
    let pong = ctrl.call("prod", "ping", json!({})).await?;
    println!("call prod ping -> {pong}");
    assert_eq!(pong["pong"], true);

    // 2. stream path
    let stream_id = ctrl.stream("prod", "cons").await?;
    println!("stream prod->cons -> {stream_id}");

    // 3. event path: subscribe, trigger a publish, await the event as an async stream
    let mut events = ctrl.subscribe("streamer.*").await?;
    let emitted = ctrl.call("streamer", "emit", json!({})).await?;
    println!("call streamer emit -> {emitted}");

    match tokio::time::timeout(Duration::from_secs(3), events.next()).await {
        Ok(Some(ev)) => {
            println!("event received -> topic={} payload={}", ev.topic, ev.payload);
            assert_eq!(ev.topic, "streamer.tick");
        }
        Ok(None) => return Err("event stream closed early".into()),
        Err(_) => return Err("timed out waiting for event".into()),
    }

    // 4. shm relay path (DESIGN.md §4/§8): producer creates+writes a segment and returns the key;
    //    the Controller relays that key to the consumer, which opens+reads it. Daemon never sees the
    //    bytes — it only brokered the segment. The Controller has NO shm verb: it just relays a key.
    const BLOB: &str = "large blob via shared memory";
    let made = ctrl.call("prod", "make_blob", json!({ "text": BLOB })).await?;
    let key = made["key"].as_str().ok_or("make_blob returned no key")?;
    println!("call prod make_blob -> key={key} len={}", made["len"]);
    let read = ctrl.call("cons", "read_blob", json!({ "key": key })).await?;
    println!("call cons read_blob -> {read}");
    assert_eq!(read["content"], BLOB);

    // 5. error unification: a bad call surfaces as a typed DaemonError via `?`-friendly matching.
    match ctrl.call("nonexistent", "x", json!({})).await {
        Err(e) if e.is_code("MODULE_NOT_FOUND") => println!("expected error -> {e}"),
        other => return Err(format!("unexpected call result: {other:?}").into()),
    }

    println!("ALL E2E CHECKS PASSED");
    Ok(())
}
