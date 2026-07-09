//! End-to-end proof of per-controller stream isolation (DESIGN.md §6, §11 "stream_id namespacing").
//!
//! Two controllers, one daemon. Verifies:
//!   1. Ownership — a controller cannot close a stream another controller opened (reported as
//!      STREAM_NOT_FOUND, so it cannot even confirm the id exists), while the owner can.
//!   2. Disconnect cleanup — when the opening controller disconnects, the daemon tears down its
//!      streams automatically instead of leaking them until a peer module happens to crash.
//!
//! Run with the path to the built `streamer` example module as argv[1]; expects a daemon on :9000.

use controller_sdk::{Auth, Controller, DaemonError};
use std::time::Duration;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let streamer = std::env::args().nth(1).expect("usage: isolation <path-to-streamer>");

    // Two independent controllers over two connections.
    let alice = Controller::connect("127.0.0.1:9000", Auth::token("alice", "secret_token")).await?;
    let bob = Controller::connect("127.0.0.1:9000", Auth::token("bob", "secret_token")).await?;
    println!("connected: {} and {}", alice.name(), bob.name());

    // Both subscribe to the two endpoints so the modules stay alive regardless of which controller
    // leaves, and so each is allowed to open streams over them.
    for c in [&alice, &bob] {
        c.ensure("prod", Some(&streamer)).await?;
        c.ensure("cons", Some(&streamer)).await?;
    }
    println!("both ensured prod + cons");

    // --- 1. Ownership isolation -------------------------------------------------------------
    let sid = alice.stream("prod", "cons").await?;
    println!("alice opened stream {sid}");

    match bob.stream_close(&sid).await {
        Err(e) if e.is_code("STREAM_NOT_FOUND") => println!("bob cannot close alice's stream -> {e} (isolated)"),
        other => return Err(format!("SECURITY: bob closed/observed alice's stream: {other:?}").into()),
    }

    // The owner can still close it — the failed attempt above did not remove or corrupt it.
    alice.stream_close(&sid).await?;
    println!("alice closed her own stream -> ok");

    // --- 2. Disconnect cleanup --------------------------------------------------------------
    let sid2 = alice.stream("prod", "cons").await?;
    println!("alice opened stream {sid2}");
    assert_eq!(stream_count(&bob).await?, 1, "stream should be live before disconnect");

    alice.disconnect();
    println!("alice disconnected");

    // Poll (bob's view of) the global stream count until the daemon reclaims alice's stream.
    let mut count = usize::MAX;
    for _ in 0..30 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        count = stream_count(&bob).await?;
        if count == 0 {
            break;
        }
    }
    if count != 0 {
        return Err(format!("LEAK: alice's stream survived her disconnect (count={count})").into());
    }
    println!("daemon reclaimed alice's stream on disconnect (count=0)");

    // Alice's handle now rejects further use.
    match alice.status().await {
        Err(DaemonError::ConnectionClosed) => println!("alice's handle reports ConnectionClosed"),
        other => return Err(format!("expected ConnectionClosed, got {other:?}").into()),
    }

    println!("ALL ISOLATION CHECKS PASSED");
    Ok(())
}

async fn stream_count(ctrl: &Controller) -> Result<usize, DaemonError> {
    let status = ctrl.status().await?;
    Ok(status["streams"]["count"].as_u64().unwrap_or(0) as usize)
}
