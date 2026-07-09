//! End-to-end proof of Controller SDK auto-reconnect (DESIGN.md §11 "Reconnection").
//!
//! Bounces the daemon underneath a live controller and shows that, with a [`ReconnectPolicy`], the
//! handle survives: the SDK re-dials, re-authenticates, and restores the controller's bus + module
//! subscriptions, so a held [`Subscription`] keeps delivering after the daemon comes back.
//!
//! Self-contained: it manages the daemon as a child process. Run with
//!   reconnect <daemon-bin> <config-toml> <streamer-module>
//! The config must define an `alice`/`secret_token` auth entry.

use controller_sdk::{Auth, Controller, ReconnectPolicy};
use serde_json::json;
use std::process::{Child, Command, Stdio};
use std::time::Duration;

/// Owns a daemon child process and reaps it on drop, so early `?` returns never leak it.
struct Daemon(Child);

impl Daemon {
    fn spawn(bin: &str, config: &str) -> Self {
        let child = Command::new(bin)
            .arg("--config")
            .arg(config)
            .env("RUST_LOG", "warn")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn daemon");
        Daemon(child)
    }

    fn id(&self) -> u32 {
        self.0.id()
    }

    fn stop(&mut self) {
        self.0.kill().ok();
        self.0.wait().ok();
    }
}

impl Drop for Daemon {
    fn drop(&mut self) {
        self.stop();
    }
}

async fn wait_port() -> Result<(), Box<dyn std::error::Error>> {
    for _ in 0..200 {
        if tokio::net::TcpStream::connect("127.0.0.1:9000").await.is_ok() {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    Err("daemon never started listening on :9000".into())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    let daemon_bin = args.next().expect("usage: reconnect <daemon-bin> <config> <streamer>");
    let config = args.next().expect("missing config path");
    let streamer = args.next().expect("missing streamer path");

    let mut daemon = Daemon::spawn(&daemon_bin, &config);
    wait_port().await?;

    // Opt in to reconnection with a tight backoff so the test is quick.
    let policy = ReconnectPolicy::new().with_backoff(Duration::from_millis(50), Duration::from_secs(1));
    let ctrl = Controller::connect_with("127.0.0.1:9000", Auth::token("alice", "secret_token"), policy).await?;
    println!("connected with reconnect policy");

    // Establish a module + a bus subscription, and confirm the event path works before the bounce.
    ctrl.ensure("streamer", Some(&streamer)).await?;
    let mut events = ctrl.subscribe("streamer.*").await?;
    ctrl.call("streamer", "emit", json!({})).await?;
    let ev = tokio::time::timeout(Duration::from_secs(3), events.next()).await?.ok_or("no pre-bounce event")?;
    println!("pre-bounce event on subscription -> {}", ev.topic);

    // --- Bounce the daemon out from under the live controller. ------------------------------
    println!("killing daemon (pid {})", daemon.id());
    daemon.stop();

    daemon = Daemon::spawn(&daemon_bin, &config);
    wait_port().await?;
    println!("daemon restarted (pid {})", daemon.id());

    // The SDK reconnects + re-auths automatically. The daemon is a blank slate, so the module must
    // be re-ensured; retry until the reconnect lands (calls error until then, never hang).
    let mut reensured = false;
    for _ in 0..60 {
        if ctrl.ensure("streamer", Some(&streamer)).await.is_ok() {
            reensured = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    if !reensured {
        return Err("controller never recovered its module after the daemon bounce".into());
    }
    println!("re-ensured streamer after reconnect");

    // The key claim: the ORIGINAL subscription (created before the bounce) still delivers, because
    // the SDK re-issued its bus.subscribe on reconnect — the user never re-subscribed.
    ctrl.call("streamer", "emit", json!({})).await?;
    let ev = tokio::time::timeout(Duration::from_secs(3), events.next()).await?.ok_or("no post-bounce event on original subscription")?;
    println!("post-bounce event on ORIGINAL subscription -> {}", ev.topic);
    assert_eq!(ev.topic, "streamer.tick");

    ctrl.disconnect();
    daemon.stop();
    println!("ALL RECONNECT CHECKS PASSED");
    Ok(())
}
