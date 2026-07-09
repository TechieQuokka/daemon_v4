//! Example module used for end-to-end verification of the Module SDK + streaming handshake.
//!
//! The same binary is started twice (as the stream producer and as the consumer). Its `on_stream`
//! handler branches on the endpoint role: the producer writes a fixed payload and closes; the
//! consumer drains the stream and logs `STREAM_RECV:<text>` (visible in the daemon's stderr log),
//! which the e2e test greps for. It also answers a `ping` command to exercise the command path.

use module_sdk::{LogLevel, ModuleBuilder, StreamEndpoint};
use serde_json::json;

const STREAM_PAYLOAD: &str = "hello from stream";

#[tokio::main]
async fn main() {
    ModuleBuilder::new("streamer")
        .on_init(|ctx, _config| async move {
            ctx.log(LogLevel::Info, "streamer init").await;
            Ok(())
        })
        .on_command("ping", |_ctx, _id, _payload| async move { Ok(json!({ "pong": true })) })
        // shm relay — producer half (DESIGN.md §4): create a segment, write the blob, surface the
        // key. The Controller relays that key to the consumer via a normal `call`.
        .on_command("make_blob", |ctx, _id, payload| async move {
            let text = payload["text"].as_str().unwrap_or("blob from shm").to_string();
            let mut buf = ctx.shm_create(text.len() as u64).await?;
            buf.as_mut_slice().copy_from_slice(text.as_bytes());
            let key = buf.key().to_string();
            ctx.log(LogLevel::Info, &format!("made blob key={key} ({} bytes)", text.len())).await;
            // `buf` drops here: the producer's mapping/fd close, but the daemon holds the segment
            // alive until `shm_release`, so the consumer can still open it by key.
            Ok(json!({ "key": key, "len": text.len() }))
        })
        // shm relay — consumer half: open the relayed key, read it, then release the segment.
        .on_command("read_blob", |ctx, _id, payload| async move {
            let key = payload["key"].as_str().ok_or("read_blob: missing 'key'")?.to_string();
            let buf = ctx.shm_open(&key).await?;
            let content = String::from_utf8_lossy(buf.as_slice()).to_string();
            ctx.log(LogLevel::Info, &format!("SHM_RECV:{content}")).await;
            drop(buf);
            ctx.shm_release(&key).await;
            Ok(json!({ "content": content }))
        })
        // Publish on the module's own namespace (must match the started module name "streamer").
        .on_command("emit", |ctx, _id, _payload| async move {
            ctx.publish("streamer.tick", Some(json!({ "n": 1 }))).await;
            Ok(json!({ "emitted": true }))
        })
        .on_stream(|ctx, stream_id, endpoint| async move {
            match endpoint {
                StreamEndpoint::Producer(mut w) => {
                    if let Err(e) = w.write(STREAM_PAYLOAD.as_bytes()).await {
                        ctx.log(LogLevel::Error, &format!("producer write failed: {e}")).await;
                        return;
                    }
                    w.close().await; // EOF to the consumer.
                    ctx.log(LogLevel::Info, &format!("produced on stream {stream_id}")).await;
                }
                StreamEndpoint::Consumer(mut r) => {
                    let mut buf = Vec::new();
                    match r.read_to_end(&mut buf).await {
                        Ok(_) => ctx.log(LogLevel::Info, &format!("STREAM_RECV:{}", String::from_utf8_lossy(&buf))).await,
                        Err(e) => ctx.log(LogLevel::Error, &format!("consumer read failed: {e}")).await,
                    }
                }
            }
        })
        .run()
        .await
}
