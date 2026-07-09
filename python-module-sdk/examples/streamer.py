#!/usr/bin/env python3
"""Python port of the Rust ``module-sdk`` streamer example.

The same script is started twice (as the stream producer and as the consumer). It
answers ``ping``, does the shm relay (``make_blob`` / ``read_blob``), publishes on
``emit``, and its ``on_stream`` handler branches on the endpoint role. It exists to
prove the Python SDK is wire-compatible with the daemon and the Rust Controller SDK:
the Rust ``controller-sdk`` e2e example drives this module unchanged.
"""

from module_sdk import LogLevel, Module, StreamWriter

STREAM_PAYLOAD = b"hello from stream"

module = Module("streamer")


@module.on_init
async def init(ctx, config):
    await ctx.log(LogLevel.INFO, "streamer init (python)")


@module.on_command("ping")
async def ping(ctx, _id, _payload):
    return {"pong": True}


# shm relay — producer half (DESIGN.md 4): create a segment, write the blob, surface the
# key. The Controller relays that key to the consumer via a normal call.
@module.on_command("make_blob")
async def make_blob(ctx, _id, payload):
    text = (payload.get("text") or "blob from shm").encode()
    buf = await ctx.shm_create(len(text))
    buf.data[:] = text
    key = buf.key
    await ctx.log(LogLevel.INFO, f"made blob key={key} ({len(text)} bytes)")
    # The producer's mapping/fd close here, but the daemon keeps the segment alive until
    # shm_release, so the consumer can still open it by key.
    buf.close()
    return {"key": key, "len": len(text)}


# shm relay — consumer half: open the relayed key, read it, then release the segment.
@module.on_command("read_blob")
async def read_blob(ctx, _id, payload):
    key = payload.get("key")
    if not key:
        raise ValueError("read_blob: missing 'key'")
    buf = await ctx.shm_open(key)
    content = bytes(buf.data).decode()
    await ctx.log(LogLevel.INFO, f"SHM_RECV:{content}")
    buf.close()
    await ctx.shm_release(key)
    return {"content": content}


# Publish on the module's own namespace (must match the started module name "streamer").
@module.on_command("emit")
async def emit(ctx, _id, _payload):
    await ctx.publish("streamer.tick", {"n": 1})
    return {"emitted": True}


@module.on_stream
async def on_stream(ctx, stream_id, endpoint):
    if isinstance(endpoint, StreamWriter):
        try:
            await endpoint.write(STREAM_PAYLOAD)
        except OSError as e:
            await ctx.log(LogLevel.ERROR, f"producer write failed: {e}")
            return
        await endpoint.close()  # EOF to the consumer.
        await ctx.log(LogLevel.INFO, f"produced on stream {stream_id}")
    else:
        data = await endpoint.read_to_end()
        await ctx.log(LogLevel.INFO, f"STREAM_RECV:{data.decode(errors='replace')}")


if __name__ == "__main__":
    module.run()
