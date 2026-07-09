"""Python Module SDK (DESIGN.md 8) — the Python twin of the Rust ``module-sdk``.

A module author registers ``async`` handlers on a :class:`Module` and calls ``run()``.
The SDK owns the asyncio loop, a single stdout writer (so output never interleaves),
and the Protocol B ceremony — init/ack, shm mmap, stream fd open — behind ergonomic
callbacks. It speaks the exact same newline-delimited JSON wire protocol as the daemon
and the Rust SDK, so a Python module is indistinguishable from a Rust one on the wire.

Example::

    from module_sdk import Module

    module = Module("calc")

    @module.on_command("add")
    async def add(ctx, id, payload):
        return {"sum": payload["a"] + payload["b"]}

    module.run()
"""

from __future__ import annotations

import asyncio
import json
import os
import sys
import uuid
from asyncio.streams import FlowControlMixin
from collections.abc import Awaitable, Callable
from enum import Enum
from typing import Any

from . import shm, stream, topic
from .shm import ShmBuffer, ShmReadBuffer
from .stream import StreamEndpoint, StreamReader, StreamWriter

__all__ = [
    "Module",
    "ModuleContext",
    "LogLevel",
    "ShmBuffer",
    "ShmReadBuffer",
    "StreamEndpoint",
    "StreamReader",
    "StreamWriter",
]


class LogLevel(str, Enum):
    """Log severity forwarded to the daemon (base spec 9.6)."""

    ERROR = "error"
    WARN = "warn"
    INFO = "info"


# Handler type aliases (all coroutine functions).
InitHandler = Callable[["ModuleContext", Any], Awaitable[None]]
CommandHandler = Callable[["ModuleContext", str, Any], Awaitable[Any]]
EventHandler = Callable[["ModuleContext", str, Any], Awaitable[None]]
ShutdownHandler = Callable[["ModuleContext"], Awaitable[None]]
StreamHandler = Callable[["ModuleContext", str, Any], Awaitable[None]]


class ModuleContext:
    """The async API handed to every handler. Cheap to pass around; every write is
    funneled through one stdout writer task so concurrent handlers never interleave."""

    def __init__(self, name: str, out_queue: asyncio.Queue[str]) -> None:
        self.name = name
        self._out = out_queue
        # id -> Future awaiting the daemon's shm reply, mirroring the Rust SDK's pending map.
        self._shm_pending: dict[str, asyncio.Future[tuple[str, str]]] = {}

    # -- command / event replies ------------------------------------------------
    async def respond(self, id: str, data: Any) -> None:
        await self._write({"type": "response", "id": id, "data": data})

    async def error(self, id: str, code: str, message: str) -> None:
        await self._write({"type": "error", "id": id, "code": code, "message": message})

    async def publish(self, topic: str, metadata: Any = None) -> None:
        """Publish a bus event. The topic's first segment must equal this module's name (8.3)."""
        await self._write({"type": "publish", "topic": topic, "metadata": metadata})

    async def bus_subscribe(self, pattern: str) -> None:
        """Subscribe to a bus topic pattern. Convention (9.7): call from ``on_init`` so
        subscriptions are re-established on restart."""
        await self._write({"type": "subscribe_request", "topic": pattern})

    async def bus_unsubscribe(self, pattern: str) -> None:
        await self._write({"type": "unsubscribe_request", "topic": pattern})

    async def log(self, level: LogLevel, message: str) -> None:
        await self._write({"type": "log", "level": LogLevel(level).value, "message": message})

    # -- shared memory ----------------------------------------------------------
    async def shm_create(self, size: int) -> ShmBuffer:
        """Create a shm segment and await the daemon's reply, returning a writable buffer
        mapped and ready. The buffer carries its ``key`` for the module-driven relay
        (DESIGN.md 4/8). Raises on failure so it composes with a handler raising up."""
        key, handle = await self._shm_request({"type": "shm_create", "size": size})
        return shm.open_rw(handle, key)

    async def shm_open(self, key: str) -> ShmReadBuffer:
        """Open an existing shm segment by key and await the daemon's reply, returning a
        read-only buffer. Raises on an unknown/released key."""
        key, handle = await self._shm_request({"type": "shm_open", "key": key})
        return shm.open_ro(handle, key)

    async def shm_release(self, key: str) -> None:
        """Release a shm segment. Fire-and-forget — the daemon sends no reply."""
        await self._write({"type": "shm_release", "key": key})

    async def _shm_request(self, msg: dict[str, Any]) -> tuple[str, str]:
        """Register a Future under a fresh id, stamp it into the request, send, and await
        the daemon's ``(key, handle)`` reply. Shared by ``shm_create`` / ``shm_open``."""
        req_id = str(uuid.uuid4())
        msg["id"] = req_id
        loop = asyncio.get_running_loop()
        fut: asyncio.Future[tuple[str, str]] = loop.create_future()
        self._shm_pending[req_id] = fut
        await self._write(msg)
        return await fut

    # -- internals --------------------------------------------------------------
    async def _write(self, msg: dict[str, Any]) -> None:
        await self._out.put(json.dumps(msg) + "\n")


class _Exit(Exception):
    """Internal sentinel: unwind the run loop and terminate with ``code``."""

    def __init__(self, code: int) -> None:
        self.code = code


class Module:
    """Register handlers, then :meth:`run`. Handlers are ``async`` functions."""

    def __init__(self, name: str) -> None:
        self.name = name
        self._on_init: InitHandler | None = None
        self._on_shutdown: ShutdownHandler | None = None
        self._on_stream: StreamHandler | None = None
        self._commands: dict[str, CommandHandler] = {}
        self._events: list[tuple[str, EventHandler]] = []

    # -- registration (usable as decorators) ------------------------------------
    def on_init(self, fn: InitHandler) -> InitHandler:
        self._on_init = fn
        return fn

    def on_shutdown(self, fn: ShutdownHandler) -> ShutdownHandler:
        self._on_shutdown = fn
        return fn

    def on_stream(self, fn: StreamHandler) -> StreamHandler:
        """Handle a stream endpoint the daemon attaches (DESIGN.md 6). The SDK opens the
        fd, acks the daemon, then calls this with a :class:`StreamWriter` or
        :class:`StreamReader` — branch on the type to learn the role."""
        self._on_stream = fn
        return fn

    def on_command(self, action: str) -> Callable[[CommandHandler], CommandHandler]:
        def register(fn: CommandHandler) -> CommandHandler:
            self._commands[action] = fn
            return fn

        return register

    def on_event(self, pattern: str) -> Callable[[EventHandler], EventHandler]:
        def register(fn: EventHandler) -> EventHandler:
            self._events.append((pattern, fn))
            return fn

        return register

    # -- run --------------------------------------------------------------------
    def run(self) -> None:
        """Start the message loop. Blocks until the daemon sends ``shutdown`` or stdin closes."""
        try:
            asyncio.run(self._main())
        except _Exit as e:
            sys.exit(e.code)

    async def _main(self) -> None:
        loop = asyncio.get_running_loop()
        out_queue: asyncio.Queue[str] = asyncio.Queue(maxsize=256)
        ctx = ModuleContext(self.name, out_queue)

        # Single stdout writer: serializes all module output so lines never interleave.
        stdout = await _connect_stdout(loop)
        writer_task = asyncio.create_task(_drain_stdout(out_queue, stdout))

        stdin = await _connect_stdin(loop)

        try:
            while True:
                line = await stdin.readline()
                if not line:  # stdin closed: the daemon is gone (9.3/9.5).
                    await self._shutdown_and_exit(ctx, out_queue, 0)
                text = line.decode().strip()
                if not text:
                    continue
                try:
                    cmd = json.loads(text)
                except json.JSONDecodeError as e:
                    await ctx.log(LogLevel.WARN, f"failed to parse daemon cmd: {e}")
                    continue
                await self._dispatch(ctx, out_queue, cmd)
        finally:
            writer_task.cancel()

    async def _dispatch(self, ctx: ModuleContext, out_queue: asyncio.Queue[str], cmd: dict[str, Any]) -> None:
        kind = cmd.get("cmd")

        if kind == "init":
            await self._handle_init(ctx, out_queue, cmd.get("config"))

        elif kind == "command":
            cid = cmd["id"]
            action = cmd["action"]
            payload = {k: v for k, v in cmd.items() if k not in ("cmd", "id", "from", "action")}
            # Ack immediately, then run the handler concurrently (base spec 6.3).
            await ctx._write({"type": "ack", "id": cid})
            asyncio.create_task(self._run_command(ctx, cid, action, payload))

        elif kind == "event":
            topic_name = cmd.get("topic", "")
            data = cmd.get("data")
            for pattern, handler in self._events:
                if topic.matches(pattern, topic_name):
                    asyncio.create_task(self._run_event(ctx, pattern, handler, topic_name, data))

        elif kind in ("shm_created", "shm_fd"):
            fut = ctx._shm_pending.pop(cmd["id"], None)
            if fut is not None and not fut.done():
                fut.set_result((cmd["key"], cmd["handle"]))

        elif kind == "shm_error":
            fut = ctx._shm_pending.pop(cmd.get("id", ""), None)
            message = f"{cmd.get('code')}: {cmd.get('message')}"
            if fut is not None and not fut.done():
                fut.set_exception(RuntimeError(message))
            else:
                await ctx.log(LogLevel.WARN, f"shm error [key='{cmd.get('key')}']: {message}")

        elif kind == "stream_attach":
            await self._handle_stream_attach(ctx, cmd["stream_id"], cmd["role"], cmd["handle"])

        elif kind == "stream_closed":
            await ctx.log(LogLevel.INFO, f"stream '{cmd.get('stream_id')}' closed: {cmd.get('reason')}")

        elif kind == "shutdown":
            await self._shutdown_and_exit(ctx, out_queue, 0)

        elif kind == "heartbeat":
            pass

        else:
            await ctx.log(LogLevel.WARN, f"unknown daemon cmd: {kind}")

    async def _handle_init(self, ctx: ModuleContext, out_queue: asyncio.Queue[str], config: Any) -> None:
        if self._on_init is None:
            await ctx._write({"type": "init_complete"})
            return
        try:
            await self._on_init(ctx, config)
        except Exception as e:  # noqa: BLE001 — surface any init failure to the daemon.
            await ctx.error("", "INIT_FAILED", f"init failed: {e}")
            await self._shutdown_and_exit(ctx, out_queue, 1)
        else:
            await ctx._write({"type": "init_complete"})

    async def _run_command(self, ctx: ModuleContext, cid: str, action: str, payload: Any) -> None:
        handler = self._commands.get(action)
        if handler is None:
            await ctx.error(cid, "UNKNOWN_ACTION", f"unknown action: {action}")
            return
        try:
            data = await handler(ctx, cid, payload)
        except Exception as e:  # noqa: BLE001 — a raising handler becomes a HANDLER_ERROR.
            await ctx.error(cid, "HANDLER_ERROR", str(e))
        else:
            await ctx.respond(cid, data)

    async def _run_event(self, ctx: ModuleContext, pattern: str, handler: EventHandler, topic_name: str, data: Any) -> None:
        try:
            await handler(ctx, topic_name, data)
        except Exception:  # noqa: BLE001 — a bad event handler warns but stays alive.
            await ctx.log(LogLevel.WARN, f"event handler for '{pattern}' raised")

    async def _handle_stream_attach(self, ctx: ModuleContext, stream_id: str, role: str, handle: str) -> None:
        try:
            endpoint: StreamEndpoint = await (stream.open_writer(handle) if role == "producer" else stream.open_reader(handle))
        except Exception as e:  # noqa: BLE001
            await ctx.log(LogLevel.WARN, f"stream_attach: failed to open '{handle}': {e}")
            return
        # Ack only after the fd is open, so the daemon closes its copies at the right time (6.2).
        await ctx._write({"type": "stream_attached", "stream_id": stream_id})
        if self._on_stream is not None:
            asyncio.create_task(self._on_stream(ctx, stream_id, endpoint))

    async def _shutdown_and_exit(self, ctx: ModuleContext, out_queue: asyncio.Queue[str], code: int) -> None:
        if self._on_shutdown is not None:
            try:
                await self._on_shutdown(ctx)
            except Exception:  # noqa: BLE001 — never let shutdown cleanup block exit (9.5).
                pass
        # Flush any final output before terminating.
        await out_queue.join()
        raise _Exit(code)


# -- stdio: async over the daemon's pipes, with a blocking fallback for other fds --------
#
# Under the daemon, stdin/stdout are pipes and asyncio drives them natively. When a module is
# run manually with stdio redirected to a regular file, the pipe transport refuses it, so we
# fall back to synchronous IO — safe there because regular-file reads/writes never block (and
# so can't stall the event loop). Both paths expose the same tiny async interface.


class _LineSource:
    """Async line reader; `readline()` returns `b""` at EOF."""

    def __init__(self, reader: asyncio.StreamReader | None, blocking: Any = None) -> None:
        self._reader = reader
        self._blocking = blocking

    async def readline(self) -> bytes:
        if self._reader is not None:
            return await self._reader.readline()
        return self._blocking.readline()


class _LineSink:
    """Async byte writer that applies pipe backpressure (or writes a file synchronously).

    In the blocking case it holds the file object open so its fd stays valid for the process
    lifetime (a dropped file object would close the dup'd fd out from under us)."""

    def __init__(self, writer: asyncio.StreamWriter | None, blocking_file: Any = None) -> None:
        self._writer = writer
        self._file = blocking_file

    async def write(self, data: bytes) -> None:
        if self._writer is not None:
            self._writer.write(data)
            await self._writer.drain()
        else:
            _write_all(self._file.fileno(), data)


def _write_all(fd: int, data: bytes) -> None:
    while data:
        data = data[os.write(fd, data):]


async def _connect_stdin(loop: asyncio.AbstractEventLoop) -> _LineSource:
    pipe = os.fdopen(os.dup(0), "rb", buffering=0)
    reader = asyncio.StreamReader()
    try:
        await loop.connect_read_pipe(lambda: asyncio.StreamReaderProtocol(reader), pipe)
    except ValueError:
        return _LineSource(None, blocking=pipe)  # not a pipe (e.g. a redirected file)
    return _LineSource(reader)


async def _connect_stdout(loop: asyncio.AbstractEventLoop) -> _LineSink:
    pipe = os.fdopen(os.dup(1), "wb", buffering=0)
    try:
        transport, protocol = await loop.connect_write_pipe(FlowControlMixin, pipe)
    except ValueError:
        return _LineSink(None, blocking_file=pipe)  # not a pipe (e.g. a redirected file)
    return _LineSink(asyncio.StreamWriter(transport, protocol, None, loop))


async def _drain_stdout(out_queue: asyncio.Queue[str], sink: _LineSink) -> None:
    """The one place module output reaches the wire, so lines never interleave."""
    while True:
        line = await out_queue.get()
        try:
            await sink.write(line.encode())
        except (BrokenPipeError, ConnectionResetError):
            return
        finally:
            out_queue.task_done()
