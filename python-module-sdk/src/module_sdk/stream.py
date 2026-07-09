"""Stream endpoint handles (DESIGN.md 6/8).

When the daemon brokers a 1:1 stream it hands each module a ``/proc`` fd path via a
``stream_attach`` command. The SDK opens that path (write end for the producer, read
end for the consumer), wraps it in an asyncio pipe, and hands it to the module's
``on_stream`` handler — hiding the fd, the ``/proc`` open, and the attach ack. Data
flows module -> kernel pipe -> module; the daemon is never in the data path.

Mirrors the Rust ``module-sdk/src/stream.rs`` (tokio pipes there, asyncio pipes here).
"""

from __future__ import annotations

import asyncio
import os
from asyncio.streams import FlowControlMixin


class StreamWriter:
    """The write end of a stream, given to the producer module. Chunks flow straight
    to the consumer through the kernel pipe."""

    role = "producer"

    def __init__(self, writer: asyncio.StreamWriter) -> None:
        self._writer = writer

    async def write(self, chunk: bytes) -> None:
        """Write one chunk, applying pipe backpressure. Raises once the consumer is gone."""
        self._writer.write(chunk)
        await self._writer.drain()

    async def close(self) -> None:
        """Signal end-of-stream by closing the write end (consumer observes EOF)."""
        self._writer.close()
        try:
            await self._writer.wait_closed()
        except (BrokenPipeError, ConnectionResetError):
            pass


class StreamReader:
    """The read end of a stream, given to the consumer module."""

    role = "consumer"

    def __init__(self, reader: asyncio.StreamReader) -> None:
        self._reader = reader

    async def read(self, n: int = 65536) -> bytes:
        """Read up to ``n`` bytes. Returns ``b""`` at end-of-stream."""
        return await self._reader.read(n)

    async def read_to_end(self) -> bytes:
        """Drain the whole stream until the producer closes its end."""
        return await self._reader.read(-1)


# A freshly attached endpoint dispatched to ``on_stream`` is one of these; the handler
# branches on the concrete type (``isinstance``) to learn its role.
StreamEndpoint = StreamWriter | StreamReader


async def open_writer(path: str) -> StreamWriter:
    """Open a producer (write) endpoint from a daemon-delivered ``/proc`` fd path."""
    loop = asyncio.get_running_loop()
    fd = os.open(path, os.O_WRONLY | os.O_NONBLOCK)
    pipe = os.fdopen(fd, "wb", buffering=0)
    transport, protocol = await loop.connect_write_pipe(FlowControlMixin, pipe)
    return StreamWriter(asyncio.StreamWriter(transport, protocol, None, loop))


async def open_reader(path: str) -> StreamReader:
    """Open a consumer (read) endpoint from a daemon-delivered ``/proc`` fd path."""
    loop = asyncio.get_running_loop()
    fd = os.open(path, os.O_RDONLY | os.O_NONBLOCK)
    pipe = os.fdopen(fd, "rb", buffering=0)
    reader = asyncio.StreamReader()
    await loop.connect_read_pipe(lambda: asyncio.StreamReaderProtocol(reader), pipe)
    return StreamReader(reader)
