"""Shared-memory buffer wrappers (DESIGN.md 8, base spec 9.4).

The daemon delivers a ``/proc/<daemon_pid>/fd/<n>`` path pointing at a memfd segment.
These wrappers open and ``mmap`` that path and release it on ``close()`` (or context-
manager exit / garbage collection), so a module author never touches mmap ceremony.
Mirrors the Rust ``module-sdk/src/shm.rs``.
"""

from __future__ import annotations

import mmap
import os


class ShmBuffer:
    """Writable shared-memory segment. Mutate ``.data`` (a ``memoryview``) in place.

    Carries the daemon-issued ``key`` so a command handler can surface it in its
    response for the Controller to relay to the consuming module (the module-driven
    shm relay, DESIGN.md 4/8). Releases the mapping + fd on ``close()``.
    """

    def __init__(self, mm: mmap.mmap, fd: int, key: str) -> None:
        self._mm = mm
        self._fd = fd
        self._key = key

    @property
    def key(self) -> str:
        """The daemon-issued key identifying this segment; relay it to the Controller."""
        return self._key

    @property
    def data(self) -> memoryview:
        """A writable ``memoryview`` over the whole segment."""
        return memoryview(self._mm)

    def __len__(self) -> int:
        return len(self._mm)

    def close(self) -> None:
        _release(self, "_mm", "_fd")

    def __enter__(self) -> ShmBuffer:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def __del__(self) -> None:
        self.close()


class ShmReadBuffer:
    """Read-only shared-memory segment. Read from ``.data`` (a read-only ``memoryview``)."""

    def __init__(self, mm: mmap.mmap, fd: int, key: str) -> None:
        self._mm = mm
        self._fd = fd
        self._key = key

    @property
    def key(self) -> str:
        """The key this read buffer was opened with."""
        return self._key

    @property
    def data(self) -> memoryview:
        """A read-only ``memoryview`` over the whole segment."""
        return memoryview(self._mm).toreadonly()

    def __len__(self) -> int:
        return len(self._mm)

    def close(self) -> None:
        _release(self, "_mm", "_fd")

    def __enter__(self) -> ShmReadBuffer:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def __del__(self) -> None:
        self.close()


def _release(obj: object, mm_attr: str, fd_attr: str) -> None:
    """Idempotently unmap + close, tolerating repeated calls (explicit + __del__)."""
    mm = getattr(obj, mm_attr, None)
    if mm is not None:
        mm.close()
        setattr(obj, mm_attr, None)
    fd = getattr(obj, fd_attr, None)
    if fd is not None:
        os.close(fd)
        setattr(obj, fd_attr, None)


def open_rw(path: str, key: str) -> ShmBuffer:
    """mmap the daemon-delivered path read/write into a :class:`ShmBuffer`."""
    fd = os.open(path, os.O_RDWR)
    try:
        length = os.fstat(fd).st_size
        if length == 0:
            raise ValueError("shm size is 0")
        mm = mmap.mmap(fd, length, flags=mmap.MAP_SHARED, prot=mmap.PROT_READ | mmap.PROT_WRITE)
    except BaseException:
        os.close(fd)
        raise
    return ShmBuffer(mm, fd, key)


def open_ro(path: str, key: str) -> ShmReadBuffer:
    """mmap the daemon-delivered path read-only into a :class:`ShmReadBuffer`."""
    fd = os.open(path, os.O_RDONLY)
    try:
        length = os.fstat(fd).st_size
        if length == 0:
            raise ValueError("shm size is 0")
        mm = mmap.mmap(fd, length, flags=mmap.MAP_SHARED, prot=mmap.PROT_READ)
    except BaseException:
        os.close(fd)
        raise
    return ShmReadBuffer(mm, fd, key)
