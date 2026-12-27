"""Bound public WebSocket frames between the event-loop callback and parsing."""

import asyncio
import time


class FrameBacklog(Exception):
    """Continuity has been lost. The caller must replace the session."""


class FrameQueue:
    MAX_BYTES = 16 * 1024 * 1024

    def __init__(self, capacity: int, max_frame: int, max_age_seconds: int):
        self._queue = asyncio.Queue[tuple[int, int, bytes]](maxsize=capacity)
        self._max_frame = max_frame
        self._max_age_ns = max_age_seconds * 10**9
        self._bytes = 0
        self.failed = False

    def enqueue(self, payload: bytes) -> None:
        # Nautilus posts this callback to the same asyncio loop as get().
        if self.failed:
            return
        size = len(payload)
        if (
            self._queue.full()
            or size > self._max_frame
            or self._bytes + size > self.MAX_BYTES
        ):
            self.failed = True
            return
        self._queue.put_nowait((time.time_ns(), time.monotonic_ns(), payload))
        self._bytes += size

    async def get(self) -> tuple[int, bytes]:
        if self.failed:
            raise FrameBacklog
        if self._queue.empty():
            item = await asyncio.wait_for(self._queue.get(), timeout=0.25)
        else:
            item = self._queue.get_nowait()
        received, queued, payload = item
        self._bytes -= len(payload)
        self._queue.task_done()
        # A whole burst can run between waking the consumer and resuming it.
        if self.failed or not 0 <= time.monotonic_ns() - queued < self._max_age_ns:
            self.failed = True
            raise FrameBacklog
        return received, payload
