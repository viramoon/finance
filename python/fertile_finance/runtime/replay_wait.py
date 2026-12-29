"""Wake local replay and checkpoint readers on writes, with a bounded polling fallback."""

from contextlib import contextmanager
import ctypes
import math
import os
from pathlib import Path
import select
import sys
import time


def _watch(path: Path) -> int:
    if sys.platform != "linux":
        return -1
    libc = ctypes.CDLL(None)
    init = getattr(libc, "inotify_init1", None)
    watch = getattr(libc, "inotify_add_watch", None)
    if init is None or watch is None:
        return -1
    init.argtypes = [ctypes.c_int]
    watch.argtypes = [ctypes.c_int, ctypes.c_char_p, ctypes.c_uint32]
    name = os.fsencode(path)
    fd = init(os.O_NONBLOCK | os.O_CLOEXEC)
    if fd >= 0:
        # IN_MODIFY | IN_ATTRIB | IN_MOVE_SELF | IN_DELETE_SELF
        if watch(fd, name, 0x002 | 0x004 | 0x800 | 0x400) < 0:
            os.close(fd)
            return -1
    return fd


@contextmanager
def file_waiter(path: Path | None):
    # Subscribe before reading. An append between EOF and poll stays queued.
    fd = _watch(path) if path is not None else -1
    if fd < 0:
        yield time.sleep
        return
    try:
        poller = select.poll()
        poller.register(fd, select.POLLIN)

        def wait(seconds: float):
            try:
                if poller.poll(math.ceil(seconds * 1000)):
                    # Notifications can coalesce or overflow. Never count
                    # frames here, or wait for a busy writer to go quiet.
                    os.read(fd, 4096)
            except OSError:
                time.sleep(seconds)

        yield wait
    finally:
        os.close(fd)
