"""SQLite connections anchored to a live product directory on Linux.

Both halves of the projector use a single SQLite library, so the Unix VFS
coordinates POSIX locks even when a writer and readers share a process.
"""

import os
import re
import stat

import apsw
from apsw import (
    CantOpenError as CantOpenError,
    Connection as Connection,
    Error as Error,
)


_NAME = "finance-projection"
_INDEX = re.compile(r"/proc/self/fd/[0-9]+/projection\.sqlite3")


class _DirectoryVFS(apsw.VFS):
    def xFullPathname(self, name: str) -> str:
        # unixFullPathname normally resolves /proc/self/fd/N back to a
        # mutable pathname. Only these internally constructed paths may skip
        # resolution. The inherited unix xOpen uses O_NOFOLLOW on the leaf.
        if not _INDEX.fullmatch(name):
            raise apsw.CantOpenError("invalid projection index path")
        return name

    def xAccess(self, pathname: str, flags: int) -> bool:
        # SQLite probes journals before it decides whether to open them.
        # Match the Unix VFS treatment of zero-length journals, without stat
        # following a replaced leaf.
        try:
            entry = os.stat(pathname, follow_symlinks=False)
        except FileNotFoundError:
            return False
        if not stat.S_ISREG(entry.st_mode) or entry.st_nlink != 1:
            raise apsw.CantOpenError(
                "invalid projection file, symbolic links are forbidden"
            )
        if flags == apsw.SQLITE_ACCESS_EXISTS:
            return entry.st_size != 0
        mode = os.R_OK if flags == apsw.SQLITE_ACCESS_READ else os.R_OK | os.W_OK
        return os.access(pathname, mode, follow_symlinks=False)


# Registration is opt-in. Keep the VFS alive for all projection connections.
_vfs = _DirectoryVFS(_NAME, "unix")


def connect(directory: int, *, read_only: bool) -> Connection:
    flags = apsw.SQLITE_OPEN_READONLY if read_only else apsw.SQLITE_OPEN_READWRITE
    db = Connection(
        f"/proc/self/fd/{directory}/projection.sqlite3",
        flags=flags | apsw.SQLITE_OPEN_NOFOLLOW,
        vfs=_NAME,
    )
    db.set_busy_timeout(5000)
    return db
