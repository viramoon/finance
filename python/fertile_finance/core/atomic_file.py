"""Linux single-name publication. A killed writer cannot leave a second link."""

from collections.abc import Callable
from contextlib import contextmanager
import ctypes
import errno
import os
from pathlib import Path
from tempfile import mkstemp


def rename_new(tmp: Path, path: Path):
    """Move a fully written temporary file without replacing another writer."""
    rename = getattr(ctypes.CDLL(None, use_errno=True), "renameat2", None)
    if rename is None:
        raise NotImplementedError("atomic no-replace rename unavailable")
    rename.argtypes = [
        ctypes.c_int,
        ctypes.c_char_p,
        ctypes.c_int,
        ctypes.c_char_p,
        ctypes.c_uint,
    ]
    rename.restype = ctypes.c_int
    cwd, noreplace = -100, 1
    if rename(cwd, os.fsencode(tmp), cwd, os.fsencode(path), noreplace) != 0:
        code = ctypes.get_errno()
        raise OSError(code, os.strerror(code))


def _temporary(directory: Path) -> tuple[int, Path | None]:
    # Some mounted filesystems do not support unnamed inodes. The fallback
    # keeps an uncommitted name isolated from the immutable destination.
    if os.path.isdir("/proc/self/fd"):
        try:
            return os.open(directory, os.O_TMPFILE | os.O_RDWR, 0o600), None
        except OSError as exc:
            if exc.errno not in (
                errno.EISDIR,
                errno.EOPNOTSUPP,
                errno.EINVAL,
                errno.ENOSYS,
            ):
                raise
    fd, tmp = mkstemp(prefix=".incoming-", dir=directory)
    return fd, Path(tmp)


def _install(fd: int, tmp: Path | None, path: Path) -> None:
    if tmp is None:
        # Request linkat(AT_SYMLINK_FOLLOW) through Python's dir_fd API.
        # The absolute /proc path ignores src_dir_fd. The inode starts at
        # zero links, so no second name can survive a crash at publication.
        os.link(f"/proc/self/fd/{fd}", path, src_dir_fd=fd, follow_symlinks=True)
    else:
        rename_new(tmp, path)


@contextmanager
def create_new(path: Path, *, authorize: Callable[[], object] | None = None):
    """The caller checks the directory, then syncs it after successful creation."""
    fd, tmp = _temporary(path.parent)
    try:
        with os.fdopen(fd, "wb") as output:
            yield output
            output.flush()
            os.fsync(fd)
            if authorize is not None:
                authorize()
            _install(fd, tmp, path)
            tmp = None
    finally:
        if tmp is not None:
            tmp.unlink(missing_ok=True)
