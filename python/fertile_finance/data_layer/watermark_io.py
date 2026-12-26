"""Publish collector and projection checkpoints without importing the trading engine."""

import json
import os
from pathlib import Path
import tempfile


def fsync_dir(path):
    fd = os.open(path, os.O_DIRECTORY | os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def atomic_json(target, value):
    state = target.parent
    with tempfile.NamedTemporaryFile(
        "w", dir=state, prefix=".watermarks-", delete=False
    ) as output:
        temp = Path(output.name)
        try:
            json.dump(value, output, sort_keys=True)
            output.write("\n")
            output.flush()
            os.fsync(output.fileno())
            os.replace(temp, target)
            fsync_dir(state)
        finally:
            temp.unlink(missing_ok=True)
