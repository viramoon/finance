"""Synthetic supervisor for transport tests. Use real private files and locking."""

import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import time
from unittest.mock import patch


def sample(path, **changes):
    now = int(time.time())
    metrics = dict(
        schema="production-backfill.v2",
        observed=now,
        valid_until=now + 30,
        cpu_bps=1200,
        load_bps=1000,
        memory=2**32,
        swap=0,
        disk=2**34,
        cache_disk=2**34,
        io_ms=1,
        clock_error=0,
        ibkr_ready=True,
        theta_ready=True,
        databento_ready=True,
        realtime_ready=True,
    )
    path.touch(mode=0o600)
    path.write_text(json.dumps({**metrics, **changes}))


def supervisor(case):
    root = Path(case.enterContext(TemporaryDirectory()))
    path = root / "backfill.json"
    sample(path)
    case.enterContext(patch.dict(os.environ, FINANCE_BACKFILL_HEALTH=str(path)))
    return path
