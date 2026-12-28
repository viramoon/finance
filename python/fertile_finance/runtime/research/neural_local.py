"""Only the exact pinned Python worker can run in an isolated local process."""

import subprocess
import sys
from tempfile import TemporaryDirectory

from pathlib import Path
from ...domain import hosted_neural_kernel as kernel
from ...domain.hosted_neural_kernel import require

from .storage import read_file


MAX_RESULT = 131072
_ENTRY = b"""
if __name__ == "__main__":
    from pathlib import Path
    with Path("neural.input.json").open("rb") as f:
        result = compute(f.read(4*1024*1024+1))
    with Path("neural.result.json").open("xb") as f:
        f.write(result)
"""


def worker_bytes():
    return Path(kernel.__file__).read_bytes() + _ENTRY


def execute_local(code, payload, scratch, timeout):
    require(code == worker_bytes())
    with TemporaryDirectory(dir=scratch) as tmp:
        vm = Path(tmp)
        (vm / "neural.input.json").write_bytes(payload)
        subprocess.run(
            [sys.executable, "-I", "-S", "-B", "-c", code.decode("utf-8")],
            cwd=vm,
            env={},
            check=True,
            stdin=subprocess.DEVNULL,
            capture_output=True,
            timeout=timeout,
        )
        return read_file(vm / "neural.result.json", MAX_RESULT)
