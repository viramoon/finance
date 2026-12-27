"""Standalone audited integer reduction. Only this source is sent to the worker."""

from hashlib import sha256
import json
from pathlib import Path


def compute(payload: bytes) -> bytes:
    job = json.loads(payload)
    values = job["units"]
    if not values or len(values) > 250_000 or any(type(x) is not int for x in values):
        raise ValueError("invalid input")
    if sum(map(abs, values)) > 2**63 - 1:
        raise ValueError("integer accumulator bound exceeded")
    peak = 0
    engine = job["engine"]
    if engine == "remote_gpu":
        from importlib import import_module

        torch = import_module("torch")
        if not torch.cuda.is_available():
            raise RuntimeError("CUDA unavailable")
        torch.cuda.reset_peak_memory_stats()
        x = torch.tensor(values, dtype=torch.int64, device="cuda")
        reduced = x.sum()
        torch.cuda.synchronize()
        if not x.is_cuda or not reduced.is_cuda:
            raise RuntimeError("device reduction missing")
        total = int(reduced.item())
        peak = int(torch.cuda.max_memory_allocated())
    elif engine in ("local_cpu", "remote_cpu"):
        total = sum(values)
    else:
        raise ValueError("unapproved backend")
    result = dict(
        schema="column-sum.v1",
        status="completed",
        job=sha256(payload).hexdigest(),
        engine=engine,
        count=len(values),
        total=total,
        peak_cuda_bytes=peak,
    )
    return json.dumps(result, sort_keys=True, separators=(",", ":")).encode("ascii")


def run():
    data = Path("column.input.json").read_bytes()
    out = compute(data)
    with Path("column.result.json").open("xb") as file:
        file.write(out)


if __name__ == "__main__":
    run()
