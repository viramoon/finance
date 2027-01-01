"""Standalone audited integer matrix kernels. Only this source is sent to the worker.

Every value is an int64 fixed-point number prepared by the controller. The GPU
path uses torch int64 tensors on CUDA and never falls back to the CPU.
"""

from hashlib import sha256
import json
from pathlib import Path

TASKS = ("factor_mining", "factor_correlation", "factor_combination_search")
MAX_CELLS = 65_536
MAX_SERIES = 16
MAX_ITEMS = 256
MAX_RETURN = 2**16
MAX_SERIES_VALUE = 2**22
MAX_WEIGHT_L1 = 8


def _ints(values, bound):
    if any(type(x) is not int or abs(x) > bound for x in values):
        raise ValueError("invalid input")


def _check(job):
    task = job["task"]
    n = job["n"]
    t = job["t"]
    series = job["series"]
    starts = job["starts"]
    items = job["items"]
    returns = job["returns"]
    if task not in TASKS or type(n) is not int or type(t) is not int:
        raise ValueError("invalid input")
    if n < 1 or t < 2 or n * t > MAX_CELLS:
        raise ValueError("invalid input")
    if not 1 <= len(series) <= MAX_SERIES or len(starts) != len(series):
        raise ValueError("invalid input")
    for values in series:
        if len(values) != n * t:
            raise ValueError("invalid input")
        _ints(values, MAX_SERIES_VALUE)
    _ints(starts, t - 1)
    if any(s < 0 for s in starts):
        raise ValueError("invalid input")
    if returns is None:
        if task != "factor_correlation":
            raise ValueError("invalid input")
    else:
        if len(returns) != n * t:
            raise ValueError("invalid input")
        _ints(returns, MAX_RETURN)
    if not 1 <= len(items) <= MAX_ITEMS:
        raise ValueError("invalid input")
    width = {"factor_mining": 3, "factor_correlation": 3}.get(task, 1 + len(series))
    for item in items:
        if len(item) != width:
            raise ValueError("invalid input")
        _ints(item, 2**31)
        if task == "factor_mining" and (
            not 0 <= item[1] < len(series) or item[2] not in (1, -1)
        ):
            raise ValueError("invalid input")
        if task == "factor_correlation" and not 0 <= item[1] < item[2] < len(series):
            raise ValueError("invalid input")
        if task == "factor_combination_search" and (
            not any(item[1:]) or sum(map(abs, item[1:])) > MAX_WEIGHT_L1
        ):
            raise ValueError("invalid input")


def _sign(x):
    return (x > 0) - (x < 0)


def _score_cpu(signal, returns, n, t, start):
    hits = misses = total = 0
    for i in range(n):
        base = i * t
        for k in range(start, t - 1):
            product = signal[base + k] * returns[base + k + 1]
            hits += product > 0
            misses += product < 0
            total += product
    return [hits, misses, total]


def _flips_cpu(signal, n, t, start):
    flips = 0
    for i in range(n):
        base = i * t
        for k in range(start + 1, t):
            flips += _sign(signal[base + k]) != _sign(signal[base + k - 1])
    return flips


def _cpu(job):
    task, n, t = job["task"], job["n"], job["t"]
    series, starts, returns = job["series"], job["starts"], job["returns"]
    rows = []
    for item in job["items"]:
        if task == "factor_mining":
            _, j, direction = item
            signal = [direction * x for x in series[j]]
            rows.append([item[0], *_score_cpu(signal, returns, n, t, starts[j])])
        elif task == "factor_correlation":
            _, a, b = item
            start = max(starts[a], starts[b])
            count = sx = sy = sxx = syy = sxy = 0
            for i in range(n):
                for k in range(i * t + start, i * t + t):
                    x, y = series[a][k], series[b][k]
                    count += 1
                    sx += x
                    sy += y
                    sxx += x * x
                    syy += y * y
                    sxy += x * y
            rows.append([item[0], count, sx, sy, sxx, syy, sxy])
        else:
            weights = item[1:]
            start = max(s for s, w in zip(starts, weights) if w)
            signal = [
                sum(w * values[k] for w, values in zip(weights, series) if w)
                for k in range(n * t)
            ]
            score = _score_cpu(signal, returns, n, t, start)
            rows.append([item[0], *score, _flips_cpu(signal, n, t, start)])
    return rows


def _gpu(job, torch):
    task, n, t = job["task"], job["n"], job["t"]
    cuda = torch.device("cuda")
    series = torch.tensor(job["series"], dtype=torch.int64, device=cuda).reshape(
        len(job["series"]), n, t
    )
    returns = (
        None
        if job["returns"] is None
        else torch.tensor(job["returns"], dtype=torch.int64, device=cuda).reshape(n, t)
    )
    starts = job["starts"]
    tensors = [series] if returns is None else [series, returns]

    def score(signal, start):
        if returns is None:
            raise ValueError("invalid input")
        product = signal[:, start : t - 1] * returns[:, start + 1 : t]
        tensors.append(product)
        return [
            int((product > 0).sum().item()),
            int((product < 0).sum().item()),
            int(product.sum().item()),
        ]

    rows = []
    for item in job["items"]:
        if task == "factor_mining":
            _, j, direction = item
            rows.append([item[0], *score(series[j] * direction, starts[j])])
        elif task == "factor_correlation":
            _, a, b = item
            start = max(starts[a], starts[b])
            x = series[a, :, start:]
            y = series[b, :, start:]
            tensors.append(x * y)
            rows.append(
                [
                    item[0],
                    int(x.numel()),
                    int(x.sum().item()),
                    int(y.sum().item()),
                    int((x * x).sum().item()),
                    int((y * y).sum().item()),
                    int((x * y).sum().item()),
                ]
            )
        else:
            weights = item[1:]
            start = max(s for s, w in zip(starts, weights) if w)
            w = torch.tensor(weights, dtype=torch.int64, device=cuda)
            signal = (w.reshape(-1, 1, 1) * series).sum(dim=0)
            signs = torch.sign(signal[:, start:])
            tensors.append(signs)
            flips = int((signs[:, 1:] != signs[:, :-1]).sum().item())
            rows.append([item[0], *score(signal, start), flips])
    torch.cuda.synchronize()
    if not all(x.is_cuda and x.dtype == torch.int64 for x in tensors):
        raise RuntimeError("device computation missing")
    return rows


def compute(payload: bytes) -> bytes:
    job = json.loads(payload)
    _check(job)
    peak = 0
    engine = job["engine"]
    if engine == "remote_gpu":
        from importlib import import_module

        torch = import_module("torch")
        if not torch.cuda.is_available():
            raise RuntimeError("CUDA unavailable")
        torch.cuda.reset_peak_memory_stats()
        rows = _gpu(job, torch)
        peak = int(torch.cuda.max_memory_allocated())
    elif engine in ("local_cpu", "remote_cpu"):
        rows = _cpu(job)
    else:
        raise ValueError("unapproved backend")
    result = dict(
        schema="matrix-compute.v1",
        status="completed",
        job=sha256(payload).hexdigest(),
        engine=engine,
        task=job["task"],
        count=job["n"] * job["t"],
        metrics=rows,
        peak_cuda_bytes=peak,
    )
    return json.dumps(result, sort_keys=True, separators=(",", ":")).encode("ascii")


def run():
    data = Path("matrix.input.json").read_bytes()
    out = compute(data)
    with Path("matrix.result.json").open("xb") as file:
        file.write(out)


if __name__ == "__main__":
    run()
