"""Portable fixed-point MLP training kernel. This file also forms the pinned worker."""

from hashlib import sha256
from importlib import import_module
import json
import re

SCALE = 1_000_000
FEATURES = 5
MAX_BARS = 32_768
MAX_WORK = 2_000_000
MAX_TRIALS = 8


def canonical(value):
    return json.dumps(
        value, sort_keys=True, separators=(",", ":"), allow_nan=False
    ).encode("ascii")


def require(ok):
    if not ok:
        raise ValueError("invalid neural contract")


def integer(value, low, high):
    require(type(value) is int and low <= value <= high)
    return value


def rounded(value, divisor):
    """Nearest fixed-point, ties towards +infinity. Also works on int64 tensors."""
    return (value + divisor // 2) // divisor


def _clip(value, limit):
    return max(-limit, min(limit, value))


def _row(inputs, weights):
    return [
        rounded(sum(a * b for a, b in zip(inputs, w, strict=True)), SCALE)
        for w in weights
    ]


def _gradients(x, y, hidden, output):
    """One full batch. Bias is the last column, with a constant input of one."""
    first = [[0] * (FEATURES + 1) for _ in hidden]
    second = [[0] * (len(hidden) + 1) for _ in output]
    for features, labels in zip(x, y, strict=True):
        act = [max(0, min(4 * SCALE, a)) for a in _row(features, hidden)] + [SCALE]
        errors = [
            _clip(v - t, SCALE) for v, t in zip(_row(act, output), labels, strict=True)
        ]
        for grad, e in zip(second, errors, strict=True):
            for k, a in enumerate(act):
                grad[k] += e * a
        for j, grad in enumerate(first):
            if 0 < act[j] < 4 * SCALE:
                back = rounded(
                    sum(w[j] * e for w, e in zip(output, errors, strict=True)), SCALE
                )
                for k, v in enumerate(features):
                    grad[k] += back * v
    return first, second


def _update(layer, grad, rate, n):
    for w, row in zip(layer, grad, strict=True):
        for i, value in enumerate(row):
            step = rounded(rounded(value, n * SCALE) * rate, SCALE)
            w[i] = _clip(w[i] - step, 2 * SCALE)


def _cuda(torch, x, y, hidden, output, rate, epochs):
    """Integer sums only. No BLAS, nondeterministic atomics or CPU fallback."""

    def tensor(rows):
        return torch.tensor(rows, dtype=torch.int64, device="cuda")

    a, b, u, v = map(tensor, (x, y, hidden, output))
    n = len(x)

    # |back| <= 3 heads * 2*S, |feature| <= 4*S, n <= 32768.
    # Even a full hidden gradient fits int64 (<= 7.865e17).
    def dot(rows, w):
        return rounded((rows[:, None, :] * w).sum(dim=2), SCALE)

    for _ in range(epochs):
        first, second = torch.zeros_like(u), torch.zeros_like(v)
        for i in range(0, n, 256):
            features = a[i : i + 256]
            act = dot(features, u).clamp(0, 4 * SCALE)
            augmented = torch.cat((act, features[:, -1:]), dim=1)
            errors = (dot(augmented, v) - b[i : i + 256]).clamp(-SCALE, SCALE)
            second += (errors[:, :, None] * augmented[:, None, :]).sum(dim=0)
            back = dot(errors, v[:, :-1].T) * ((act > 0) & (act < 4 * SCALE))
            first += (back[:, :, None] * features[:, None, :]).sum(dim=0)
        for weights, grad in ((u, first), (v, second)):
            weights.sub_(rounded(rounded(grad, n * SCALE) * rate, SCALE)).clamp_(
                -2 * SCALE, 2 * SCALE
            )
    torch.cuda.synchronize()
    require(all(t.is_cuda for t in (a, b, u, v)))
    return {"hidden": u.tolist(), "output": v.tolist()}


def fit(x, y, spec, *, torch=None):
    """Full batch descent on summed standardized Huber losses with delta=1."""
    require(
        isinstance(spec, dict) and set(spec) == {"seed", "epochs", "hidden_dim", "rate"}
    )
    width = integer(spec["hidden_dim"], low=1, high=32)
    epochs = integer(spec["epochs"], low=1, high=256)
    rate = integer(spec["rate"], low=100, high=SCALE // 2)
    seed = integer(spec["seed"], low=0, high=2**31 - 1)
    require(
        isinstance(x, list)
        and isinstance(y, list)
        and 8 <= len(x) == len(y) <= MAX_BARS
    )
    require(len(x) * epochs * width <= MAX_WORK and isinstance(y[0], list))
    heads = integer(len(y[0]), 1, 3)
    for values, cols in ((x, FEATURES), (y, heads)):
        for row in values:
            require(isinstance(row, list) and len(row) == cols)
            for v in row:
                integer(v, -4 * SCALE, 4 * SCALE)

    def initial(name, rows, cols):
        def weight(i, j):
            key = f"{name}:{seed}:{i}:{j}".encode("ascii")
            return int.from_bytes(sha256(key).digest()[:4], "big") % SCALE - SCALE // 2

        return [[weight(i, j) for j in range(cols)] + [0] for i in range(rows)]

    hidden = initial("hidden", width, FEATURES)
    output = initial("output", heads, width)
    inputs = [row + [SCALE] for row in x]
    if torch is not None:
        return _cuda(torch, inputs, y, hidden, output, rate, epochs)
    for _ in range(epochs):
        first, second = _gradients(inputs, y, hidden, output)
        _update(hidden, first, rate, len(inputs))
        _update(output, second, rate, len(inputs))
    return dict(hidden=hidden, output=output)


def compute(payload: bytes) -> bytes:
    require(0 < len(payload) <= 4 * 1024 * 1024)
    job = json.loads(payload)
    require(
        isinstance(job, dict)
        and set(job) == {"schema", "input", "attempt", "engine", "x", "y", "trials"}
    )
    require(job["schema"] == "neural-job.v1" and canonical(job) == payload)
    for key in ("input", "attempt"):
        require(isinstance(job[key], str) and re.fullmatch("[0-9a-f]{64}", job[key]))
    engine = job["engine"]
    require(engine in ("remote_gpu", "remote_cpu", "local_cpu"))
    trials = job["trials"]
    require(isinstance(trials, list) and 1 <= len(trials) <= MAX_TRIALS)
    torch = None
    if engine == "remote_gpu":
        torch = import_module("torch")
        require(torch.cuda.is_available())
        torch.cuda.reset_peak_memory_stats()
    weights = [fit(job["x"], job["y"], spec, torch=torch) for spec in trials]
    peak = int(torch.cuda.max_memory_allocated()) if torch is not None else 0
    require((engine == "remote_gpu") == (peak > 0))
    return canonical(
        dict(
            schema="neural-result.v1",
            status="completed",
            job=sha256(payload).hexdigest(),
            engine=engine,
            weights=weights,
            peak_cuda_bytes=peak,
        )
    )
