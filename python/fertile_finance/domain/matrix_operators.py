"""Record actual matrix kernels independently of runtime and allocation choices."""

from collections import Counter
from collections.abc import Callable, Iterable
from contextlib import contextmanager
import time
from typing import Any, TypedDict


class Routes(TypedDict):
    operator_routes: tuple[tuple[str, str], ...]
    fallback_reasons: tuple[str, ...]


class Operators:
    """One local attempt. Production records routes only. Timed runs opt into synchronization."""

    def __init__(self, *, timed: bool = False):
        self.timed = timed
        self.executed: set[tuple[str, str]] = set()
        self.fallbacks: set[str] = set()
        self.ns: Counter[str] = Counter()
        self.cuda_ns: Counter[str] = Counter()
        self.sync_ns: int | None = None
        self.peak_device_bytes: int | None = None
        self.prepare_hits = 0

    @contextmanager
    def stage(self, name: str, *, cuda: Any = None):
        if not self.timed:
            yield
            return
        if cuda is not None:
            wait = time.perf_counter_ns()
            cuda.synchronize()
            self.sync_ns = (self.sync_ns or 0) + time.perf_counter_ns() - wait
            start = cuda.Event(enable_timing=True)
            end = cuda.Event(enable_timing=True)
            start.record()
        t = time.perf_counter_ns()
        try:
            yield
        finally:
            if cuda is not None:
                end.record()
                wait = time.perf_counter_ns()
                end.synchronize()
                self.sync_ns = (self.sync_ns or 0) + time.perf_counter_ns() - wait
                self.cuda_ns[name] += round(start.elapsed_time(end) * 1_000_000)
                self.peak_device_bytes = max(
                    self.peak_device_bytes or 0, int(cuda.max_memory_allocated())
                )
            self.ns[name] += time.perf_counter_ns() - t

    def record(self, backend: str, op: str):
        self.executed.add((backend, op))

    def backend(self, selected: str) -> str:
        real = {owner for owner, _ in self.executed if owner != "host"}
        return next(iter(real)) if len(real) == 1 else selected

    def fields(self) -> Routes:
        return Routes(
            operator_routes=tuple(sorted(self.executed)),
            fallback_reasons=tuple(sorted(self.fallbacks)),
        )


def combine(receipts: Iterable[Any]) -> Routes:
    log = Operators()
    for r in receipts:
        log.executed.update(r.operator_routes)
        log.fallbacks.update(r.fallback_reasons)
    return log.fields()


Prepared = tuple[list[list[float]], list[list[float]], list[int]]


class MaskPreparation:
    """One immutable tile in an authorized attempt. Only the exact same tuple can hit."""

    def __init__(self):
        self._block: tuple | None = None
        self._prepared: Prepared | None = None

    def get(self, rows, prepare: Callable[..., Prepared], log: Operators) -> Prepared:
        if not isinstance(rows, tuple) or not all(
            isinstance(row, tuple) for row in rows
        ):
            raise ValueError("preparation reuse requires immutable vectors")
        if self._block is rows:
            log.prepare_hits += 1
        else:
            self.clear()
            self._prepared = prepare(rows)
            self._block = rows
        assert self._prepared is not None
        return self._prepared

    def clear(self):
        self._block = None
        self._prepared = None


TORCH_DAG_OPS = frozenset({"rolling_sum", "rolling_mean", "ts_rank", "cs_rank"})


def tensor_node(torch, values, op, params, block_shape, policy, min_obs):
    """Finite dimensionless inputs, with the same warmup, ties and missingness as Factor DAG."""
    out = torch.full_like(values, float("nan"))
    step, width = block_shape
    if op == "cs_rank":
        # Bounds of the equal range yield average ranks without a T x N x N temporary.
        for start in range(0, len(values), step):
            block = values[start : start + step]
            valid = torch.isfinite(block)
            count = valid.sum(dim=1, keepdim=True)
            keys = torch.where(valid, block, float("inf")).contiguous()
            sorted_keys = torch.sort(keys, dim=1).values
            left = torch.searchsorted(sorted_keys, keys, right=False)
            right = torch.searchsorted(sorted_keys, keys, right=True)
            raw = (left + right - 1).to(values.dtype) / (2 * (count - 1).clamp(min=1))
            ranks = torch.where(count == 1, 0.5, raw)
            out[start : start + step] = torch.where(valid, ranks, float("nan"))
        return out
    if op not in TORCH_DAG_OPS:
        raise ValueError("unsupported tensor node")
    w = int(params["window"])
    minimum = max(1, min_obs) if policy == "skip_missing_min_obs" else w
    for start in range(w - 1, len(values), step):
        for col in range(0, values.shape[1], width):
            block = values[start - w + 1 : start + step, col : col + width].unfold(
                0, w, 1
            )
            mask = torch.isfinite(block)
            count = mask.sum(dim=2)
            valid = count >= minimum
            if op == "ts_rank":
                last = block[:, :, -1:]
                valid = valid & mask[:, :, -1] & (count >= 2)
                lo = (mask & (block < last)).sum(dim=2)
                same = (mask & (block == last)).sum(dim=2)
                result = (2 * lo + same - 1).to(values.dtype) / (
                    2 * (count - 1).clamp(min=1)
                )
            else:
                result = torch.where(mask, block, 0.0).sum(dim=2)
                if op == "rolling_mean":
                    result = result / count.clamp(min=1)
            out[start : start + step, col : col + width] = torch.where(
                valid, result, float("nan")
            )
    return out
