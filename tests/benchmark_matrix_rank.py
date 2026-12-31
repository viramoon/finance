"""Offline CPU time and traced allocations for a single dimensionless rank node."""

from decimal import Decimal
from statistics import median
from time import process_time
from timeit import repeat
import tracemalloc

from fertile_finance.domain.factor_dag import DagNode, _eval_dag_node
from fertile_finance.domain.matrix_factor_mining import _eval_node_numpy


def measure(name, calculate):
    result = calculate()
    elapsed = median(repeat(calculate, number=1, repeat=5, timer=process_time))
    tracemalloc.start()
    try:
        calculate()
        peak = tracemalloc.get_traced_memory()[1]
    finally:
        tracemalloc.stop()
    print(f"{name} median_cpu={elapsed * 1000:.3f}ms peak={peak / 1024**2:.3f}MiB")
    return result


def benchmark(width: int):
    import numpy as np

    rows = 4
    keys = tuple(f"s{i}" for i in range(width))
    values = np.arange(rows * width).reshape(rows, width) % 101
    data = np.where(values % 31 == 0, np.nan, values)
    exact = {
        key: tuple(Decimal(int(v)) if np.isfinite(v) else None for v in col)
        for key, col in zip(keys, data.T, strict=True)
    }
    node = DagNode("rank", "cs_rank", ("value",))

    def reference():
        return _eval_dag_node(
            node=node,
            resolved_params={},
            tensors={"value": exact},
            asset_ids=keys,
            t_len=rows,
            missing_policy="propagate_null",
            min_valid_obs=1,
        )

    def vectorized():
        return _eval_node_numpy(
            np,
            node=node,
            resolved_params={},
            tensors={"value": data},
            t_len=rows,
            n_assets=width,
            block_shape=(128, 64),
            missing_policy="propagate_null",
            min_valid_obs=1,
            np_dtype=np.float64,
        )

    print(f"{rows} x {width}, NumPy {np.__version__}")
    scores = measure("Decimal", reference)
    ranks = measure("NumPy", vectorized)
    expected = np.array([scores[k] for k in keys], dtype=np.float64).T
    np.testing.assert_array_equal(ranks, expected)


if __name__ == "__main__":
    for size in (500, 1000, 2000):
        benchmark(size)
