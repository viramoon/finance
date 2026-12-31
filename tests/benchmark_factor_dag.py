"""Measure execution of fixed, dimensionless absolute-value chains offline."""

from decimal import Decimal
from importlib.util import find_spec
from statistics import median
from time import process_time
from timeit import repeat
import tracemalloc

from fertile_finance.domain.factor_dag import DagNode
from fertile_finance.domain.matrix_factor_mining import _evaluate_instance_vectorized
from test_factor_dag_execution import definition


def benchmark(depth: int) -> None:
    ids = tuple(f"a{i}" for i in range(16))
    times = range(128)
    inputs = {
        "x": {
            aid: tuple(Decimal((t + i) % 17 - 8) for t in times)
            for i, aid in enumerate(ids)
        }
    }
    expected = {
        aid: tuple(value.copy_abs() for value in values)
        for aid, values in inputs["x"].items()
    }
    nodes = tuple(
        DagNode(f"n{i}", "abs", (f"n{i - 1}" if i else "x",)) for i in range(depth)
    )
    instance = definition(nodes, output=nodes[-1].node_id).instantiate()

    def decimal():
        return instance.evaluate_panel(inputs, timestamps_ns=times), None

    def numpy():
        return _evaluate_instance_vectorized(
            instance,
            inputs,
            asset_ids=ids,
            t_len=len(times),
            actual_backend="numpy",
            compute_dtype="float64",
            block_shape=(len(times), len(ids)),
        )

    for run in (decimal, numpy) if find_spec("numpy") else (decimal,):
        assert run()[0] == expected
        elapsed = median(repeat(run, number=1, repeat=5, timer=process_time))
        tracemalloc.start()
        try:
            result, panel_bytes = run()
            _, peak = tracemalloc.get_traced_memory()
        finally:
            tracemalloc.stop()
        assert result == expected
        print(
            f"{run.__name__} depth={depth} median_cpu_ms={elapsed * 1000:.3f} "
            f"traced_peak_bytes={peak} panel_peak_bytes={panel_bytes}"
        )


if __name__ == "__main__":
    for size in (16, 256):
        benchmark(size)
