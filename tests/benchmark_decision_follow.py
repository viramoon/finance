"""Time a synthetic append through two independent CLI processes. Simulation only."""

from contextlib import ExitStack, closing
import json
import os
from pathlib import Path
import select
import sqlite3
from statistics import median
import subprocess
import sys
from tempfile import TemporaryDirectory
import time

from fertile_finance.domain.strategy_evaluation import SmaCrossoverPlan
from fertile_finance.runtime import decision
from test_target_execution import SYMBOL, bar


def wait_for_offset(reader, process, expected):
    deadline = time.monotonic() + 10
    while process.poll() is None and time.monotonic() < deadline:
        try:
            row = reader.execute(
                "SELECT replay_offset FROM decision_checkpoint WHERE id=1"
            ).fetchone()
        except sqlite3.OperationalError as error:
            if "no such table" not in str(error):
                raise
        else:
            if row == (expected,):
                return time.perf_counter_ns()
        time.sleep(0.0002)
    raise RuntimeError("decision failed to reach the expected checkpoint")


def benchmark():
    # Select the version to benchmark via PYTHONPATH. Pass no account,
    # deployment or network settings to either child.
    repo = Path(decision.__file__).resolve().parents[3]
    with TemporaryDirectory() as tmp, ExitStack() as stack:
        root = Path(tmp)
        path = root / "bars"
        path.write_text(bar(0, 100) + bar(1, 102))
        plan = root / "plan"
        plan.write_text(json.dumps(SmaCrossoverPlan(SYMBOL, 2, 3, 4).as_dict()))
        source = root / decision.STATE_DIRECTORY / decision.DATABASE_NAME

        def spawn(name, *args):
            process = stack.enter_context(
                subprocess.Popen(
                    [repo / "scripts" / name, "--follow", *args],
                    env=dict(
                        FERTILE_DATA_ROOT=tmp,
                        FINANCE_PYTHON=sys.executable,
                        PATH=os.defpath,
                    ),
                    stdout=subprocess.PIPE,
                )
            )
            stack.callback(process.terminate)
            return process

        worker = spawn("finance-decision", "--plan", plan, "--replay", path)
        deadline = time.monotonic() + 10
        while not source.exists():
            if worker.poll() is not None or time.monotonic() > deadline:
                raise RuntimeError("decision startup failed")
            time.sleep(0.002)
        reader = stack.enter_context(
            closing(sqlite3.connect(source.as_uri() + "?mode=ro", uri=True))
        )
        wait_for_offset(reader, worker, path.stat().st_size)
        simulator = spawn("finance-execute", "--mode", "simulate")

        def receipt(offset):
            stream = simulator.stdout
            if stream is None or not select.select([stream], [], [], 5)[0]:
                raise RuntimeError("missing simulation receipt")
            record = json.loads(stream.readline())
            if record["mode"] != "simulate" or record["offset"] != offset:
                raise RuntimeError("unexpected receipt")
            return record["orders"]

        receipt(path.stat().st_size)
        commits, fills = [], []
        samples = 40
        with path.open("ab", buffering=0) as out:
            for i in range(samples):
                data = bar(i + 2, (100, 102)[i % 2]).encode()
                # Stratify arrival over the old one-second polling period.
                time.sleep(((i * 17 + 3) % samples + 0.5) / samples)
                start = time.perf_counter_ns()
                out.write(data)
                commit = wait_for_offset(reader, worker, out.tell())
                if receipt(out.tell()) != 1:
                    raise RuntimeError("expected one simulated fill")
                fills.append(time.perf_counter_ns() - start)
                commits.append(commit - start)
        with closing(sqlite3.connect(source.with_name("simulate.sqlite3"))) as db:
            rows = db.execute(
                "SELECT delta FROM executions ORDER BY replay_offset"
            ).fetchall()
            if rows != [(4 if i % 2 == 0 else -4,) for i in range(samples)]:
                raise RuntimeError("simulation ledger mismatch")
        for key, times in (("decision", commits), ("simulation", fills)):
            p95 = sorted(times)[samples * 95 // 100 - 1]
            print(
                f"{key} n={samples} p50={median(times) / 1e6:.3f}ms p95={p95 / 1e6:.3f}ms"
            )


if __name__ == "__main__":
    benchmark()
