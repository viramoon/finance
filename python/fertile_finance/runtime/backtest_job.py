"""Run one validated, finite backtest in an isolated Linux child."""

import argparse
import ctypes
import json
import os
from pathlib import Path
import signal

from .backtest_sample import run_sample, atomic_write


STRATEGY_JOB_ERRORS = frozenset(
    {
        "strategy_plan_invalid",
        "strategy_snapshot_invalid",
        "strategy_snapshot_missing",
        "license_denied",
        "strategy_snapshot_range",
        "strategy_runtime_invalid",
        "invalid_date",
        "invalid_parameters",
        "insufficient_history",
        "no_data",
        "execution_audit_failed",
        "native_cash_precision",
        "valuation_precision",
        "margin_mark_unavailable",
        "margin_maintenance_breach",
    }
)


def die_with_parent(expected: int) -> None:
    libc = ctypes.CDLL(None, use_errno=True)
    # PR_SET_PDEATHSIG. Recheck parent after registering to close the race.
    if libc.prctl(1, signal.SIGKILL, 0, 0, 0):
        raise OSError(ctypes.get_errno(), "prctl(PR_SET_PDEATHSIG)")
    if os.getppid() != expected:
        raise SystemExit("worker already exited")


def execute(request: dict, target: Path, *, snapshot=None, queue=None) -> None:
    if request["strategy"] == "StrategyBundle":
        from ..data_layer.research_catalog import ResearchError
        from .strategy_backtest_job import run_strategy_backtest_job

        try:
            summary = run_strategy_backtest_job(request, snapshot=snapshot, queue=queue)
        except ResearchError as exc:
            summary = {
                "strategy_error": exc.code
                if exc.code in STRATEGY_JOB_ERRORS
                else "strategy_runtime_invalid"
            }
        atomic_write(target, summary)
        return
    if request["strategy"] == "SmaCrossover":
        from .backtest_research import run_research
        from ..data_layer.research_catalog import ResearchError, research_root

        try:
            binding = request.get("catalog_binding")
            if queue is not None and not isinstance(binding, dict):
                raise ResearchError(
                    "invalid_source", "Queued job has no immutable catalog binding"
                )
            if binding is not None and (
                not isinstance(binding, dict)
                or binding.get("warmup_sessions") != request["params"]["slow_period"]
            ):
                raise ResearchError("invalid_source", "Wrong catalog warmup binding")
            summary = run_research(research_root(), request)
        except ResearchError as exc:
            print(f"{exc.code}: {exc}", flush=True)
            summary = {"research_error": exc.code}
        atomic_write(target, summary)
        return
    if (request["strategy"], request["instrument"], request["params"]) != (
        "DemoStrategy",
        "6EH4.XCME",
        {},
    ):
        raise ValueError("unsupported job request")
    repo = Path(__file__).resolve().parents[3]
    summary = run_sample(repo, start=request["start"], end=request["end"])
    atomic_write(target, summary)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("request", type=Path)
    parser.add_argument("result", type=Path)
    args = parser.parse_args()
    die_with_parent(int(os.environ["FINANCE_WORKER_PID"]))
    execute(
        json.loads(args.request.read_text()),
        args.result,
        queue=args.request.parent.parent / "jobs.sqlite3",
    )


if __name__ == "__main__":
    main()
