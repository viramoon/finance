"""Local entry point for the explicit, CPU-only event package."""

from pathlib import Path
import sys


def main():
    sys.path.insert(0, str(Path.cwd() / "runner.pyz"))
    from fertile_finance.core.research_plan import decode, encode, verify
    from fertile_finance.core.study_evidence import EvidencePlan
    from fertile_finance.data_layer.event_projection import local_reader
    from fertile_finance.domain.event_returns import UnresolvedMean
    from fertile_finance.domain.event_trial import evaluate_events

    plan = EvidencePlan.load(Path("plan").read_bytes(), sys.argv[1])
    verify(Path("runner.pyz").read_bytes(), plan.runner)
    plan.require_time()
    task = decode(verify(Path("task").read_bytes(), sys.argv[2]))
    if set(task) != {"lag", "frozen", "device"} or task["device"] != "cpu":
        raise ValueError("Unexpected event compute mode")
    selected = "study" if task["frozen"] is None else "holdout"
    try:
        result = evaluate_events(
            plan,
            Path(selected).read_bytes(),
            local_reader(Path.cwd()),
            task["lag"],
            task["frozen"],
        )
    except UnresolvedMean:
        # Fixed local data error. Do not leak prices or write a result.
        raise SystemExit(65) from None
    plan.require_time()
    Path("result").write_bytes(encode(result))


if __name__ == "__main__":
    main()
