"""Fixed local entry point next to the verified v1 worker zip. No network client."""

from importlib import import_module
from pathlib import Path
import sys


def main():
    sys.path.insert(0, str(Path.cwd() / "runner.pyz"))
    from fertile_finance.core.research_plan import Plan, decode, encode, verify
    from fertile_finance.data_layer.research_snapshot import panel
    from fertile_finance.domain.daily_ridge import evaluate_trial

    plan = Plan.load(Path("plan").read_bytes(), sys.argv[1])
    verify(Path("runner.pyz").read_bytes(), plan.runner)
    plan.require_time()
    task = decode(verify(Path("task").read_bytes(), sys.argv[2]))
    if set(task) != {"lag", "frozen", "device"} or task["device"] not in ("cpu", "gpu"):
        raise ValueError("Unknown worker task")
    study = Path("study").read_bytes()
    holdout = Path("holdout").read_bytes() if task["frozen"] is not None else None
    tensor = None
    if task["device"] == "gpu":
        torch = import_module("torch")
        if not torch.cuda.is_available():
            raise ValueError("Accelerator not available")

        def make_tensor(values):
            return torch.tensor(values, dtype=torch.int64, device="cuda:0")

        tensor = make_tensor
    result = evaluate_trial(
        plan, *panel(plan, study, holdout), task["lag"], task["frozen"], tensor
    )
    plan.require_time()
    Path("result").write_bytes(encode(result))


if __name__ == "__main__":
    main()
