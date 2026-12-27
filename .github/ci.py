"""Plan Finance PR jobs from the checked-out merge tree and verify their results."""

import json
import os
from pathlib import Path
import subprocess
import sys

OPTIONAL = {"unit", "api", "source", "wheel", "review"}
REQUIRED = {"plan", "docs", "guard"}
STACK = {"api", "source"}
DOCUMENTS = {
    "AGENTS.md",
    "README.md",
    "RUNBOOK.md",
    ".github/pull_request_template.md",
    "crates/finance-collector/fixtures/binance/README.md",
    "strategies/2026-11-25-factor-momentum/DIAGNOSTICS.md",
    "tests/fixtures/historical/factors-and-fred.md",
    "tests/fixtures/hyperliquid/README.md",
}
# Only these modules and their tests run entirely without the native stack.
OFFLINE = {
    "python/fertile_finance/domain/event_returns.py",
    "python/fertile_finance/domain/event_windows.py",
    "python/fertile_finance/domain/macro_events.py",
    "python/fertile_finance/domain/factor_dag.py",
    "python/fertile_finance/domain/factor_corr_matrix.py",
    "python/fertile_finance/domain/model_artifact.py",
    "scripts/check_python_layers.py",
    "scripts/data_guard.py",
    "tests/test_data_guard.py",
    "tests/test_event_predictions.py",
    "tests/test_event_returns.py",
    "tests/test_macro_events.py",
    "tests/test_market_protocol.py",
    "tests/test_option_snapshot_identity.py",
    "tests/test_python_layers.py",
    "tests/test_research_data_contracts.py",
}


def impact(path):
    if path.endswith(".md") and (
        path.startswith(("docs/", ".agents/skills/", ".github/ISSUE_TEMPLATE/"))
        or path in DOCUMENTS
        or path.endswith("/README.md")
        and path.startswith(
            ("adapters/", "catalog/", "config/", "nodes/", "python/", "strategies/")
        )
    ):
        return set()
    if path in OFFLINE or path.startswith((".data-guard/", ".githooks/")):
        return {"unit"}
    if path.startswith("protocol/v1/"):
        return {"api", "unit"}
    if path.endswith(".rs") and (
        path.startswith(
            (
                "crates/finance-api/src/indicators/",
                "crates/finance-api/src/option_flow_stream/",
                "crates/finance-api/tests/indicator",
                "crates/finance-ib/tests/",
            )
        )
        or path
        in {
            "crates/finance-api/src/read_stream.rs",
            "crates/finance-api/tests/read_stream.rs",
            "crates/finance-api/tests/read_contract.rs",
        }
    ):
        return {"api"}
    if path == "tests/test_nautilus_governance.py":
        return OPTIONAL
    if (
        path.startswith("crates/finance-")
        and path.endswith(".rs")
        or path.startswith(("python/fertile_finance/", "tests/"))
        and path.endswith(".py")
        or path.startswith(
            ("sql/", "strategies/", "config/", "tests/fixtures/", "scripts/finance-")
        )
        or path == "service.yaml"
    ):
        return STACK
    # Includes build inputs, CI itself and anything not explicitly mapped.
    return OPTIONAL


def classify(event, sha):
    if event["action"] == "ready_for_review" or (
        event["action"] == "edited" and "base" not in event["changes"]
    ):
        return set()
    pr = event["pull_request"]
    base, head = pr["base"]["sha"], pr["head"]["sha"]
    parents = subprocess.check_output(
        ["git", "rev-list", "--parents", "-1", "HEAD"], text=True
    )
    if parents.split() != [sha, base, head]:
        raise ValueError("checkout does not match the PR merge, base and head")
    return changed_jobs(base, sha)


def changed_jobs(base, sha):
    # Renames become deletion + addition. NUL delimiters preserve embedded newlines.
    raw = subprocess.check_output(
        [
            "git",
            "diff",
            "--raw",
            "-z",
            "--no-renames",
            "--ignore-submodules=none",
            base,
            sha,
            "--",
        ]
    )
    if not raw:
        return OPTIONAL
    fields = raw.decode().split("\0")
    if fields.pop():
        raise ValueError("incomplete diff")
    jobs = set()
    for meta, path in zip(fields[::2], fields[1::2], strict=True):
        old, new, _, _, status = meta.split()
        if status not in {"A", "D", "M"} or {old[1:], new} - {"000000", "100644"}:
            jobs.update(OPTIONAL)
        jobs.update(impact(path))
    return jobs


def check(results):
    if set(results) != REQUIRED | OPTIONAL:
        raise ValueError("missing or unexpected job")
    outputs = results["plan"]["outputs"]
    if set(outputs) != OPTIONAL or set(outputs.values()) - {"true", "false"}:
        raise ValueError("missing or invalid plan")
    for job, record in results.items():
        expected = "success" if job in REQUIRED or outputs[job] == "true" else "skipped"
        if record["result"] != expected:
            raise ValueError(f"{job}: expected {expected}, got {record['result']}")
        if expected == "success" and job not in {"plan", "unit"}:
            if record.get("outputs", {}).get("checked") != "success":
                raise ValueError(
                    f"{job}: reusable workflow missing completion evidence"
                )


if __name__ == "__main__":
    if sys.argv[1:] == ["plan"]:
        selected = classify(
            json.loads(Path(os.environ["GITHUB_EVENT_PATH"]).read_text()),
            os.environ["GITHUB_SHA"],
        )
        print("Optional jobs:", sorted(selected))
        with open(os.environ["GITHUB_OUTPUT"], "a") as output:
            for job in sorted(OPTIONAL):
                print(f"{job}={str(job in selected).lower()}", file=output)
    elif sys.argv[1:] == ["check"]:
        check(json.loads(os.environ["RESULTS"]))
    else:
        raise SystemExit("expected plan or check")
