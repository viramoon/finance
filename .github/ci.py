"""Plan Finance daily checks from the checked-out Git tree and verify their results."""

import json
import os
from pathlib import Path
import subprocess
import sys

OPTIONAL = {"unit", "rust", "api"}
REQUIRED = {"plan", "docs", "guard"}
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
    if path.startswith(
        ("protocol/", "crates/finance-api/", "crates/finance-market-protocol/")
    ) or path in {"Cargo.toml", "Cargo.lock"}:
        return {"unit", "rust", "api"}
    if (
        path.startswith("crates/")
        or path.endswith(".rs")
        or path == "rust-toolchain.toml"
    ):
        return {"unit", "rust"}
    # Unmapped and build inputs cannot opt an ordinary run into native builds.
    return {"unit"}


def classify(event, sha):
    if "pull_request" not in event:
        head = subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()
        if event["ref"] != "refs/heads/main" or event["after"] != sha or head != sha:
            raise ValueError("checkout does not match the main push")
        return changed_jobs(event["before"], sha)
    pr = event["pull_request"]
    base, head = pr["base"]["sha"], pr["head"]["sha"]
    parents = subprocess.check_output(
        ["git", "rev-list", "--parents", "-1", "HEAD"], text=True
    )
    if parents.split() != [sha, base, head]:
        raise ValueError("checkout does not match the PR merge, base and head")
    if event["action"] == "ready_for_review" or (
        event["action"] == "edited" and "base" not in event["changes"]
    ):
        return set()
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
        return {"unit"}
    fields = raw.decode().split("\0")
    if fields.pop():
        raise ValueError("incomplete diff")
    jobs = set()
    for meta, path in zip(fields[::2], fields[1::2], strict=True):
        old, new, _, _, status = meta.split()
        if status not in {"A", "D", "M"} or {old[1:], new} - {"000000", "100644"}:
            jobs.add("unit")
        jobs.update(impact(path))
    return jobs


def check(results):
    if (REQUIRED | OPTIONAL) - results.keys():
        raise ValueError("missing check")
    outputs = results["plan"]["outputs"]
    if set(outputs) != OPTIONAL or set(outputs.values()) - {"true", "false"}:
        raise ValueError("missing or invalid plan")
    for name in REQUIRED | OPTIONAL:
        expected = (
            "success" if name in REQUIRED or outputs[name] == "true" else "skipped"
        )
        if results[name]["outcome"] != expected:
            raise ValueError(
                f"{name}: expected {expected}, got {results[name]['outcome']}"
            )


if __name__ == "__main__":
    if sys.argv[1:] == ["plan"]:
        selected = classify(
            json.loads(Path(os.environ["GITHUB_EVENT_PATH"]).read_text()),
            os.environ["GITHUB_SHA"],
        )
        print("Daily checks:", sorted(selected))
        with open(os.environ["GITHUB_OUTPUT"], "a") as output:
            for job in sorted(OPTIONAL):
                print(f"{job}={str(job in selected).lower()}", file=output)
    elif sys.argv[1:] == ["check"]:
        check(json.loads(os.environ["RESULTS"]))
    else:
        raise SystemExit("expected plan or check")
