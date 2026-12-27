"""Exercise the real Git diff and the caller/reusable workflow interface."""

import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest

import yaml

GITHUB = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(GITHUB))
import ci


def workflow(name):
    return yaml.safe_load((GITHUB / "workflows" / name).read_text())


class PlanTests(unittest.TestCase):
    def test_documentation_only(self):
        for path in (
            "AGENTS.md",
            "README.md",
            "docs/README.md",
            "docs/adr/example.md",
            "tests/fixtures/historical/factors-and-fred.md",
            "crates/finance-collector/fixtures/binance/README.md",
            ".agents/skills/example/SKILL.md",
            ".github/ISSUE_TEMPLATE/feature.md",
        ):
            self.assertEqual(ci.impact(path), set(), path)

    def test_isolated_modules_contracts_and_execution(self):
        self.assertEqual(
            ci.impact("python/fertile_finance/domain/event_returns.py"), {"unit"}
        )
        for path in (
            "crates/finance-api/src/read_stream.rs",
            "crates/finance-api/tests/subaccount_execution_api.rs",
            "crates/finance-market-protocol/src/lib.rs",
            "Cargo.lock",
            "protocol/v1/market-ws.schema.json",
            "protocol/v3/event.schema.json",
        ):
            self.assertEqual(ci.impact(path), {"api", "unit", "rust"}, path)
        self.assertEqual(ci.impact("crates/finance-ib/src/lib.rs"), {"rust", "unit"})
        for path in (
            "sql/backtest-queue.sql",
            "python/fertile_finance/runtime/subaccount_risk.py",
            "python/fertile_finance/runtime/live_execution.py",
            "tests/test_ingest_recovery.py",
        ):
            self.assertEqual(ci.impact(path), {"unit"}, path)

    def test_build_inputs_unknown_and_workflow_changes(self):
        for path in (
            ".github/ci.py",
            ".github/workflows/ci.yml",
            ".github/workflows/nautilus-wheel.yml",
            "new/build.md",
            ".agents/skills/example/scripts/run.sh",
            "scripts/export-option-history-review-sources.sh",
            "scripts/export-execution-review-source.sh",
            "scripts/native-build.sh",
            "vendor/nautilus_trader",
            "patches/nautilus.json",
            "uv.lock",
            "pyproject.toml",
            "tests/test_nautilus_governance.py",
        ):
            self.assertEqual(ci.impact(path), {"unit"}, path)

    def test_real_merge_rename_delete_mixed_and_event_identity(self):
        with TemporaryDirectory() as root:
            previous = Path.cwd()
            os.chdir(root)
            self.addCleanup(os.chdir, previous)

            def git(*args):
                return subprocess.check_output(["git", *args], text=True).strip()

            git("init", "-q", "-b", "main")
            git("config", "user.name", "CI test")
            git("config", "user.email", "ci@example.invalid")
            for path in (
                "tests/test_event_returns.py",
                "crates/finance-api/src/read_stream.rs",
                "AGENTS.md",
                "docs/demo.md",
            ):
                Path(path).parent.mkdir(parents=True, exist_ok=True)
                Path(path).write_text(path)
            git("add", ".")
            git("commit", "-qm", "base")
            base = git("rev-parse", "HEAD")
            git("switch", "-qc", "topic")
            git("mv", "tests/test_event_returns.py", "docs/moved\nfile.md")
            git("commit", "-qm", "rename to docs")
            self.assertEqual(ci.changed_jobs(base, "HEAD"), {"unit"})
            git("rm", "-q", "crates/finance-api/src/read_stream.rs")
            git("mv", "docs/demo.md", "tests/test_macro_events.py")
            git("commit", "-qm", "delete and rename from docs")
            head = git("rev-parse", "HEAD")
            self.assertEqual(ci.changed_jobs(f"{head}^", head), {"api", "unit", "rust"})
            git("switch", "-q", "main")
            git("merge", "-q", "--no-ff", "-m", "merge", "topic")
            sha = git("rev-parse", "HEAD")
            event = {
                "action": "synchronize",
                "pull_request": {"base": {"sha": base}, "head": {"sha": head}},
            }
            self.assertEqual(ci.classify(event, sha), {"api", "unit", "rust"})
            with self.assertRaises(ValueError):
                ci.classify(event, head)
            event.update(action="edited", changes={"body": {"from": "old"}})
            self.assertEqual(ci.classify(event, sha), set())
            event["changes"]["base"] = {}
            self.assertEqual(ci.classify(event, sha), {"api", "unit", "rust"})
            event.update(action="ready_for_review")
            self.assertEqual(ci.classify(event, sha), set())
            push = {"ref": "refs/heads/main", "before": base, "after": sha}
            self.assertEqual(ci.classify(push, sha), {"unit", "rust", "api"})
            for invalid in ({"ref": "refs/heads/topic"}, {"after": head}):
                with self.assertRaises(ValueError):
                    ci.classify(push | invalid, sha)
            self.assertEqual(ci.changed_jobs(base, base), {"unit"})
            git("update-index", "--chmod=+x", "AGENTS.md")
            git("commit", "-qm", "mode change")
            self.assertEqual(ci.changed_jobs(sha, "HEAD"), {"unit"})
            os.chdir(previous)


def results(selected):
    records = {}
    for key in ci.REQUIRED | ci.OPTIONAL:
        run = key in selected or key in ci.REQUIRED
        records[key] = {
            "outcome": "success" if run else "skipped",
            "outputs": {},
        }
    records["plan"]["outputs"] = {
        key: str(key in selected).lower() for key in ci.OPTIONAL
    }
    return records


class WorkflowTests(unittest.TestCase):
    def test_selected_jobs_cannot_disappear_or_skip(self):
        for selected in (set(), {"api"}, ci.OPTIONAL):
            ci.check(results(selected))
            for name in selected | ci.REQUIRED:
                for status in ("failure", "cancelled", "skipped", None):
                    actual = results(selected)
                    if status:
                        actual[name]["outcome"] = status
                    else:
                        del actual[name]
                    with (
                        self.subTest(job=name, status=status),
                        self.assertRaises(ValueError),
                    ):
                        ci.check(actual)

    def test_missing_plan_or_invalid_output_and_unplanned_build(self):
        for outputs in ({}, {"unit": "false"}, dict.fromkeys(ci.OPTIONAL, "invalid")):
            actual = results(ci.OPTIONAL)
            actual["plan"]["outputs"] = outputs
            with self.assertRaises(ValueError):
                ci.check(actual)
        actual = results(set())
        actual["api"] = results(ci.OPTIONAL)["api"]
        with self.assertRaises(ValueError):
            ci.check(actual)

    def test_daily_concurrency_and_checks(self):
        caller = workflow("ci.yml")
        self.assertEqual(set(caller[True]), {"pull_request", "push"})
        self.assertEqual(caller[True]["push"], {"branches": ["main"]})
        trigger = caller[True]["pull_request"]
        self.assertEqual(set(trigger), {"types"})
        self.assertIn("edited", trigger["types"])
        group = caller["concurrency"]["group"]
        for token in (
            "github.repository",
            "github.workflow",
            "github.run_attempt == 1 && github.event.pull_request.number || github.run_id",
            "metadata",
            "code",
        ):
            self.assertIn(token, group)
        cancel = caller["concurrency"]["cancel-in-progress"]
        self.assertIn("github.event.action == 'synchronize'", cancel)
        self.assertIn("github.run_attempt == 1", cancel)
        self.assertEqual(set(caller["jobs"]), {"summary"})
        job = caller["jobs"]["summary"]
        self.assertIn("Finance CI summary", job["name"])
        self.assertIn("Finance PR metadata", job["name"])
        self.assertIn(
            "github.event.pull_request.base.sha || github.event.before",
            job["env"]["BASE_SHA"],
        )
        steps = job["steps"]
        self.assertEqual(steps[0]["with"]["fetch-depth"], 0)
        self.assertFalse(steps[0]["with"]["submodules"])
        self.assertEqual(steps[1]["id"], "guard")
        self.assertEqual(steps[-1]["if"], "${{ always() }}")
        self.assertIn("toJSON(steps)", steps[-1]["env"]["RESULTS"])
        self.assertIn(".github/ci.py check", steps[-1]["run"])
        checks = {step["id"]: step for step in steps if "id" in step}
        self.assertEqual(set(checks), ci.REQUIRED | ci.OPTIONAL)
        for name in ci.OPTIONAL:
            self.assertEqual(checks[name]["if"], f"steps.plan.outputs.{name} == 'true'")
        for name in ci.REQUIRED:
            self.assertNotIn("if", checks[name])
        for step in steps:
            self.assertNotIn("continue-on-error", step)
            self.assertFalse(step.get("uses", "").startswith("./"))
        for key, tokens in {
            "guard": ["data_guard.py range", "test_data_guard.py"],
            "docs": ["check_docs.py", ".github/tests"],
            "unit": [
                "ruff check",
                "check_python_layers",
                "test_live_execution",
                "test_accounts",
                "test_market_protocol",
            ],
            "rust": ["cargo fmt", "finance-market-protocol"],
            "api": ["read_contract", "read_stream", "option_flow_stream_contract"],
        }.items():
            for token in tokens:
                self.assertIn(token, checks[key]["run"])
        for command in (
            "--workspace",
            "scripts/build.sh",
            "nautilus-wheel-ci.sh",
            "check-api-e2e.py",
        ):
            self.assertNotIn(command, str(steps))

    def test_manual_full_validation_checks_completion_and_failures(self):
        full = workflow("full.yml")
        self.assertEqual(set(full[True]), {"workflow_dispatch"})
        jobs = full["jobs"]
        self.assertEqual(set(jobs), {"summary", "source", "api", "review"})
        summary = jobs["summary"]
        self.assertEqual(set(summary["needs"]), set(jobs) - {"summary"})
        self.assertEqual(summary["if"], "${{ always() }}")
        for name in summary["needs"]:
            child = workflow(Path(jobs[name]["uses"]).name)
            self.assertNotIn("pull_request", child[True])
            self.assertNotIn("push", child[True])
            self.assertIn("workflow_dispatch", child[True])
            self.assertIn("checked", child[True]["workflow_call"]["outputs"])
            terminal = list(child["jobs"].values())[-1]
            self.assertIn("checked=success", terminal["steps"][-1]["run"])

        def check_full(records):
            return subprocess.run(
                ["bash", "-eo", "pipefail", "-c", summary["steps"][-1]["run"]],
                env={
                    **os.environ,
                    "RESULTS": json.dumps(records),
                    "GITHUB_STEP_SUMMARY": os.devnull,
                },
                capture_output=True,
            ).returncode

        success = {"result": "success", "outputs": {"checked": "success"}}
        complete = dict.fromkeys(summary["needs"], success)
        self.assertEqual(check_full(complete), 0)
        for name in summary["needs"]:
            incomplete = complete.copy()
            del incomplete[name]
            self.assertNotEqual(check_full(incomplete), 0)
            for override in (
                {"result": "failure"},
                {"result": "cancelled"},
                {"result": "skipped"},
                {"outputs": {}},
            ):
                self.assertNotEqual(
                    check_full(complete | {name: success | override}), 0
                )

    def test_standalone_builds_and_wheel_provenance(self):
        self.assertIn("schedule", workflow("nautilus-upstream.yml")[True])
        wheel = workflow("nautilus-wheel.yml")
        self.assertEqual(set(wheel[True]), {"workflow_dispatch", "workflow_call"})
        self.assertEqual(
            wheel["jobs"]["wheel"]["strategy"]["matrix"]["mode"], ["ci-pr", "release"]
        )
        self.assertEqual(wheel["jobs"]["compare"]["needs"], "wheel")
        for job in wheel["jobs"].values():
            self.assertNotIn("if", job)
        names = {
            step["with"]["name"]
            for job in wheel["jobs"].values()
            for step in job["steps"]
            if "upload-artifact" in step.get("uses", "")
        }
        self.assertEqual(
            names,
            {
                "nautilus-${{ matrix.mode }}",
                "evidence-${{ matrix.mode }}",
                "nautilus-comparison",
            },
        )
        source = str(workflow("nautilus-source.yml")["jobs"])
        for heavy in (
            "scripts/build.sh",
            "test_live_execution.py",
            "scripts/check-api-e2e.py",
            "collector_drill.py",
            "test-job-recovery.py",
        ):
            self.assertIn(heavy, source)
        self.assertIn(
            "cargo test --workspace --locked", str(workflow("api.yml")["jobs"])
        )
