"""Exercise the real Git diff and the caller/reusable workflow interface."""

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
        self.assertEqual(ci.impact("crates/finance-api/src/read_stream.rs"), {"api"})
        self.assertEqual(
            ci.impact("protocol/v1/market-ws.schema.json"), {"api", "unit"}
        )
        for path in (
            "sql/backtest-queue.sql",
            "crates/finance-api/tests/subaccount_execution_api.rs",
            "python/fertile_finance/runtime/subaccount_risk.py",
            "python/fertile_finance/runtime/live_execution.py",
            "tests/test_ingest_recovery.py",
        ):
            self.assertEqual(ci.impact(path), {"api", "source"}, path)

    def test_build_inputs_unknown_and_workflow_changes(self):
        wheel = workflow("nautilus-wheel.yml")[True]["push"]["paths"]
        for path in [
            *wheel,
            ".github/ci.py",
            ".github/workflows/ci.yml",
            "new/build.md",
            ".agents/skills/example/scripts/run.sh",
            "Cargo.lock",
        ]:
            self.assertEqual(ci.impact(path), ci.OPTIONAL, path)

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
            self.assertEqual(ci.changed_jobs(f"{head}^", head), {"api", "unit"})
            git("switch", "-q", "main")
            git("merge", "-q", "--no-ff", "-m", "merge", "topic")
            sha = git("rev-parse", "HEAD")
            event = {
                "action": "synchronize",
                "pull_request": {"base": {"sha": base}, "head": {"sha": head}},
            }
            self.assertEqual(ci.classify(event, sha), {"unit", "api"})
            with self.assertRaises(ValueError):
                ci.classify(event, head)
            event.update(action="edited", changes={"body": {"from": "old"}})
            self.assertEqual(ci.classify(event, sha), set())
            event["changes"]["base"] = {}
            self.assertEqual(ci.classify(event, sha), {"unit", "api"})
            self.assertEqual(ci.changed_jobs(base, base), ci.OPTIONAL)
            git("update-index", "--chmod=+x", "AGENTS.md")
            git("commit", "-qm", "mode change")
            self.assertEqual(ci.changed_jobs(sha, "HEAD"), ci.OPTIONAL)
            os.chdir(previous)


def results(selected):
    records = {}
    for key in ci.REQUIRED | ci.OPTIONAL:
        run = key in selected or key in ci.REQUIRED
        records[key] = {
            "result": "success" if run else "skipped",
            "outputs": {"checked": "success"} if run else {},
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
                        actual[name]["result"] = status
                    else:
                        del actual[name]
                    with (
                        self.subTest(job=name, status=status),
                        self.assertRaises(ValueError),
                    ):
                        ci.check(actual)

    def test_missing_plan_or_child_output_and_unplanned_build(self):
        for name in ("plan", "guard", "docs", "api", "source", "wheel", "review"):
            actual = results(ci.OPTIONAL)
            actual[name]["outputs"] = {}
            with self.assertRaises(ValueError):
                ci.check(actual)
        actual = results(set())
        actual["source"] = results(ci.OPTIONAL)["source"]
        with self.assertRaises(ValueError):
            ci.check(actual)

    def test_pr_only_concurrency_and_checks(self):
        caller = workflow("ci.yml")
        self.assertEqual(set(caller[True]), {"pull_request"})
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
        jobs = caller["jobs"]
        self.assertEqual(set(jobs["summary"]["needs"]), set(jobs) - {"summary"})
        self.assertEqual(jobs["summary"]["if"], "${{ always() }}")
        self.assertIn("Finance PR metadata", jobs["summary"]["name"])
        self.assertEqual(set(jobs["plan"]["outputs"]), ci.OPTIONAL)
        self.assertEqual(jobs["plan"]["steps"][0]["with"]["fetch-depth"], 0)
        for name in ci.OPTIONAL:
            self.assertIn(f"needs.plan.outputs.{name} != 'false'", jobs[name]["if"])
            self.assertIn("needs.guard.outputs.checked == 'success'", jobs[name]["if"])
        for name in ("docs", "guard", "api", "source", "wheel", "review"):
            child = workflow(Path(jobs[name]["uses"]).name)
            self.assertNotIn("pull_request", child[True])
            self.assertIn("checked", child[True]["workflow_call"]["outputs"])
            terminal = list(child["jobs"].values())[-1]
            self.assertIn("checked=success", terminal["steps"][-1]["run"])

    def test_standalone_builds_and_wheel_provenance(self):
        for name in ("nautilus-source", "api"):
            trigger = workflow(name + ".yml")[True]
            self.assertEqual(trigger["push"]["branches"], ["ha-runthrough"])
            self.assertIn("workflow_dispatch", trigger)
        self.assertIn("schedule", workflow("nautilus-upstream.yml")[True])
        wheel = workflow("nautilus-wheel.yml")
        self.assertEqual(wheel[True]["push"]["branches"], ["main"])
        self.assertIn("workflow_dispatch", wheel[True])
        self.assertEqual(
            wheel["jobs"]["wheel"]["strategy"]["matrix"]["mode"], ["ci-pr", "release"]
        )
        self.assertEqual(wheel["jobs"]["compare"]["needs"], "wheel")
        for job in wheel["jobs"].values():
            self.assertNotIn("if", job)
