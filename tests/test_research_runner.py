"""No market fixtures, CUDA, production credentials or trade stack required."""

from dataclasses import asdict, replace
from datetime import datetime
from decimal import Decimal, localcontext
from importlib import import_module
from importlib.util import find_spec
from io import BytesIO
import json
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import time
import unittest
from unittest.mock import patch
from zipfile import ZipFile

from fertile_finance.core.research_plan import Plan, decode, digest, encode
from fertile_finance.data_layer.research_snapshot import panel, sessions, synthetic
from fertile_finance.domain.daily_ridge import _ppm, cross_products, evaluate_trial, fit
from fertile_finance.research_runner import execute, parser
from fertile_finance.runtime.research.journal import Journal, bind, controller_id
from fertile_finance.runtime.research.machine import Machine
from fertile_finance.runtime.research.package import WORKER_MODULES, worker_package
from fertile_finance.runtime.research.publish import Study, authorize, prepare
from fertile_finance.runtime.research.storage import Local
from fertile_finance.runtime.research.worker import hardware


class ResearchTest(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name).resolve()
        self.local = Local(self.root / "controller")
        self.expiry = int(time.time()) + 3600
        self.study = prepare(expires_at=self.expiry, lookbacks=(2, 5))
        self.plan = self.study.plan
        self.study.publish(self.local)

    def call(self, action, *options) -> dict:
        args = parser().parse_args(
            [action, "--root", str(self.local.root), "--plan", self.plan.key, *options]
        )
        with self.local.locked():
            outcome = execute(args, self.local)
            assert isinstance(outcome, dict)
            return outcome

    def test_clean_zipapp_full_run_replay_and_independent_verification(self):
        self.assertEqual(worker_package(), self.study.runner)
        with ZipFile(BytesIO(self.study.runner)) as zipfile:
            modules = {
                n.removeprefix("fertile_finance/")
                for n in zipfile.namelist()
                if not n.endswith("__init__.py") and n != "__main__.py"
            }
            self.assertEqual(modules, set(WORKER_MODULES))
        with localcontext() as ctx:
            ctx.prec = 6
            summary = self.call("run")
        self.assertEqual(summary["attempts"], 3)
        self.assertEqual(summary["winner"], 2)
        self.assertEqual(summary["out_of_sample"]["periods"], 29)
        self.assertEqual(
            summary["out_of_sample"]["net_return"],
            "0.040232613510869361024691888009130",
        )
        self.assertEqual(
            summary["out_of_sample"]["ic_counts"], {"1": 29, "5": 25, "20": 10}
        )
        self.assertEqual(self.call("verify")["trials"], 3)
        with patch.object(
            Machine, "submit", side_effect=AssertionError("already committed")
        ):
            self.assertEqual(self.call("run"), summary)
        self.assertEqual(self.call("status"), summary)
        path = self.local.root / f"run-{self.plan.key}-1-result.json"
        path.write_bytes(path.read_bytes()[:-1])
        for action in ("run", "verify", "status"):
            with self.assertRaises(ValueError):
                self.call(action)

    def test_no_arbitrary_plan_fields_duplicates_floats_or_code(self):
        for changes in (
            {"script": "pass"},
            {"lookbacks": [True]},
            {"lookbacks": [2, 2]},
            {"cost_bps": "NaN"},
            {"cost_bps": 5.0},
            {"attempt_seconds": True},
            {"max_attempts": 20},
            {"device": "TPU"},
            {"template": "https://example.invalid"},
            {"train_end": self.plan.validation_end},
        ):
            raw = encode({**asdict(self.plan), **changes})
            with (
                self.subTest(changes=changes),
                self.assertRaises((ValueError, TypeError)),
            ):
                Plan.load(raw, digest(raw))
        for blob in (b'{"a":0,"a":1}', b'{"a":NaN}', b'{"a":1.0}'):
            with self.assertRaises(ValueError):
                decode(blob)
        with self.assertRaises(ValueError):
            Study.fetch(self.local, replace(self.plan, runner="a" * 64))
        with self.assertRaises(ValueError):
            authorize(replace(self.plan, study="a" * 64), None)
        with self.assertRaises(ValueError):
            authorize(replace(self.plan, expires_at=1), None)
        with self.assertRaises(ValueError):
            self.call("run", "--allow-colab")

    def test_point_in_time_marks_missing_dates_and_membership_conflicts(self):
        rows = synthetic(42)
        for pos, value in (
            (1, 0.1),
            (1, "0"),
            (2, rows[2][0]),
            (3, rows[2][0]),
            (4, 1),
            (5, rows[2][0]),
            (6, rows[2][0]),
        ):
            mutated = synthetic(42)[:3]
            mutated[1][1][0][pos] = value
            with self.subTest(pos=pos), self.assertRaises(ValueError):
                sessions(encode(mutated))
        with self.assertRaises(ValueError):
            sessions(encode([rows[0], rows[0]]))
        rows[1][1].pop()
        with self.assertRaises(ValueError):
            sessions(encode(rows[:2]))
        unseen = decode(self.study.holdout)
        prior = decode(self.study.study)[-1][1][0]
        unseen[0][1][0][4:] = [not prior[4], *prior[5:]]
        changed = encode(unseen)
        with self.assertRaisesRegex(ValueError, "vintage"):
            panel(
                replace(self.plan, holdout=digest(changed)), self.study.study, changed
            )

    def test_training_does_not_use_first_validation_return_or_holdout(self):
        rows, train, validation = panel(self.plan, self.study.study)
        model = evaluate_trial(self.plan, rows, train, validation, 2, None)
        rows[train].closes["SYN-01"] = Decimal("1000")
        changed = evaluate_trial(self.plan, rows, train, validation, 2, None)
        self.assertEqual(model["weights"], changed["weights"])
        self.assertEqual(model["train"], changed["train"])
        self.assertNotEqual(model["validation"], changed["validation"])
        with self.assertRaisesRegex(ValueError, "holdout"):
            evaluate_trial(
                self.plan,
                *panel(self.plan, self.study.study, self.study.holdout),
                2,
                None,
            )

    def test_exact_ppm_and_integer_safety(self):
        prior = Decimal("800000000000000000.0000000000000000")
        for current, expected in (
            ("800000400000000000.0000000000000000", 0),
            ("800000400000000000.0000000000000001", 1),
            ("800001199999999999.9999999999999999", 1),
            ("800001200000000000.0000000000000000", 2),
        ):
            self.assertEqual(_ppm(Decimal(current), prior), expected)
        self.assertEqual(
            cross_products([(10**6, -(10**6), 10**6)] * 60_000)[0], 6 * 10**16
        )

    @unittest.skipUnless(find_spec("torch"), "Optional PyTorch arithmetic cross-check")
    def test_tensor_reductions_match_decimal_reference(self):
        torch = import_module("torch")
        rows, train, _ = panel(self.plan, self.study.study)
        for device in ["cpu"] + (["cuda:0"] if torch.cuda.is_available() else []):

            def tensor(values):
                return torch.tensor(values, dtype=torch.int64, device=device)

            for lag in self.plan.lookbacks:
                self.assertEqual(fit(rows[:train], lag), fit(rows[:train], lag, tensor))

    def test_no_cpu_fallback_or_unpinned_torch(self):
        with self.assertRaises(ValueError):
            replace(self.plan, device="T4")
        gpu = replace(self.plan, device="T4", torch_version="2.10.0")
        with patch("fertile_finance.runtime.research.worker.import_module") as load:
            load.return_value.__version__ = "2.10.0"
            load.return_value.cuda.is_available.return_value = False
            with self.assertRaises(RuntimeError):
                hardware(gpu)
            load.return_value.cuda.is_available.return_value = True
            load.return_value.cuda.get_device_name.return_value = "NVIDIA L4"
            with self.assertRaises(RuntimeError):
                hardware(gpu)

    def test_no_fabricated_results_even_with_self_consistent_hashes(self):
        real = Machine.submit

        def altered(machine, task):
            record = decode(real(machine, task))["record"]
            record["result"]["weights"] = ["999", "999"]
            record["result"]["validation"]["rank_ic_1"] = "999"
            return encode({"record": record, "sha256": digest(encode(record))})

        with (
            patch.object(Machine, "submit", altered),
            self.assertRaisesRegex(ValueError, "recomputation"),
        ):
            self.call("run")
        self.assertEqual(self.call("status")["completed"], 0)
        self.assertFalse(list(self.local.root.glob("*frozen*")))

    def test_private_paths_and_controller_lock(self):
        with self.assertRaises(ValueError):
            Local(Path("relative"))
        with self.assertRaises(ValueError):
            Local(Path(__file__).resolve().parent)
        link = self.root / "alias"
        link.symlink_to(self.local.root)
        with self.assertRaises(ValueError):
            Local(link)
        with self.local.locked(), self.assertRaises(BlockingIOError):
            with Local(self.local.root).locked():
                self.fail("two controllers")
        with self.assertRaises(ValueError):
            self.local.put("../escape", b"denied")

    def test_attempt_budget_is_charged_before_worker_start(self):
        with patch.object(
            Machine, "submit", side_effect=RuntimeError("lost worker")
        ) as submit:
            for _ in range(self.plan.max_attempts):
                with self.assertRaisesRegex(RuntimeError, "lost worker"):
                    self.call("run")
            with self.assertRaisesRegex(RuntimeError, "budget exhausted"):
                self.call("run")
        self.assertEqual(submit.call_count, self.plan.max_attempts)
        self.assertEqual(self.call("status")["remaining"], 0)

    def test_pending_notebook_is_idempotent_and_executes_cleanly(self):
        note = self.call("notebook")
        self.assertEqual(note, self.call("notebook"))
        self.assertTrue(self.call("status")["notebook_pending"])
        with self.assertRaisesRegex(RuntimeError, "Outstanding"):
            self.call("run")
        content = json.loads((self.local.root / note["notebook"]).read_bytes())
        script = "".join(content["cells"][1]["source"])
        self.assertNotIn("holdout.bin", script)
        self.assertNotIn("drive.mount", script)
        self.assertEqual(content["cells"][1]["outputs"], [])
        fake_colab = self.root / "google" / "colab"
        fake_colab.mkdir(parents=True)
        (fake_colab / "files.py").write_text("def download(path): pass")
        subprocess.run(
            [sys.executable, "-S", "-c", script], cwd=self.root, check=True, env={}
        )
        output = self.root / f"research-{self.plan.key}-1.txt"
        result = self.call("accept", "--confirm-stopped", "--result", str(output))
        self.assertEqual(result["completed"], 1)
        next_note = self.call("notebook")
        self.assertEqual(next_note["attempt"], 2)
        self.call("abandon", "--attempt", "2", "--confirm-stopped")
        self.assertEqual(self.call("run")["attempts"], 4)

    def test_expired_approval_cannot_open_parquet(self):
        with patch("fertile_finance.runtime.research.publish.read_file") as read:
            with self.assertRaises(PermissionError):
                prepare(
                    parquet=self.root / "input.parquet",
                    grant=self.root / "grant",
                    expires_at=1,
                )
            read.assert_not_called()

    @unittest.skipUnless(find_spec("pyarrow"), "Publisher requires Arrow")
    def test_parquet_calendar_approval_and_destination_binding(self):
        pa = import_module("pyarrow")
        pq = import_module("pyarrow.parquet")
        stamp = pa.timestamp("us", tz="UTC")
        schema = pa.schema(
            [
                ("decision_ts", stamp),
                ("asset_id", pa.string()),
                ("close", pa.decimal128(34, 16)),
                ("observation_ts", stamp),
                ("first_available_ts", stamp),
                ("is_member", pa.bool_()),
                ("membership_effective_ts", stamp),
                ("membership_available_ts", stamp),
            ]
        )
        sample = synthetic(1)
        records = []
        for day, marks in sample:
            ts = datetime.fromisoformat(day)
            for asset, price, _, _, member, _, _ in marks:
                records.append(
                    dict(
                        zip(
                            schema.names,
                            [ts, asset, Decimal(price), ts, ts, member, ts, ts],
                            strict=True,
                        )
                    )
                )
        path = self.root / "input.parquet"
        pq.write_table(pa.Table.from_pylist(records, schema=schema), path)

        def publish(approval=None):
            return prepare(
                parquet=path,
                expires_at=self.expiry,
                price_basis="unadjusted",
                grant=approval,
            )

        with self.assertRaises(PermissionError):
            publish()
        grant = self.root / "approval"

        def approve(data):
            grant.write_text(json.dumps(data))
            grant.chmod(0o600)

        decision = {
            "record_local": True,
            "derive_non_display": True,
            "redistribute": False,
            "prices_comparable": True,
            "retain_research_outputs": True,
            "source_sha256": digest(path.read_bytes()),
            "calendar_sha256": digest(encode([r[0] for r in sample][1:])),
            "expires_at": self.expiry,
            "evidence": "synthetic test",
            "price_basis": "unadjusted",
            "drive_input": "local",
            "drive_output": "local",
        }
        approve(decision)
        with self.assertRaisesRegex(ValueError, "digest"):
            publish(grant)
        decision["calendar_sha256"] = digest(encode([r[0] for r in sample]))
        approve(decision)
        published = publish(grant)
        self.assertIn(b".0000000000000000", published.study)
        plan = published.plan
        with self.assertRaises(PermissionError):
            authorize(plan, grant)
        identity = controller_id(self.local, create=True)
        decision.update(plan=plan.key, controller=identity)
        approve(decision)

        def check(account=None):
            authorize(
                plan,
                grant,
                inputs=self.local,
                outputs=self.local,
                controller=identity,
                account=account,
            )

        check()
        with self.assertRaises(PermissionError):
            check("other@example.invalid")
        expected = "controller@example.invalid"
        decision.update(
            hosted_colab=True, colab_account_sha256=digest(expected.encode())
        )
        approve(decision)
        with self.assertRaises(PermissionError):
            check("other@example.invalid")
        check(expected)
        grant.chmod(0o644)
        with self.assertRaises(ValueError):
            check()
        approve({**decision, "redistribute": True})
        with self.assertRaises(PermissionError):
            check()

    def test_deadline_and_recheck_on_complete(self):
        self.call("run")
        journal = Journal(
            self.plan, bind(self.local, self.local, self.plan, readonly=True)
        )
        with patch("time.time", return_value=self.expiry + 1):
            with self.assertRaises(ValueError):
                journal.run(Machine(self.root, self.study))
        with patch("time.time", return_value=self.expiry - 1):
            with self.assertRaisesRegex(ValueError, "insufficient time"):
                Journal(self.plan, self.local).reserve()

    def test_missing_reservation_cannot_reopen_budget_or_completed_trial(self):
        self.call("run", "--validation-only")
        reserved = self.local.root / f"run-{self.plan.key}-1-start.json"
        reserved.unlink()
        with patch.object(
            Machine, "submit", side_effect=AssertionError("must not retry")
        ):
            for action in ("status", "verify", "run"):
                with self.assertRaisesRegex(ValueError, "Incomplete attempt ledger"):
                    self.call(action)

    def test_validation_summary_is_anchored_to_candidate_receipts(self):
        self.call("run", "--validation-only")
        path = self.local.root / f"run-{self.plan.key}-validation.json"
        review = decode(path.read_bytes())
        review["winner"] = 999
        path.write_bytes(encode(review))
        with self.assertRaisesRegex(ValueError, "Invalid validation summary"):
            self.call("run")

    def test_revocation_after_first_recomputation_prevents_second_trial(self):
        self.call("run")
        revoked = False

        def check():
            if revoked:
                raise PermissionError("grant revoked")

        def recompute(*args):
            nonlocal revoked
            result = evaluate_trial(*args)
            revoked = True
            return result

        journal = Journal(self.plan, self.local, check)
        with patch(
            "fertile_finance.runtime.research.journal.evaluate_trial",
            side_effect=recompute,
        ) as compute:
            with self.assertRaisesRegex(PermissionError, "revoked"):
                journal.replay(self.study)
            self.assertEqual(compute.call_count, 1)

    def test_real_snapshots_reject_all_manual_actions_before_journal_access(self):
        plan = replace(self.plan, source="parquet", price_basis="unadjusted")
        with (
            patch("fertile_finance.research_runner.load_plan", return_value=plan),
            patch(
                "fertile_finance.research_runner.bind",
                side_effect=AssertionError("journal write"),
            ),
            patch.object(Study, "fetch", side_effect=AssertionError("read inputs")),
        ):
            for args in (
                ("notebook",),
                ("accept", "--result", "unused", "--confirm-stopped"),
                ("abandon", "--attempt", "1", "--confirm-stopped"),
            ):
                with self.assertRaisesRegex(PermissionError, "synthetic"):
                    self.call(*args)

    def test_partial_restore_cannot_hide_unfinished_notebook(self):
        self.call("notebook")
        marker = self.local.root / f"run-{self.plan.key}-1-manual.json"
        original = marker.read_bytes()
        marker.unlink()
        with self.assertRaisesRegex(ValueError, "Incomplete manual"):
            self.call("status")
        with self.assertRaisesRegex(ValueError, "Incomplete manual"):
            self.call("run")
        marker.write_bytes(original)
        self.call("abandon", "--attempt", "1", "--confirm-stopped")
        abandoned = self.local.root / f"run-{self.plan.key}-1-abandoned.json"
        abandoned.write_bytes(b"{}")
        with self.assertRaisesRegex(ValueError, "Inconsistent manual"):
            self.call("run")

    def test_controller_accepts_verified_hosted_worker_version(self):
        real = Machine.submit

        def hosted(machine, task):
            record = decode(real(machine, task))["record"]
            record["environment"]["python"] = "3.13.18"
            machine.environment = record["environment"]
            return encode({"record": record, "sha256": digest(encode(record))})

        with patch("platform.python_version", return_value="3.13.18"):
            self.assertEqual(hardware(self.plan)[0]["python"], "3.13.18")
        with (
            patch("platform.python_version", return_value="3.11.9"),
            self.assertRaises(RuntimeError),
        ):
            hardware(self.plan)
        with patch.object(Machine, "submit", hosted):
            self.assertEqual(self.call("run")["attempts"], 3)
        self.assertEqual(self.call("verify")["trials"], 3)
