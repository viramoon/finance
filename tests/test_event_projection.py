"""A real two-replica synthetic archive supplies the approved worker projection."""

from dataclasses import asdict, replace
from pathlib import Path
import unittest
import test_macro_archive as fixture

from fertile_finance.core.macro_event import FIELDS
from fertile_finance.core.research_plan import digest, encode
from fertile_finance.core.study_evidence import EvidencePlan, sample_request
from fertile_finance.domain.event_trial import evaluate_events
from fertile_finance.runtime.research.distributed import launch, parser
from fertile_finance.runtime.research.event_inputs import (
    _local_session,
    _synthetic_rows,
)
from fertile_finance.runtime.research.storage import Local


class JoinedInput(unittest.TestCase):
    def setUp(self):
        self.history = fixture.MacroHistory()
        self.history.setUp()
        self.addCleanup(self.history.doCleanups)
        self.area = Path(self.history.root).resolve()

    def invoke(self, operation, **args):
        argv = [operation]
        for key, value in args.items():
            argv.extend(["--" + key.replace("_", "-"), str(value)])
        return launch(parser().parse_args(argv))

    def write(self, name, value):
        path = self.area / name
        path.write_bytes(value if isinstance(value, bytes) else encode(value))
        path.chmod(0o600)
        return path

    def test_actual_session_boundary_on_black_friday_and_thanksgiving(self):
        for template, key in (
            ("intraday-direction-v1", "session_close_ns"),
            ("expiry-pricing-v1", "expiry_ns"),
        ):
            request = sample_request(template, 4102444800)
            close = 1_700_848_800_000_000_000  # 2023-11-24 13:00:00 America/New_York.
            day = 86_400_000_000_000
            row = next(_synthetic_rows(request))
            row.update(decision_ns=str(close - 3600_000_000_000), through_ns=str(close))
            row["observation"][key] = str(close)
            _local_session(request, row)
            for delta in (1, 3600_000_000_000):
                row["observation"][key] = str(close + delta)
                with self.assertRaises(ValueError):
                    _local_session(request, row)
            row["observation"][key] = str(close - day)
            row.update(
                decision_ns=str(int(row["decision_ns"]) - day),
                through_ns=str(close - day),
            )
            with self.assertRaises(ValueError):
                _local_session(request, row)

    def test_join_to_a_historical_checkpoint_then_replay_after_revision(self):
        request = replace(
            sample_request("event-surprise-v1", 4102444800), snapshot="0" * 64
        )
        spec = self.write("plan", asdict(request))
        master = []
        tape = []
        for r in _synthetic_rows(request):
            del r["available_ns"], r["recorded_ns"]
            events = r["observation"].pop("events")
            master.extend({k: e[k] for k in FIELDS} for e in events)
            trigger = events[-1]
            tape.append(
                r
                | {k: trigger[k] for k in ("series", "measure", "period")}
                | {"event_sha256": trigger["row_sha256"]}
            )
        raw = b"".join(encode(row) + b"\n" for row in tape)
        tape_file = self.write("tape", raw)
        pin = self.history.publish(master)
        args = dict(
            spec=spec,
            tape=tape_file,
            tape_sha256=digest(raw),
            config=self.history.config,
            checkpoint=pin,
        )
        records = self.area / "joined"
        audit = self.invoke("macro-input", output=records, **args)
        self.assertEqual(audit["observations"], len(tape))
        self.assertEqual(audit["checkpoint"], pin)
        preview = self.invoke(
            "review-input",
            spec=spec,
            records=records,
            input_sha256=audit["input_sha256"],
        )
        self.assertEqual(preview["design"], request.design)
        grant = self.write(
            "approval",
            {
                "schema": "projection-grant.v1",
                "design": preview["design"],
                "input_sha256": preview["input_sha256"],
                "license_digest": digest(b"approved synthetic trading tape and events"),
                "record_local": True,
                "derive_non_display": True,
                "cross_device": True,
                "retain_outputs": True,
                "redistribute": False,
                "expires_at": request.expires_at,
            },
        )
        dev, hidden = Local(self.area / "dev"), Local(self.area / "hidden")
        summary = self.invoke(
            "project",
            spec=spec,
            records=records,
            approval=grant,
            source=dev.root,
            holdout_source=hidden.root,
        )
        key = summary["snapshot"]
        plan = EvidencePlan.load(dev.require("plan-" + key + ".json"), key)
        self.assertEqual(plan.checkpoint, pin)
        data = dev.require(f"part-{plan.study}.bin")
        before = evaluate_events(plan, data, dev.require, 2, None)
        self.assertEqual(before["validation"]["evaluated"], request.validation)
        self.history.grant["version"] = "example-v2"
        self.history.reset_config()
        new = self.history.publish(
            [
                master[1]
                | {
                    "kind": "revision",
                    "value": "10",
                    "available_ns": str(int(master[1]["available_ns"]) + 5),
                }
            ]
        )
        self.assertNotEqual(pin, new)
        self.assertEqual(
            self.invoke("macro-input", output=self.area / "original", **args), audit
        )
        self.assertEqual((self.area / "original").read_bytes(), records.read_bytes())
        self.assertEqual(evaluate_events(plan, data, dev.require, 2, None), before)
        for delta in [
            {"tape_sha256": "a" * 64},
            {"checkpoint": "a" * 64},
            {
                "spec": self.write(
                    "recorded", asdict(replace(request, visibility="recorded"))
                )
            },
        ]:
            with self.assertRaises((ValueError, OSError)):
                self.invoke(
                    "macro-input", output=self.area / "denied", **(args | delta)
                )
            self.assertFalse((self.area / "denied").exists())
