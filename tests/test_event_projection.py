"""A real two-replica synthetic archive supplies the approved worker projection."""

from dataclasses import asdict, replace
from pathlib import Path
import unittest
from unittest.mock import patch
import test_macro_archive as fixture

from fertile_finance.core.macro_event import FIELDS, row_digest
from fertile_finance.core.research_plan import decode, digest, encode
from fertile_finance.domain.decision_window import decision_signal
from fertile_finance.runtime.research.macro_projection import join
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

    def test_synthetic_tape_uses_real_full_sessions_in_both_seasons(self):
        for template in ("intraday-direction-v1", "expiry-pricing-v1"):
            req = replace(
                sample_request(template, 4102444800),
                train=114,
                validation=3,
                lookbacks=(2, 3, 111),
            )
            rows = list(_synthetic_rows(req))
            self.assertEqual(len(rows), 228)
            for row in rows:
                _local_session(req, row)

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

    def test_simultaneous_indicators_keep_the_approved_order_and_overlap_once(self):
        request = replace(
            sample_request("event-surprise-v1", 4102444800), snapshot="0" * 64
        )
        events, tape = [], []
        for day, row in enumerate(_synthetic_rows(request)):
            del row["available_ns"], row["recorded_ns"]
            pair = row["observation"].pop("events")
            for i, measure in enumerate(("head", "core")):
                series = [
                    {k: item[k] for k in FIELDS} | {"measure": measure} for item in pair
                ]
                events.extend(series)
                trigger = series[-1]
                tape.append(
                    row
                    | {k: trigger[k] for k in ("series", "measure", "period")}
                    | {
                        "event_sha256": row_digest(trigger),
                        "ref": f"{2 * day + i:064x}",
                    }
                )
        raw = b"".join(encode(row) + b"\n" for row in tape)
        records = self.area / "joined"
        spec = self.write("spec", asdict(request))
        params = dict(
            spec=spec,
            tape=self.write("tape", raw),
            tape_sha256=digest(raw),
            config=self.history.config,
            checkpoint=self.history.publish(events),
        )
        audit = self.invoke("macro-input", output=records, **params)
        self.assertEqual(
            [decode(line)["ref"] for line in records.read_bytes().splitlines()],
            [row["ref"] for row in tape],
        )
        self.assertEqual(
            self.invoke("macro-input", output=self.area / "replayed", **params), audit
        )
        approval = self.write(
            "grant",
            {
                "schema": "projection-grant.v1",
                "design": request.design,
                "input_sha256": audit["input_sha256"],
                "license_digest": digest(b"paired"),
                "record_local": True,
                "cross_device": True,
                "derive_non_display": True,
                "retain_outputs": True,
                "redistribute": False,
                "expires_at": request.expires_at,
            },
        )
        dev, hidden = Local(self.area / "dev"), Local(self.area / "final")
        result = self.invoke(
            "project",
            spec=spec,
            records=records,
            approval=approval,
            source=dev.root,
            holdout_source=hidden.root,
        )
        key = result["snapshot"]
        plan = EvidencePlan.load(dev.require(f"plan-{key}.json"), key)
        scores = evaluate_events(
            plan, dev.require(f"part-{plan.study}.bin"), dev.require, 2, None
        )
        self.assertEqual(scores["validation"]["evaluated"], request.validation)
        self.assertEqual(scores["validation"]["overlapping"], request.validation)

    def test_news_archive_keeps_original_text_only_in_its_licensed_boundary(self):
        req = replace(sample_request("news-window-v1", 4102444800), snapshot="0" * 64)
        row = next(_synthetic_rows(req))
        del row["available_ns"], row["recorded_ns"]
        src = row["observation"].pop("event")
        event = {k: src[k] for k in FIELDS}
        ref = "https://example.invalid/note"
        event["details"].update(
            source_ref=ref, body="synthetic article", headline="example headline"
        )
        row.update({k: event[k] for k in ("series", "measure", "period")})
        row["event_sha256"] = row_digest(event)
        raw = encode(row) + b"\n"
        self.history.grant["retain_news_text"] = True
        self.history.reset_config()
        out = self.area / "approved"
        self.invoke(
            "macro-input",
            spec=self.write("spec", asdict(req)),
            tape=self.write("tape", raw),
            tape_sha256=digest(raw),
            config=self.history.config,
            checkpoint=self.history.publish([event]),
            output=out,
        )
        data = out.read_bytes()
        for text in (ref, "synthetic article", "example headline"):
            self.assertNotIn(text.encode(), data)
        projected = decode(data[:-1])["observation"]["event"]
        self.assertEqual(projected["details"]["source_ref"], digest(ref.encode()))
        self.assertEqual(projected["details"]["archive_sha256"], row_digest(event))
        self.assertEqual(projected["row_sha256"], row_digest(projected))
        self.assertNotEqual(row_digest(event), row_digest(projected))
        self.assertEqual(
            self.history.read(event["available_ns"])[0]["details"], event["details"]
        )

    def test_split_policy_arrivals_excluded_for_both_anchors_and_metric_order(self):
        req = replace(
            sample_request("decision-window-v1", 4102444800),
            visibility="recorded",
            snapshot="0" * 64,
        )
        row = next(_synthetic_rows(req))
        prior, current = [
            {k: e[k] for k in FIELDS} for e in row["observation"].pop("events")
        ]
        del row["recorded_ns"], row["available_ns"]
        at = int(current["available_ns"])
        for second in ("upper", "ceiling"):
            self.history = fixture.MacroHistory()
            self.history.setUp()
            self.addCleanup(self.history.doCleanups)
            base = prior | {"series": second}
            event = current | {"series": second}
            other = event | {"measure": second, "previous": "100", "value": "99"}
            with patch(
                "fertile_finance.data_layer.macro_archive.time_ns", return_value=at - 1
            ):
                self.history.publish(
                    [base | {"value": "80"}, base | {"measure": second, "value": "100"}]
                )
            event.update(previous="80", value="81")
            with patch(
                "fertile_finance.data_layer.macro_archive.time_ns", return_value=at
            ):
                self.history.publish([event])
            with patch(
                "fertile_finance.data_layer.macro_archive.time_ns", return_value=at + 1
            ):
                pin = self.history.publish([other])
            for offset, anchor in enumerate((event, other)):
                item = (
                    row
                    | {k: anchor[k] for k in ("series", "period", "measure")}
                    | {
                        "event_sha256": row_digest(anchor),
                        "decision_ns": str(at + offset),
                    }
                )
                result = join(item, req, self.history.archive.read, pin)
                projected = result["observation"]
                if offset == 0:
                    self.assertEqual(projected, {"gap": "insufficient_evidence"})
                else:
                    self.assertEqual(
                        decision_signal(projected["events"], "recorded", at + 1),
                        "insufficient_evidence",
                    )
                public = join(
                    item | {"decision_ns": str(at)},
                    replace(req, visibility="public"),
                    self.history.archive.read,
                    pin,
                )
                self.assertEqual(
                    decision_signal(public["observation"]["events"], "public", at),
                    "insufficient_evidence",
                )

    def test_duplicate_policy_tapes_rejected_before_output(self):
        req = replace(
            sample_request("decision-window-v1", 4102444800), snapshot="0" * 64
        )
        row = next(_synthetic_rows(req))
        events = row["observation"].pop("events")
        pin = self.history.publish([{k: e[k] for k in FIELDS} for e in events])
        del row["recorded_ns"], row["available_ns"]
        event = events[-1]
        row.update({k: event[k] for k in ("series", "period", "measure")})
        row["event_sha256"] = event["row_sha256"]
        raw = encode(row | {"ref": "1" * 64}) + b"\n"
        row["observation"]["marks"][-1]["price"] = "101"
        raw += encode(row | {"ref": "2" * 64}) + b"\n"
        output = self.area / "blocked"
        with self.assertRaisesRegex(ValueError, "Duplicate policy"):
            self.invoke(
                "macro-input",
                output=output,
                spec=self.write("policy-spec", asdict(req)),
                tape=self.write("policy-tape", raw),
                tape_sha256=digest(raw),
                config=self.history.config,
                checkpoint=pin,
            )
        self.assertFalse(output.exists())

    def test_publish_decisions_joins_only_the_earlier_matching_metric_and_group(self):
        req = replace(
            sample_request("decision-window-v1", 4102444800), snapshot="0" * 64
        )
        rows = list(_synthetic_rows(req))
        events = [rows[0]["observation"]["events"][0]] + [
            row["observation"]["events"][-1] for row in rows
        ]
        released = [{k: e[k] for k in FIELDS} for e in events]
        # Two sides of a rate corridor, one release, shared sign.
        corridor = [row | {"measure": "upper"} for row in released]
        pin = self.history.publish(list(reversed(released + corridor)))
        tape = []
        for row, event in zip(rows, events[1:], strict=True):
            del row["available_ns"], row["recorded_ns"]
            del row["observation"]["events"]
            tape.append(
                row
                | {k: event[k] for k in ("series", "measure", "period")}
                | {"event_sha256": event["row_sha256"]}
            )
        raw = b"".join(encode(z) + b"\n" for z in tape)
        past = self.area / "intake"
        args = dict(
            spec=self.write("policy-spec", asdict(req)),
            tape=self.write("policy-tape", raw),
            tape_sha256=digest(raw),
            config=self.history.config,
            checkpoint=pin,
        )
        audit = self.invoke("macro-input", output=past, **args)
        self.assertEqual(audit["observations"], len(rows))
        self.assertEqual(audit["input_sha256"], digest(past.read_bytes()))
        for j, line in enumerate(past.read_bytes().splitlines(), 1):
            x = decode(line)
            group = x["observation"]["events"]
            self.assertEqual(len(group), 4)
            self.assertEqual(group[0]["row_sha256"], events[j - 1]["row_sha256"])
            expected = (
                1 if int(released[j]["value"]) < int(released[j - 1]["value"]) else -1
            )
            self.assertEqual(
                decision_signal(group, "public", int(x["decision_ns"])), expected
            )
            self.assertTrue(all(item["checkpoint"] == pin for item in group))
        # This intake is later than every decision. It cannot inform the historical tape.
        args["spec"] = self.write(
            "policy-recorded", asdict(replace(req, visibility="recorded"))
        )
        with self.assertRaises(ValueError):
            self.invoke("macro-input", output=self.area / "blocked", **args)
        self.assertFalse((self.area / "blocked").exists())

    def test_news_withdrawal_survives_a_period_change_during_late_intake(self):
        request = replace(
            sample_request("news-window-v1", 4102444800), snapshot="0" * 64
        )
        row = next(_synthetic_rows(request))
        article = row["observation"].pop("event")
        initial = {key: article[key] for key in FIELDS}
        del row["available_ns"], row["recorded_ns"]
        t = int(row["decision_ns"])
        removed = initial | {
            "kind": "withdrawn",
            "period": "moved",
            "available_ns": str(t + 1),
            "details": initial["details"]
            | {"revision": "2", "published_ns": str(t + 1), "captured_ns": str(t + 1)},
        }
        pin = self.history.publish([initial, removed])
        row.update({key: article[key] for key in ("series", "measure", "period")})
        row["event_sha256"] = article["row_sha256"]

        def project(visibility, name):
            raw = encode(row) + b"\n"
            return self.invoke(
                "macro-input",
                spec=self.write(
                    "spec-" + name, asdict(replace(request, visibility=visibility))
                ),
                tape=self.write("tape-" + name, raw),
                tape_sha256=digest(raw),
                config=self.history.config,
                checkpoint=pin,
                output=self.area / name,
            )

        self.assertEqual(project("public", "early")["observations"], 1)
        item = decode((self.area / "early").read_bytes()[:-1])
        row["decision_ns"] = item["recorded_ns"]
        # Both versions first arrived together, so the old story may not open a recorded window.
        late = int(row["decision_ns"])
        request = replace(request, as_of_ns=str(late + 10**13))
        with self.assertRaises(ValueError):
            project("recorded", "stale")
        self.assertFalse((self.area / "stale").exists())
