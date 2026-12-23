"""No real storage or accounts. Exercise both controlled and fixture transports."""

from copy import deepcopy
from dataclasses import asdict, replace
from decimal import Decimal, localcontext
from fractions import Fraction
from contextlib import redirect_stderr
from io import BytesIO, StringIO
from pathlib import Path
from tempfile import TemporaryDirectory
import time
import unittest
from unittest.mock import patch
from zipfile import ZipFile

from test_distributed_recovery import SyntheticRemote
from test_event_predictions import MAXIMUM, PEAK, UNIT, ticks
from test_event_returns import (
    BOUNDARIES,
    CANCELLATIONS,
    COST,
    MEAN_COST,
    expected,
    rounded,
)

from fertile_finance.core.research_decimal import RESEARCH_CONTEXT
from fertile_finance.core.research_plan import decode, digest, encode, MAX_RECORD
from fertile_finance.core.study_request import example
from fertile_finance.core.study_evidence import (
    CATEGORIES,
    DAY_NS,
    EvidencePlan,
    EvidenceRequest,
    experiment,
    load_request,
    sample_request,
)
from fertile_finance.data_layer.event_projection import (
    filename,
    index,
    partition,
    read_rows,
)
from fertile_finance.domain.event_windows import (
    Pair,
    Window,
    european_value,
    observation,
)
from fertile_finance.domain.event_trial import evaluate_events, validate_result
from fertile_finance.runtime.research import event_inputs, reporting, storage
from fertile_finance.runtime.research.event_inputs import (
    _synthetic_rows,
    project,
    synthetic_plan,
    verify_simulation,
)
from fertile_finance.runtime.research.events import View
from fertile_finance.runtime.research.exchange import Exchange, MissingInput, engine
from fertile_finance.runtime.research.node import Node
from fertile_finance.runtime.research.package import worker_package, EVENT_MODULES
from fertile_finance.runtime.research.publish import prepare
from fertile_finance.runtime.research.resources import (
    Monitor,
    fixture_policy,
    fixture_sample,
)
from fertile_finance.runtime.research.storage import Local

D = Decimal
TEMPLATE = "event-surprise-v1"
EXPIRY = 4102444800


class EvidenceTest(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name).resolve()
        self.dev, self.vault = Local(self.root / "dev"), Local(self.root / "vault")
        self.r = sample_request(TEMPLATE, EXPIRY)

    def write(self, name, value):
        file = self.root / name
        file.write_bytes(value if isinstance(value, bytes) else encode(value))
        file.chmod(0o600)
        return file

    def peer(self, name, request, *, final=False, config=None, grant=None):
        state = Local(self.root / name)
        ex = Exchange.connect(state, config, None if config else self.root / "share")
        if config:
            monitor = Monitor(
                state,
                self.write(name + "-policy", asdict(fixture_policy())),
                self.write(name + "-sample", asdict(fixture_sample(int(time.time())))),
                isolated=False,
            )
        else:
            monitor = Monitor(state, None, None, isolated=True)
        node = Node(
            ex,
            monitor,
            grant=grant,
            only=request.key,
            phase="holdout" if final else "candidate",
            final_source=self.vault if final else None,
        )
        self.addCleanup(node.close)
        return node

    def test_cross_language_wire_and_daily_byte_identity(self):
        self.assertEqual(
            self.r.key,
            "6be7a11f06a10a6b68b02c491955e67132c989d2d5d78a77f6ba2e3e1cca4f28",
        )
        self.assertEqual(
            engine(), "1db21362bb0d82c96a9e154cf7098ee0cf9f2a316fd61008e9716954ab7252f5"
        )
        self.assertEqual(
            digest(worker_package()),
            "ab78b19565eceb48f572cbfe5d7508157fc590310dc480c98111344e5670cc1d",
        )
        daily = example(2000000000)
        self.assertEqual(
            daily.key,
            "d0042e137d7c57b6944576c2e6a908e4ff71a0749b361e866b35d880a7d7820b",
        )
        for r in [daily, self.r]:
            self.assertEqual(load_request(encode(asdict(r)), r.key), r)
        with ZipFile(BytesIO(worker_package(TEMPLATE))) as z:
            self.assertEqual(
                {n for n in z.namelist() if "__" not in n},
                {"fertile_finance/" + n for n in EVENT_MODULES},
            )
            self.assertFalse(
                any("storage" in n or "gateway" in n for n in z.namelist())
            )
        self.assertNotEqual(engine(TEMPLATE), engine())
        with self.assertRaises(ValueError):
            worker_package("echo")
        for k, v in [
            ("schema", "research.v2"),
            ("category", "intraday"),
            ("timezone", "America/New_York"),
            ("as_of_ns", "1704067200.000000001"),
            ("latency_ns", 1),
            ("latency_ns", "-1"),
            ("source_id", "../demo"),
            ("source_id", "a非"),
            ("instrument", "x"),
            ("window_ns", "0"),
            ("window_ns", "01"),
            ("window_ns", "9" * 4096),
            ("grant", True),
            ("visibility", "live"),
            ("verification", "historical"),
            ("compute", "gpu_only"),
            ("model", "other"),
            ("card_digest", None),
            ("as_of_ns", "9223372036854775808"),
            ("cost_bps", "0.00000000000000001"),
            ("budget", "unlimited"),
            ("trials", 4),
        ]:
            with self.subTest(key=k), self.assertRaises((TypeError, ValueError)):
                raw = encode(asdict(self.r) | {k: v})
                load_request(raw, digest(raw))
        dup = encode(asdict(self.r)).replace(b"{", b'{"visibility":"public",', 1)
        with self.assertRaises(ValueError):
            load_request(dup, digest(dup))

    def test_cli_rejects_abbreviations_without_printing_values(self):
        from fertile_finance.runtime.research.distributed import parser

        for argv in [
            ["worker", "--root", "/synthetic", "--ph", "candidate"],
            ["example", "--template", "private-example"],
            ["worker", "--root", "/synthetic", "--request", "private-example"],
        ]:
            errors = StringIO()
            with redirect_stderr(errors), self.assertRaises(SystemExit) as result:
                parser().parse_args(argv)
            self.assertEqual(result.exception.code, 2)
            self.assertEqual(
                errors.getvalue(), '{"status":"blocked","reason":"invalid_arguments"}\n'
            )

    def test_every_template_in_separate_isolated_workers_through_report(self):
        publisher = Exchange.connect(
            Local(self.root / "pub"), None, self.root / "share"
        )
        assert isinstance(publisher.inputs, Local)
        daily = publisher.publish(example(EXPIRY))
        for i, t in enumerate(CATEGORIES):
            with self.subTest(template=t):
                request = replace(
                    sample_request(t, EXPIRY), research_id="sample-" + str(i)
                )
                m = publisher.publish(request)
                self.assertIn(request.key, publisher.manifests())
                self.assertIn(daily.request.key, publisher.manifests())
                self.assertEqual(
                    len(list(publisher.inputs.root.glob("v2-release-*"))), 1
                )
                self.assertFalse(
                    (publisher.inputs.root / f"part-{m.plan.holdout}.bin").exists()
                )
                dev = self.peer("node-" + str(i), request)
                reviewer = self.peer("audit-" + str(i), request, final=True)
                self.assertEqual(reviewer.once(), "idle")
                with patch.object(
                    event_inputs, "synthetic_plan", side_effect=AssertionError
                ):
                    self.assertEqual(
                        [dev.once() for _ in range(4)], ["accepted"] * 3 + ["idle"]
                    )
                self.assertFalse(list(dev.ex.state.root.glob(f"*{m.plan.holdout}*")))
                self.assertEqual(reviewer.once(), "accepted")
                view = View.read(reviewer.ex, m, int(time.time()))
                progress = reporting.snapshot(
                    reviewer.ex, view, None, monitor=reviewer.monitor, source=self.vault
                )
                self.assertEqual(progress["status"], "complete")
                self.assertEqual(progress["verdict"], "simulation")
                self.assertNotIn("finding", progress)
                event = progress["event_finding"]
                self.assertGreater(event["evaluated"], 0)
                self.assertEqual(event["development_sha256"], m.plan.study)
                self.assertEqual(event["code_sha256"], m.plan.runner)
                raw = reviewer.ex.state.require(
                    "report-" + progress["report"] + ".json", 1 << 20
                )
                self.assertEqual(digest(raw), progress["report"])
                report = decode(raw)
                self.assertEqual(report["schema"], "event-evidence.v1")
                self.assertEqual(report["spec"]["card_digest"], request.card_digest)
                self.assertNotIn(b"rank_ic", raw)
                self.assertIn("no_significance", report["limits"])
                self.assertIn("no_factor_approval", report["limits"])

    def test_worker_cannot_accept_the_next_lag_after_a_local_package_change(self):
        from fertile_finance.runtime.research import exchange

        request = sample_request("news-window-v1", EXPIRY)
        ex = Exchange.connect(Local(self.root / "pub"), None, self.root / "share")
        release = ex.publish(request)
        node = self.peer("worker", request)
        self.assertEqual(node.once(), "accepted")
        original = worker_package(request.template)
        with patch.object(exchange, "worker_package", return_value=original + b" "):
            with self.assertRaisesRegex(ValueError, "Unsupported engine"):
                release.load_input(node.ex, None)
            self.assertEqual(node.once(), "idle")
            self.assertEqual(node.ledger.count(request.key), 1)
        self.assertEqual(node.once(), "accepted")

    def test_unscored_phases_keep_verified_exclusion_counts_without_a_verdict(self):
        for phase in ("validation", "holdout"):
            request = replace(
                sample_request("prediction-audit-v1", EXPIRY), research_id=phase
            )

            def incomplete(r):
                for i, row in enumerate(_synthetic_rows(r)):
                    if r.key == request.key and (
                        phase == "validation"
                        and r.train <= i < r.train + r.validation
                        or phase == "holdout"
                        and i >= r.train + r.validation
                    ):
                        row["observation"] = {"gap": "missing_partition"}
                    yield row

            with (
                self.subTest(phase=phase),
                patch.object(event_inputs, "_synthetic_rows", incomplete),
            ):
                ex = Exchange.connect(
                    Local(self.root / ("pub-" + phase)), None, self.root / "share"
                )
                m = ex.publish(request)
                candidate = self.peer("dev-" + phase, request)
                evaluator = self.peer("audit-" + phase, request, final=True)
                self.assertEqual([candidate.once() for _ in range(3)], ["accepted"] * 3)
                before = View.read(ex, m, int(time.time()))
                if phase == "holdout":
                    self.assertNotIn("event_gaps", reporting.snapshot(ex, before, None))
                    self.assertEqual(evaluator.once(), "accepted")
                else:
                    self.assertEqual(evaluator.once(), "idle")
                    self.assertFalse(before.final_key)
                view = View.read(ex, m, int(time.time()))
                result = reporting.snapshot(ex, view, None)
                self.assertEqual(
                    (result["status"], result["reason"]), ("blocked", "no_score")
                )
                self.assertEqual((result["report"], result["verdict"]), ("", "unknown"))
                self.assertNotIn("event_finding", result)
                n = 8 if phase == "holdout" else request.validation
                self.assertEqual(
                    result["event_gaps"],
                    {
                        "phase": phase,
                        "evaluated": 0,
                        "excluded": n,
                        "exclusions": {"missing_partition": n},
                    },
                )
                with patch.object(
                    reporting, "check_grant", side_effect=PermissionError
                ):
                    self.assertNotIn("event_gaps", reporting.snapshot(ex, view, None))

    def test_content_keys_and_no_access_to_future_rows_in_candidate_check(self):
        p = synthetic_plan(self.r, self.dev, self.vault)

        def bounded(r):
            for i, x in enumerate(_synthetic_rows(r)):
                if i == r.train + r.validation:
                    raise AssertionError("early reveal")
                yield x

        with patch.object(event_inputs, "_synthetic_rows", side_effect=bounded):
            verify_simulation(self.r, p)
        for change in [
            {"card_digest": "a" * 64},
            {"visibility": "recorded"},
            {"as_of_ns": str(int(self.r.as_of_ns) + 1)},
            {"latency_ns": "2"},
            {"instrument": "QQQ"},
            {"source_id": "other"},
            {"method": "random"},
            {"seed": 3},
            {"cost_bps": "5.01"},
            {"window_ns": "1200000000000"},
        ]:
            r = replace(self.r, **change)
            with self.assertRaises(ValueError):
                r.bind(p)
            self.assertNotEqual(
                experiment(synthetic_plan(r, self.dev, self.vault), 2), experiment(p, 2)
            )
        self.assertNotEqual(
            experiment(p, 2), experiment(replace(p, runner="0" * 64), 2)
        )
        with self.assertRaises(ValueError):
            verify_simulation(self.r, replace(p, study="f" * 64))
        with self.assertRaises(ValueError):
            evaluate_events(p, b"", self.dev.require, 2, ["3", p.design])

    def test_paired_rolls_exclusions_and_impossible_receipt(self):
        w = Window(2)
        w.add(1, 3, Pair(True, False, "a"))
        w.add(2, 4, Pair(False, True, "a"))
        w.add(3, 4, Pair(False, False, "b"))
        w.add(5, 6, "withdrawn")
        w.add(6, 9, Pair(True, False, "a"))
        y = w.result()
        self.assertEqual((y["evaluated"], y["joint_misses"], y["score"]), (3, 1, "0.5"))
        self.assertEqual(y["reasons"], {"overlap": 1, "withdrawn": 1})
        self.assertEqual(y["groups"], {"a": [2, 2, 0], "b": [1, 0, 0]})
        self.assertIsNone(Window(3).result()["hit_rate"])
        p = synthetic_plan(self.r, self.dev, self.vault)
        result = evaluate_events(
            p, self.dev.require(f"part-{p.study}.bin"), self.dev.require, 2, None
        )
        validate_result(p, result, 2, final=False)
        extra = deepcopy(result)
        extra["validation"].update(excluded=1, reasons={"private": 1})
        with self.assertRaises(ValueError):
            validate_result(p, extra, 2, final=False)
        group = extra["train"]["groups"]
        group["private"] = group.pop(next(iter(group)))
        extra["validation"] = result["validation"]
        with self.assertRaises(ValueError):
            validate_result(p, extra, 2, final=False)
        for k, v in [
            ("hit_rate", "0"),
            ("score", "NaN"),
            ("joint_misses", 10),
            ("overlapping", 1),
            ("mean_net_return", None),
        ]:
            bad = deepcopy(result)
            bad["validation"][k] = v
            with self.assertRaises(ValueError):
                validate_result(p, bad, 2, final=False)

    def test_independent_expiry_price_and_execution_boundaries(self):
        # One ACT/365 day at zero carry. Independent high-precision reference.
        for right in ("call", "put"):
            mark = european_value(D(100), D(100), D(".20"), D(0), DAY_NS, right)
            self.assertLess(abs(mark - D("0.41762995960262")), D("1e-13"))
        with self.assertRaises(ValueError):
            european_value(D(100), D(100), D(0), D(0), DAY_NS, "call")
        r = sample_request("expiry-pricing-v1", EXPIRY)
        p = synthetic_plan(r, self.dev, self.vault)
        row = next(_synthetic_rows(r))
        self.assertIsInstance(observation(p, row, int(r.as_of_ns)), Pair)
        for k, v, reason in [
            ("quote_ns", row["decision_ns"], "expiry_mismatch"),
            (
                "quote_ns",
                str(int(row["decision_ns"]) + int(r.window_ns) + 2),
                "expiry_mismatch",
            ),
            ("expiry_ns", str(int(row["through_ns"]) + DAY_NS), "expiry_mismatch"),
            ("size", "0", "untradable"),
            ("bid", "0.24", "untradable"),
            ("bid", "0.111", "untradable"),
            ("iv", "0.60", "iv_outside_quote"),
        ]:
            changed = deepcopy(row)
            changed["observation"][k] = v
            self.assertEqual(observation(p, changed, int(r.as_of_ns)), reason)
        close_plus_one = str(int(row["decision_ns"]) + 6 * 3600_000_000_000 + 1)
        row.update(through_ns=close_plus_one, settled_ns=close_plus_one)
        row["observation"]["expiry_ns"] = close_plus_one
        self.assertEqual(observation(p, row, int(r.as_of_ns)), "expiry_mismatch")
        row["observation"]["strike"] = "private"
        with self.assertRaises(ValueError):
            observation(p, row, int(r.as_of_ns))

    def test_earnings_basis_intraday_and_prediction_vintages(self):
        from fertile_finance.core.macro_event import row_digest

        for category in ("earnings", "macro"):
            r = replace(self.r, category=category)
            p = synthetic_plan(r, self.dev, self.vault)
            row = next(_synthetic_rows(r))
            cutoff = int(row["settled_ns"])
            with localcontext(RESEARCH_CONTEXT):
                self.assertIsInstance(observation(p, row, cutoff), Pair)
                with self.assertRaises(ValueError):
                    observation(p, row, cutoff - 1)
                with self.assertRaises(ValueError):
                    observation(
                        p,
                        row | {"available_ns": str(int(row["decision_ns"]) + 1)},
                        cutoff,
                    )
                forecast = row["observation"]["events"][0]
                if category == "earnings":
                    forecast["details"]["split_basis"] = "later"
                else:
                    forecast["unit"] = "USD"
                forecast["row_sha256"] = row_digest(forecast)
                self.assertEqual(
                    observation(p, row, cutoff), "missing_comparable_snapshot"
                )
        r = sample_request("intraday-direction-v1", EXPIRY)
        p = synthetic_plan(r, self.dev, self.vault)
        row = next(_synthetic_rows(r))
        row["observation"]["session_close_ns"] = row["decision_ns"]
        self.assertEqual(observation(p, row, int(r.as_of_ns)), "outside_session")
        row["observation"]["entry"] = "private"
        with self.assertRaises(ValueError):
            observation(p, row, int(r.as_of_ns))
        with self.assertRaises(ValueError):
            replace(r, window_ns="1")
        r = sample_request("prediction-audit-v1", EXPIRY)
        p = synthetic_plan(r, self.dev, self.vault)
        row = next(_synthetic_rows(r))
        row["observation"]["origin"] = "self_report"
        self.assertEqual(observation(p, row, int(r.as_of_ns)), "self_report")
        row["observation"]["revised_ns"] = row["settled_ns"]
        with self.assertRaises(ValueError):
            observation(p, row, int(r.as_of_ns))
        row["observation"] = {"gap": "unsettled"}
        self.assertEqual(observation(p, row, 0), "unsettled")

    def projection(self, request=None, *, mutate=None, approve=True):
        r = replace(request or self.r, snapshot="0" * 64)
        rows = list(_synthetic_rows(r))
        if mutate:
            mutate(rows)
        content = b"".join(encode(row) + b"\n" for row in rows)
        grant = {
            "schema": "projection-grant.v1",
            "design": r.design,
            "input_sha256": digest(content),
            "license_digest": digest(b"simulated-use"),
            "record_local": True,
            "derive_non_display": True,
            "cross_device": approve,
            "retain_outputs": True,
            "redistribute": False,
            "expires_at": EXPIRY,
        }
        result = project(
            spec=self.write("spec", asdict(r)),
            records=self.write("records", content),
            approval=self.write("approval", grant),
            source=self.dev.root,
            holdout_source=self.vault.root,
        )
        bound = load_request(result["content"].encode(), result["request"])
        self.assertIsInstance(bound, EvidenceRequest)
        assert isinstance(bound, EvidenceRequest)
        self.assertEqual(bound.snapshot, result["snapshot"])
        return bound

    def test_projection_grants_bounded_rows_and_prepublication_cut(self):
        with self.assertRaises(PermissionError):
            self.projection(approve=False)
        for mutate in [
            lambda rows: rows[0].update(extra="hidden"),
            lambda rows: rows[-1].update(extra="unknown_holdout_field"),
            lambda rows: rows[-1].update(benchmark=False),
            lambda rows: rows[-1]["observation"]["events"][0].update(value="17"),
            lambda rows: rows[-1].update(recorded_ns="0"),
            lambda rows: rows[0].update(settled_ns=rows[self.r.train]["decision_ns"]),
            lambda rows: rows[self.r.train].update(settled_ns=rows[-1]["decision_ns"]),
            lambda rows: rows[0].update(observation={"payload": "body"}),
            lambda rows: rows[0].update(benchmark=False),
            lambda rows: rows[0]["observation"]["events"][0]["details"].update(
                body="not for distribution"
            ),
            lambda rows: rows.insert(1, rows[0]),
            lambda rows: rows.reverse(),
        ]:
            with self.assertRaises(ValueError):
                self.projection(mutate=mutate)
            self.assertFalse(list(self.dev.root.glob("plan-*")))
            self.assertFalse(list(self.dev.root.iterdir()))
            self.assertFalse(list(self.vault.root.iterdir()))
        with self.assertRaises(ValueError):
            partition(
                [{"too_big": "x" * MAX_RECORD}],
                self.dev.write_part,
                phase="development",
                design=self.r.design,
                license_digest="0" * 64,
            )
        r = self.projection()
        self.assertEqual(self.projection(), r)
        p = EvidencePlan.load(
            self.dev.require("plan-" + r.snapshot + ".json"), r.snapshot
        )
        self.assertFalse((self.dev.root / ("part-" + p.holdout + ".bin")).exists())
        self.assertTrue((self.vault.root / ("part-" + p.holdout + ".bin")).exists())

    def test_indicator_tokens_distinguish_policy_steps_from_earnings_per_share(self):
        from fertile_finance.core.macro_event import row_digest
        from fertile_finance.domain.macro_events import earnings_identity

        request = sample_request("decision-window-v1", EXPIRY)
        for metric, unit in (
            ("rate_steps", "Basis Points"),
            ("rate_steps_upper", "Percentage Points"),
            ("policy_steps", "BASIS POINTS"),
        ):

            def rename(rows):
                for row in rows:
                    for event in row["observation"]["events"]:
                        event.update(measure=metric, unit=unit)
                        event["details"]["category"] = "macro"
                        event["row_sha256"] = row_digest(event)

            with self.subTest(metric=metric, unit=unit):
                bound = self.projection(request, mutate=rename)
                p = EvidencePlan.load(
                    self.dev.require(f"plan-{bound.snapshot}.json"), bound.snapshot
                )
                manifest = self.dev.require(f"part-{p.study}.bin")
                day, row = next(read_rows(p, manifest, self.dev.require, final=False))
                self.assertEqual(day, "2023-01-03")
                self.assertIsInstance(observation(p, row, int(request.as_of_ns)), Pair)
                before, current = row["observation"]["events"]
                self.assertEqual(current["unit"], unit)
                before["unit"] = unit.lower()
                before["row_sha256"] = row_digest(before)
                self.assertEqual(
                    observation(p, row, int(request.as_of_ns)), "insufficient_evidence"
                )

        def free_text(rows):
            event = rows[0]["observation"]["events"][0]
            event.update(unit="basis points updated")
            event["row_sha256"] = row_digest(event)

        with self.assertRaisesRegex(ValueError, "bounded code"):
            self.projection(request, mutate=free_text)
        for metric in (
            "EPS",
            "diluted_eps",
            "EPSBasic",
            "reportedEPS",
            "EarningsPerShareDiluted",
            "EARNINGSPERSHAREDILUTED",
            "NonGAAPEPS",
            "EPSQ2",
            "EPSTTM",
            "earnings_per_share",
            "diluted_earnings_per_share",
        ):
            self.assertTrue(earnings_identity({"measure": metric, "details": {}}))
        self.assertTrue(
            earnings_identity({"measure": "other", "details": {"issuer": "sample"}})
        )

    def test_missing_earnings_identity_cannot_enter_macro_projections(self):
        from fertile_finance.core.macro_event import row_digest

        for metric, unit in (
            ("Q1EPS", "USD/share"),
            ("EPS12M", "USD"),
            ("EPSFY1", "USD"),
            ("EPS2023", "USD"),
            ("E.P.S.", "USD"),
            ("net", "USD/share"),
            ("net", "EUR/share"),
            ("net", "USD per share"),
        ):

            def form(rows):
                for row in rows:
                    for event in row["observation"]["events"]:
                        event.update(measure=metric, unit=unit)
                        if unit == "EUR/share" and "currency" in event["details"]:
                            event["details"]["currency"] = "EUR"
                        if event["kind"] == "first":
                            event["details"].pop("category", None)
                        event["row_sha256"] = row_digest(event)

            with self.subTest(metric=metric):
                with self.assertRaisesRegex(ValueError, "Mixed event"):
                    self.projection(self.r, mutate=form)
                bound = self.projection(
                    replace(self.r, category="earnings"), mutate=form
                )
                p = EvidencePlan.load(
                    self.dev.require(f"plan-{bound.snapshot}.json"), bound.snapshot
                )
                manifest = self.dev.require(f"part-{p.study}.bin")
                _, row = next(read_rows(p, manifest, self.dev.require, final=False))
                self.assertIsInstance(observation(p, row, int(bound.as_of_ns)), Pair)

        def invalid(rows):
            event = rows[0]["observation"]["events"][0]
            event["unit"] = "EUR/share/other"
            event["row_sha256"] = row_digest(event)

        with self.assertRaisesRegex(ValueError, "bounded code"):
            self.projection(self.r, mutate=invalid)

    def test_decision_pairs_at_publication_and_delivery_boundaries(self):
        from fertile_finance.core.macro_event import row_digest
        from fertile_finance.domain.decision_window import (
            decision_history,
            decision_signal,
        )

        r = sample_request("decision-window-v1", EXPIRY)
        with self.assertRaises(ValueError):
            replace(r, category="earnings")
        plan = synthetic_plan(r, self.dev, self.vault)
        row = next(_synthetic_rows(r))
        old, current = row["observation"]["events"]
        at = int(row["decision_ns"])

        def changed(item, **kwargs):
            event = item | kwargs
            return event | {"row_sha256": row_digest(event)}

        def sign(items):
            return decision_signal(items, "public", at)

        self.assertEqual(
            decision_history([current, old], current, "public"), [old, current]
        )
        self.assertEqual(sign([current]), "insufficient_evidence")
        flat = changed(current, value=old["value"])
        self.assertEqual(sign([old, flat]), "unchanged_decision")
        self.assertEqual(
            sign([old, changed(current, unit="%")]), "insufficient_evidence"
        )
        self.assertEqual(
            sign([old, changed(current, previous="7")]), "insufficient_evidence"
        )
        self.assertEqual(
            sign([old, changed(current, previous="<80")]), "non_point_value"
        )
        pause = changed(old, available_ns=str(at - 1), kind="omitted", value=None)
        self.assertEqual(
            sign(decision_history([old, pause, current], current, "public")),
            "insufficient_evidence",
        )
        late = changed(old, recorded_ns=str(at + 1))
        self.assertEqual(
            decision_history([late, current], current, "recorded"), [current]
        )
        self.assertEqual(
            sign([changed(old, recorded_ns=str(at)), current]), sign([old, current])
        )
        with self.assertRaises(ValueError):
            decision_signal([old, current], "public", at - 1)
        with self.assertRaises(ValueError):
            decision_history(
                [old, current, changed(current, value="2")], current, "public"
            )
        upper = changed(old, measure="upper", value="100")
        current_upper = changed(current, measure="upper", value="99", previous="100")
        low = changed(current, value="79")
        release = decision_history([old, upper, low, current_upper], low, "public")
        self.assertEqual(sign(release), 1)
        release[-1] = changed(current_upper, value="101")
        self.assertEqual(sign(release), "insufficient_evidence")

        row["observation"]["events"] = [old, low]
        marks = row["observation"]["marks"]
        marks[-1]["price"] = "110"
        self.assertEqual(
            observation(plan, row, int(r.as_of_ns)),
            Pair(True, True, "positive", D("0.10") - D(r.cost_bps) / 10000),
        )
        marks[0]["ts_ns"] = str(at)
        self.assertEqual(
            observation(plan, row, int(r.as_of_ns)), "incomplete_tradable_window"
        )
        marks.reverse()
        with self.assertRaises(ValueError):
            observation(plan, row, int(r.as_of_ns))

    def test_revocation_during_preparation_and_license_misbind(self):
        build = event_inputs._build

        def revoke(*args, **kwargs):
            plan = build(*args, **kwargs)
            self.write("approval", {"revoked": True})
            return plan

        with (
            patch.object(event_inputs, "_build", revoke),
            self.assertRaises(PermissionError),
        ):
            self.projection()
        self.assertFalse(list(self.dev.root.glob("plan-*.json")))
        self.assertFalse(list(self.dev.root.iterdir()))
        self.assertFalse(list(self.vault.root.iterdir()))
        plan = synthetic_plan(self.r, self.dev, self.vault)
        for role, key, vault in [
            (False, plan.study, self.dev),
            (True, plan.holdout, self.vault),
        ]:
            with self.assertRaises(PermissionError):
                index(
                    replace(plan, license_digest="0" * 64),
                    vault.require(f"part-{key}.bin"),
                    final=role,
                )

    def test_rejected_labels_and_mid_copy_revocation_leave_only_prior_generations(self):
        request = sample_request("prediction-audit-v1", EXPIRY)
        first = self.projection(request)

        def contents():
            return {
                p: p.read_bytes()
                for root in (self.dev.root, self.vault.root)
                for p in root.iterdir()
            }

        prior = contents()
        next_request = replace(request, seed=request.seed + 1)
        split = request.train + request.validation

        def late(rows):
            rows[split - 1].update(
                through_ns=rows[split]["through_ns"],
                settled_ns=rows[split]["settled_ns"],
            )
            rows[split - 1]["observation"]["close"] = "777.123"

        with self.assertRaisesRegex(ValueError, "future labels"):
            self.projection(next_request, mutate=late)
        self.assertEqual(contents(), prior)
        original = Local.put
        copied = []

        def revoke(vault, name, data):
            original(vault, name, data)
            if vault.root in (self.dev.root, self.vault.root):
                copied.append(vault.root)
                if vault.root == self.dev.root:
                    self.write("approval", {})

        with patch.object(Local, "put", revoke), self.assertRaises(PermissionError):
            self.projection(next_request)
        self.assertIn(self.vault.root, copied)
        self.assertIn(self.dev.root, copied)
        self.assertEqual(contents(), prior)
        self.assertFalse(list(self.root.glob("compile-*")))
        self.assertEqual(self.projection(request), first)
        self.assertNotEqual(self.projection(next_request), first)

    def test_forecast_category_and_news_references_are_bounded_at_compilation(self):
        from fertile_finance.core.macro_event import row_digest

        def earnings(rows):
            for row in rows:
                for event in row["observation"]["events"]:
                    event["measure"] = "diluted_earnings_per_share"
                    event["row_sha256"] = row_digest(event)

        actual = self.projection(replace(self.r, category="earnings"), mutate=earnings)
        self.assertEqual(actual.category, "earnings")
        with self.assertRaisesRegex(ValueError, "Mixed event"):
            self.projection(self.r, mutate=earnings)
        request = sample_request("news-window-v1", EXPIRY)
        for field, value in [
            ("source_ref", "https://example.invalid/fixture"),
            ("headline", "unapproved text"),
            ("body", "unapproved text"),
            ("event_id", "/local/only"),
            ("archive_sha256", "unverified"),
        ]:

            def change(rows):
                event = rows[0]["observation"]["event"]
                event["details"][field] = value
                if field == "event_id":
                    event["series"] = value
                event["row_sha256"] = row_digest(event)

            with self.subTest(field=field), self.assertRaises(ValueError):
                self.projection(request, mutate=change)
        self.assertEqual(self.projection(request).category, "news")
        for vault in (self.dev, self.vault):
            for part in vault.root.glob("slice-*"):
                self.assertNotIn(b"example.invalid", part.read_bytes())
                self.assertNotIn(b"unapproved text", part.read_bytes())

    def controlled_grants(self, r):
        config = self.write(
            "transport",
            b"[research-in]\ntype=drive\nroot_folder_id=fixtureInput\n"
            b"[research-out]\ntype=drive\nroot_folder_id=fixtureOutput\n",
        )

        def approval(role, purposes):
            return self.write(
                role + "-auth",
                {
                    "schema": "study-grant.v2",
                    "request": r.key,
                    "snapshot": r.snapshot,
                    "expires_at": r.expires_at,
                    "input": "fixtureInput",
                    "output": "fixtureOutput",
                    "purposes": purposes,
                    "derive_non_display": True,
                    "retain_outputs": True,
                    "cross_device": True,
                    "redistribute": False,
                    "cohort": "1" * 64,
                    "sole_evaluator": "holdout" in purposes,
                },
            )

        pub = approval("pub", ["publish", "report"])
        worker = approval("worker", ["research"])
        check = approval("evaluator", ["research", "report", "holdout"])
        return config, pub, worker, check

    def assert_revoked_before_claim(self, node, grant, purpose, when):
        choice = node.select()
        assert choice
        key = choice[0].manifest.request.key
        original = grant.read_bytes()
        revoked = decode(original)
        revoked["purposes"].remove(purpose)
        probe = node._check_claim_storage
        directive = node.ex.directive
        prepared = False

        def check_storage(**kwargs):
            nonlocal prepared
            probe(**kwargs)
            if kwargs.get("probe"):
                prepared = True
                if when == "probe":
                    grant.write_bytes(encode(revoked))

        def read_control(*args, **kwargs):
            result = directive(*args, **kwargs)
            if prepared and when == "control":
                grant.write_bytes(encode(revoked))
            return result

        if when == "selected":
            grant.write_bytes(encode(revoked))
        try:
            with (
                patch.object(node, "_check_claim_storage", check_storage),
                patch.object(node.ex, "directive", read_control),
                patch.object(node.ledger, "load", wraps=node.ledger.load) as transfer,
                self.assertRaises(PermissionError),
            ):
                node.claim(*choice)
            self.assertEqual(grant.read_bytes(), encode(revoked))
            self.assertEqual(transfer.call_count, int(when != "selected"))
            self.assertEqual(node.ledger.count(key), 0)
            self.assertEqual(node.ledger.pending(key), 0)
            self.assertEqual(
                node.ledger.db.execute("SELECT count(*) FROM reveals").fetchone(), (0,)
            )
        finally:
            grant.write_bytes(original)

    def test_selected_worker_rechecks_research_and_holdout_before_charging(self):
        r = self.projection(
            replace(self.r, lookbacks=(2,), trials=1, batch_size=1, retries=0)
        )
        config, pub, worker, check = self.controlled_grants(r)
        remote = SyntheticRemote()
        with patch.object(storage, "command", side_effect=remote):
            ex = Exchange.connect(Local(self.root / "pub"), config, None)
            m = ex.publish(r, source=self.dev, grant=pub)
            for final, grant, purposes in (
                (False, worker, ("research",)),
                (True, check, ("research", "holdout")),
            ):
                node = self.peer(
                    "node-" + grant.name, r, config=config, grant=grant, final=final
                )
                previous = remote.objects.copy()
                for purpose in purposes:
                    for when in ("selected", "probe", "control"):
                        with self.subTest(final=final, purpose=purpose, when=when):
                            self.assert_revoked_before_claim(node, grant, purpose, when)
                            self.assertEqual(remote.objects, previous)
                self.assertEqual(node.once(), "accepted")
                self.assertEqual(node.ledger.count(r.key), 1)
            view = View.read(ex, m, int(time.time()))
            self.assertEqual((view.status, len(view.attempts)), ("complete", 2))
            self.assertEqual(sum("v2-open-" in k for _, k in remote.objects), 1)

    def test_selected_accelerator_requires_current_gpu_permission(self):
        sample = prepare(expires_at=EXPIRY)
        plan = replace(sample.plan, source="parquet", price_basis="unadjusted")
        self.dev.put(f"plan-{plan.key}.json", encode(asdict(plan)))
        self.dev.put(f"part-{plan.study}.bin", sample.study)
        r = replace(example(EXPIRY), snapshot=plan.key, compute="gpu_only")
        config, pub, worker, _ = self.controlled_grants(r)
        grant = decode(worker.read_bytes())
        grant["purposes"].append("gpu")
        worker.write_bytes(encode(grant))
        policy = replace(fixture_policy(), gpu_allowed=True)
        health = replace(
            fixture_sample(int(time.time())), gpu_bps=0, vram=2, temperature=1, power=1
        )
        with patch.object(storage, "command", side_effect=SyntheticRemote()):
            ex = Exchange.connect(Local(self.root / "pub"), config, None)
            ex.publish(r, source=self.dev, grant=pub)
            state = Local(self.root / "gpu")
            monitor = Monitor(
                state,
                self.write("policy", asdict(policy)),
                self.write("health", asdict(health)),
                isolated=False,
            )
            node = Node(Exchange.connect(state, config, None), monitor, grant=worker)
            self.addCleanup(node.close)
            # Simulate only the qualified device. Admission uses the real grant
            # and ledger and must stop before any GPU computation is attempted.
            with patch.object(node, "device", return_value="gpu"):
                for when in ("selected", "probe", "control"):
                    with self.subTest(when=when):
                        self.assert_revoked_before_claim(node, worker, "gpu", when)

    def prediction_report(self, request, mutate):
        r = self.projection(request, mutate=mutate)
        self.assertEqual(self.projection(request, mutate=mutate), r)
        config, pub, worker, check = self.controlled_grants(r)
        with patch.object(storage, "command", side_effect=SyntheticRemote()):
            ex = Exchange.connect(Local(self.root / ("pub-" + r.key)), config, None)
            m = ex.publish(r, source=self.dev, grant=pub)
            node = self.peer("node-" + r.key, r, config=config, grant=worker)
            for _ in range(r.trials):
                self.assertEqual(node.once(), "accepted")
            audit = "audit-" + r.key
            reviewer = self.peer(audit, r, config=config, grant=check, final=True)
            self.assertEqual(reviewer.once(), "accepted")
            view = View.read(reviewer.ex, m, int(time.time()))
            progress = reporting.snapshot(
                reviewer.ex, view, check, monitor=reviewer.monitor, source=self.vault
            )
            self.assertEqual(progress["status"], "complete")
            key = progress["report"]
            raw = reviewer.ex.state.require(f"report-{key}.json", 1 << 20)
            self.assertEqual(digest(raw), key)
            report = decode(raw)
            finding = progress["event_finding"]
            self.assertEqual(report["plan"]["runner"], finding["code_sha256"])
            self.assertEqual(report["verdict"], progress["verdict"])
            self.assertEqual(view.frozen, [str(finding["chosen_lag"]), r.design])
            stats = report["final"]["out_of_sample"]
            for field in (
                "evaluated",
                "hit_rate",
                "baseline_rate",
                "joint_misses",
                "brier",
                "baseline_brier",
                "score",
            ):
                self.assertEqual(finding[field], stats[field], field)

            reviewer.close()
            restarted = self.peer(audit, r, config=config, grant=check, final=True)
            self.assertEqual(
                reporting.verify_final(
                    restarted.ex,
                    View.read(restarted.ex, m, int(time.time())),
                    check,
                    self.vault,
                    restarted.monitor,
                ),
                (key, progress["verdict"]),
            )
            self.assertEqual(restarted.ledger.count(r.key), 1)
            return report

    def test_projected_brier_selects_window_and_preserves_tiny_holdout_sign(self):
        request = replace(
            sample_request("drawdown-audit-v1", EXPIRY),
            train=12,
            validation=105,
            lookbacks=(2, 8),
            trials=2,
            batch_size=2,
            snapshot="0" * 64,
        )
        # The 105-day case appears both in validation and as a separate
        # holdout. The 50-day cases differ only in the central pair or side.
        long = [("0", "1")] * 52 + [("0", ticks(1))] + [("1", "0")] * 52
        side = [("0.1", "0.9")] * 24
        for size, sign in ((105, 1), (50, 1), (50, -1), (50, 0)):

            def observations(rows):
                rows[:] = list(
                    _synthetic_rows(replace(request, train=request.train + size - 8))
                )
                if size == 105:
                    validation, holdout = [("0", "1")] * 105, long
                else:
                    validation = long
                    middle = [
                        ("0.5", ticks(UNIT // 2 + d * abs(sign))) for d in (1, -1)
                    ]
                    holdout = side + middle + [("0.9", "0.1")] * 24
                    if sign < 0:
                        holdout = [(b, a) for a, b in holdout]
                for i, (row, (p, q)) in enumerate(
                    zip(rows[request.train :], validation + holdout, strict=True)
                ):
                    percent = 95 if (i - request.validation) < size // 2 else 90
                    row["observation"].update(
                        outcome=0,
                        probability=p,
                        reference=q,
                        peak=ticks(PEAK),
                        spot=ticks((PEAK * percent + 99) // 100),
                    )

            with self.subTest(n=size, sign=sign):
                report = self.prediction_report(request, observations)
                stats = report["final"]["out_of_sample"]
                self.assertEqual(stats["evaluated"], size)
                diag = report["diagnostics"]
                if size == 105:
                    self.assertEqual((diag["best_lag"], diag["tied"]), (2, 2))
                    score = Fraction(2, 208 * UNIT**2)
                    loss = Fraction(52, 105)
                    extra = Fraction(1, 105 * UNIT**2)
                    groups = {"shallow": [52, 52, 0], "medium": [53, 1, 53]}
                else:
                    self.assertEqual((diag["best_lag"], diag["tied"]), (8, 1))
                    for candidate in report["candidates"]:
                        raw = candidate["result"]["validation"]["score"]
                        self.assertEqual(
                            D(raw),
                            rounded(Fraction(1, (106 - candidate["lag"]) * UNIT**2)),
                        )
                    score = Fraction(2 * sign, 43 * UNIT**2)
                    loss = Fraction(4036, 10000)
                    extra = Fraction(2 * abs(sign), 50 * UNIT**2)
                    groups = {
                        "shallow": [25, 24, 0],
                        "medium": [25, 0, 24 + int(bool(sign))],
                    }
                    if sign < 0:
                        groups = {k: [n, b, a] for k, (n, a, b) in groups.items()}
                losses = (rounded(loss), rounded(loss + extra))
                self.assertEqual(
                    (D(stats["brier"]), D(stats["baseline_brier"])),
                    losses if sign >= 0 else losses[::-1],
                )
                self.assertEqual(stats["groups"], groups)
                self.assertEqual(D(stats["score"]), rounded(score))
                self.assertEqual(
                    report["verdict"], "inconclusive" if sign > 0 else "rejected"
                )

    def test_projected_equal_width_and_incomplete_holdout(self):
        request = replace(
            sample_request("prediction-audit-v1", EXPIRY),
            train=5,
            validation=3,
            lookbacks=(2,),
            trials=1,
            batch_size=1,
        )
        for size in (8, 1):

            def observations(rows):
                for row in rows:
                    row["observation"].update(
                        low=ticks(4),
                        high=ticks(MAXIMUM),
                        center=ticks(2),
                        close="500000000000000000",
                    )
                for row in rows[request.train + request.validation + size :]:
                    row["observation"] = {"gap": "unsettled"}

            with self.subTest(n=size):
                report = self.prediction_report(request, observations)
                stats = report["final"]["out_of_sample"]
                self.assertEqual(stats["groups"], {"original": [size, size, 0]})
                self.assertEqual(stats["excluded"], 8 - size)
                self.assertEqual(stats["score"], "1" if size == 8 else None)
                self.assertEqual(report["verdict"], "inconclusive")

    def test_projected_fee_boundary_through_isolated_workers_and_verdict(self):
        request = replace(
            sample_request("intraday-direction-v1", EXPIRY),
            train=5,
            validation=3,
            lookbacks=(2,),
            trials=1,
            batch_size=1,
            cost_bps=COST,
        )
        for i, (a, b, _) in enumerate(BOUNDARIES):

            def set_prices(rows):
                for row in rows:
                    row["observation"].update(entry=a, exit=b, prediction=1)
                    row["benchmark"] = -1

            with (
                self.subTest(entry=a),
                patch.object(storage, "command", side_effect=SyntheticRemote()),
            ):
                r = self.projection(request, mutate=set_prices)
                config, pub, worker, check = self.controlled_grants(r)
                ex = Exchange.connect(Local(self.root / f"pub-{i}"), config, None)
                m = ex.publish(r, source=self.dev, grant=pub)
                self.assertEqual(m.plan.runner, digest(worker_package(r.template)))
                self.assertEqual(m.engine, engine(r.template))
                self.assertIsNone(self.dev.get(f"part-{m.plan.holdout}.bin"))
                node = self.peer(f"node-{i}", r, config=config, grant=worker)
                reviewer = self.peer(
                    f"audit-{i}", r, config=config, grant=check, final=True
                )
                self.assertEqual(node.once(), "accepted")
                self.assertEqual(reviewer.once(), "accepted")
                view = View.read(reviewer.ex, m, int(time.time()))
                progress = reporting.snapshot(
                    reviewer.ex,
                    view,
                    check,
                    monitor=reviewer.monitor,
                    source=self.vault,
                )
                self.assertEqual(progress["status"], "complete")
                self.assertEqual(
                    progress["event_finding"]["code_sha256"], m.plan.runner
                )
                key = progress["report"]
                raw = reviewer.ex.state.require(f"report-{key}.json", 1 << 20)
                self.assertEqual(digest(raw), key)
                report = decode(raw)
                net = expected(a, b, 1)
                hit = str(int(net > 0))
                candidate = report["candidates"][0]["result"]
                for stats, n in (
                    (candidate["train"], 5),
                    (candidate["validation"], 3),
                    (report["final"]["out_of_sample"], 8),
                ):
                    self.assertEqual(stats["evaluated"], n)
                    self.assertEqual(stats["hit_rate"], hit)
                    self.assertEqual(stats["baseline_rate"], "0")
                    self.assertEqual(stats["score"], hit)
                    self.assertIsInstance(stats["mean_net_return"], str)
                    self.assertEqual(D(stats["mean_net_return"]), rounded(net))
                self.assertEqual(
                    report["verdict"], "inconclusive" if net > 0 else "rejected"
                )

    def test_projected_mean_cancellation_after_freezing_the_three_day_window(self):
        request = replace(
            sample_request("intraday-direction-v1", EXPIRY),
            train=6,
            validation=5,
            lookbacks=(2, 3),
            trials=2,
            batch_size=2,
            method="grid",
            cost_bps=MEAN_COST,
        )
        for i, (a, b) in enumerate(CANCELLATIONS):
            holdout = (b, a, a, b)

            def set_prices(rows):
                split = request.train + request.validation
                # A single win in the middle of validation selects lag 3
                # (1/3 vs 1/4). Both sides miss on unchanged marks.
                validation = [("100", "100")] * 5
                validation[2] = a
                prices = [a] * request.train + validation + list(holdout)
                del rows[split + len(holdout) :]
                for row, (entry, exit_mark) in zip(rows, prices, strict=True):
                    row["observation"].update(entry=entry, exit=exit_mark, prediction=1)
                    row["benchmark"] = -1

            with (
                self.subTest(entry=a[0]),
                patch.object(storage, "command", side_effect=SyntheticRemote()),
            ):
                r = self.projection(request, mutate=set_prices)
                config, pub, worker, check = self.controlled_grants(r)
                ex = Exchange.connect(Local(self.root / f"pub-{i}"), config, None)
                m = ex.publish(r, source=self.dev, grant=pub)
                node = self.peer(f"node-{i}", r, config=config, grant=worker)
                reviewer = self.peer(
                    f"audit-{i}", r, config=config, grant=check, final=True
                )
                self.assertEqual([node.once(), node.once()], ["accepted"] * 2)
                self.assertEqual(reviewer.once(), "accepted")
                view = View.read(reviewer.ex, m, int(time.time()))
                self.assertEqual(view.frozen, ["3", r.design])
                self.assertEqual(view.results[2]["validation"]["score"], "0.25")
                self.assertEqual(
                    D(view.results[3]["validation"]["score"]), rounded(Fraction(1, 3))
                )
                mean = sum(
                    (expected(x, y, 1, MEAN_COST) for x, y in holdout), Fraction()
                ) / len(holdout)
                for _ in range(2):
                    key, verdict = reporting.verify_final(
                        reviewer.ex, view, check, self.vault, reviewer.monitor
                    )
                    self.assertEqual(
                        verdict, "inconclusive" if mean > 0 else "rejected"
                    )
                    raw = reviewer.ex.state.require(f"report-{key}.json", 1 << 20)
                    self.assertEqual(digest(raw), key)
                    stats = decode(raw)["final"]["out_of_sample"]
                    self.assertEqual(D(stats["score"]), rounded(Fraction(1, 3)))
                    self.assertEqual(D(stats["mean_net_return"]), rounded(mean))
                self.assertEqual(node.ledger.count(r.key), 2)
                self.assertEqual(reviewer.ledger.count(r.key), 1)
                for table in ("reveals", "checks"):
                    count = reviewer.ledger.db.execute(
                        "SELECT count(*) FROM " + table
                    ).fetchone()
                    self.assertEqual(count, (1,))

    def test_uncertified_mean_cannot_supply_a_candidate_or_open_holdout(self):
        request = replace(
            sample_request("intraday-direction-v1", EXPIRY),
            train=103,
            validation=3,
            lookbacks=(2,),
            trials=1,
            batch_size=1,
            cost_bps="0",
        )

        def cancelling_rows(rows):
            # Five disjoint windows per day. 257 opposite pairs (one
            # denominator each) and a flat mark exhaust the exact fallback.
            records = []
            for day in rows[: request.train]:
                for j in range(5):
                    i = len(records)
                    row = deepcopy(day)
                    shift = j * (int(request.window_ns) + int(request.latency_ns) + 1)
                    for field in ("decision_ns", "through_ns", "settled_ns"):
                        row[field] = str(int(row[field]) + shift)
                    row["ref"] = digest(encode(i))
                    obs = row["observation"]
                    entry = 10 * (i // 2) + 3
                    obs.update(
                        entry_ns=str(int(obs["entry_ns"]) + shift),
                        entry=str(entry),
                        exit=str(entry + int(i < 514)),
                        prediction=1 if i % 2 == 0 else -1,
                    )
                    records.append(row)
            rows[: request.train] = records

        with patch.object(storage, "command", side_effect=SyntheticRemote()):
            r = self.projection(request, mutate=cancelling_rows)
            config, pub, worker, _ = self.controlled_grants(r)
            ex = Exchange.connect(Local(self.root / "publisher"), config, None)
            m = ex.publish(r, source=self.dev, grant=pub)
            node = self.peer("node", r, config=config, grant=worker)
            self.assertEqual(node.once(), "failed")
            self.assertEqual(node.skips[r.key], "unresolved_mean")
            self.assertEqual(node.ledger.count(r.key), 1)
            view = View.read(node.ex, m, int(time.time()))
            self.assertFalse(view.results)
            self.assertIsNone(view.frozen)
            self.assertIsNone(view.final)
            self.assertFalse(list(node.ex.state.root.glob("verified-*.json")))

    def test_controlled_slices_separate_purposes_replay_and_restore(self):
        r = self.projection()
        config, pub, worker, check = self.controlled_grants(r)
        remote = SyntheticRemote()
        with patch.object(storage, "command", side_effect=remote):
            ex = Exchange.connect(Local(self.root / "pub"), config, None)
            with self.assertRaises(PermissionError):
                ex.publish(r, source=self.dev, grant=worker)
            m = ex.publish(r, source=self.dev, grant=pub)
            assert isinstance(m.plan, EvidencePlan)
            hidden = self.vault.require("part-" + m.plan.holdout + ".bin")
            for key, _, _ in index(m.plan, hidden, final=True):
                self.assertNotIn(("research-in:", filename(key)), remote.objects)
            self.assertNotIn(
                ("research-in:", f"part-{m.plan.holdout}.bin"), remote.objects
            )
            candidate = self.peer("node", r, config=config, grant=worker)
            reviewer = self.peer("audit", r, config=config, grant=check, final=True)
            with self.assertRaises(PermissionError):
                candidate.authorize(m, "holdout")
            self.assertEqual(reviewer.once(), "idle")
            self.assertEqual(
                [candidate.once() for _ in range(4)], ["accepted"] * 3 + ["idle"]
            )
            self.assertFalse(any("v2-open-" in name for (_, name) in remote.objects))
            self.assertEqual(reviewer.once(), "accepted")
            self.assertEqual(sum("v2-open-" in name for (_, name) in remote.objects), 1)

            def verify():
                return reporting.verify_final(
                    reviewer.ex,
                    View.read(reviewer.ex, m, int(time.time())),
                    check,
                    self.vault,
                    reviewer.monitor,
                )

            key, verdict = verify()
            self.assertIn(verdict, ("rejected", "inconclusive"))
            self.assertEqual(verify(), (key, verdict))
            # Even a warm replay and cached engine ID must not authorize
            # verification under a different local event package.
            with patch(
                "fertile_finance.runtime.research.exchange.worker_package",
                return_value=b"different local version",
            ):
                with self.assertRaisesRegex(ValueError, "Unverified study"):
                    verify()
            self.assertEqual(verify(), (key, verdict))
            self.assertIn("backend", remote.calls)
            check.write_bytes(b"{}")
            with self.assertRaises(PermissionError):
                verify()

    def test_interrupted_input_metering_cache_removal_and_local_only(self):
        publisher = Exchange.connect(
            Local(self.root / "publisher"), None, self.root / "share"
        )
        m = publisher.publish(self.r)
        assert isinstance(m.plan, EvidencePlan)
        node = self.peer("node", self.r)
        state = node.ex.state
        store = node.ledger
        policy = fixture_policy()
        raw = publisher.inputs.require(f"part-{m.plan.study}.bin")
        ((key, size, _),) = index(m.plan, raw, final=False)
        name = filename(key)
        original = node.ex.inputs.get

        def interrupted(name, limit=MAX_RECORD):
            if name.startswith("slice-"):
                raise OSError("lost input")
            return original(name, limit)

        with patch.object(node.ex.inputs, "get", side_effect=interrupted):
            with self.assertRaises(OSError):
                store.load(m, policy)
        self.assertEqual(store.count(self.r.key), 0)
        self.assertFalse(store.input_cached(m))
        self.assertFalse(store.can_fetch(len(raw) + size - 1, 0))
        with self.assertRaises(PermissionError):
            store.load(m, replace(policy, max_input_bytes=len(raw) + size))
        self.assertEqual(store.load(m, policy), raw)
        self.assertTrue(store.input_cached(m))
        with self.assertRaises(PermissionError):
            store.stage_room(
                m.plan, raw, replace(policy, max_local_bytes=0), final=False
            )
        self.assertTrue(store.input_cached(m))
        state.put("audit.bin", b"permanent")
        used = sum(
            f.lstat().st_size
            for folder in (state, node.ex.cache)
            for f in folder.root.iterdir()
        )
        self.assertTrue(store._room(used - 1, 0, set(), evict=True))
        self.assertFalse((state.root / name).exists())
        self.assertEqual(state.require("audit.bin"), b"permanent")
        self.assertEqual(state.require(f"part-{m.plan.study}.bin"), raw)
        local = replace(m, request=replace(self.r, compute="data_local"))
        with patch.object(node.ex.inputs, "get", side_effect=AssertionError):
            self.assertIsNone(node.device(local))
            with self.assertRaises(MissingInput):
                store.load(local, policy)
        self.assertEqual(store.load(m, policy), raw)
        self.assertEqual(node.device(local), "cpu")
        (state.root / name).write_bytes(b"x" * size)
        with self.assertRaises(ValueError):
            store.load(m, policy)

    def test_multi_slice_input_stream_and_tamper_detection(self):
        r = replace(self.r, snapshot="0" * 64)

        def duplicate(rows):
            first = rows[0]
            rows[:1] = [first | {"ref": f"{i:064x}"} for i in range(1200)]

        bound = self.projection(r, mutate=duplicate)
        p = EvidencePlan.load(
            self.dev.require(f"plan-{bound.snapshot}.json"), bound.snapshot
        )
        raw = self.dev.require(f"part-{p.study}.bin")
        parts = index(p, raw, final=False)
        self.assertGreater(len(parts), 1)
        rows = read_rows(p, raw, self.dev.require, final=False)
        self.assertEqual(sum(1 for _ in rows), r.train + r.validation + 1199)
        result = evaluate_events(p, raw, self.dev.require, 2, None)
        self.assertEqual(result["train"]["overlapping"], 1199)
        for bad in [raw + b" ", raw[:-1]]:
            with self.assertRaises(ValueError):
                index(p, bad, final=False)
        last = self.dev.root / filename(parts[-1][0])
        last.write_bytes(b"{}\n")
        with self.assertRaises(ValueError):
            list(read_rows(p, raw, self.dev.require, final=False))

    def test_equal_width_and_probability_group_comparisons(self):
        r = sample_request("prediction-audit-v1", EXPIRY)
        p = synthetic_plan(r, self.dev, self.vault)
        row = next(_synthetic_rows(r))
        predictor = row["observation"]
        predictor.update(low="95", high="100", center="103", close="100")
        self.assertEqual(
            observation(p, row, int(r.as_of_ns)), Pair(True, False, "original")
        )
        predictor["center_ns"] = row["settled_ns"]
        with self.assertRaises(ValueError):
            observation(p, row, int(r.as_of_ns))
        r = sample_request("drawdown-audit-v1", EXPIRY)
        p = synthetic_plan(r, self.dev, self.vault)
        row = next(_synthetic_rows(r))
        window = Window(2)
        for i, spot in enumerate(("95", "90")):
            row["observation"].update(
                spot=spot, probability="0.75", reference="0.5", outcome=1
            )
            window.add(i, i + 1, observation(p, row, int(r.as_of_ns)))
        y = window.result()
        self.assertEqual(y["groups"], {"medium": [1, 1, 1], "deep": [1, 1, 1]})
        self.assertEqual(
            (D(y["brier"]), D(y["baseline_brier"]), D(y["score"])),
            (D(".0625"), D(".25"), D(".1875")),
        )
        row["observation"]["probability"] = "1.0000000000000001"
        with self.assertRaises(ValueError):
            observation(p, row, int(r.as_of_ns))

    def test_purged_dates_allow_multi_day_targets_only_before_next_phase(self):
        r = replace(
            sample_request("prediction-audit-v1", EXPIRY),
            snapshot="0" * 64,
            window_ns=str(3 * DAY_NS),
        )

        def dated(rows):
            for i, row in enumerate(rows):
                for k in ("decision_ns", "available_ns", "recorded_ns"):
                    row[k] = str(int(row[k]) + i * 3 * DAY_NS)
                observed = row["observation"]
                for k in ("posted_ns", "revised_ns", "center_ns"):
                    observed[k] = str(int(observed[k]) + i * 3 * DAY_NS)
                row["through_ns"] = row["settled_ns"] = str(
                    int(row["decision_ns"]) + 2 * DAY_NS
                )

        # Supply the long horizon in approved local records, never via the short simulation.
        rows = list(_synthetic_rows(sample_request("prediction-audit-v1", EXPIRY)))
        dated(rows)
        from fertile_finance.runtime.research.event_inputs import _build

        p = _build(
            r,
            iter(rows),
            digest(b"example"),
            digest(b"license"),
            self.dev,
            self.vault,
            simulation=False,
        )
        score = evaluate_events(
            p, self.dev.require(f"part-{p.study}.bin"), self.dev.require, 2, None
        )
        self.assertEqual(score["train"]["evaluated"], r.train)
        hidden = evaluate_events(
            p,
            self.vault.require(f"part-{p.holdout}.bin"),
            self.vault.require,
            2,
            score["weights"],
        )
        self.assertEqual(hidden["out_of_sample"]["evaluated"], 8)
        rows[r.train - 1]["settled_ns"] = rows[r.train]["decision_ns"]
        with self.assertRaises(ValueError):
            _build(
                r,
                iter(rows),
                digest(b"example"),
                digest(b"license"),
                self.dev,
                self.vault,
                simulation=False,
            )
