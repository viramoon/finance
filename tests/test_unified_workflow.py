"""Rehearse research → review → operator import → projected Web decisions with synthetic data."""

from pathlib import Path
import json
from shutil import copytree
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from fertile_finance.runtime.lab_files import Refused, digest, encode, load, store
from fertile_finance.runtime.strategy_lab import Lab, dispatch
from fertile_finance.runtime.unified import (
    Evaluation,
    Workspace,
    config,
    indicator,
    strategy,
)
from fertile_finance.runtime.unified.cleaning import publish_cleaning
from fertile_finance.runtime.unified.data import DAY, utc
from unified_fixture import START, seed, catalog, idea, source


DECISION = dict(
    verdict="retain",
    finding="Synthetic rehearsal only",
    counterexample="Insufficient external evidence",
    next_step="Use a new population",
    framework="Reviewed model input",
    data="Audited synthetic dates",
)
SPEC = dict(strategy_id="anchor", version="1")
DETAILS = dict(
    hypothesis="Lower loss",
    method="Use registered strategy",
    change="Base case",
    expected="Higher return",
)
CHOICE = dict(
    label="control", strategy_id="momentum-rule", version="1", title="Momentum and risk"
)


def program():
    return idea(
        steps=[
            indicator("mom", "return", "asset.close", period=8),
            indicator("vol", "volatility", "asset.close", period=8),
        ],
        evaluate=Evaluation(
            "mom",
            strategies=(
                strategy("control", {"mom": "1", "vol": "-0.3"}, percent="0.4"),
            ),
        ),
    )


def add_recipe(root, recipe):
    book = load(root / "catalog.json")
    book["strategies"].append(recipe["strategy"])
    for f in recipe["factors"]:
        book["factors"].append(f)
        book["links"].append(
            {
                "from": "strategy:momentum-rule@1",
                "to": f"factor:{f['id']}@{f['version']}",
                "relation": "uses",
                "anchor": f["title"],
            }
        )
    store(root, "catalog.json", book, replace=True)


class Workflow(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory())).resolve()
        seed(self.root)
        catalog(self.root)
        self.ws = Workspace(self.root)

    def cli(self, *arguments):
        return json.loads(
            subprocess.check_output(
                [
                    sys.executable,
                    "-B",
                    "-m",
                    "fertile_finance.runtime.unified",
                    "--root",
                    str(self.root),
                    *arguments,
                ]
            )
        )

    def test_approved_domain_registration_replay_selection_and_append(self):
        ws = self.ws
        self.assertEqual(len(self.cli("datasets")), 1)
        # This comparison checks the complete private run against a displayed one.
        seed(self.root, version="1.0.0", display_allowed=True)
        staged = ws.stage_binding(
            source(version="1.0.0"), strategies=["anchor"], allow_signals=True
        )
        self.assertFalse((self.root / "binding.json").exists())
        sha = staged["sha256"]
        with self.assertRaisesRegex(ValueError, "unapproved"):
            ws.apply_binding("extend", sha)
        result = self.cli("bind", "--approved-sha256", sha)
        self.assertTrue(result["local_signals"])
        with self.assertRaisesRegex(ValueError, "stale"):
            ws.apply_binding("bind", sha)
        lab = Lab(self.root)
        self.assertEqual(lab.panel["annual_periods"], 365)
        self.assertEqual(result["panel"], digest(lab.panel))
        self.assertFalse((self.root / "panels").exists())
        self.assertNotIn(b'"open":', encode(lab.binding))
        cfg = config(weights=["1"], threshold="-1", percent="0.3", stop_loss="0.02")
        request = dict(**SPEC, scope=lab.scope, config=cfg)
        web = dispatch(self.root, "backtest", request)
        self.assertGreater(web["validation_metrics"]["trades"], 0)
        run = ws.study(
            "catalog", title="Candidate", question="Is the rule stable?", documents=[]
        ).register(
            ws.active_query(), trials=[ws.trial("anchor", config=cfg)], **DETAILS
        )
        run.run()
        row = run.review(**DECISION)
        trial = row["trials"][0]
        self.assertTrue(trial["replayable"])
        restored = ws.study("catalog").result(1)
        self.assertEqual(restored.compare("anchor", "anchor")["mean"], "0")
        self.assertEqual(
            restored.series["daily"][0][0]["signal_date"], row["data"]["first_signal"]
        )
        self.assertEqual(trial["result"], web)
        self.assertEqual(self.cli("studies"), dispatch(self.root, "studies", {}))
        selection = dict(**SPEC, confirm=True, run_id=web["run_id"])
        self.assertEqual(dispatch(self.root, "activate", selection)["status"], "active")
        seed(self.root, n=365, version="2")
        ext = source(version="2", end="2021-12-31")
        step = ws.stage_extension(ext)
        self.assertEqual(
            self.cli("extend", "--approved-sha256", step["sha256"])["last_date"],
            ext.end,
        )
        self.assertEqual(len(Lab(self.root).current_rows()), len(lab.panel["rows"]) + 3)
        decision = dispatch(
            self.root, "signal", dict(**SPEC, as_of=ext.end, equity="10000")
        )
        self.assertEqual(decision["run_id"], web["run_id"])
        self.assertEqual(decision["execution"], "signals_only")
        self.assertEqual(
            dispatch(self.root, "deactivate", selection)["status"], "inactive"
        )
        ws.bind(ext, strategies=["anchor"])
        self.assertFalse(Lab(self.root).enabled)
        with self.assertRaises(Refused):
            dispatch(self.root, "backtest", request)
        with self.assertRaises(Refused):
            dispatch(self.root, "activate", selection)

    def test_selected_other_instrument_keeps_its_own_approved_prefix(self):
        ws = self.ws
        ws.bind(source(), strategies=["anchor"], allow_signals=True)
        lab = Lab(self.root)
        cfg = config(weights=["1"], threshold="-1", percent="0.3", stop_loss="0.02")
        run = dispatch(self.root, "backtest", dict(**SPEC, scope=lab.scope, config=cfg))
        key = run["run_id"]
        dispatch(self.root, "activate", dict(**SPEC, confirm=True, run_id=key))
        seed(self.root, n=363, version="2")
        ws.extend(source(version="2", end="2021-12-29"))
        seed(self.root, domain="synthetic/other", instrument="OTHER")
        ws.bind(
            source(domain="synthetic/other", instrument="OTHER"),
            strategies=["anchor"],
            allow_signals=True,
        )
        next_scope = Lab(self.root).scope
        self.assertEqual(
            Lab.for_run(self.root, key).current_rows()[-1]["date"], "2021-12-29"
        )
        seed(self.root, n=365, version="3")
        step = ws.stage_extension(source(version="3", end="2021-12-31"))
        ws.apply_binding("extend", step["sha256"])
        self.assertEqual(
            Lab.for_run(self.root, key).current_rows()[-1]["date"], "2021-12-31"
        )
        self.assertEqual(Lab(self.root).scope, next_scope)
        self.assertEqual(Lab(self.root).current_rows()[-1]["date"], "2021-12-28")
        with self.assertRaisesRegex(ValueError, "stale"):
            ws.apply_binding("extend", step["sha256"])
        ws.bind(source(), strategies=["anchor"], allow_signals=False)
        with self.assertRaises(Refused):
            Lab.for_run(self.root, key)

    def test_revised_sample_or_clock_fails_and_rewind_does_not_move_head(self):
        ws = self.ws
        ws.bind(source(), strategies=["anchor"])

        def revision(rows):
            for r in rows:
                r.update(adjustment_basis="split_adjusted")

        seed(self.root, n=363, version="2", mutate=revision)

        def extended(n):
            return source(version=str(n), end=utc(START + DAY * 370 - 1)[:10])

        with self.assertRaisesRegex(ValueError, "revised"):
            ws.extend(extended(2))
        seed(self.root, n=365, version="3")
        ws.extend(extended(3))
        seed(self.root, n=364, version="4")
        with self.assertRaisesRegex(ValueError, "rewind"):
            ws.extend(extended(4))
        self.assertEqual(Lab(self.root).current_rows()[-1]["date"], "2021-12-31")

    def test_research_only_sources_never_switch_on(self):
        with self.assertRaisesRegex(ValueError, "recorded"):
            self.ws.bind(
                source(clock="public"), strategies=["anchor"], allow_signals=True
            )
        seed(self.root, topics=("research-only",), version="2")
        with self.assertRaisesRegex(ValueError, "production-eligible"):
            self.ws.stage_binding(
                source(version="2"), strategies=["anchor"], allow_signals=True
            )
        self.assertFalse((self.root / "binding.json").exists())

    def test_candidate_has_no_values_and_rebuilds_reviewed_metrics(self):
        ws = self.ws
        r = ws.test(program())
        with self.assertRaisesRegex(ValueError, "retained"):
            ws.propose("momentum", 1, **CHOICE)
        r.review(**DECISION)
        bundle = ws.propose("momentum", 1, **CHOICE)
        compiled = bundle["candidate"]
        key = bundle["sha256"]
        self.assertEqual(
            set(compiled["source"]),
            {"domain", "kind", "instrument", "frequency", "clock"},
        )
        self.assertNotIn(b'"rows":', encode(compiled))
        add_recipe(self.root, compiled)
        opts = {"strategies": ["momentum-rule"], "approved_recipes": [key]}
        with self.assertRaisesRegex(ValueError, "unrecognized"):
            ws.bind(source(), strategies=["momentum-rule"])
        ws.bind(source(), **opts)
        lab = Lab(self.root)
        replay = dispatch(
            self.root,
            "backtest",
            dict(
                strategy_id="momentum-rule",
                version="1",
                config=compiled["strategy"]["config"],
                scope=lab.scope,
            ),
        )
        self.assertEqual(
            replay["validation_metrics"],
            r.round["trials"][3]["result"]["validation_metrics"],
        )
        self.assertEqual(replay["factors"], r.round["trials"][3]["result"]["factors"])
        compiled["steps"][0]["recipe"]["period"] = 12
        store(self.root, f"compiled/{key}.json", compiled, replace=True)
        with self.assertRaisesRegex(ValueError, "changed indicator"):
            Lab(self.root)
        self.assertIsNone(dispatch(self.root, "studies", {})["scope"])

    def test_local_custom_function_does_not_become_an_installable_program(self):
        r = self.ws.test(idea())
        r.review(**DECISION)
        with self.assertRaisesRegex(ValueError, "custom functions"):
            self.ws.propose(
                "momentum", 1, **dict(CHOICE, label=r.round["trials"][0]["label"])
            )
        self.assertFalse((self.root / "compiled").exists())

    def test_cross_host_delivery_checks_review_order_schema_and_current_grant(self):
        ws = self.ws
        q = ws.query(
            "synthetic/asset",
            instrument="SYNTH",
            start=source().start,
            end=source().end,
        )
        publish_cleaning(
            ws.transport,
            q.manifest,
            input_rows=363,
            excluded={"duplicate": 1},
            checks=["calendar"],
            input_sha256="a" * 64,
        )
        declared = ws.source("synthetic/asset", "SYNTH")
        a = ws.test(idea(data={"asset": declared}))
        self.assertIn(declared.cleaning_sha256, str(a.round["exhibits"]))
        with self.assertRaises(ValueError):
            ws.export_round("momentum", 1)
        a.review(**DECISION)
        b = ws.test(idea(data={"asset": declared}, change="Repeatability"))
        b.review(**DECISION)
        dest = Path(self.enterContext(TemporaryDirectory())).resolve()
        receiver = Workspace(dest)
        catalog(dest)
        first, second = [ws.export_round("momentum", n) for n in (1, 2)]
        for delivery in (first, second):
            raw = load(self.root / "study-outbox" / delivery["name"])
            self.assertNotIn("series", raw)
            self.assertNotIn("model.json", str(raw))
            store(dest, "study-inbox/" + delivery["sha256"] + ".json", raw)

        def accept(item):
            return receiver.receive_round(item["sha256"])

        with self.assertRaises(FileNotFoundError):
            accept(first)
        copytree(self.root / "dev", dest / "dev")
        with self.assertRaisesRegex(ValueError, "prefix"):
            accept(second)
        self.assertEqual(accept(first), accept(first))
        self.assertEqual(accept(second), b.study.rounds()[-1]["digest"])
        self.assertEqual(receiver.studies(), ws.studies())
        self.assertFalse((dest / "binding.json").exists())
        self.assertFalse(list(dest.rglob("*.series")))
        invalid = {**raw, "bars": []}
        bad = digest(invalid)
        store(dest, "study-inbox/" + bad + ".json", invalid)
        with self.assertRaisesRegex(ValueError, "unexpected fields"):
            receiver.receive_round(bad)
        store(dest, "study-inbox/" + bad + ".json", raw, replace=True)
        with self.assertRaisesRegex(ValueError, "unapproved"):
            receiver.receive_round(bad)
        with self.assertRaises(ValueError):
            receiver.receive_round("../arbitrary")

    def test_complete_pages_and_concurrent_change_invalidate_old_cursor(self):
        for n in range(2):
            self.ws.test(idea(change=f"run {n}")).review(**DECISION)
        snapshot = dispatch(self.root, "studies", {})
        expected = snapshot["studies"][0]["rounds"]
        limit = len(encode(snapshot)) - len(encode(expected[0])) // 2
        with patch("fertile_finance.runtime.unified.ledger.LIMIT", limit):
            page = dispatch(self.root, "studies", {})
            self.assertEqual(page["studies"][0]["rounds"], expected[1:])
            cursor = page["next_cursor"]
            self.assertEqual(
                dispatch(self.root, "studies", {"cursor": cursor})["studies"][0][
                    "rounds"
                ],
                expected[:1],
            )
        self.ws.test(idea(change="One more")).review(**DECISION)
        with self.assertRaises(Refused):
            dispatch(self.root, "studies", {"cursor": cursor})


class DisplayPermissions(unittest.TestCase):
    def workspace(self):
        return Workspace(Path(self.enterContext(TemporaryDirectory())).resolve())

    def handoff(self, sender, recipient, delivery):
        payload = load(sender.root / "study-outbox" / delivery["name"])
        key = delivery["sha256"]
        self.assertEqual(digest(payload), key)
        store(recipient.root, f"study-inbox/{key}.json", payload)
        return payload

    def assert_projection(self, shown, original):
        def omit_prices(value):
            if isinstance(value, list):
                return [omit_prices(item) for item in value]
            if isinstance(value, dict):
                return {
                    k: omit_prices(v)
                    for k, v in value.items()
                    if k != "benchmark_return"
                }
            return value

        self.assertIn(b'"benchmark_return":', encode(original))
        self.assertNotIn(b'"benchmark_return":', encode(shown))
        expected = {k: omit_prices(v) for k, v in original.items()}
        self.assertEqual(shown, {**expected, "projection_digest": digest(expected)})

    def test_primary_permission_on_both_machines_and_separate_curve_delivery(self):
        from fertile_finance.runtime.unified import expression

        for display in (False, True):
            with self.subTest(primary_display=display):
                author, reader = self.workspace(), self.workspace()
                # The primary sorts last. A secondary may authorize only computation,
                # and a secondary's display grant must never authorize the primary.
                data = {}
                for name, allowed in (("zmain", display), ("aux", not display)):
                    domain = "synthetic/" + name
                    seed(
                        author.root,
                        domain=domain,
                        instrument=name.upper(),
                        n=1532,
                        display_allowed=allowed,
                    )
                    data[name] = author.source(domain, name.upper())
                reader.mirror(
                    author.transport, list(data.values()), require_cleaning=False
                )
                request = idea(
                    data=data,
                    plan_digests=("a" * 64,),
                    transfer_requests=("b" * 64,),
                    steps=[
                        indicator("x", "return", "zmain.close", period=5),
                        indicator("y", "return", "aux.close", period=3),
                        expression("trend", ("sub", "x", "y")),
                    ],
                    evaluate=Evaluation(
                        "trend",
                        costs=("5",),
                        cost_bps="5",
                        strategies=tuple(
                            strategy(f"rule-{n}", {"trend": "1"}, threshold=f"0.00{n}")
                            for n in range(6)
                        ),
                    ),
                )
                result = author.test(request)
                if not display:
                    pending = dispatch(author.root, "studies", {})["studies"][0][
                        "rounds"
                    ][0]
                    self.assert_projection(pending, result.round)
                row = result.review(**DECISION)
                packet = author.export_round(request.id, 1)
                package = self.handoff(author, reader, packet)
                self.assertEqual(package["round"], row)
                reader.receive_round(packet["sha256"])
                last = len(row["trials"]) - 1
                params = dict(
                    study=request.id, number=1, digest=row["digest"], trial=last
                )
                with self.assertRaises(FileNotFoundError):
                    dispatch(reader.root, "study-curve", params)
                addition = author.export_curve(request.id, 1, last)
                full = self.handoff(author, reader, addition)
                self.assertEqual(
                    full["curve"], result.equity(full["label"], limit=1500)
                )
                self.assertEqual(len(full["curve"]), 1500)
                self.assertEqual(
                    reader.receive_curve(addition["sha256"]), full["curve_digest"]
                )
                for ws in (author, reader):
                    page = dispatch(ws.root, "studies", {})
                    shown = page["studies"][0]["rounds"][0]
                    detail = dispatch(ws.root, "study-curve", params)
                    if display:
                        self.assertEqual(shown, row)
                        self.assertEqual(detail, full)
                    else:
                        self.assert_projection(shown, row)
                        self.assert_projection(detail, full)
                    trial = shown["trials"][last]
                    self.assertEqual(trial["curve_digest"], detail["curve_digest"])
                    points = {p["date"]: p for p in detail["curve"]}
                    self.assertIn(detail["validation_start"], points)
                    self.assertTrue(all(points[p["date"]] == p for p in trial["curve"]))
                    self.assertEqual(ws.study(request.id).rounds(), [row])
                    self.assertEqual(ws.studies(), page)

                if not display:
                    # A read projection cannot be re-imported as an original.
                    for body, receive in (
                        ({**package, "round": shown}, reader.receive_round),
                        (detail, reader.receive_curve),
                    ):
                        key = digest(body)
                        store(reader.root, f"study-inbox/{key}.json", body)
                        with self.assertRaises((Refused, ValueError)):
                            receive(key)
                    # Even a hidden field must pass the original integrity check.
                    key = full["curve_digest"]
                    full["curve"][1]["benchmark_return"] = "123"
                    store(
                        reader.root,
                        f"studies/{request.id}/curves/{key}.json",
                        full["curve"],
                        replace=True,
                    )
                    with self.assertRaisesRegex(Refused, "conflict"):
                        dispatch(reader.root, "study-curve", params)
                    continue

                # A received grant is tied to this approved packet. The
                # same locally available bars cannot stand in for the receipt.
                head = load(reader.root / "studies" / request.id / "head.json")
                head["rounds"][0]["received"] = "0" * 64
                with (
                    patch(
                        "fertile_finance.runtime.unified.ledger._head",
                        return_value=head,
                    ),
                    patch(
                        "fertile_finance.runtime.unified.curves._head",
                        return_value=head,
                    ),
                ):
                    self.assert_projection(
                        dispatch(reader.root, "studies", {})["studies"][0]["rounds"][0],
                        row,
                    )
                    with self.assertRaisesRegex(Refused, "conflict"):
                        dispatch(reader.root, "study-curve", params)
                expires = author.query(
                    data["zmain"]
                ).manifest.envelope.license.expires_at_ns
                with patch("time.time_ns", return_value=expires):
                    for ws in (author, reader):
                        self.assert_projection(
                            dispatch(ws.root, "studies", {})["studies"][0]["rounds"][0],
                            row,
                        )
                        with self.assertRaises(ValueError):
                            dispatch(ws.root, "study-curve", params)
                    with self.assertRaises(ValueError):
                        author.export_curve(request.id, 1, last)
                # Losing a secondary pin prevents fresh use on this copy only.
                index = reader.root / "dev" / "research-dataset-index.v1.json"
                missing = json.loads(index.read_bytes())
                del missing["datasets"]["dataset_bars:synthetic/aux:1"]
                index.write_bytes(encode(missing))
                self.assert_projection(
                    dispatch(reader.root, "studies", {})["studies"][0]["rounds"][0], row
                )
                with self.assertRaises(ValueError):
                    dispatch(reader.root, "study-curve", params)
                self.assertEqual(dispatch(author.root, "study-curve", params), full)

    def test_current_version_and_local_only_grant_do_not_replace_the_original(self):
        ws = self.workspace()
        catalog(ws.root)
        seed(ws.root)
        seed(ws.root, version="2", display_allowed=True, cross_device=False)
        permitted = source(version="2")
        ws.bind(permitted, strategies=["anchor"])
        first = ws.test(idea()).review(**DECISION)
        second = ws.test(idea(data={"asset": permitted}, change="new version")).review(
            **DECISION
        )
        page = dispatch(ws.root, "studies", {})
        one, two = page["studies"][0]["rounds"]
        self.assert_projection(one, first)
        self.assertEqual(two, second)
        self.assertEqual(two["parent"], one["digest"])
        self.assertEqual(
            one["trials"][0]["result"]["equity_curve"], one["trials"][0]["curve"]
        )
        with self.assertRaisesRegex(ValueError, "cross-device"):
            ws.export_round("momentum", 2)
        feedback = dispatch(ws.root, "feedback", {})
        limit = len(encode(page)) - len(encode(one)) // 2
        with patch("fertile_finance.runtime.unified.ledger.LIMIT", limit):
            latest = dispatch(ws.root, "studies", {})
            self.assertEqual(latest["studies"][0]["rounds"], [two])
            older = dispatch(ws.root, "studies", dict(cursor=latest["next_cursor"]))
            self.assertEqual(older["studies"][0]["rounds"], [one])
            self.assertEqual(
                older["studies"][0]["object_ref"], latest["studies"][0]["object_ref"]
            )

        # Simulate a withdrawn publication and an unreadable index. The
        # active binding cannot replay, but both archived reviews survive.
        from fertile_finance.runtime.unified.data import INDEX, LocalDirectoryTransport

        original = LocalDirectoryTransport.get_bytes
        revoked = json.loads((ws.root / "dev" / INDEX).read_bytes())
        revoked["datasets"]["dataset_bars:synthetic/asset:2"]["license_flags"][
            "revoked"
        ] = True
        for replacement in (encode(revoked), b"{"):

            def read(transport, path, **options):
                return (
                    replacement
                    if path == INDEX
                    else original(transport, path, **options)
                )

            with patch.object(LocalDirectoryTransport, "get_bytes", read):
                view = dispatch(ws.root, "studies", {})
                self.assertIsNone(view["scope"])
                self.assertEqual(ws.studies(), view)
                left, right = view["studies"][0]["rounds"]
                self.assertEqual(left, one)
                self.assert_projection(right, second)
                self.assertEqual(dispatch(ws.root, "feedback", {}), feedback)
                with self.assertRaises(ValueError):
                    dispatch(
                        ws.root, "backtest", dict(**SPEC, config=config(weights=["1"]))
                    )
        self.assertEqual(dispatch(ws.root, "studies", {}), page)

    def test_direct_grant_expires_after_calculation_before_publication(self):
        import time
        from fertile_finance.runtime import strategy_lab

        ws = self.workspace()
        catalog(ws.root)
        seed(ws.root, display_allowed=True, cross_device=False)
        ws.bind(source(), strategies=["anchor"])
        request = dict(**SPEC, config=config(weights=["1"]))
        shown = dispatch(ws.root, "backtest", request)
        expires = ws.active_query().manifest.envelope.license.expires_at_ns
        view = strategy_lab.equity_view

        def finish(*args, **kwargs):
            result = view(*args, **kwargs)
            clock.return_value = expires
            return result

        with (
            patch("time.time_ns", wraps=time.time_ns) as clock,
            patch.object(strategy_lab, "equity_view", finish),
        ):
            protected = dispatch(ws.root, "backtest", request)
        for point in shown["equity_curve"]:
            self.assertIn("benchmark_return", point)
            del point["benchmark_return"]
        self.assertEqual(protected, shown)

    def test_legacy_validation_only_round_has_no_projection_or_new_grant(self):
        ws, receiver = self.workspace(), self.workspace()
        seed(ws.root, n=100)
        receiver.mirror(
            ws.transport,
            [ws.source("synthetic/asset", "SYNTH")],
            require_cleaning=False,
        )
        ws.test(idea()).review(**DECISION)
        package = load(
            ws.root / "study-outbox" / ws.export_round("momentum", 1)["name"]
        )
        legacy = package["round"]
        for trial in legacy["trials"]:
            run = trial["result"]
            run.pop("equity_curve")
            start = run.pop("validation_start")
            trial["curve"] = [
                {k: v for k, v in p.items() if k != "benchmark_return"}
                for p in trial["curve"]
                if p["date"] >= start
            ]
        legacy["digest"] = digest({k: v for k, v in legacy.items() if k != "digest"})
        key = digest(package)
        store(receiver.root, f"study-inbox/{key}.json", package)
        receiver.receive_round(key)
        (receiver.root / "dev").rename(receiver.root / "retired")
        page = dispatch(receiver.root, "studies", {})
        self.assertEqual(page["studies"][0]["rounds"], [legacy])


class DeclarativeReplay(unittest.TestCase):
    def setUp(self):
        from fertile_finance.runtime.unified import expression

        self.root = Path(self.enterContext(TemporaryDirectory())).resolve()
        self.remote = Path(self.enterContext(TemporaryDirectory())).resolve()
        self.ws = Workspace(self.root)
        self.second = Workspace(self.remote)
        catalog(self.root)
        catalog(self.remote)
        data = {}
        for alias, name in (("zasset", "SYNTH"), ("peer", "SECOND")):

            def alter(rows):
                for row in rows:
                    for field in ("open_px", "high_px", "low_px", "close_px"):
                        row[field] += 7

            domain = "synthetic/" + alias
            seed(
                self.root,
                n=121,
                domain=domain,
                instrument=name,
                mutate=alter if alias == "peer" else None,
            )
            q = self.ws.query(
                domain, instrument=name, start=source().start, end=source().end
            )
            publish_cleaning(
                self.ws.transport,
                q.manifest,
                input_rows=122,
                excluded={"duplicate": 1},
                checks=["calendar"],
                input_sha256="b" * 64,
            )
            data[alias] = self.ws.source(domain, name)
        self.request = idea(
            data=data,
            steps=[
                indicator("r", "return", "zasset.close", period=7),
                indicator("other", "return", "peer.close", period=7),
                expression("gap", ("sub", "other", ("mul", "r", "0.5")), unit="ratio"),
            ],
            evaluate=Evaluation(
                "gap",
                horizons=(2, 7, 13, 37),
                holding_bars=3,
                strategies=(
                    strategy("control", {"gap": "1"}, holding_bars=2),
                    strategy("long", {"gap": "1"}, holding_bars=9),
                ),
                focus="control",
                target="drawdown",
            ),
        )

    def test_managed_replay_preflight_is_separate_from_operator_approval(self):
        from dataclasses import replace
        import os

        def command(action, key, *, blocked=False):
            if action == "replay-candidate":
                module = "fertile_finance.runtime.unified"
                args = ["--root", str(self.remote), action]
            else:
                module = "fertile_finance.runtime.strategy_lab_execution"
                args = [action]
                if action == "approve":
                    args += ["--kind", "declaration"]
            result = subprocess.run(
                [sys.executable, "-B", "-m", module, *args, "--approved-sha256", key],
                env={
                    "PYTHONPATH": str(Path(__file__).resolve().parents[1] / "python"),
                    "FERTILE_LAB_ROOT": str(self.remote),
                },
                capture_output=True,
                timeout=60,
            )
            self.assertEqual(result.returncode, 2 if blocked else 0, result.stderr)
            self.assertNotIn(os.fsencode(self.remote), result.stdout + result.stderr)
            self.assertNotIn(b"Traceback", result.stderr)
            if blocked:
                self.assertFalse(result.stdout)
                outcome = json.loads(result.stderr)
                self.assertEqual(set(outcome), {"action", "status", "reason"})
                self.assertEqual(
                    (outcome["action"], outcome["status"]), (action, "blocked")
                )
                return outcome["reason"]
            return json.loads(result.stdout)

        self.assertEqual(
            command("replay-candidate", "0" * 64, blocked=True), "candidate_missing"
        )
        self.assertEqual(
            command("replay-candidate", "../secret", blocked=True),
            "invalid_candidate_digest",
        )
        accepted = None
        for name, clock, threshold, expected in (
            ("recorded", "recorded", "-1", None),
            ("public", "public", "-1", "recorded_clock_required"),
            ("cash", "recorded", "100", "no_validation_trades"),
        ):
            with self.subTest(name=name):
                selected = strategy(
                    "control", {"gap": "1"}, threshold=threshold, holding_bars=2
                )
                request = replace(
                    self.request,
                    id=name,
                    data={
                        **self.request.data,
                        "peer": replace(self.request.data["peer"], clock=clock),
                    },
                    evaluate=replace(self.request.evaluate, strategies=(selected,)),
                )
                self.ws.test(request).review(**DECISION)
                info = self.ws.propose(name, 1, **CHOICE)
                key = info["sha256"]
                store(self.remote, f"compiled/{key}.json", info["candidate"])
                self.assertEqual(
                    command("approve", key, blocked=True), "replay_required"
                )
                if name == "recorded":
                    self.assertEqual(
                        command("replay-candidate", key, blocked=True),
                        "source_unavailable",
                    )
                    self.assertFalse(
                        (self.remote / "replayed" / f"{key}.json").exists()
                    )
                    self.second.mirror(
                        self.ws.transport,
                        list(self.request.data.values()),
                        require_cleaning=True,
                    )
                    wrong = "a" * 64
                    store(self.remote, f"compiled/{wrong}.json", {"wrong": "bytes"})
                    self.assertEqual(
                        command("replay-candidate", wrong, blocked=True),
                        "candidate_mismatch",
                    )
                outcome = command("replay-candidate", key)
                receipt = load(self.remote / "replayed" / f"{key}.json")
                self.assertEqual(
                    outcome,
                    dict(
                        action="replay-candidate",
                        status="verified",
                        candidate_sha256=key,
                        receipt_sha256=digest(receipt),
                        eligible_for_approval=expected is None,
                        reason=expected,
                    ),
                )
                if expected:
                    self.assertEqual(command("approve", key, blocked=True), expected)
                else:
                    accepted = key
        for path in (
            "binding.json",
            "account-approvals",
            "execution.json",
            "account-receipts",
        ):
            self.assertFalse((self.remote / path).exists())
        self.assertIsNotNone(accepted)
        self.assertEqual(command("approve", accepted)["strategy_digest"], accepted)
        self.assertEqual(command("revoke", accepted)["status"], "revoked")
        self.assertFalse(dispatch(self.remote, "account-strategies", {})["strategies"])

    def test_two_source_expression_freezes_fees_and_paths_across_private_workspaces(
        self,
    ):
        r = self.ws.test(self.request)
        r.review(**DECISION)
        info = self.ws.propose("momentum", 1, **CHOICE)
        candidate = info["candidate"]
        key = info["sha256"]
        self.assertEqual(candidate["schema"], "research-replay.v1")
        self.assertEqual(candidate["primary"], "zasset")
        self.assertEqual(candidate["trial"]["holding_bars"], 2)
        self.assertEqual(candidate["steps"][2]["recipe"]["schema"], "expression.v1")
        self.assertNotIn(b'"rows":', encode(candidate))
        self.assertNotIn(b'"validation_metrics":', encode(candidate))
        self.assertNotIn(str(self.root).encode(), encode(candidate))
        store(self.remote, f"compiled/{key}.json", candidate)
        self.second.mirror(self.ws.transport, [self.request.data["zasset"]])
        with self.assertRaises(ValueError):
            self.second.replay_candidate(key)
        self.second.mirror(self.ws.transport, [self.request.data["peer"]])
        receipt = self.second.replay_candidate(key)
        self.assertEqual(self.second.replay_candidate(key), receipt)
        self.assertEqual(
            receipt["validation_metrics"],
            r.round["trials"][3]["result"]["validation_metrics"],
        )
        self.assertEqual(receipt["proof"], candidate["proof"])
        self.assertEqual(receipt["state"], "verified")
        self.assertEqual(load(self.remote / "replayed" / (key + ".json")), receipt)
        self.assertFalse((self.remote / "binding.json").exists())
        self.assertFalse((self.remote / "studies").exists())
        self.assertFalse((self.remote / "execution.json").exists())
        add_recipe(self.remote, candidate)
        with self.assertRaises(ValueError):
            self.second.bind(
                self.request.data["zasset"],
                strategies=["momentum-rule"],
                approved_recipes=[key],
            )
        self.assertFalse((self.remote / "binding.json").exists())

    def test_declarations_reject_changed_bytes_ids_timing_and_unsupported_operations(
        self,
    ):
        from copy import deepcopy

        r = self.ws.test(self.request)
        r.review(**DECISION)
        info = self.ws.propose("momentum", 1, **CHOICE)
        key = info["sha256"]
        self.second.mirror(self.ws.transport, list(self.request.data.values()))
        for field in (
            "op",
            "source",
            "proof",
            "role",
            "binding",
            "label",
            "holding",
            "period",
            "target",
            "settings",
            "clock",
        ):
            obj = deepcopy(info["candidate"])
            if field == "op":
                obj["steps"][-1]["recipe"]["tree"][0] = "eval"
            if field == "source":
                obj["inputs"]["peer"]["cleaning_sha256"] = "0" * 64
            if field == "proof":
                obj["proof"] = "5" * 64
            if field == "role":
                obj["strategy"]["active"] = True
            if field == "binding":
                obj["can_activate"] = True
            if field == "label":
                obj["trial"]["label"] = "long"
            if field == "holding":
                obj["trial"]["holding_bars"] = 1
            if field == "period":
                obj["steps"][0]["recipe"]["period"] = 2
            if field == "target":
                obj["evaluation"]["target"] = {"local": "f" * 64}
            if field == "settings":
                obj["strategy"]["config"]["cost_bps"] = "9"
            if field == "clock":
                obj["inputs"]["peer"]["clock"] = "public"
            edited = digest(obj)
            self.assertNotEqual(edited, key)
            store(self.remote, f"compiled/{edited}.json", obj)
            with self.subTest(field=field), self.assertRaises(ValueError):
                self.second.replay_candidate(edited)
        store(self.remote, f"compiled/{key}.json", info["candidate"])
        path = self.remote / "compiled" / (key + ".json")
        path.write_bytes(path.read_bytes() + b" ")
        with self.assertRaisesRegex(ValueError, "unapproved"):
            self.second.replay_candidate(key)
        self.assertFalse((self.remote / "replayed").exists())
        self.assertFalse((self.remote / "binding.json").exists())

    def test_no_code_objects_or_unbounded_expressions_and_no_private_target_export(
        self,
    ):
        from dataclasses import replace
        from decimal import Decimal
        from fertile_finance.runtime.unified import expression
        from fertile_finance.runtime.unified.ideas import _step

        tree = "a"
        for _ in range(17):
            tree = ("abs", tree)
        for expr in (
            tree,
            ("exec", "a"),
            ("div", "a", "__class__"),
            ("mul", "a", 0.25),
            ("max", "a"),
            ("sum", "a.b", "2"),
        ):
            with self.assertRaises(ValueError):
                expression("f", expr)
        guarded = expression("f", ("where", ("eq", "a", "0"), "0", ("div", "1", "a")))
        self.assertEqual(
            _step(guarded, {"a": [Decimal(0), Decimal(2)]}, 2),
            [Decimal(0), Decimal("0.5")],
        )
        private = replace(
            self.request,
            evaluate=replace(
                self.request.evaluate, target=lambda bars: bars[-1]["close"]
            ),
        )
        self.ws.test(private).review(**DECISION)
        with self.assertRaisesRegex(ValueError, "local objective"):
            self.ws.propose("momentum", 1, **CHOICE)
        self.ws.test(
            idea(id="local", data={"asset": self.request.data["zasset"]})
        ).review(**DECISION)
        label = self.ws.study("local").rounds()[0]["trials"][0]["label"]
        with self.assertRaisesRegex(ValueError, "custom functions"):
            self.ws.propose("local", 1, replay=True, **dict(CHOICE, label=label))
        self.assertFalse((self.root / "compiled").exists())


class ExtendedWorkspace(unittest.TestCase):
    def test_real_lab_commands_project_each_reading_without_execution_or_external_data(
        self,
    ):
        import os

        from fertile_finance.runtime.unified.ledger import LIMIT

        lab = Path(self.enterContext(TemporaryDirectory())).resolve() / "lab"
        subprocess.run(
            [
                sys.executable,
                "-B",
                str(Path(__file__).with_name("unified_fixture.py")),
                "--extended",
                str(lab),
            ],
            stdout=subprocess.PIPE,
            check=True,
        )

        def read(action, request):
            data = subprocess.check_output(
                [
                    sys.executable,
                    "-B",
                    "-m",
                    "fertile_finance.runtime.strategy_lab",
                    action,
                ],
                env={**os.environ, "FERTILE_LAB_ROOT": str(lab)},
                input=encode(request),
            )
            self.assertLessEqual(len(data), LIMIT)
            return json.loads(data)

        self.assertFalse(load(lab / "binding.json")["local_signals"])
        self.assertFalse((lab / "execution.json").exists())
        self.assertFalse(any(p.is_file() for p in (lab / "isolated").rglob("*")))
        rows = {}
        page = read("studies", {})
        while True:
            for s in page["studies"]:
                self.assertEqual(s["object_ref"]["kind"], "study_run")
                self.assertEqual(len(s["rounds"]), 1)
                rows[s["id"]] = s["rounds"][0]
            if not page["next_cursor"]:
                break
            page = read("studies", dict(cursor=page["next_cursor"]))
        self.assertEqual(
            set(rows),
            {
                "dense-research",
                "network-explanation",
                "late-observation",
                "minute-research",
            },
        )
        dense = rows["dense-research"]
        self.assertNotIn("projection_digest", dense)
        self.assertEqual(len(dense["trials"]), 9)
        self.assertEqual(len(dense["exhibits"][0]["rows"]), 21)
        self.assertEqual(len(dense["exhibits"][1]["rows"]), 120)
        sdk = Workspace(lab)
        result = sdk.study("dense-research").result()
        self.assertEqual(len(result.appendix(1)["rows"]), 121)
        self.assertEqual(result.metrics["factor_search"]["state"], "selected")
        self.assertEqual(result.metrics["search"]["attempts"], 8)
        for j, t in enumerate(dense["trials"]):
            self.assertGreater(len(t["curve"]), 120)
            detail = read(
                "study-curve",
                dict(study="dense-research", number=1, digest=dense["digest"], trial=j),
            )
            self.assertEqual(len(detail["curve"]), 1500)
            self.assertTrue(all("benchmark_return" in p for p in detail["curve"]))
            self.assertEqual(t["curve_digest"], digest(detail["curve"]))
        minute = rows["minute-research"]
        self.assertNotIn(b'"benchmark_return":', encode(minute))
        self.assertEqual(
            minute["projection_digest"],
            digest({k: v for k, v in minute.items() if k != "projection_digest"}),
        )
        self.assertGreater(minute["trials"][0]["missing_labels"], 0)
        self.assertIn("validation_start_at", minute["data"])
        self.assertEqual(rows["late-observation"]["trials"], [])
        self.assertTrue(rows["late-observation"]["data"]["observations_only"])
        nn = rows["network-explanation"]
        self.assertEqual(nn["venue"], "simulated_colab")
        self.assertEqual(len(nn["plan_digests"]), 1)
        model = nn["models"][0]
        self.assertEqual(len(model["loss_curve"]), 8)
        self.assertEqual(len(model["feature_importance"]), 5)
        self.assertEqual(
            {b["output"] for b in model["calibration_bins"]},
            {"forecast_return", "volatility", "drawdown"},
        )
        transfer = read("feedback", {})["transfers"][0]
        self.assertEqual(dense["transfer_requests"], [transfer["request"]])
        self.assertEqual(transfer["source_coverage"][0]["state"], "partial")
        book = read("catalog", {})
        response = read(
            "backtest",
            dict(
                scope=book["scope"],
                strategy_id="anchor",
                version="1",
                config=book["strategies"][0]["config"],
            ),
        )
        self.assertEqual(len(response["equity_curve"]), 1500)
        self.assertTrue(all("benchmark_return" in p for p in response["equity_curve"]))
        self.assertFalse((lab / "execution.json").exists())


class EvaluationDefaults(unittest.TestCase):
    """Identical effective settings can express different instructions for the next round."""

    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory())).resolve()
        seed(self.root, n=130)
        self.ws = Workspace(self.root)

    def design(self, name="defaults", costs=()):
        from dataclasses import replace

        original = program()
        rules = (
            strategy("follow", {"mom": "1"}),
            strategy("fixed", {"mom": "1"}, cost_bps="5", percent="1", stop_loss="0"),
            strategy("partial", {"mom": "1"}, percent="1"),
        )
        return replace(
            original,
            id=name,
            evaluate=replace(original.evaluate, strategies=rules, costs=costs),
        )

    def interrupt(self, design):
        with (
            patch(
                "fertile_finance.runtime.unified.workspace.graph",
                side_effect=RuntimeError,
            ),
            self.assertRaises(RuntimeError),
        ):
            self.ws.test(design)
        return self.ws.study(design.id)

    def test_change_in_new_process_matches_in_memory_derivation(self):
        from dataclasses import replace

        request = self.design()
        first = self.ws.test(request)
        first.review(**DECISION)
        code = """
from dataclasses import replace
from pathlib import Path
import sys
from fertile_finance.runtime.unified import Workspace
from fertile_finance.runtime.lab_files import digest
study = Workspace(Path(sys.argv[1])).study("defaults")
original = study.idea(1)
assert digest(study.declaration(1)) == study.result(1).round["scope"]
assert original.plan() == study.declaration(1)["graph"]
v = replace(original.evaluate, cost_bps="12", percent="0.5", stop_loss="0.005")
print(digest(v.spec()))
"""
        changed = replace(
            request.evaluate, cost_bps="12", percent="0.5", stop_loss="0.005"
        )
        before = {f: f.stat().st_mtime_ns for f in self.root.rglob("*")}
        actual = subprocess.check_output(
            [sys.executable, "-B", "-c", code, str(self.root)], text=True
        )
        self.assertEqual(actual.strip(), digest(changed.spec()))
        self.assertEqual(
            before, {f: f.stat().st_mtime_ns for f in self.root.rglob("*")}
        )
        s = first.study
        recovered = s.idea()
        expected = [list(rule.inherited) for rule in request.evaluate.strategies]
        record = s.evaluation_defaults()
        assert record is not None
        self.assertEqual(record["costs"], [])
        self.assertEqual([item["inherited"] for item in record["strategies"]], expected)
        record["strategies"].clear()
        reread = s.evaluation_defaults()
        assert reread is not None
        self.assertEqual(len(reread["strategies"]), 3)
        edit = replace(
            recovered.evaluate, cost_bps="12", percent="0.5", stop_loss="0.005"
        )
        trial = self.ws.test(
            replace(recovered, evaluate=edit, change="Charge a higher fee")
        )
        control = self.ws.test(replace(request, id="control", evaluate=changed))
        self.assertEqual(trial.series["daily"], control.series["daily"])
        self.assertEqual(
            s.declaration(2)["graph"], control.study.declaration()["graph"]
        )
        self.assertEqual(s.result(1).recompute(), first.intermediate)
        self.assertEqual(trial.round["parent"], first.round["digest"])

    def test_auto_and_equal_explicit_ladders_diverge_after_a_change(self):
        from dataclasses import replace

        regular = ()
        explicit = ("0", "5", "10")
        extra = ("0", "10")
        full = tuple(str(i) for i in range(10, 20))
        for ix, costs in enumerate(
            (regular, explicit, extra, full, ("5.00", "5.00", "2.50"))
        ):
            with self.subTest(costs=costs):
                design = self.design("levels-" + str(ix), costs=costs)
                r = self.ws.test(design)
                restored = r.study.idea().evaluate
                self.assertEqual(restored.costs, costs)
                evidence = r.study.evaluation_defaults()
                assert evidence is not None
                self.assertEqual(evidence["costs"], list(costs))
                self.assertEqual(
                    replace(restored, cost_bps="9").spec(),
                    replace(design.evaluate, cost_bps="9").spec(),
                )
                self.assertEqual(r.study.result().recompute(), r.intermediate)

    def test_resume_requires_same_inheritance_even_with_equal_values(self):
        from dataclasses import replace

        design = self.design()
        study = self.interrupt(design)
        initial = study.pending()
        rules = list(design.evaluate.strategies)
        rules[0] = strategy("follow", {"mom": "1"}, percent="1")
        for evaluation in (
            replace(design.evaluate, strategies=tuple(rules)),
            replace(design.evaluate, costs=("0", "5", "10")),
        ):
            self.assertEqual(evaluation.spec(), design.evaluate.spec())
            with self.assertRaisesRegex(ValueError, "defaults"):
                self.ws.test(replace(design, evaluate=evaluation))
            self.assertEqual(initial, study.pending())
        saved = study.evaluation_defaults(pending=True)
        actual = self.ws.test(study.idea(pending=True))
        self.assertEqual(saved, study.evaluation_defaults(1))
        self.assertEqual(actual.round["failure_count"], 1)
        self.assertEqual(
            study.idea(1).evaluate.strategies[0].inherited,
            design.evaluate.strategies[0].inherited,
        )

    def test_old_registration_stays_explicit_without_backfill(self):
        from dataclasses import replace

        design = self.design()
        with patch(
            "fertile_finance.runtime.unified.declarations.defaults", return_value=None
        ):
            study = self.interrupt(design)
        self.assertIsNone(study.evaluation_defaults(pending=True))
        restored = study.idea(pending=True)
        self.assertEqual(restored.plan(), design.plan())
        self.ws.test(restored)
        self.assertIsNone(study.evaluation_defaults(1))
        old = study.idea(1).evaluate
        self.assertEqual(old.costs, ("0", "5", "10"))
        self.assertTrue(all(not rule.inherited for rule in old.strategies))
        self.assertEqual(
            replace(old, cost_bps="12").spec()["strategies"][0]["settings"]["cost_bps"],
            "5",
        )
        self.assertEqual(study.result(1).recompute(), study.result(1).recompute(design))

    def test_damaged_or_mismatched_local_defaults_are_refused(self):
        from dataclasses import replace

        original = self.design()
        design = replace(original, evaluate=replace(original.evaluate, cost_bps="7"))
        study = self.interrupt(design)
        folder = self.root / "studies" / study.id
        head = load(folder / "head.json")
        value = load(folder / "objects" / (head["pending"]["intent"] + ".json"))
        defaults = value["evaluation_defaults"]
        changed = json.loads(json.dumps(defaults))
        changed["strategies"][1]["inherited"].append("cost_bps")
        for bad in (
            None,
            {},
            changed,
            dict(defaults, costs=["9"]),
            dict(defaults, strategies=[]),
            dict(defaults, costs=[False]),
            dict(defaults, strategies=list(reversed(defaults["strategies"]))),
        ):
            with self.subTest(bad=bad):
                head["pending"]["intent"] = study._ledger.put(
                    {**value, "evaluation_defaults": bad}
                )
                study._ledger.head(head)
                with self.assertRaises((Refused, ValueError)):
                    study.evaluation_defaults(pending=True)
                with self.assertRaises((Refused, ValueError)):
                    study.idea(pending=True)
                with self.assertRaises((Refused, ValueError)):
                    self.ws.test(design)

    def test_no_private_defaults_in_delivery_and_no_read_after_expiry(self):
        r = self.ws.test(self.design())
        r.review(**DECISION)
        item = self.ws.export_round(r.study.id, 1)
        data = load(self.root / "study-outbox" / item["name"])
        for payload in (data, r.round, r.study.declaration()):
            self.assertNotIn(b"evaluation_defaults", encode(payload))
            self.assertNotIn(b'"inherited"', encode(payload))
        other = Path(self.enterContext(TemporaryDirectory())).resolve()
        copytree(self.root / "dev", other / "dev")
        store(other, "study-inbox/" + item["sha256"] + ".json", data)
        receiver = Workspace(other)
        receiver.receive_round(item["sha256"])
        with self.assertRaisesRegex(ValueError, "original workspace"):
            receiver.study(r.study.id).evaluation_defaults(1)
        expires = self.ws.query(source()).manifest.envelope.license.expires_at_ns
        with patch("time.time_ns", return_value=expires), self.assertRaises(ValueError):
            r.study.evaluation_defaults(1)


class OriginalRegistration(unittest.TestCase):
    """The private ledger must survive a fresh interpreter without a notebook."""

    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory())).resolve()
        seed(self.root, n=130)
        self.ws = Workspace(self.root)

    def files(self):
        return {
            f.relative_to(self.root): (f.stat().st_mtime_ns, f.read_bytes())
            for f in self.root.rglob("*")
            if f.is_file()
        }

    def test_rejected_design_in_a_new_process_keeps_order_and_search_without_refitting(
        self,
    ):
        from fertile_finance.runtime.unified import Search, expression

        seed(
            self.root,
            n=130,
            domain="synthetic/peer",
            instrument="PEER",
            cross_device=False,
        )
        peer = source(domain="synthetic/peer", instrument="PEER", clock="public")
        declared = idea(
            data={"zz": source(), "aa": peer},
            steps=[
                indicator("trend", "return", "zz.close", period=3),
                indicator("risk", "drawdown", "aa.close", period=5),
                expression(
                    "gap", ("sub", "trend", ("mul", "risk", "0.5")), version="2"
                ),
            ],
            evaluate=Evaluation(
                "gap",
                horizons=(2, 7),
                cost_bps="7",
                costs=("0", "2", "12"),
                validation_start="2021-04-01",
                holding_bars=2,
                focus="custom",
                strategies=(strategy("custom", {"gap": "1"}, holding_bars=3),),
                factor_search=Search(
                    {"period.trend": (2, 7), "horizon": (2, 7)}, method="grid"
                ),
                search=Search(
                    {"threshold": ("-0.2", "0"), "holding_bars": (2, 7)},
                    method="grid",
                    objective="total_return",
                ),
            ),
            method="Original notes\nwith two lines",
            plan_digests=("a" * 64,),
            transfer_requests=("b" * 64,),
        )
        result = self.ws.test(declared)
        result.review(**{**DECISION, "verdict": "reject"})
        original = self.files()
        code = """
from pathlib import Path
import sys
from unittest.mock import patch
from fertile_finance.runtime.lab_files import digest
from fertile_finance.runtime.unified import Workspace
s = Workspace(Path(sys.argv[1])).study("momentum")
r = s.result()
with patch("fertile_finance.runtime.unified.factor_search.choose", side_effect=AssertionError), \\
     patch("fertile_finance.runtime.unified.workspace.optimize", side_effect=AssertionError):
    plan = s.declaration(1)
    design = s.idea()
    assert r.round["scope"] == digest(plan)
    assert design.plan() == plan["graph"]
    assert list(design.data) == ["zz", "aa"]
    assert design.data["aa"].clock == "public"
    assert design.data["zz"].digest == plan["inputs"]["zz"]["digest"]
    assert design.method == "Original notes\\nwith two lines"
    assert design.method_text() == r.round["method"]
    assert design.plan_digests == ("a"*64,) and design.transfer_requests == ("b"*64,)
    assert "factor_search" in plan["graph"]["evaluation"]
    assert "factor_search" not in r.series["frozen_graph"]["evaluation"]
    print(digest({k: list(map(str,v)) for k,v in r.recompute().items()}))
"""
        check = subprocess.check_output(
            [sys.executable, "-B", "-c", code, str(self.root)], text=True
        )
        assert result.intermediate is not None
        self.assertEqual(
            check.strip(),
            digest({k: list(map(str, v)) for k, v in result.intermediate.items()}),
        )
        self.assertEqual(original, self.files())
        self.assertEqual(result.study.declaration()["graph"], declared.plan())

    def test_unreviewed_and_inconclusive_with_one_deliberate_change(self):
        from dataclasses import replace

        design = program()
        first = self.ws.test(design)
        s = Workspace(self.root).study(design.id)
        self.assertEqual(s.result().recompute(), first.intermediate)
        status = s.status()
        assert status is not None
        self.assertEqual(status["state"], "review")
        with self.assertRaisesRegex(ValueError, "review"):
            self.ws.test(s.idea())
        first.review(**{**DECISION, "verdict": "inconclusive"})
        original = s.declaration(1)
        copy = s.declaration()
        copy["graph"]["steps"].clear()
        self.assertEqual(s.declaration(), original)
        recovered = s.idea(1)
        changed = replace(
            recovered,
            change="Longer holding window",
            evaluate=replace(recovered.evaluate, holding_bars=4),
        )
        second = self.ws.test(changed)
        self.assertEqual(second.round["parent"], first.round["digest"])
        self.assertEqual(s.declaration(1), original)
        self.assertEqual(s.declaration(2)["graph"], changed.plan())
        self.assertEqual(s.result(1).recompute(), first.intermediate)
        self.assertEqual(s.result().recompute(), second.intermediate)
        self.assertFalse((self.root / "compiled").exists())
        for n in (True, 0, -1, 3):
            with self.assertRaises(ValueError):
                s.declaration(n)
        with self.assertRaisesRegex(ValueError, "no pending"):
            s.idea(pending=True)

    def test_pending_then_resumed_or_aborted_and_legacy_mask(self):
        from dataclasses import replace

        def partial(rows):
            for i, r in enumerate(rows):
                if i % 5:
                    r["amount_notional"] = r["close_px"] * r["volume_qty"]

        seed(
            self.root, n=130, domain="synthetic/peer", instrument="PEER", mutate=partial
        )
        old = idea(
            data={
                "asset": source(),
                "peer": source(domain="synthetic/peer", instrument="PEER"),
            },
            steps=[
                indicator("v", "last", "peer.close"),
                indicator("amount", "last", "peer.amount_notional"),
            ],
            evaluate=Evaluation("v", sparse=True),
            _legacy_joint_mask=True,
        )
        with (
            patch(
                "fertile_finance.runtime.unified.workspace.graph",
                side_effect=RuntimeError,
            ),
            self.assertRaises(RuntimeError),
        ):
            self.ws.test(old)
        s = Workspace(self.root).study(old.id)
        with self.assertRaises(ValueError):
            s.declaration(1, pending=True)
        with self.assertRaisesRegex(ValueError, "unknown round"):
            s.idea()
        snapshot = self.files()
        self.assertEqual(s.declaration(pending=True)["graph"], old.plan())
        resume = s.idea(pending=True)
        self.assertEqual(snapshot, self.files())
        first = self.ws.test(resume)
        self.assertEqual(first.round["failure_count"], 1)
        first.review(**DECISION)
        self.assertEqual(s.declaration(1)["graph"], old.plan())
        self.assertEqual(s.result().recompute(), first.intermediate)
        current = s.idea(1)
        self.assertEqual(current.plan()["evaluation"]["secondary_missing"], "field")
        second = self.ws.test(replace(current, change="Current secondary mask"))
        self.assertEqual(
            second.metrics["paired"]["secondary_missing_change"],
            {"prior": "joint", "current": "field"},
        )
        second.review(**DECISION)
        with (
            patch(
                "fertile_finance.runtime.unified.workspace.graph",
                side_effect=RuntimeError,
            ),
            self.assertRaises(RuntimeError),
        ):
            self.ws.test(current)
        self.assertEqual(s.declaration(), s.declaration(2))
        saved = s.declaration(pending=True)
        s.abort(
            reason="Suspended",
            framework="No execution",
            data="Unchanged",
            next_step="Read only",
            counterexample="Could not complete",
        )
        self.assertEqual(saved, s.declaration(3))
        with self.assertRaisesRegex(ValueError, "aborted"):
            s.idea(3)

    def test_observation_and_effective_cost_ladder(self):
        request = idea(
            steps=[indicator("trend", "last", "asset.close")],
            evaluate=Evaluation(
                "trend",
                observations=True,
                target="volatility",
                cost_bps="10.00",
                costs=tuple(map(str, range(10))),
            ),
        )
        r = self.ws.test(request)
        self.assertEqual(r.study.idea().plan(), request.plan())
        self.assertEqual(r.study.result().recompute(), r.intermediate)
        self.assertEqual(r.round["trials"], [])

    def test_private_function_needs_the_supplied_idea(self):
        initial = idea()
        r = self.ws.test(initial)
        s = r.study
        self.assertNotIn("recipe", s.declaration()["graph"]["steps"][0])
        with self.assertRaisesRegex(ValueError, "original Idea"):
            s.idea()
        with self.assertRaisesRegex(ValueError, "original Idea"):
            s.result().recompute()
        self.assertEqual(s.result().recompute(initial), r.intermediate)
        with self.assertRaisesRegex(ValueError, "changed calculation"):
            s.result().recompute(program())

    def test_untrusted_or_unavailable_registration(self):
        r = self.ws.test(program())
        s = r.study
        folder = self.root / "studies" / s.id
        header = load(folder / "header.json")
        store(folder, "header.json", {**header, "question": "Different"}, replace=True)
        with self.assertRaises(Refused):
            s.idea()
        store(folder, "header.json", header, replace=True)
        expires = self.ws.query(source()).manifest.envelope.license.expires_at_ns
        with patch("time.time_ns", return_value=expires):
            with self.assertRaises(ValueError):
                s.declaration()
        (self.root / "dev").rename(self.root / "offline")
        with self.assertRaises(FileNotFoundError):
            s.idea()
        (self.root / "offline").rename(self.root / "dev")
        obj = (
            folder
            / "objects"
            / (load(folder / "head.json")["rounds"][0]["intent"] + ".json")
        )
        registration = load(obj)
        registration["plan"]["inputs"]["asset"]["clock"] = "public"
        store(folder, "objects/" + obj.name, registration, replace=True)
        with self.assertRaises(Refused):
            s.declaration()
        with self.assertRaises(Refused):
            r.recompute()

    def test_delivery_has_only_verified_references(self):
        r = self.ws.test(program())
        r.review(**DECISION)
        other = Path(self.enterContext(TemporaryDirectory())).resolve()
        copytree(self.root / "dev", other / "dev")
        item = self.ws.export_round(r.study.id, 1)
        data = load(self.root / "study-outbox" / item["name"])
        store(other, "study-inbox/" + item["sha256"] + ".json", data)
        receiver = Workspace(other)
        receiver.receive_round(item["sha256"])
        s = receiver.study(r.study.id)
        self.assertEqual(s.declaration()["inputs"], r.study.declaration()["inputs"])
        self.assertNotIn("graph", s.declaration())
        for operation in (
            s.idea,
            s.result().recompute,
            lambda: s.result().compare("a", "b"),
        ):
            with self.assertRaisesRegex(ValueError, "original workspace"):
                operation()

    def test_restore_only_explicit_matching_local_functions(self):
        from dataclasses import replace
        from fertile_finance.runtime.unified import Search
        from unified_fixture import momentum

        def criterion(metrics):
            return metrics["total_return"]

        def wrong(h):
            return h["asset"].close[-1]

        custom = idea(
            evaluate=Evaluation(
                "trend",
                search=Search(
                    {"threshold": ("0", "0.5")}, method="grid", objective=criterion
                ),
            )
        )
        r = self.ws.test(custom)
        s = r.study
        graph = s.declaration()["graph"]
        factor = graph["steps"][0]["algorithm"]
        score = graph["evaluation"]["search"]["objective"]["local"]
        with self.assertRaisesRegex(ValueError, "fingerprint"):
            s.idea(functions={factor: wrong, score: criterion})
        with self.assertRaisesRegex(ValueError, "local functions"):
            s.idea(functions={factor: momentum})
        provided = {factor: momentum, score: criterion}
        self.assertEqual(s.idea(functions=provided).plan(), custom.plan())
        with patch(
            "fertile_finance.runtime.unified.workspace.optimize",
            side_effect=AssertionError,
        ):
            self.assertEqual(s.result().recompute(functions=provided), r.intermediate)
        r.review(**DECISION)

        def report(*unused):
            raise ValueError("private report")

        ordinary = program()
        with_note = replace(
            ordinary, evaluate=replace(ordinary.evaluate, reports=(report,))
        )
        second = self.ws.test(with_note)
        before = self.files()
        original = s.declaration(2)["graph"]
        key = original["evaluation"]["reports"][0]
        with self.assertRaisesRegex(ValueError, "local functions"):
            s.idea(2)
        self.assertEqual(s.idea(2, functions={key: report}).plan(), original)
        self.assertEqual(s.idea(2, omit_reports=True).plan(), ordinary.plan())
        self.assertEqual(s.result().recompute(), second.intermediate)
        self.assertEqual(self.files(), before)
        self.assertEqual(s.declaration()["graph"], original)
        second.review(**DECISION)
        with (
            patch(
                "fertile_finance.runtime.unified.workspace.graph",
                side_effect=RuntimeError,
            ),
            self.assertRaises(RuntimeError),
        ):
            self.ws.test(with_note)
        with self.assertRaisesRegex(ValueError, "pending execution"):
            s.idea(pending=True, omit_reports=True)
        self.assertEqual(s.idea(pending=True, functions={key: report}).plan(), original)

    def test_minute_recovery_keeps_exact_clock_and_original_registration_text(self):
        from fertile_finance.runtime.unified.data import MINUTE

        def minute(rows):
            for n, row in enumerate(rows, 1):
                t = START + n * MINUTE
                row.update(
                    calendar="UTC",
                    exchange_ts_ns=t,
                    first_available_ts_ns=t,
                    recorded_ts_ns=t,
                )

        seed(self.root, n=120, frequency="1m", version="2", mutate=minute)
        request = idea(
            id="short",
            data={"asset": source(version="2", frequency="1m")},
            steps=[indicator("trend", "return", "asset.close", period=5)],
            evaluate=Evaluation("trend", validation_start="2021-01-01T01:15:00.00Z"),
            method="Cut earlier than 2021-01-01T01:16:00Z",
        )
        with (
            patch(
                "fertile_finance.runtime.unified.workspace.graph",
                side_effect=RuntimeError,
            ),
            self.assertRaises(RuntimeError),
        ):
            self.ws.test(request)
        study = self.ws.study(request.id)
        pending = study.idea(pending=True)
        self.assertEqual(request.method_text(), pending.method_text())
        r = self.ws.test(pending)
        self.assertEqual(study.declaration()["graph"], request.plan())
        self.assertEqual(study.result().recompute(), r.intermediate)
        self.assertEqual(study.idea().method, request.method)
