"""Single-source PIT regression across raw samples, mining and downstream reuse."""

from dataclasses import replace
from datetime import datetime
from decimal import Decimal
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from zoneinfo import ZoneInfo

from fertile_finance.core.object_ref import LicensePolicy, ObjectRef
from fertile_finance.core.research_dataset import EquityBarRecord, PitLookaheadError
from fertile_finance.data_layer.research_drive_snapshot import (
    DriveResearchSnapshotPublisher,
    LocalDirectoryTransport,
)
from fertile_finance.runtime.research.agent_sdk import ResearchAgentSDK
from fertile_finance.runtime.research.decision_panel import decision_grid

START = (
    int(datetime(2025, 1, 6, 9, 31, tzinfo=ZoneInfo("America/New_York")).timestamp())
    * 10**9
)
MINUTE = 60 * 10**9
EVENT = START + 10 * MINUTE
EARLY = EVENT + MINUTE
RECEIPT = EVENT + 4 * MINUTE
CUTOFF = START + 23 * MINUTE
NOW = 1_737_000_000


def seed(
    workspace: Path, price: str, *, public=RECEIPT, revision=False, edit_rows=None
):
    publisher = DriveResearchSnapshotPublisher(
        dev_transport=LocalDirectoryTransport(workspace / "dev_snapshots", create=True),
        holdout_transport=LocalDirectoryTransport(
            workspace.parent / "holdout", create=True
        ),
        state_dir=workspace / "publisher",
    )
    rows = []
    for i, symbol in enumerate(("AAA", "BBB", "CCC", "DDD")):
        for j in range(24):
            ts = START + j * MINUTE
            px = Decimal("100") + Decimal((i * 3 + j * (i + 1)) % 11) / 100
            row = EquityBarRecord(
                instrument_id=f"{symbol}.XNAS",
                listing_root=symbol,
                timezone="America/New_York",
                calendar="XNYS",
                frequency="1m",
                adjustment_basis="raw_unadjusted",
                corporate_action_revision="r0",
                gap_status="bar",
                exchange_ts_ns=ts,
                first_available_ts_ns=ts,
                recorded_ts_ns=ts,
                open_px=px,
                high_px=Decimal("103"),
                low_px=Decimal("97"),
                close_px=px,
                volume_qty=Decimal(10),
                amount_notional=px * 10,
            )
            if ts == EVENT and i == 0:
                if revision:
                    rows.append(row)
                row = replace(
                    row,
                    first_available_ts_ns=public,
                    recorded_ts_ns=RECEIPT,
                    corporate_action_revision="r1",
                    close_px=Decimal(price),
                )
            rows.append(row)
    if edit_rows is not None:
        rows = edit_rows(rows)
    result = publisher.publish_dataset(
        kind="dataset_bars",
        object_id="synthetic/minute",
        version=1,
        source="synthetic",
        frequency="1m",
        license_policy=LicensePolicy(
            license_id="synthetic",
            cross_device=True,
            hosted_colab=True,
            display_allowed=True,
            derive_allowed=True,
        ),
        dev_cutoff_ns=CUTOFF,
        created_at_ns=CUTOFF,
        rows=rows,
    )
    assert result.dev_manifest is not None
    return ResearchAgentSDK(workspace), result.dev_manifest.envelope.ref


def mine(sdk: ResearchAgentSDK, clock="public"):
    plan = sdk.template("factor_mining", clock=clock)["data"]["plan"]
    sdk.submit(plan, mode="publish", now_ts=NOW)
    result = sdk.execute_plan(plan["request_id"], now_ts=NOW)
    return [
        ObjectRef.from_dict(ref)
        for ref in result["data"]["emitted_refs"]
        if ref["kind"] == "factor_panel"
    ]


def observed(sdk, panels, end=EARLY):
    return {
        ref.id: sdk.sample(ref, as_of_ns=end, start_ns=EVENT, limit=100)["data"]["rows"]
        for ref in panels
    }


class DecisionClockTests(unittest.TestCase):
    def test_supplier_adjustment_does_not_enter_the_decision_grid(self):
        def row(root, ts, basis, *, arrival=None):
            return dict(
                instrument_id=root + ".ARCA",
                listing_root=root,
                exchange_ts_ns=ts,
                first_available_ts_ns=arrival or ts,
                recorded_ts_ns=arrival or ts,
                timezone="America/New_York",
                adjustment_basis=basis,
                corporate_action_revision="unverified",
            )

        def grid(rows):
            return decision_grid(
                rows, clock="recorded", freeze_ns=CUTOFF, frequency="1m"
            )

        valid = row("AAA", EVENT, "raw_unadjusted")
        peer = row("BBB", EVENT, "raw_unadjusted")
        bad = row("AAA", EVENT, "split_adjusted")
        future = row("CCC", EARLY, "split_adjusted")
        with self.assertRaisesRegex(PitLookaheadError, "adjustment"):
            grid([bad])
        self.assertEqual(grid([valid, future]), grid([valid]))
        late = row("AAA", EVENT, "split_adjusted", arrival=RECEIPT)
        self.assertEqual(grid([valid, late]), grid([valid]))
        for source in ([valid, bad, peer], [bad, peer, valid]):
            self.assertEqual(grid(source).cells, {("BBB", EVENT): peer})

    def test_unverified_adjustment_is_auditable_but_cannot_seed_a_plan(self):
        def edit(rows):
            return [
                replace(
                    r,
                    adjustment_basis="point_in_time_split",
                    corporate_action_revision="unverified",
                )
                for r in rows
            ]

        with TemporaryDirectory() as tmp:
            sdk, ref = seed(Path(tmp) / "ws", "99.20", edit_rows=edit)
            for clock in ("public", "recorded"):
                sample = sdk.sample(ref, as_of_ns=EARLY, clock=clock, limit=1)
                row = sample["data"]["rows"][0]
                self.assertEqual(row["corporate_action_revision"], "unverified")
                with self.assertRaisesRegex(PitLookaheadError, "adjustment"):
                    sdk.template("factor_mining", clock=clock)

    def test_delayed_input_is_immutable_across_prices_and_cache_hits(self):
        observations = []
        for price in ("99.20", "101.20"):
            with TemporaryDirectory() as tmp:
                sdk, bars = seed(Path(tmp) / "ws", price)
                refs = mine(sdk)
                self.assertEqual(len(refs), 4)
                early = sdk.sample(
                    bars, as_of_ns=EARLY, start_ns=EVENT, end_ns=EVENT, symbols=["AAA"]
                )
                self.assertEqual(early["data"]["rows"], [])
                seen = observed(sdk, refs)
                cached = ResearchAgentSDK(sdk.workspace_root)
                self.assertEqual(
                    cached.execute_plan("req-factor-mining-v1", now_ts=NOW)["status"],
                    "already_complete",
                )
                self.assertEqual(observed(cached, refs), seen)
                self.assertTrue(all(seen.values()))
                observations.append(seen)
                late = sdk.sample(
                    bars,
                    as_of_ns=RECEIPT,
                    start_ns=EVENT,
                    end_ns=EVENT,
                    symbols=["AAA"],
                )
                self.assertEqual(len(late["data"]["rows"]), 1)
        self.assertEqual(observations[0], observations[1])
        self.assertFalse(
            any(
                row["instrument_id"] == "AAA" and row["exchange_ts_ns"] == EVENT
                for rows in observations[0].values()
                for row in rows
            )
        )

    def test_recorded_clock_is_pinned_through_reuse_and_narrow_projection(self):
        for clock in ("public", "recorded"):
            with self.subTest(clock=clock), TemporaryDirectory() as tmp:
                sdk, bars = seed(Path(tmp) / "ws", "101.20", public=EVENT)
                raw = sdk.sample(
                    bars,
                    clock=clock,
                    as_of_ns=EARLY,
                    start_ns=EVENT,
                    end_ns=EVENT,
                    symbols=["AAA"],
                    columns=["close_px"],
                )
                self.assertEqual(len(raw["data"]["rows"]), int(clock == "public"))
                refs = mine(sdk, clock)
                self.assertEqual(len(refs), 4)
                for rows in observed(sdk, refs).values():
                    self.assertEqual(
                        any(
                            r["exchange_ts_ns"] == EVENT and r["instrument_id"] == "AAA"
                            for r in rows
                        ),
                        clock == "public",
                    )
                # The derived object itself was only materialized at freeze.
                self.assertFalse(
                    sdk.sample(
                        refs[0],
                        as_of_ns=EARLY,
                        clock="recorded",
                        columns=["factor_value"],
                    )["data"]["rows"]
                )
                plan = sdk.reuse(
                    "req-factor-mining-v1", next_task_type="factor_correlation"
                )["data"]["plan"]
                self.assertEqual(
                    plan["search_space"]["param_grid"]["pit_clock"], [clock]
                )
                self.assertTrue(sdk.validate(plan, now_ts=NOW)["ok"])
                plan["search_space"]["param_grid"]["pit_clock"] = [
                    "recorded" if clock == "public" else "public"
                ]
                self.assertFalse(sdk.validate(plan, now_ts=NOW)["ok"])

    def test_late_revision_cannot_rewrite_on_time_observation_or_model(self):
        histories = []
        for price in ("99.20", "101.20"):
            with TemporaryDirectory() as tmp:
                sdk, _ = seed(Path(tmp) / "ws", price, revision=True)
                refs = mine(sdk)
                seen = observed(sdk, refs, CUTOFF)
                self.assertTrue(
                    all(
                        any(
                            r["exchange_ts_ns"] == EVENT and r["instrument_id"] == "AAA"
                            for r in rows
                        )
                        for rows in seen.values()
                    )
                )
                plan = sdk.reuse(
                    "req-factor-mining-v1",
                    next_task_type="deep_learning_factor",
                    request_id="req-causal-model",
                )["data"]["plan"]
                plan["search_space"]["param_grid"]["epochs"] = ["2"]
                sdk.submit(plan, mode="publish", now_ts=NOW)
                trained = sdk.execute_plan("req-causal-model", now_ts=NOW)
                panel = next(
                    ObjectRef.from_dict(ref)
                    for ref in trained["data"]["emitted_refs"]
                    if ref["kind"] == "factor_panel"
                )
                self.assertEqual(sdk.sample(panel, as_of_ns=EARLY)["data"]["rows"], [])
                predicted = sdk.sample(panel, as_of_ns=CUTOFF, limit=100)["data"][
                    "rows"
                ]
                self.assertTrue(predicted)
                self.assertTrue(
                    all(int(r["first_available_ts_ns"]) == CUTOFF for r in predicted)
                )
                histories.append((seen, predicted))
        self.assertEqual(histories[0], histories[1])

    def test_unmarked_cache_remains_auditable_but_cannot_be_chained(self):
        with TemporaryDirectory() as tmp:
            sdk, _ = seed(Path(tmp) / "ws", "99.20")
            mine(sdk)
            queue = sdk._load_queue()
            rec = next(iter(queue.values()))
            del rec["pit_policy"]
            sdk._save_queue(queue)
            self.assertTrue(
                sdk.results(rec["request_id"])["data"]["pit_recompute_required"]
            )
            self.assertEqual(
                sdk.execute_plan(rec["request_id"], now_ts=NOW)["status"],
                "pit_recompute_required",
            )
            with self.assertRaises(PitLookaheadError):
                sdk.reuse(rec["request_id"], next_task_type="factor_correlation")

    def test_tail_only_asset_and_missing_minute_cannot_move_training_or_ranks(self):
        def late_only(rows):
            return [
                replace(row, first_available_ts_ns=RECEIPT, recorded_ts_ns=RECEIPT)
                if row.exchange_ts_ns == EVENT
                else row
                for row in rows
            ] + [
                replace(
                    rows[0],
                    instrument_id="GHOST.XNAS",
                    listing_root="GHOST",
                    exchange_ts_ns=START - MINUTE,
                    first_available_ts_ns=RECEIPT,
                    recorded_ts_ns=RECEIPT,
                )
            ]

        def missing(rows):
            return [row for row in rows if row.exchange_ts_ns != EVENT]

        for clock in ("public", "recorded"):
            cases = []
            for transform in (late_only, missing):
                with self.subTest(clock=clock), TemporaryDirectory() as tmp:
                    sdk, bars = seed(Path(tmp) / "ws", "99.20", edit_rows=transform)
                    plan = sdk.template("factor_mining", clock=clock)["data"]["plan"]
                    grid = sdk._pull_dev_bars_panel(sdk._coerce_request(plan), bars)
                    panels = mine(sdk, clock)
                    self.assertTrue(panels)
                    cases.append(
                        (
                            plan["windows"],
                            plan["matrix_mode"]["tensor_shape"],
                            grid.timestamps_ns,
                            grid.asset_ids,
                            observed(sdk, panels),
                        )
                    )
            self.assertEqual(cases[0], cases[1])
            # A missing minute is a gap, never a shortcut between adjacent bars.
            self.assertEqual(cases[0][2], tuple(START + i * MINUTE for i in range(24)))
            self.assertEqual(cases[0][3], ("AAA", "BBB", "CCC", "DDD"))

    def test_future_listings_cannot_switch_the_factor_axis_for_earlier_decisions(self):
        for clock in ("public", "recorded"):
            cases = []
            for added in (False, True):

                def membership(rows):
                    return [
                        r
                        for r in rows
                        if r.listing_root == "AAA"
                        or (added and r.exchange_ts_ns >= RECEIPT)
                    ]

                with (
                    self.subTest(clock=clock, added=added),
                    TemporaryDirectory() as tmp,
                ):
                    sdk, _ = seed(
                        Path(tmp) / "ws", "101.20", revision=True, edit_rows=membership
                    )
                    refs = mine(sdk, clock)
                    prior = observed(sdk, refs)
                    self.assertTrue(any(prior.values()))
                    self.assertEqual(
                        observed(ResearchAgentSDK(sdk.workspace_root), refs), prior
                    )
                    cases.append(prior)
                    if added:
                        self.assertTrue(
                            any(
                                row["instrument_id"] == "BBB"
                                for rows in observed(sdk, refs, CUTOFF).values()
                                for row in rows
                            )
                        )
            self.assertEqual(cases[0], cases[1])

    def test_published_minute_dag_and_all_mined_panels_keep_the_input_frequency(self):
        from fertile_finance.data_layer.research_drive_snapshot import (
            pull_research_partitions,
        )

        with TemporaryDirectory() as tmp:
            sdk, _ = seed(Path(tmp) / "ws", "99.20")
            refs = mine(sdk)
            self.assertEqual(len(refs), 4)
            for ref in refs:
                env = sdk._load_catalog().resolve(ref.kind, ref.id, ref.version)
                parent = next(
                    r for r in env.dependencies if r.kind == "factor_definition"
                )
                dag = json.loads(sdk._dag_file(parent).read_bytes())
                self.assertEqual(dag["frequency"], "1m")
                published = pull_research_partitions(
                    sdk._dev_transport,
                    ref,
                    execution_venue="local_worker",
                    at_ns=CUTOFF,
                )
                self.assertEqual(published.frequency, "1m")

    def test_factor_axis_and_delay_are_explicit_and_versioned_in_the_definition(self):
        inputs, hashes, operators = set(), set(), []
        for axis, delay in (
            ("cross_section", 0),
            ("time_series", 0),
            ("time_series", 1),
        ):
            with TemporaryDirectory() as tmp:
                sdk, source = seed(Path(tmp) / "ws", "99.20")
                inputs.add(source)
                plan = sdk.template("factor_mining", decision_delay_ns=delay)["data"][
                    "plan"
                ]
                grid = plan["search_space"]["param_grid"]
                for invalid in (["other"], ["time_series", "cross_section"]):
                    grid["factor_axis"] = invalid
                    self.assertFalse(sdk.validate(plan, now_ts=NOW)["ok"])
                grid["factor_axis"] = [axis]
                self.assertTrue(sdk.submit(plan, mode="publish", now_ts=NOW)["ok"])
                result = sdk.execute_plan(plan["request_id"], now_ts=NOW)
                ref = next(
                    ObjectRef.from_dict(r)
                    for r in result["data"]["emitted_refs"]
                    if r["kind"] == "factor_panel"
                    and r["id"].endswith("cs_rank_pct_change_5b")
                )
                env = sdk._load_catalog().resolve(ref.kind, ref.id, ref.version)
                parent = next(
                    r for r in env.dependencies if r.kind == "factor_definition"
                )
                hashes.add(parent.digest)
                dag = json.loads(sdk._dag_file(parent).read_bytes())
                operators.append(dag["nodes"][-1]["op"])
                self.assertIn("axis-" + axis, env.topics)
        self.assertEqual(len(inputs), 1)
        self.assertEqual(len(hashes), 3)
        self.assertEqual(operators, ["cs_rank", "ts_rank", "ts_rank"])

    def test_future_variance_cannot_qualify_a_constant_prefix(self):
        for count in (1, 4):

            def flat_until_receipt(rows):
                return [
                    replace(r, close_px=Decimal("100"))
                    if r.exchange_ts_ns < RECEIPT
                    else r
                    for r in rows
                    if count == 4 or r.listing_root == "AAA"
                ]

            with self.subTest(count=count), TemporaryDirectory() as tmp:
                sdk, _ = seed(
                    Path(tmp) / "ws",
                    "101.20",
                    revision=True,
                    edit_rows=flat_until_receipt,
                )
                panels = mine(sdk)
                self.assertTrue(panels)
                self.assertFalse(any(observed(sdk, panels, RECEIPT - 1).values()))
                self.assertTrue(any(observed(sdk, panels, CUTOFF).values()))

    def test_listing_roots_survive_narrow_reads_and_publication(self):
        def classes(rows):
            roots = {"AAA": "SYN.A", "BBB": "SYN.B"}
            return [
                replace(
                    row,
                    instrument_id=roots[row.listing_root] + ".XNAS",
                    listing_root=roots[row.listing_root],
                )
                if row.listing_root in roots
                else row
                for row in rows
            ]

        with TemporaryDirectory() as tmp:
            sdk, bars = seed(Path(tmp) / "ws", "99.20", edit_rows=classes)
            for root in ("SYN.A", "SYN.B"):
                sample = sdk.sample(
                    bars, as_of_ns=START, symbols=[root], columns=["instrument_id"]
                )["data"]["rows"]
                self.assertEqual(sample, [{"instrument_id": root + ".XNAS"}])
            self.assertEqual(
                sdk.sample(bars, as_of_ns=START, symbols=["SYN"])["data"]["rows"], []
            )
            panels = mine(sdk)
            self.assertTrue(panels)
            for panel in panels:
                readback = sdk.sample(panel, as_of_ns=CUTOFF, limit=100)["data"]["rows"]
                self.assertEqual(
                    {row["listing_root"] for row in readback},
                    {"SYN.A", "SYN.B", "CCC", "DDD"},
                )

    def test_cannot_join_different_instruments_under_one_listing_root(self):
        def dual_listing(rows):
            return [*rows, replace(rows[0], instrument_id="AAA.XNYS")]

        with TemporaryDirectory() as tmp:
            sdk, _ = seed(Path(tmp) / "ws", "99.20", edit_rows=dual_listing)
            with self.assertRaises(PitLookaheadError):
                sdk.template("factor_mining")

    def test_weekend_does_not_change_minute_purge_or_shift_validation_off_grid(self):
        def weekend(rows):
            day = 86400 * 10**9
            return [
                replace(
                    r,
                    exchange_ts_ns=r.exchange_ts_ns - 3 * day,
                    first_available_ts_ns=r.first_available_ts_ns - 3 * day,
                    recorded_ts_ns=r.recorded_ts_ns - 3 * day,
                )
                if r.exchange_ts_ns < START + 12 * MINUTE
                else r
                for r in rows
            ]

        with TemporaryDirectory() as tmp:
            sdk, bars = seed(Path(tmp) / "ws", "99.20", edit_rows=weekend)
            plan = sdk.template("factor_mining")["data"]["plan"]
            grid = sdk._pull_dev_bars_panel(sdk._coerce_request(plan), bars)
            windows = plan["windows"]
            self.assertEqual(len(grid.timestamps_ns), 24)
            self.assertEqual(windows["bar_interval_ns"], str(MINUTE))
            first = (
                windows["train"]["bars"]
                + windows["purge_bars"]
                + windows["embargo_bars"]
            )
            self.assertEqual(
                int(windows["validation"]["start_ns"]), grid.timestamps_ns[first]
            )
            self.assertEqual(windows["validation"]["bars"], 24 - first)
            self.assertEqual(len(mine(sdk)), 4)

    def test_explicit_decision_delay_preserves_real_visibility_and_pins_reuse(self):
        delay = 300_000_000

        def delivered(rows):
            return [
                replace(
                    r,
                    first_available_ts_ns=r.exchange_ts_ns + delay - 1,
                    recorded_ts_ns=r.exchange_ts_ns
                    + delay
                    + int(r.exchange_ts_ns == EVENT and r.listing_root == "AAA"),
                )
                for r in rows
                if r.exchange_ts_ns < CUTOFF
            ]

        for clock in ("public", "recorded"):
            with self.subTest(clock=clock), TemporaryDirectory() as tmp:
                sdk, bars = seed(Path(tmp) / "ws", "101.20", edit_rows=delivered)
                with self.assertRaisesRegex(ValueError, "at least 12 bars"):
                    sdk.template("factor_mining", clock=clock)
                plan = sdk.template(
                    "factor_mining", clock=clock, decision_delay_ns=delay
                )["data"]["plan"]
                self.assertEqual(
                    plan["windows"]["train"]["start_ns"], str(START + delay)
                )
                grid = sdk._pull_dev_bars_panel(sdk._coerce_request(plan), bars)
                self.assertEqual(
                    grid.timestamps_ns,
                    tuple(START + i * MINUTE + delay for i in range(23)),
                )
                self.assertEqual(
                    grid.close_prices["AAA"][10],
                    Decimal("101.20") if clock == "public" else None,
                )
                sdk.submit(plan, mode="publish", now_ts=NOW)
                result = sdk.execute_plan(plan["request_id"], now_ts=NOW)
                refs = [
                    ObjectRef.from_dict(ref)
                    for ref in result["data"]["emitted_refs"]
                    if ref["kind"] == "factor_panel"
                ]
                self.assertEqual(len(refs), 4)
                self.assertFalse(any(observed(sdk, refs, EVENT + delay - 1).values()))
                for rows in observed(sdk, refs, EVENT + delay).values():
                    self.assertTrue(rows)
                    self.assertEqual(
                        {
                            (r["exchange_ts_ns"], r["first_available_ts_ns"])
                            for r in rows
                        },
                        {(EVENT + delay, EVENT + delay)},
                    )
                    self.assertEqual(
                        any(r["instrument_id"] == "AAA" for r in rows),
                        clock == "public",
                    )
                child = sdk.reuse(
                    plan["request_id"], next_task_type="factor_correlation"
                )["data"]["plan"]
                self.assertEqual(
                    child["search_space"]["param_grid"]["decision_delay_ns"],
                    [str(delay)],
                )
                self.assertTrue(sdk.validate(child, now_ts=NOW)["ok"])
                sdk.submit(child, mode="publish", now_ts=NOW)
                self.assertTrue(sdk.execute_plan(child["request_id"], now_ts=NOW)["ok"])
                child["search_space"]["param_grid"]["decision_delay_ns"] = ["0"]
                with self.assertRaises(PitLookaheadError):
                    sdk.reuse(
                        plan["request_id"],
                        next_task_type="factor_correlation",
                        overrides={"search_space": child["search_space"]},
                    )
                self.assertFalse(sdk.validate(child, now_ts=NOW)["ok"])

    def test_decision_delay_cannot_invent_receipt_or_cross_freeze(self):
        with TemporaryDirectory() as tmp:
            sdk, bars = seed(Path(tmp) / "ws", "99.20")
            for bad in json.loads(f"[-1, true, 0.1, {MINUTE}]"):
                with self.subTest(bad=bad), self.assertRaises(ValueError):
                    sdk.template("factor_mining", decision_delay_ns=bad)
            plan = sdk.template("factor_mining", decision_delay_ns=MINUTE - 1)["data"][
                "plan"
            ]
            panel = sdk._pull_dev_bars_panel(sdk._coerce_request(plan), bars)
            self.assertEqual(panel.timestamps_ns[-1], CUTOFF - 1)
            self.assertIsNone(panel.close_prices["AAA"][10])
            for bad_grid in (["1", "2"], ["01"], [str(MINUTE)]):
                plan["search_space"]["param_grid"]["decision_delay_ns"] = bad_grid
                self.assertFalse(sdk.validate(plan, now_ts=NOW)["ok"])
