"""Only synthetic local series. Never permit a market request from replay."""

import unittest
from dataclasses import replace
from datetime import date, timedelta
from decimal import Decimal
import hashlib
import json
from unittest.mock import patch

from fertile_finance.core.portfolio_contracts import UniverseSnapshot
from fertile_finance.core.research_errors import ResearchError
from fertile_finance.data_layer.replay_session import (
    DailyQuote,
    FrozenSeries,
    MembershipBinding,
    RatePoint,
    ReplaySession,
    research_interval,
)
from fertile_finance.data_layer.session_calendar import nyse, sessions


class SessionTests(unittest.TestCase):
    def setUp(self):
        self.start, self.end = date(2024, 11, 27), date(2024, 12, 2)
        self.dates = sessions(self.start, self.end)
        self.rows = tuple(
            DailyQuote(day, t, t, t, *([Decimal(10)] * 5))
            for day, t in self.dates.items()
        )
        self.base = FrozenSeries(
            "asset", "TEST.XNYS", "stock", "synthetic.one", 1, self.rows
        )

    def bind(self, *series, **kwargs):
        return ReplaySession(series or (self.base,), self.start, self.end, **kwargs)

    def test_decision_clock_is_independent_of_freeze(self):
        first, half, last = self.rows
        revised = replace(
            first,
            high=Decimal(11),
            close=Decimal(11),
            available_ns=half.close_ns,
            recorded_ns=last.close_ns,
        )
        data = replace(self.base, rows=(*self.rows, revised))
        with patch("socket.socket.connect", side_effect=AssertionError) as connect:
            public = self.bind(data)
            local = self.bind(data, visibility="recorded")
            self.assertEqual(public.daily("asset", "TEST.XNYS").rows, self.rows)
            self.assertEqual(
                public.at("asset", "TEST.XNYS", first.session, half.close_ns), revised
            )
            self.assertEqual(
                local.at("asset", "TEST.XNYS", first.session, half.close_ns), first
            )
            self.assertIsNone(
                local.at("asset", "TEST.XNYS", half.session, half.close_ns - 1)
            )
            self.assertEqual(
                local.at("asset", "TEST.XNYS", first.session, last.close_ns), revised
            )
            self.assertEqual(
                self.bind(data, expected=public.manifest).manifest, public.manifest
            )
            connect.assert_not_called()

    def test_restore_cannot_replace_version_source_content_or_rights(self):
        manifest = self.bind().manifest
        for changes in (
            dict(version="current"),
            dict(version="latest"),
            dict(version=2),
            dict(authorized=False),
            dict(source="synthetic.two"),
            dict(instrument_id="TEST.ARCA"),
            dict(asset_type="index"),
            dict(price_basis="split_adjusted"),
            dict(corporate_actions="unknown"),
            dict(rows=(replace(self.rows[0], volume=Decimal(9)), *self.rows[1:])),
        ):
            with self.subTest(changes=changes), self.assertRaises(ResearchError):
                self.bind(replace(self.base, **changes), expected=manifest)
        with self.assertRaises(ResearchError):
            self.bind(replace(self.base, rows=self.rows[:-1]))

    def test_calendar_pins_open_as_well_as_close_on_restore_and_reuse(self):
        bound = self.bind()
        schedule = nyse().schedule
        day = self.rows[1].session.isoformat()
        opening = schedule.at[day, "open"]
        try:
            schedule.at[day, "open"] = opening + timedelta(minutes=30)
            with self.assertRaises(ResearchError):
                self.bind(expected=bound.manifest)
            with self.assertRaises(ResearchError):
                bound.require(["TEST.XNYS"], None, False, self.start, self.end)
        finally:
            schedule.at[day, "open"] = opening

    def test_observations_cannot_advance_freeze_beyond_the_call_clock(self):
        first, _, last = self.rows
        with patch(
            "fertile_finance.data_layer.replay_session.time_ns",
            return_value=last.close_ns - 1,
        ):
            with self.assertRaises(ResearchError):
                self.bind()
            with self.assertRaises(ResearchError):
                self.bind(frozen_ns=last.close_ns)
            sparse = self.bind(replace(self.base, sparse=True))
            self.assertIsNone(
                sparse.at("asset", "TEST.XNYS", last.session, last.close_ns)
            )
            self.assertEqual(
                sparse.at("asset", "TEST.XNYS", first.session, first.close_ns), first
            )

    def test_restore_preserves_an_explicitly_earlier_freeze(self):
        first, _, last = self.rows
        delayed = replace(
            first,
            high=Decimal(11),
            available_ns=last.close_ns + 1,
            recorded_ns=last.close_ns + 2,
        )
        data = replace(self.base, rows=(*self.rows, delayed))
        bound = self.bind(data, frozen_ns=last.close_ns)
        reopened = self.bind(data, expected=bound.manifest)
        self.assertEqual(reopened.manifest, bound.manifest)
        self.assertEqual(
            reopened.at("asset", "TEST.XNYS", first.session, last.close_ns + 2), first
        )

    def test_direct_call_rejects_mismatched_warmup_before_read(self):
        for binding in ({"warmup_sessions": 2, "frozen_ns": 10}, {}, "current"):
            with self.subTest(binding=binding), self.assertRaises(ResearchError):
                research_interval(
                    None, "TEST.XNYS", self.start, self.end, binding=binding, warmup=3
                )

    def test_mutable_lineage_and_retired_inputs_refused_without_restore(self):
        for source in (
            "current",
            "bars@latest",
            "archive/CURRENT/v1",
            "yahoo daily",
            "YFiNaNcE Daily",
            "https://example.invalid/bars",
            "/local/data",
            "archive\tname",
        ):
            with self.subTest(source=source), self.assertRaises(ResearchError):
                self.bind(replace(self.base, source=source))
        with self.assertRaises(ResearchError):
            self.bind(replace(self.base, version="1.2.3-current"))
        self.bind(replace(self.base, version="1.2.3-reviewed"))

    def test_invalid_decimal_and_price_precision(self):
        for price in ("1E-100000000", "10.0001", "NaN", "1E+100000000"):
            rows = (replace(self.rows[0], low=Decimal(price)), *self.rows[1:])
            with self.subTest(price=price), self.assertRaises(ResearchError):
                self.bind(replace(self.base, rows=rows))

    def test_local_portfolio_reopen_requires_original_partitions(self):
        import tempfile
        from pathlib import Path
        from fertile_finance.data_layer.replay_session import catalog_session
        from fertile_finance.data_layer.research_catalog import import_catalog

        with (
            tempfile.TemporaryDirectory() as tmp,
            patch("socket.socket.connect", side_effect=AssertionError) as connect,
        ):
            root = Path(tmp)
            csv = root / "bars.csv"
            csv.write_text(
                "date,open,high,low,close,volume\n"
                + "".join(f"{d},10,12,9,10,20\n" for d in self.dates)
            )
            for key in ("TEST.XNYS", "FUND.XNYS"):
                import_catalog(
                    root / "catalog",
                    csv,
                    instrument=key,
                    asset_type="etf",
                    source="synthetic",
                    kind="fixture",
                )

            def reopen(**kwargs):
                return catalog_session(
                    root / "catalog",
                    ["TEST.XNYS"],
                    self.rows[1].session,
                    self.end,
                    history_start=self.start,
                    benchmark="FUND.XNYS",
                    **kwargs,
                )

            session = reopen()
            self.assertEqual(len(session.manifest["inputs"]), 2)
            self.assertEqual(
                reopen(expected=session.manifest).manifest, session.manifest
            )
            with self.assertRaises(ResearchError):
                reopen(visibility="recorded")
            path = root / "catalog/FUND.XNYS/dataset.json"
            original = path.read_bytes()
            metadata = json.loads(original)
            benchmark = next(
                part
                for part in session.manifest["inputs"]
                if part["role"] == "benchmark"
            )
            self.assertEqual(
                benchmark["manifest_sha256"], hashlib.sha256(original).hexdigest()
            )
            self.assertEqual(benchmark["source_sha256"], metadata["source_sha256"])
            self.assertEqual(benchmark["data_kind"], "fixture")
            for updated in (
                original + b"\n",
                json.dumps(metadata | {"source_sha256": "a" * 64}).encode(),
                json.dumps(metadata | {"data_kind": "historical"}).encode(),
            ):
                path.write_bytes(updated)
                with self.assertRaises(ResearchError):
                    reopen(expected=session.manifest)
            path.write_bytes(b"{}")
            with self.assertRaises(ResearchError):
                reopen(expected=session.manifest)
            connect.assert_not_called()

    def test_configured_strategy_only_receives_closed_history_offline(self):
        from fertile_finance.runtime.strategy_backtest import (
            run_config_strategy_backtest,
        )
        from test_strategy_backtest import _plan
        from test_strategy_replay import fixture, load

        first_signal = date(2024, 1, 3)
        seen = []

        def observe(bars, component, parameters):
            seen.append(bars[-1].ts_event)
            return Decimal(1)

        with patch("socket.socket.connect", side_effect=AssertionError) as network:
            replay = load(fixture(), start=first_signal)
            first_close = sessions(first_signal, first_signal)[first_signal]
            warmup = replay.assets[0].bars[0]
            self.assertLess(warmup.ts_event, first_close)
            self.assertEqual(warmup.close.precision, 2)
            self.assertEqual(warmup.volume.precision, 0)
            result = run_config_strategy_backtest(
                plan=_plan(("Sleeve",)),
                assets=replay.assets,
                universe=replay.membership,
                start=replay.start,
                end=replay.end,
                history_start=replay.history_start,
                indicator_evaluator=observe,
            )
            self.assertIn(first_close, seen)
            self.assertEqual(result.fills[0]["signal_date"], first_signal)
            self.assertEqual(result.fills[0]["fill_date"], replay.end)
            self.assertEqual(replay.data["input_manifest"]["visibility"], "public")
            network.assert_not_called()

    def test_membership_binds_warmup_dates_members_and_clocks_after_restore_and_rates(
        self,
    ):
        first, half, last = self.rows
        warmup = UniverseSnapshot(first.session, first.close_ns - 1, ("a", "b"))
        entry = UniverseSnapshot(half.session, first.close_ns, ("a",))
        original = (warmup, entry)
        binding = MembershipBinding.from_snapshots("approved@1.0.0", original)
        session = ReplaySession(
            (self.base,),
            half.session,
            last.session,
            history_start=first.session,
            membership=binding,
        )
        restored = ReplaySession(
            (self.base,),
            half.session,
            last.session,
            expected=session.manifest,
            history_start=first.session,
            membership=binding,
        )
        rf = FrozenSeries(
            "risk_free",
            "RF",
            "rate",
            "synthetic.rf",
            1,
            (
                RatePoint(
                    first.session, first.close_ns, first.close_ns, Decimal("0.001")
                ),
            ),
            price_basis="daily",
            corporate_actions="none",
        )
        for bound in (restored, restored.with_rates(rf)):
            self.assertEqual(bound.checked_universe(original), original)
            mutable = ["b", "a"]
            checked = bound.checked_universe((entry, replace(warmup, members=mutable)))
            mutable.clear()
            self.assertEqual(checked[1].members, ("b", "a"))
            for changed in (
                (entry,),
                (replace(warmup, members=()), entry),
                (warmup, replace(entry, members=())),
                (warmup, replace(entry, date=last.session)),
                (warmup, replace(entry, available_ts=entry.available_ts - 1)),
            ):
                with self.assertRaises(ResearchError) as error:
                    bound.checked_universe(changed)
                self.assertEqual(error.exception.code, "binding_mismatch")
                self.assertIs(self.bind().checked_universe(changed), changed)

    def test_rate_clock_index_gaps_and_freeze_cutoff(self):
        first, half, last = self.rows
        index = replace(
            self.base,
            role="benchmark",
            asset_type="index",
            instrument_id="TEST.INDEX",
            rows=(first, last),
            sparse=True,
        )
        rate = RatePoint(first.session, first.close_ns, half.close_ns, Decimal("0.001"))
        rf = FrozenSeries(
            "risk_free",
            "RF",
            "rate",
            "synthetic.rf",
            1,
            (rate,),
            price_basis="daily",
            corporate_actions="none",
        )
        session = self.bind(self.base, index, rf, visibility="recorded")
        self.assertEqual(session.rates().rows[0].available_ns, half.close_ns)
        self.assertEqual(session.coverage("benchmark", "TEST.INDEX"), (half.session,))
        with self.assertRaises(ResearchError):
            self.bind(self.base, frozen_ns=half.close_ns)
        with self.assertRaises(ResearchError):
            self.bind(
                self.base,
                replace(rf, rows=(replace(rate, recorded_ns=None),)),
                visibility="recorded",
            )


if __name__ == "__main__":
    unittest.main()
