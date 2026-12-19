"""Cross the real Nautilus Parquet and StrategyBundle boundaries with synthetic bars."""

from contextlib import closing
from decimal import Decimal
import json
import sqlite3

from test_bundle_decision import _plan
from test_history_archive import ArchiveFixture, SYMBOL, private_json

from fertile_finance.core.market_protocol import BarClosed, Event
from fertile_finance.data_layer.collector_store import open_store
from fertile_finance.data_layer.historical_pull import IbkrMinute
from fertile_finance.data_layer.history_ibkr import import_minutes
from fertile_finance.data_layer.history_partitions import MINUTE
from fertile_finance.domain.strategy_plan import canonical_sha256
from fertile_finance.runtime import decision


class NativeHistoryTests(ArchiveFixture):
    def test_f11_import_is_read_only_and_never_fabricates_live_availability(self):
        profile = self.settings["series"]["daily"]
        profile.update(source="ibkr", product="underlying", channel="bars.1m")
        # F11 retrieves TRADES, which incorporates splits. The generic synthetic
        # daily fixture's unadjusted basis must be rejected before opening a file.
        self.reset_config()
        with self.assertRaisesRegex(ValueError, "split-adjusted"):
            import_minutes(
                self.history,
                self.root,
                [self.part(3)],
                "stock",
                self.days[3].closes + 8,
            )
        profile["basis"] = "split_adjusted"
        self.reset_config()
        session = self.days[3]  # synthetic early-close session
        suffix = f"historical/{IbkrMinute.name}/{IbkrMinute.spec}"
        data = self.root / "catalog" / suffix
        state = self.root / "finance-state" / suffix
        parts = [self.part(3)]
        values: dict[str, str] = dict.fromkeys(
            ("open", "high", "low", "close"), "11.0123"
        )
        values.update(volume="52.00000001", instrument=SYMBOL)
        batch = [
            {**values, "ts_ns": t}
            for t in range(session.opens + MINUTE, session.closes + 1, MINUTE)
        ]
        with open_store(
            data,
            state,
            IbkrMinute.spec,
            IbkrMinute.name,
            historical=True,
            source_metadata=IbkrMinute.catalog_metadata,
        ) as store:
            store.merge_history(batch)
            with self.assertRaises(BlockingIOError):
                import_minutes(
                    self.history, self.root, parts, "stock", session.closes + 8
                )
        marked = (state / "watermarks.json").read_bytes()
        count = import_minutes(
            self.history, self.root, parts, "stock", session.closes + 8
        )
        self.assertEqual(count, 210)
        self.assertEqual((state / "watermarks.json").read_bytes(), marked)
        self.history.trim(all_cold=True)
        with self.assertRaisesRegex(ValueError, "not available"):
            self.read(3, 3, as_of=session.closes)
        rows = self.read(3, 3)
        self.assertEqual(len(rows), 210)
        event = Event.from_json(rows[-1])
        self.assertEqual(event.first_available_ts.integer, session.closes + 8)
        self.assertTrue(event.cursor.startswith("historical/"))
        assert isinstance(event.payload, BarClosed)
        self.assertEqual(event.payload.close.decimal, Decimal("11.0123"))
        self.assertEqual(event.payload.volume.decimal, Decimal("52.00000001"))

    def test_bundle_uses_same_warmup_as_full_local_replay(self):
        plan = _plan(ranking=True)
        spec = plan["bundle"]["spec"]
        spec["clock"]["warmup_sessions"] = 1
        spec["factors"]["momentum"]["params"]["lookback_sessions"] = 1
        plan["content_sha256"] = canonical_sha256(plan["bundle"])
        self.settings["series"]["daily"].update(
            version=plan["inputs"]["bars"]["id"], basis="raw_split_free_reviewed"
        )
        self.reset_config()
        self.publish()
        self.history.trim(all_cold=True)
        local = self.root / "local"
        tail = self.root / "tail"
        window = self.root / "window"
        d0 = str(self.days[0].day)
        inputs = dict(
            mode="warmup",
            series="daily",
            end=d0,
            universe=plan["inputs"]["universe"]["id"],
        )
        snapshot = dict(members=[SYMBOL], first_available_ts=str(self.days[0].opens))
        private_json(window, {**inputs, "members": {d0: snapshot}})
        frames = []
        for index, session in enumerate(self.days[:2]):
            values: dict[str, str] = dict.fromkeys(
                ("open", "high", "low", "close"), f"{10 + index}.00"
            )
            values.update(volume="100", first_available_ts=str(session.closes))
            frames.append(
                (
                    json.dumps(
                        dict(
                            schema="fertile.finance/decision-session/v1",
                            session=str(session.day),
                            warmup=index == 0,
                            members=[SYMBOL],
                            cash="10000",
                            bars={SYMBOL: values},
                            pending_reductions=[],
                            sleeves={
                                "topTwo": dict(shares={}, sessions_held={}, exited=[])
                            },
                        )
                    )
                    + "\n"
                ).encode()
            )
        local.write_bytes(b"".join(frames))
        tail.write_bytes(frames[1])

        def run(path, history):
            home = self.root / (path.name + "-state")
            home.mkdir(exist_ok=True)
            db = home / decision.STATE_DIRECTORY / decision.DATABASE_NAME
            decision._consume(
                plan, path, db, follow=False, stopped=lambda: False, history=history
            )
            with closing(sqlite3.connect(db)) as connection:
                return connection.execute(
                    "SELECT session,instrument_id,target_shares FROM bundle_decisions"
                ).fetchall()

        expected = run(local, None)
        self.assertTrue(expected)
        self.assertEqual(run(tail, (self.config, window)), expected)
        self.assertEqual(run(tail, (self.config, window)), expected)
        snapshot["first_available_ts"] = str(self.days[0].opens + 1)
        private_json(window, {**inputs, "members": {d0: snapshot}})
        with self.assertRaisesRegex(ValueError, "unavailable at the open"):
            run(tail, (self.config, window))
        private_json(window, {**inputs, "members": {}})
        with self.assertRaisesRegex(ValueError, "point-in-time members"):
            run(tail, (self.config, window))
