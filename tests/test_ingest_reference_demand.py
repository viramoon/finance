"""Synthetic managed IB reference demands. No Gateway, network or subscriptions."""

from contextlib import closing
from dataclasses import asdict, replace
from datetime import date, timedelta
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase

from fertile_finance.core.market_identity import Asset
from fertile_finance.core.object_ref import LicensePolicy
from fertile_finance.data_layer import reference_demand as demand
from fertile_finance.data_layer.contract_catalog import ContractCatalog
from fertile_finance.data_layer.history_archive import History
from fertile_finance.data_layer.history_storage import HISTORY_RIGHTS
from fertile_finance.data_layer.ingest_auto import maintain
from fertile_finance.data_layer.ingest_minutes import (
    MINUTES,
    MINUTE,
    ledger,
    reference_session,
)
from fertile_finance.data_layer.market_requirements import (
    Catalog,
    Rule,
    bar_rows,
    requirements,
)
from fertile_finance.data_layer.reference_queue import HistoryQueue, HistoryScope
from fertile_finance.data_layer.research_bars import Sources
from fertile_finance.data_layer.source_plan import Access, TRADES
from fertile_finance.data_layer.task_demands import Demand, Blocked
from fertile_finance.runtime.reference_controller import Controller
from fertile_finance.runtime.reference_owner import _promotions, refresh
from market_examples import NOW, DAY, SECOND, future
from test_market_references import index, permit
from test_reference_owner import bootstrap

ASOF = NOW + SECOND
DATE = date(2026, 12, 28)
SYMBOL = "ES-20270319"


class ManagedReference(TestCase):
    def setUp(self):
        self.base = Path(self.enterContext(TemporaryDirectory()))
        self.path = self.base / "contracts.sqlite"
        self.intent, self.values, _ = bootstrap(self.path)
        maintain(self.base, "demo")
        self.catalog = ContractCatalog(self.path)

    def test_owner_uses_only_independently_licensed_history_outside_live_csv(self):
        intent = self.intent | {"roots": []}
        refresh(self.path, intent, self.values, ASOF)
        plan = Controller(self.catalog).current()
        self.assertEqual(plan["lines"], [])
        self.assertEqual(plan["roots"], ["ES"])
        self.assertEqual([row["name"] for row in plan["history"]], [SYMBOL])
        a, b = Demand("a" * 64, 900, 100), Demand("b" * 64, 300, 90)
        for job in (a, b, a):
            demand.queue(self.base, "demo", job, DATE, SYMBOL, ASOF, ASOF + SECOND)
        with ledger(self.base, MINUTES) as db:
            self.assertEqual(db.execute("SELECT count(*) FROM jobs").fetchone()[0], 0)
        version = plan["history"][0]["version"]
        self.assertEqual(
            _promotions(self.base / MINUTES, ASOF)[version],
            [(str(DATE), 900, 100), (str(DATE), 300, 90)],
        )
        demand.release(self.base, a.task)
        demand.release(self.base, a.task)
        self.assertEqual(
            _promotions(self.base / MINUTES, ASOF)[version], [(str(DATE), 300, 90)]
        )
        self.assertEqual(_promotions(self.base / MINUTES, ASOF + SECOND), {})
        for license_id, day, at in (
            ("other", DATE, ASOF),
            ("demo", DATE, ASOF + 91 * SECOND),
            ("demo", date(2026, 12, 24), ASOF),
        ):
            with self.assertRaises(Blocked):
                demand.listing(self.base, day, SYMBOL, license_id, at)
        refresh(self.path, intent, self.values | {"grants": []}, ASOF + SECOND)
        self.assertFalse(Controller(self.catalog).current()["roots"])
        with self.assertRaises(Blocked):
            demand.listing(self.base, DATE, SYMBOL, "demo", ASOF + SECOND)

    def test_registration_window_keeps_background_and_honors_version_range(self):
        rows = [
            future("VX", str(date(2027, 1, 8) + timedelta(days=i)), 100 + i)
            for i in range(131)
        ]
        self.catalog.append(rows)
        history = HistoryQueue(self.catalog)
        terms = HistoryScope(
            license_id="demo",
            listing=date(2026, 1, 2),
            permitted=DATE,
            earliest=DATE,
            requested=DATE,
            last=DATE,
            valid_until=NOW + DAY,
            query_until=NOW + DAY,
            include_expired=True,
        )
        keys = {history.enqueue(s, terms, NOW) for s in rows}
        promoted = {s.version: [(str(DATE), i, 1)] for i, s in enumerate(rows[30:])}
        promoted[rows[29].version] = [("2026-12-01", 1000, 1)]
        pages, left, _ = history.window(
            [s.contract_id for s in rows[:30]], NOW, keys, promotions=promoted
        )
        self.assertEqual((len(pages), left), (100, 31))
        self.assertEqual(pages[0]["identity"], rows[-1].contract_id)
        self.assertEqual(
            sum(p["identity"] in {s.contract_id for s in rows[:30]} for p in pages), 20
        )
        self.assertNotIn(
            rows[-1].contract_id,
            [p["identity"] for p in history.window([], NOW, keys)[0]],
        )

    def test_verified_future_and_index_local_archive_and_no_unauthorized_reuse(self):
        spec = replace(index("SPX", 77), contract_id="ibkr.77")
        self.catalog.append([spec])
        self.values["grants"].append(asdict(permit(spec, "history")))
        self.values["history"][spec.contract_id] = self.values["history"]["ibkr.42"] | {
            "listing": spec.listing_since,
            "session": "regular",
        }
        refresh(self.path, self.intent, self.values, ASOF)
        config = self.base / "history.json"
        config.touch(mode=0o600)
        storage = {key: str(self.base / key) for key in ("primary", "backup")}
        for folder in storage.values():
            Path(folder).mkdir(mode=0o700)
        config.write_text(
            json.dumps(
                dict(
                    version=1,
                    max_bytes=2**26,
                    catalog_key="01" * 32,
                    cache=str(self.base / "cache"),
                    storage=storage,
                    series=dict(
                        refs=dict(
                            source="ibkr",
                            product="underlying",
                            channel="ingest.rows",
                            basis="native",
                            license="demo",
                            version="test",
                            hot_sessions=0,
                            **dict.fromkeys(HISTORY_RIGHTS, True),
                        )
                    ),
                )
            )
        )
        sources = Sources(self.base, History(config), None, production=True)
        access = Access(
            TRADES,
            LicensePolicy("demo", True, True, False, True),
            True,
            operations=("history", "backfill"),
        )
        catalog = Catalog(sources, [access])
        for symbol, kind, venue, con_id in [
            (SYMBOL, "future", "CME", 42),
            ("SPX", "index", spec.venue, 77),
        ]:
            (part,) = requirements(
                [
                    dict(
                        instrument_id=Asset(kind, symbol, venue).id,
                        frequency="1m",
                        dataset=kind + "_bars",
                        source="ibkr",
                        product="underlying",
                        version="test",
                        start_date=str(DATE),
                        end_date=str(DATE),
                    )
                ],
                strict=True,
            )
            binding = catalog.resolve(
                part, Rule(), as_of_ns=ASOF, now_ns=ASOF, data_only=True
            )
            self.assertIsNone(catalog.read(binding, ASOF))
            catalog.queue(
                binding,
                Demand("c" * 64, 700, 1, (ASOF + SECOND) // 1_000_000),
                ASOF,
                ASOF + SECOND,
            )
            session = reference_session(DATE, symbol)
            length = (session.closes - session.opens) // MINUTE
            bar = dict(open="10", high="11", low="9", close="10", volume="2")
            bars = json.dumps(dict.fromkeys(range(571, 571 + length), bar)).encode()
            with ledger(self.base, MINUTES, write=True) as db, db:
                db.execute(
                    """INSERT INTO jobs(day,symbol,venue,asset,con_id,source,expected,
                actual,state,updated_ns,bars) VALUES(?,?,?,?,?,'ibkr',?,?,'complete',?,?)""",
                    (
                        str(DATE),
                        symbol,
                        venue,
                        kind,
                        con_id,
                        length,
                        length,
                        session.closes,
                        bars,
                    ),
                )
            for _ in range(2):
                evidence = catalog.read(binding, ASOF)
                assert evidence is not None
                rows = list(bar_rows(binding, evidence, ASOF))
                self.assertEqual(len(rows), length)
                self.assertEqual(
                    rows[0]["volume_qty"], None if kind == "index" else "2"
                )
            with self.assertRaisesRegex(Blocked, "identity_conflict"):
                catalog.read(replace(binding, definition="changed"), ASOF)
        with closing(self.catalog.connect()) as db, db:
            db.execute("DELETE FROM owner_history")
        with self.assertRaisesRegex(Blocked, "permission"):
            catalog.read(binding, ASOF)
