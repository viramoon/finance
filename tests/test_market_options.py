"""No vendor connections. Exercise the actual v1 study, v2 terms and sealed tape."""

from contextlib import closing
from dataclasses import replace
from decimal import Decimal as D
from pathlib import Path
from tempfile import TemporaryDirectory
import json
import sqlite3
import unittest
from typing import Any

from fertile_finance.core.contract_spec import Unverified, SECOND
from fertile_finance.core.option_contract import OptionContract, tape_time_ns
from fertile_finance.data_layer.contract_catalog import ContractCatalog
from fertile_finance.data_layer.ingest_minutes import radar_root
from fertile_finance.data_layer.option_history.store import Settings, research
from fertile_finance.data_layer.option_history.collect import import_rows
from fertile_finance.data_layer.option_history.project import publish
from fertile_finance.data_layer.option_terms import (
    OptionTerms,
    select_focus,
    import_definitions,
)
from fertile_finance.data_layer.research_drive_snapshot import (
    extract_options_ledger_rows,
)
from fertile_finance.runtime.pretrade_quotes import Option
from market_examples import ns, option, NOW
from test_option_history import DAY, OPEN, EXP, SYN, STAMP, trade
from test_option_snapshot_identity import put, SCHEMA

START = tape_time_ns(DAY, OPEN)
NAME = f"{SYN}:{EXP}:101500:C"


def terms(**overrides):
    raw: dict[str, Any] = dict(
        name=NAME,
        original="TEST251219C00101500",
        expiration=EXP,
        last_trade_ns=ns(EXP + "T21:00:00Z"),
        valid_from=START - SECOND * 10,
        known_ns=START - 1,
        received_ns=START - 1,
        revision_ns=START - 1,
        multiplier=D(50),
        series="adjusted",
        deliverable_shares=D(150),
        deliverable_cash=D("0.5"),
    )
    return option(SYN, **(raw | overrides))


class MarketOptions(unittest.TestCase):
    def setUp(self):
        tmp = self.enterContext(TemporaryDirectory())
        self.home = Path(tmp).resolve()
        self.base = radar_root(self.home, create=True)
        self.path = self.base / "contracts.sqlite"
        self.catalog = ContractCatalog(self.path)
        self.legacy = Settings("fixture", (SYN,), premium="100")
        self.cfg = replace(self.legacy, contract_catalog=str(self.path))

    def test_only_listed_entitled_priority_and_identity(self):
        self.assertEqual(
            select_focus(
                ("SPX", "VIX", "QQQ", "SPY"),
                ("SPX", "SPXW", "SPXQ", "VIX", "VIXW", "QQQ", "SPY"),
                ("QQQ", "SPX", "SPXW", "VIX", "SPY"),
            ),
            ("QQQ", "SPXW", "SPY", "VIX"),
        )
        self.assertEqual(select_focus(("SPX",), ("SPXW",), ()), ())
        for raw in (
            "SPXW  270319C06000000",
            "SPXW270319C06000000",
            "SPX270319C06000000",
            "QQQ1270319P00123456",
        ):
            parsed = OptionContract.from_osi(raw)
            self.assertEqual(
                Option(
                    parsed.root, parsed.expiry, str(parsed.strike), parsed.right
                ).native_id,
                parsed.contract_id,
            )

    def test_exact_source_and_event_time_not_delivery_or_root(self):
        s = terms()
        record = {
            "spec": s.as_record(),
            "authorization": "private",
            "source": "OCC",
            "notice": s.evidence,
            "osi": s.original,
        }
        with self.assertRaises(Unverified):
            import_definitions(
                self.catalog,
                [record, {**record, "osi": "TEST251219P00101500"}],
                grant="private",
                cutoff=NOW,
            )
        self.assertIsNone(OptionTerms(self.path).at(NAME, START).multiplier)
        self.assertEqual(
            import_definitions(
                self.catalog, [record, record], grant="private", cutoff=NOW
            ),
            1,
        )
        self.catalog.append(
            [replace(s, revision_ns=START + 50_000_000, multiplier=D(100))]
        )
        reader = OptionTerms(self.path)
        self.assertEqual(reader.at(NAME, START).multiplier, 50)
        self.assertIsNone(reader.at(NAME, START - 2).multiplier)
        self.assertIsNone(reader.at(NAME[:-1] + "P", START).multiplier)
        self.assertEqual(reader.at(NAME, START + SECOND).multiplier, 100)
        self.assertEqual(
            reader.window(NAME, START, START + SECOND).reason, "terms_changed"
        )
        self.assertIsNone(reader.at(NAME, s.market_end).multiplier)
        self.assertEqual(self.catalog.version(s.version).deliverable_shares, D(150))

    def test_mixed_coverage_never_exposes_partial_weighted_agreement(self):
        from fertile_finance.data_layer.option_history.analysis import (
            audit,
            merge_audit,
        )

        data = audit()
        pair = next(iter(data["tests"].values()))
        pair.update(
            signed=2,
            agreed=1,
            unpriced=1,
            weighted=D(125),
            agreed_weight=D(125),
            squares=D(15625),
            largest=D(125),
        )
        row = merge_audit([data])["comparisons"][0]
        self.assertEqual(row["agreement"], "0.5")
        self.assertEqual(row["unpriced"], 1)
        for key in ("agreed_premium", "premium", "weighted", "effective", "max_weight"):
            self.assertIsNone(row[key])

    def test_mixed_coverage_corrections_and_late_receipt(self):
        self.catalog.append([terms(revision_ns=START + 50_000_000)])
        rows = [
            trade(1, 22, size="2", price="1.25"),
            trade(2, 60, size="2", price="1.25"),
            trade(3, 70, size="2000", price="1.25", condition="40"),
            trade(4, 80, size="2", price="1.25", strike="102"),
        ]
        with research(self.base, self.cfg, write=True) as db:
            with db:
                import_rows(
                    db, self.cfg, (DAY, SYN, "ordered", 0, 86400000), rows, STAMP
                )
            self.assertEqual(publish(db, self.cfg), 1)
            a, b = [
                json.loads(r[0])
                for r in db.execute("SELECT body FROM cells ORDER BY strike")
            ]
            self.assertEqual(
                (a["tape_volume"], a["known_premium"], a["unpriced"], a["premium"]),
                ("4", "125", "2", None),
            )
            self.assertEqual(
                (b["tape_volume"], b["premium"], b["amount_reason"]),
                ("2", None, "unknown_multiplier"),
            )
            self.assertEqual(
                db.execute("SELECT COUNT(*) FROM observed_series").fetchone()[0], 2
            )
            self.assertEqual(
                db.execute("SELECT SUM(unusual) FROM pairs").fetchone()[0], 1
            )
            self.assertEqual(db.execute("SELECT COUNT(*) FROM pairs").fetchone()[0], 4)

    def test_upgrade_invalidates_amounts_without_relabelling_old_receipts(self):
        with research(self.base, self.legacy, write=True) as db:
            with db:
                import_rows(
                    db,
                    self.legacy,
                    (DAY, SYN, "ordered", 0, 86400000),
                    [trade(1, 22, price="1.25", size="2")],
                    STAMP,
                )
            publish(db, self.legacy)
            self.assertEqual(
                json.loads(db.execute("SELECT body FROM cells").fetchone()[0])[
                    "premium"
                ],
                "250",
            )
        with research(self.base, self.cfg, write=True) as db:
            self.assertIsNone(db.execute("SELECT 1 FROM cells").fetchone())
            self.assertEqual(db.execute("SELECT unusual FROM pairs").fetchone()[0], 0)
            publish(db, self.cfg)
            self.assertIsNone(
                json.loads(db.execute("SELECT body FROM cells").fetchone()[0])[
                    "premium"
                ]
            )
        self.catalog.append([terms()])
        with research(self.base, self.cfg, write=True) as db:
            self.assertEqual(publish(db, self.cfg), 1)
            self.assertEqual(
                json.loads(db.execute("SELECT body FROM cells").fetchone()[0])[
                    "premium"
                ],
                "125",
            )
            self.assertEqual(
                db.execute("SELECT COUNT(completed_ns) FROM amount_repairs").fetchone()[
                    0
                ],
                2,
            )
        with research(self.base, self.cfg, write=True) as db:
            self.assertEqual(publish(db, self.cfg), 0)

    def test_live_writer_picks_up_corrected_economics_without_restart(self):
        with research(self.base, self.cfg, write=True) as db:
            with db:
                import_rows(
                    db,
                    self.cfg,
                    (DAY, SYN, "ordered", 0, 86400000),
                    [trade(1, 22, price="1.25", size="2")],
                    STAMP,
                )

            def premium():
                self.assertEqual(publish(db, self.cfg), 1)
                return json.loads(db.execute("SELECT body FROM cells").fetchone()[0])[
                    "premium"
                ]

            self.assertIsNone(premium())
            self.catalog.append([terms()])
            self.assertEqual(premium(), "125")
            self.catalog.append([terms(revision_ns=START + 10, multiplier=D(100))])
            self.assertEqual(premium(), "250")
            self.assertEqual(publish(db, self.cfg), 0)
            self.path.rename(self.path.with_suffix(".retired"))
            self.assertIsNone(premium())
            self.assertEqual(db.execute("SELECT COUNT(*) FROM pairs").fetchone()[0], 1)

    def test_file_load_and_sealed_snapshot_are_strict_even_for_letter_only_names(self):
        path = self.home / "config.json"
        path.touch(mode=0o600)
        path.write_text(
            json.dumps(
                dict(
                    license="fixture",
                    focus=[],
                    all_roots=True,
                    record_local=True,
                    derive_non_display=True,
                    display_live=True,
                    multipliers={"QQQ": 100},
                )
            )
        )
        self.assertIsNone(Settings.load(path).multiplier("QQQ"))
        tape = self.home / "sealed.sqlite"
        with closing(sqlite3.connect(tape)) as db, db:
            db.executescript(SCHEMA.read_text())
            for root in ("QQQ1", "QQQ"):
                put(db, "2027-03-19", 17, root, root, 6000000, "C")
        audit = []
        rows = extract_options_ledger_rows(tape, catalog=self.path, audit=audit)
        self.assertEqual([r["multiplier"] for r in rows], [None, None])
        self.assertEqual([r["reason"] for r in audit], ["unknown_multiplier"] * 2)
        self.catalog.append([option("QQQ1", multiplier=D(50), series="adjusted")])
        rows = extract_options_ledger_rows(tape, catalog=self.path)
        self.assertEqual(
            {r["listing_root"]: r["multiplier"] for r in rows},
            {"QQQ1": D(50), "QQQ": None},
        )
        with self.assertRaises(ValueError):
            extract_options_ledger_rows(
                tape, catalog=self.path, multipliers={"QQQ": 100}
            )
