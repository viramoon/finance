"""Cold dual-copy checkpoints through typed research partitions, with no remote service."""

from contextlib import closing
from dataclasses import replace
from datetime import date
from decimal import Decimal as D
import json
from pathlib import Path
import secrets
import sqlite3
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from fertile_finance.core.contract_spec import Unverified, fingerprint
from fertile_finance.data_layer.contract_catalog import ContractCatalog
from fertile_finance.data_layer.contract_history import (
    Archive,
    Scope,
    Sample,
    RIGHTS,
    original,
    segment,
)
from fertile_finance.data_layer.contract_projection import Projector, option_rows
from fertile_finance.data_layer.history_archive import History
from fertile_finance.data_layer.history_storage import HISTORY_RIGHTS
from fertile_finance.data_layer.ingest_continuity import checkpoint
from fertile_finance.data_layer.ingest_index import Index
from fertile_finance.data_layer.ingest_minutes import (
    radar_root,
    MINUTES,
    MINUTE,
    initialize,
    ledger,
    reference_session,
)
from fertile_finance.data_layer.research_drive_snapshot import LocalDirectoryTransport
from market_examples import future, option, NOW, DAY, SECOND
from test_market_references import index


class ContractHistory(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory())).resolve()
        self.base = radar_root(self.root, create=True)
        self.catalog = ContractCatalog(self.base / "contracts.sqlite")
        self.dev = LocalDirectoryTransport(self.root / "dev", create=True)
        self.test = LocalDirectoryTransport(self.root / "hold", create=True)
        self.scope = Scope(
            "options_prints",
            "demo",
            "approval-v1",
            NOW - DAY,
            NOW + DAY,
            fingerprint(self.dev.target_identity()),
            fingerprint(self.test.target_identity()),
            tuple(sorted(RIGHTS)),
        )
        self.archive = self.create()
        self.state = self.root / "projection.sqlite"
        self.name = "QQQ1:2027-03-19:6000000:C"
        self.sample = Sample(
            "2026-12-29",
            self.name,
            NOW - SECOND,
            NOW - 1,
            "1/1/18",
            dict(price="1.25", size="2", condition=18, correction=False),
            self.name,
        )
        self.proof = "a" * 64

    def create(self):
        return Archive(
            dev=self.dev,
            holdout=self.test,
            cutoff=NOW - 1,
            policy=lambda: self.scope,
            now=lambda: NOW,
        )

    def test_reversible_segments_and_partition_integrity(self):
        codes = (
            "QQQ1:2027-03-19:6000000:C",
            "BRK B",
            "BRK.B",
            "BRK-B",
            "SPX:2027-03-19:1:P",
            "SPXW:2027-03-19:1:P",
            "ES-20270319",
        )
        self.assertEqual(len(set(map(segment, codes))), len(codes))
        for name in codes:
            token = segment(name)
            self.assertEqual(original(token), name)
            self.assertNotRegex(token, "[:/ ]")
        with self.assertRaises(Unverified):
            self.archive.project(self.catalog, [self.sample] * 2, self.proof)
        self.assertEqual(self.dev.list_files(), ())
        a, b = self.archive.project(
            self.catalog,
            [self.sample, replace(self.sample, received=NOW, sequence="2/1/18")],
            self.proof,
        )
        (unknown,) = self.archive.read(a, visibility="dev", as_of=NOW)
        self.assertEqual(
            (unknown["premium"], unknown["amount_reason"], unknown["payload"]["size"]),
            (None, "unknown_multiplier", "2"),
        )
        self.assertEqual(self.archive.read(b, visibility="holdout", as_of=NOW - 1), [])
        with self.assertRaises(ValueError):
            self.archive.read(a, visibility="holdout", as_of=NOW)
        for use in ("display", "hosted"):
            with self.assertRaisesRegex(Unverified, "archive_permission"):
                self.archive.read(a, visibility="dev", as_of=NOW, use=use)
        self.catalog.append([option("QQQ1", multiplier=D(50), series="adjusted")])
        (c,) = self.archive.project(self.catalog, [self.sample], self.proof)
        self.assertNotEqual(a, c)
        row = self.archive.read(c, visibility="dev", as_of=NOW)[0]
        self.assertEqual((row["premium"], row["premium_multiplier"]), ("125.00", 50))
        self.assertEqual(
            self.archive.read(c, visibility="dev", as_of=NOW, underlying_id="QQQ"), []
        )
        self.assertIsNone(
            self.archive.read(a, visibility="dev", as_of=NOW)[0]["premium"]
        )
        (self.root / "dev" / c["prefix"] / "events.jsonl").write_bytes(b"{}")
        with self.assertRaisesRegex(Unverified, "corrupt_partition"):
            self.archive.read(c, visibility="dev", as_of=NOW)

    def test_rights_can_expire_during_commit_and_same_generation_resumes(self):
        original_scope = self.scope
        for right in RIGHTS:
            self.scope = replace(original_scope, rights=tuple(RIGHTS - {right}))
            with self.assertRaisesRegex(Unverified, "archive_permission"):
                self.create().project(self.catalog, [self.sample], self.proof)
        self.assertEqual(self.dev.list_files(), ())
        self.scope = original_scope
        send = self.dev.put_bytes

        def interrupt(*args, **kwargs):
            send(*args, **kwargs)
            self.scope = replace(original_scope, expires=NOW)

        with patch.object(self.dev, "put_bytes", side_effect=interrupt):
            with self.assertRaisesRegex(Unverified, "policy_changed"):
                self.archive.project(self.catalog, [self.sample], self.proof)
        self.assertEqual(len(self.dev.list_files()), 1)
        self.scope = original_scope
        result = self.archive.project(self.catalog, [self.sample], self.proof)
        with patch.object(self.dev, "put_bytes", side_effect=AssertionError):
            self.assertEqual(
                result, self.archive.project(self.catalog, [self.sample], self.proof)
            )

    def test_independent_option_channels_and_native_ids(self):
        contract = option("SPXW").name
        frame = dict(
            contract=contract,
            source="thetadata",
            license="demo",
            product="options",
            channel="option.chain",
            instrument_id="SPX",
            exchange_ts=str(NOW - 2),
            first_available_ts=str(NOW),
            payload={"right": "C", "strike": "6000", "expiration": "2027-03-19"},
        )
        self.assertEqual(
            list(option_rows(frame, "options_chain", "demo", "2026-12-29", "SPX"))[
                0
            ].name,
            contract,
        )
        for kind in (
            "options_1m",
            "options_oi",
            "options_prints",
            "options_paired_quotes",
        ):
            with self.assertRaises(Unverified):
                list(option_rows(frame, kind, "demo", "2026-12-29", "SPX"))
        quote = {
            **frame,
            "channel": "option.trade_quote",
            "payload": dict(
                root="SPXW",
                expiry="2027-03-19",
                right="C",
                strike_millis=6000000,
                sequence=7,
                exchange=1,
                condition=18,
                quote_status="missing",
            ),
        }
        self.assertFalse(
            list(
                option_rows(quote, "options_paired_quotes", "demo", "2026-12-29", "SPX")
            )
        )
        quote["payload"].update(quote_status="paired", quote_ts=str(NOW - 5))
        (row,) = option_rows(
            quote, "options_paired_quotes", "demo", "2026-12-29", "SPX"
        )
        self.assertEqual(
            (row.event, row.received, row.quality), (NOW - 5, NOW, "paired_quote")
        )

    def dual(self):
        day = date(2026, 12, 23)
        initialize(
            self.base,
            {},
            "empty",
            day,
            "demo",
            files=[],
            seed_license=None,
            price_format=None,
            no_seed=True,
        )
        config = self.root / "history.json"
        config.touch(mode=0o600)
        primary = self.root / "first"
        secondary = self.root / "second"
        primary.mkdir(mode=0o700)
        secondary.mkdir(mode=0o700)
        config.write_text(
            json.dumps(
                dict(
                    version=1,
                    max_bytes=2**26,
                    catalog_key=secrets.token_hex(32),
                    cache=str(self.root / "cache"),
                    storage=dict(primary=str(primary), backup=str(secondary)),
                    series={
                        "ib-index": dict(
                            source="ibkr",
                            product="underlying",
                            channel="ingest.rows",
                            license="demo",
                            version="test",
                            hot_sessions=0,
                            **dict.fromkeys(HISTORY_RIGHTS, True),
                        )
                    },
                )
            )
        )
        history = History(config)
        since = NOW - 10 * DAY
        specs = [
            replace(
                v,
                known_ns=since,
                received_ns=since,
                revision_ns=since,
                valid_from=since,
            )
            for v in (future(), index("SPX", 13))
        ]
        self.catalog.append(specs)
        with ledger(self.base, MINUTES, write=True) as db, db:
            for spec in specs:
                window = reference_session(day, spec.name)
                total = (window.closes - window.opens) // MINUTE
                bar = dict(
                    open="6000", high="6002", low="5990", close="6001", volume="0"
                )
                data = json.dumps(dict.fromkeys(range(571, 571 + total), bar)).encode()
                db.execute(
                    "INSERT INTO jobs(day,symbol,venue,asset,con_id,source,expected,actual,state,updated_ns,bars) VALUES (?,?,?,?,?,'ibkr',?,?,'complete',?,?)",
                    (
                        str(day),
                        spec.name,
                        spec.venue,
                        spec.asset,
                        int(spec.source_id),
                        total,
                        total,
                        window.closes,
                        data,
                    ),
                )
            for symbol, asset in (("AA", "stock"), ("BB", "etf")):
                db.execute(
                    "INSERT INTO jobs(day,symbol,venue,asset,source,expected,state) VALUES(?,?,'NYSE',?,'ibkr',390,'waiting')",
                    (str(day), symbol, asset),
                )
        with (
            patch(
                "fertile_finance.data_layer.ingest_continuity.time_ns",
                return_value=NOW - 1000,
            ),
            patch(
                "fertile_finance.data_layer.history_archive.time_ns",
                return_value=NOW - 999,
            ),
        ):
            self.assertEqual(
                checkpoint(
                    self.base, Index(history, "ib-index", "minutes"), release=True
                ),
                2,
            )
        with ledger(self.base, MINUTES) as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM jobs").fetchone()[0], 4)
            self.assertEqual(
                db.execute(
                    "SELECT COUNT(*) FROM jobs WHERE archive IS NOT NULL AND bars IS NULL"
                ).fetchone()[0],
                2,
            )
        return history, specs

    def test_verified_archives_read_actual_contract_and_first_available_after_release(
        self,
    ):
        history, specs = self.dual()
        restored = ContractCatalog(self.root / "restored.sqlite")
        for spec, kind, n in zip(
            specs, ("futures_1m", "indexes_1m"), (1380, 390), strict=True
        ):
            self.scope = replace(self.scope, dataset=kind)
            archive = self.create()
            publisher = Projector(history, archive, self.catalog, self.state)
            self.assertEqual(publisher.tick(), dict(checked=1, committed=1, blocked=[]))
            self.assertEqual(publisher.tick()["checked"], 0)
            with closing(sqlite3.connect(self.state)) as db:
                (receipt,) = json.loads(
                    db.execute(
                        "SELECT body FROM receipts WHERE dataset=?", (kind,)
                    ).fetchone()[0]
                )
            rows = archive.read(receipt, visibility="dev", as_of=NOW, catalog=restored)
            self.assertEqual(len(rows), n)
            self.assertEqual(
                {r["first_available_ns"] for r in rows}, {rows[-1]["event_ns"]}
            )
            self.assertEqual(restored.version(rows[0]["version"]), spec)
            self.assertEqual({r["name"] for r in rows}, {spec.name})
            self.assertFalse(
                archive.read(receipt, visibility="dev", as_of=rows[-1]["event_ns"] - 1)
            )
        self.assertFalse(any("us_equities" in f for f in self.dev.list_files()))
        from test_contract_paths import simulated, paths
        from market_examples import book
        from fertile_finance.runtime.contract_account import compare

        result = simulated(self.catalog, specs[0], book())
        self.assertTrue(result.comparable)
        _, _, actual = paths(self.root, restored, specs[0], book(), result.events)
        self.assertEqual(
            {r["status"] for r in compare(dict(backtest=result.receipts, **actual))},
            {"通过"},
        )
        self.assertEqual(result.final.snapshot()["net"], 146)

    def test_backup_receipt_is_not_available_before_checkpoint(self):
        history, _ = self.dual()
        self.scope = replace(self.scope, dataset="futures_1m")
        earlier = Archive(
            dev=self.dev,
            holdout=self.test,
            cutoff=NOW - 3000,
            policy=lambda: self.scope,
            now=lambda: NOW - 2000,
        )
        result = Projector(history, earlier, self.catalog, self.state).tick()
        self.assertEqual(result["committed"], 0)
        self.assertTrue(result["blocked"])
        self.assertFalse(self.dev.list_files())

    def test_corrupt_secondary_stops_publication(self):
        history, _ = self.dual()
        copies = list((self.root / "second").glob("*/*.parquet"))
        self.assertEqual(len(copies), 2)
        for path in copies:
            path.write_bytes(b"broken")
        self.scope = replace(self.scope, dataset="futures_1m")
        result = Projector(history, self.create(), self.catalog, self.state).tick()
        self.assertEqual(result["committed"], 0)
        self.assertTrue(result["blocked"])
        self.assertFalse(self.dev.list_files())
