"""Synthetic NBBO evidence under permutations, column encoding and tape replay."""

from contextlib import closing
from dataclasses import replace
from decimal import Decimal
from itertools import permutations
import json
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import unittest

from fertile_finance.core.object_ref import LicensePolicy
from fertile_finance.core.research_dataset import (
    OptionChainEntry,
    OptionQuoteRecord,
    build_options_quotes_schema,
    lookup_pit_option_state,
)
from fertile_finance.data_layer.research_drive_snapshot import (
    DriveResearchSnapshotPublisher,
    LocalDirectoryTransport,
    decode_columnar_partition,
    encode_columnar_partition,
    extract_options_ledger_rows,
    option_quote_from_row,
    option_record_to_row,
    pull_research_partitions,
)
from test_option_snapshot_identity import SCHEMA, put

D = Decimal
T = 1_779_810_000_000_000_000
CHAIN = OptionChainEntry(
    "SYN:2026-06-10:100125:P",
    "SYN",
    "SYN",
    "2026-06-10",
    D("100.125"),
    "P",
    D(100),
    T - 100,
    T - 100,
    T - 100,
)


def quote(**changes):
    q = OptionQuoteRecord(
        CHAIN.contract_id,
        CHAIN.listing_root,
        CHAIN.underlying_id,
        CHAIN.expiry_date,
        CHAIN.strike,
        CHAIN.right,
        CHAIN.multiplier,
        D("2.50"),
        D("2.55"),
        D(18),
        D(22),
        T,
        T,
        T,
        T,
        quote_kind="nbbo",
        bid_exchange=1,
        ask_exchange=2,
        bid_condition=0,
        ask_condition=50,
        sealed=True,
        correction=False,
        conflict=False,
    )
    return replace(q, **changes)


def at(quotes, clock="public", ts=T):
    return lookup_pit_option_state(
        underlying_id="SYN",
        cutoff_ns=ts,
        max_staleness_ns=10,
        chain_entries=[CHAIN],
        quotes=quotes,
        clock=clock,
    )


class OptionEvidenceTests(unittest.TestCase):
    def test_permutation_requires_proven_comparable_order(self):
        cid = CHAIN.contract_id
        for scope in (
            dict(stream_start_ns=T - 100, quote_order=1),
            dict(sequence_domain="feed.session", source_sequence=1),
        ):
            field = "quote_order" if "quote_order" in scope else "source_sequence"
            first = quote(**scope)
            second = replace(first, **{field: 2}, bid_size=D(30))
            for variant in permutations([first, second, first]):
                self.assertEqual(at(variant).quotes[cid], second)
                self.assertEqual(at(variant).quote_exclusions, {})
        for left, right in (
            (quote(), quote(bid_size=D(30))),
            (
                quote(stream_start_ns=1, quote_order=1),
                quote(stream_start_ns=2, quote_order=2),
            ),
            (quote(source_sequence=1), quote(source_sequence=2)),
            (
                quote(quote_order=1, stream_start_ns=1),
                quote(quote_order=1, stream_start_ns=1, ask_condition=2),
            ),
            (
                quote(
                    source_sequence=2,
                    sequence_domain="syn",
                    stream_start_ns=1,
                    quote_order=1,
                ),
                quote(
                    source_sequence=1,
                    sequence_domain="syn",
                    stream_start_ns=1,
                    quote_order=2,
                ),
            ),
        ):
            for variant in permutations([left, right]):
                snap = at(variant)
                self.assertNotIn(cid, snap.quotes)
                self.assertEqual(snap.ambiguous_quote_contracts, (cid,))
                self.assertEqual(snap.quote_exclusions[cid], "ambiguous_order")

    def test_clock_staleness_and_invalid_latest_never_resurrect_old_size(self):
        old = quote(
            quote_ts_ns=T - 5,
            exchange_ts_ns=T - 5,
            first_available_ts_ns=T - 5,
            recorded_ts_ns=T - 5,
        )
        late = quote(recorded_ts_ns=T + 1)
        cid = CHAIN.contract_id
        self.assertEqual(at([old, late], clock="recorded").quotes[cid], old)
        self.assertEqual(at([old, late]).quotes[cid], late)
        self.assertEqual(at([old, late], ts=T + 11).stale_quote_contracts, (cid,))
        for reason, new in (
            ("zero_size", quote(bid_size=D(0))),
            ("unknown_size", quote(ask_size=None)),
            ("unsealed", quote(sealed=False)),
            ("conflict", quote(conflict=True)),
            ("correction", quote(trade_condition=40)),
            ("correction", quote(correction=True)),
            ("nonfirm_condition", quote(bid_condition=40)),
            ("nonfirm_condition", quote(ask_condition=None)),
            ("withdrawn", quote(bid_px=D(0))),
            ("locked", quote(bid_px=D("2.55"))),
            ("crossed", quote(bid_px=D("2.60"))),
            ("not_independent", quote(quote_kind="trade_quote")),
        ):
            snap = at([new, old])
            self.assertEqual(snap.quotes[cid], new)
            self.assertEqual(snap.quote_exclusions[cid], reason)

    def test_columnar_and_published_sizes_survive_and_v1_stays_unknown(self):
        values = [
            quote(stream_start_ns=T - 1, quote_order=i + 1, bid_size=size, revision=2)
            for i, size in enumerate((D(18), D(30), D(0), None))
        ]
        rows = [option_record_to_row(q) for q in values]
        self.assertNotEqual(rows[0], rows[1])
        columns = build_options_quotes_schema().columns
        for prefer in (False, True):
            raw, fmt, _, _ = encode_columnar_partition(
                rows, columns, prefer_parquet=prefer
            )
            back = decode_columnar_partition(raw, columns, partition_format=fmt)
            self.assertEqual([option_quote_from_row(row) for row in back], values)
            with TemporaryDirectory() as tmp:
                root = Path(tmp)
                dev = LocalDirectoryTransport(root / "dev", create=True)
                publisher = DriveResearchSnapshotPublisher(
                    dev_transport=dev,
                    holdout_transport=LocalDirectoryTransport(
                        root / "hold", create=True
                    ),
                    state_dir=root / "state",
                    prefer_parquet=prefer,
                    max_rows_per_partition=2,
                )
                result = publisher.publish_dataset(
                    kind="dataset_options",
                    object_id="synthetic/quotes",
                    version=2,
                    source="synthetic",
                    rows=list(reversed(values)),
                    license_policy=LicensePolicy(
                        license_id="synthetic",
                        cross_device=False,
                        hosted_colab=False,
                        display_allowed=True,
                        derive_allowed=True,
                    ),
                    created_at_ns=T,
                    dev_cutoff_ns=T,
                    export_target="local_worker",
                )
                assert result.dev_manifest is not None
                pulled = pull_research_partitions(
                    dev,
                    result.dev_manifest.envelope.ref,
                    execution_venue="local_worker",
                    at_ns=T,
                )
                self.assertCountEqual(
                    [option_quote_from_row(r) for r in pulled.rows], values
                )
        legacy = {
            k: rows[0][k]
            for k in (
                "contract_id",
                "listing_root",
                "underlying_id",
                "expiry_date",
                "strike",
                "right",
                "multiplier",
                "bid_px",
                "ask_px",
                "exchange_ts_ns",
                "quote_ts_ns",
                "first_available_ts_ns",
                "recorded_ts_ns",
            )
        }
        restored = option_quote_from_row(legacy)
        self.assertIsNone(restored.bid_size)
        self.assertIsNotNone(restored.execution_issue())

    def test_unsealed_corrections_and_conflicts_are_audit_only(self):
        with TemporaryDirectory() as tmp:
            tape = Path(tmp) / "ledger.sqlite"
            with closing(sqlite3.connect(tape)) as db, db:
                db.executescript(SCHEMA.read_text())
                put(db, "2026-06-10", 17, "SYN", "SYN", 100125, "P")
                db.execute("UPDATE tape_days SET sealed=0")
                info = json.loads(
                    db.execute("SELECT payload FROM prints").fetchone()[0]
                )
                info["condition"] = 40
                info["quote"].update(
                    bid_condition=0, ask_condition=50, bid_exchange=1, ask_exchange=2
                )
                db.execute(
                    "UPDATE prints SET condition=40, payload=?", (json.dumps(info),)
                )
                db.execute("INSERT INTO tape_minutes VALUES ('2026-06-10','SYN',780,3)")
                db.execute(
                    "INSERT INTO print_conflicts SELECT day,symbol,contract,received_ns,payload FROM prints"
                )
            (row,) = extract_options_ledger_rows(tape)
            q = option_quote_from_row(row)
            self.assertEqual((q.bid_size, q.ask_size), (D(18), D(30)))
            self.assertEqual((q.quote_order, q.trade_order, q.revision), (1, 2, 3))
            self.assertTrue(q.conflict)
            self.assertTrue(q.correction)
            self.assertFalse(q.sealed)
            self.assertIsNone(q.source_sequence)
            self.assertEqual(q.execution_issue(), "conflict")
