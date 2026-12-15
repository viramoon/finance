"""Projection wire compatibility using only the public protocol examples."""

from collections import defaultdict
from dataclasses import replace
from hashlib import sha256
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import pyarrow.parquet as pq

from fertile_finance.core.market_protocol import Event, Kind, U64Text
from fertile_finance.data_layer.market_projector import (
    WalRecord,
    open_projection,
    projected_partitions,
    read_latest_event,
)


class Deliveries:
    def __init__(self, events):
        self.events = events

    def read_after(self, source, product, after, limit):
        return [
            WalRecord(position, event)
            for position, event in enumerate(
                self.events[after : after + limit], start=after + 1
            )
        ]


def expected_digest(raw):
    wire = json.loads(raw)
    del wire["receive_ts"]
    canonical = json.dumps(
        wire, ensure_ascii=False, separators=(",", ":"), sort_keys=True
    )
    return sha256(canonical.encode("utf-8")).digest()


class ProjectionEncodingTests(unittest.TestCase):
    def test_public_versions_encode_once_and_preserve_first_delivery_bytes(self):
        protocol = Path(__file__).resolve().parents[1] / "protocol"
        products = defaultdict(list)
        for version in ("v1", "v2", "v3"):
            fixture = protocol / version / "examples.json"
            for row in json.loads(fixture.read_text(encoding="utf-8"))["events"]:
                event = Event.from_dict(row)
                products[event.source, event.product].append(event)

        with TemporaryDirectory() as directory:
            root = Path(directory)
            for product, events in products.items():
                with self.subTest(product=product):
                    self.check_product(root, product, events)

    def check_product(self, root: Path, product: tuple[str, str], events: list[Event]):
        first = replace(events[0], cursor="行情\n\u2028")
        events = [first, *events[1:]]
        retry = replace(first, receive_ts=U64Text(str(first.receive_ts.integer + 1)))
        wal = Deliveries([*events, retry])
        expected = [event.to_json().encode("utf-8") for event in events]
        with patch.object(
            Event, "to_dict", autospec=True, side_effect=Event.to_dict
        ) as convert:
            with open_projection(root, *product) as writer:
                self.assertEqual(writer.project_batch(wal, len(events)), len(events))
            with open_projection(root, *product) as writer:
                self.assertEqual(writer.project_batch(wal, 1), 1)
                self.assertEqual(writer.project_batch(wal, 1), 0)
                for event, raw in zip(events, expected, strict=True):
                    row = writer.db.execute(
                        "SELECT fingerprint FROM seen WHERE channel=? AND instrument_id=? AND epoch=? AND seq=?",
                        (event.channel, event.instrument_id, event.epoch, event.seq),
                    ).fetchone()
                    self.assertEqual(row, (expected_digest(raw),))

        (partition,) = projected_partitions(root, *product)
        with pq.ParquetFile(partition.path, pre_buffer=False) as file:
            rows = file.read(use_threads=False).to_pylist()
        self.assertEqual([row["event_json"].encode("utf-8") for row in rows], expected)
        self.assertEqual(rows[0]["receive_ts"], first.receive_ts.integer)
        latest = next((e for e in events if e.kind == Kind.CORRECTION), first)
        self.assertEqual(
            read_latest_event(root, *first.stream_key, first.epoch, first.seq),
            latest,
        )
        self.assertEqual(convert.call_count, len(wal.events))
        self.assertEqual([call.args[0] for call in convert.call_args_list], wal.events)
