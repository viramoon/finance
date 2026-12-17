"""Round-trip the actual source-built Nautilus catalog, without IB access."""

from decimal import Decimal
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from nautilus_trader.persistence.catalog.parquet import ParquetDataCatalog
from fertile_finance.data_layer.collector_store import open_store
from fertile_finance.data_layer.research_catalog import nyse
from fertile_finance.domain.strategy_evaluation import SmaCrossoverPlan
from fertile_finance.runtime import paper_feed as feed


class CatalogFeedTests(unittest.TestCase):
    def test_exact_last_minute_and_early_close(self):
        root = Path(self.enterContext(TemporaryDirectory()))
        data = root / "data"
        data.mkdir()
        catalog = data / "catalog"
        state = data / "finance-state/collector"
        state.parent.mkdir()
        grant = root / "grant.json"
        grant.write_text(
            json.dumps(
                {
                    "source": "ibkr",
                    "product": "underlying",
                    "license": "synthetic",
                    "display_live": True,
                    "record_local": True,
                    "derive_non_display": True,
                    "backup_personal_drive": False,
                }
            )
        )
        grant.chmod(0o600)
        plan = SmaCrossoverPlan("TEST.ARCA", 2, 3, 1)
        output = root / "minute"
        calendar = nyse()
        with open_store(catalog, state, feed.SPEC, "ib") as store:
            reader = ParquetDataCatalog(catalog)
            for stamp in [
                "2024-11-29T17:59:00Z",
                "2024-11-29T18:00:00Z",
                "2024-11-29T18:01:00Z",
                "2024-12-02T14:31:00Z",
            ]:
                ns = feed.timestamp(stamp)
                store.append(
                    [
                        dict(
                            instrument=plan.instrument_id,
                            ts_ns=ns,
                            open="10.0001",
                            low="10",
                            high="11",
                            close="10.0002",
                            volume="101.25",
                        )
                    ]
                )
                (state / "status.json").write_text(
                    json.dumps(
                        {
                            "source": "ib-realtime",
                            "state": "ready",
                            "updated_at": stamp,
                            "instruments": [
                                {
                                    "instrument": plan.instrument_id,
                                    "last_bar_at": stamp,
                                    "stale": False,
                                }
                            ],
                        }
                    )
                )
                with patch.object(feed.time, "time_ns", return_value=ns + feed.NS):
                    feed.publish(
                        data, plan, "etf", grant, output, False, reader, calendar
                    )
        events = list(map(json.loads, output.read_text().splitlines()))
        self.assertEqual([e["seq"] for e in events], ["1", "2", "3"])
        self.assertEqual(
            events[-1]["exchange_ts"], str(feed.timestamp("2024-12-02T14:31:00Z"))
        )
        self.assertEqual(Decimal(events[0]["payload"]["close"]), Decimal("10.0002"))
        self.assertEqual(Decimal(events[1]["payload"]["volume"]), Decimal("101.25"))
        self.assertEqual(events[-1]["asset_kind"], "etf")
