"""Offline checks for immutable history, cache leases and SMA restart evidence."""

from contextlib import closing
from io import BytesIO
from itertools import count
import json
import shutil
import sqlite3
from unittest.mock import patch

import test_history_archive as h

from fertile_finance.data_layer.history_partitions import MINUTE
from fertile_finance.data_layer.history_storage import Mounted
from fertile_finance.runtime import decision


class HistoryRecovery(h.ArchiveFixture):
    def test_rejected_revision_cannot_fill_lost_primary_receipt(self):
        item = self.publish()
        self.history.trim(all_cold=True)
        path = Mounted(self.a).path(item.key + ".json")
        path.unlink()
        before = [set(root.rglob("*")) for root in (self.a, self.b)]
        with self.assertRaisesRegex(ValueError, "conflicting"):
            self.history.publish(
                self.part(), BytesIO(h.bar(self.days[0], 1, close="20.00"))
            )
        self.assertFalse(path.exists())
        self.assertEqual(before, [set(root.rglob("*")) for root in (self.a, self.b)])
        self.reset_config()
        self.assertEqual(self.read(), self.raw[:1])
        self.assertEqual(self.publish(), item)
        self.assertTrue(path.exists())

    def test_invalid_cache_receipt_rehydrates_in_one_partition_budget(self):
        item = self.publish()
        self.settings["max_bytes"] = item.size + 100
        self.reset_config()
        with self.history._index() as db:
            db.execute("UPDATE cache SET receipt=?", (b"invalid",))
        self.assertEqual(self.read(), self.raw[:1])
        self.assertEqual(self.history.status()["bytes"], item.size)

    def test_slow_prefetch_does_not_lose_its_first_day(self):
        sizes = sum(self.publish(i).size for i in range(2))
        self.history.trim(all_cold=True)
        self.settings["max_bytes"] = sizes + 100
        self.reset_config()
        with patch(
            "fertile_finance.data_layer.history_archive.time_ns",
            side_effect=count(1_800_000_000_000_000_000, 2_000_000_000),
        ):
            self.assertEqual(
                self.history.prefetch(
                    "daily",
                    h.SYMBOL,
                    self.days[0].day,
                    self.days[1].day,
                    hold_seconds=1,
                ),
                2,
            )
            self.assertEqual(self.history.status()["partitions"], 2)

    def test_shared_lock_stripe_allows_single_partition_streaming(self):
        # Both immutable keys hash to the same 16-bit lock stripe.
        symbol = "TICK11520.XNYS"
        data = [h.bar(s, i + 1, symbol=symbol) for i, s in enumerate(self.days[:2])]
        items = [
            self.history.publish(self.part(i, symbol=symbol), BytesIO(raw))
            for i, raw in enumerate(data)
        ]
        self.assertEqual(
            self.history._lock(items[0].key), self.history._lock(items[1].key)
        )
        self.history.trim(all_cold=True)
        self.settings["max_bytes"] = max(r.size for r in items) + 100
        self.reset_config()
        self.assertEqual(
            list(
                self.history.read("daily", symbol, self.days[0].day, self.days[1].day)
            ),
            data,
        )

    def test_projected_download_uses_disk_pressure_even_with_cache_room(self):
        first, second = self.publish(), self.publish(1)
        self.history.trim(all_cold=True)
        self.assertEqual(self.read(), self.raw[:1])
        usage = type(shutil.disk_usage(self.root))
        total = 6 * max(first.size, second.size)
        base = total * 79 // 100 - first.size

        def disk(_):
            used = base + sum(
                p.stat().st_size for p in self.history.objects.glob("*.parquet")
            )
            return usage(total, used, total - used)

        with patch("shutil.disk_usage", side_effect=disk):
            self.assertEqual(self.read(1, 1), self.raw[1:2])
        self.assertFalse(self.history._object(first.key).exists())

    def test_legacy_certification_when_archive_reaches_checkpoint(self):
        f = h.DecisionHistoryTests()
        self.addCleanup(f.doCleanups)
        f.setUp()
        f.tail.write_bytes(b"".join(f.raw[:3]))
        decision._consume(f.plan, f.tail, f.db, follow=False, stopped=lambda: False)
        targets = f.rows("execution_targets")
        with closing(sqlite3.connect(f.db)) as db, db:
            db.execute("DROP TABLE sma_replay_license")
        for i in range(3):
            f.publish(i)
        f.history.trim(all_cold=True)
        f.tail.write_bytes(b"")
        f.window_for("committed", 2)
        f.consume()
        self.assertEqual(len(f.rows("sma_replay_license")), 1)
        self.assertEqual(f.rows("execution_targets"), targets)

    def test_direct_option_import_rejects_stale_and_contradictory_books(self):
        self.settings["series"]["daily"]["channel"] = "option.trade_quote"
        self.reset_config()
        day = self.days[0]
        for status, quote in (
            ("paired", day.opens - 571 * MINUTE),
            ("incomplete", day.opens),
            ("other", day.opens),
        ):
            raw = dict(
                source="replay",
                product="test",
                license="synthetic",
                channel="option.trade_quote",
                instrument_id=h.SYMBOL,
                contract="synthetic-call",
                exchange_ts=str(day.closes),
                first_available_ts=str(day.closes),
                payload=dict(
                    price="2",
                    size="1",
                    bid="1",
                    ask="3",
                    bid_size="1",
                    ask_size="1",
                    quote_ts=str(quote),
                    quote_status=status,
                ),
            )
            with self.assertRaises(ValueError):
                self.history.publish(
                    self.part(), BytesIO((json.dumps(raw) + "\n").encode())
                )

    def _warm(self, ids, tail_id, source="ibkr"):
        self.settings["series"]["daily"].update(
            source=source,
            product="underlying",
            channel="bars.1m",
            basis="split_adjusted" if source == "ibkr" else "raw_unadjusted",
        )
        self.reset_config()
        plan = h.SmaCrossoverPlan(h.SYMBOL, 2, 3, 4)
        window, tail = self.root / "window.json", self.root / "local"
        dbfile = self.root / decision.STATE_DIRECTORY / decision.DATABASE_NAME

        def frame(index, seq, minute, identity, local=False):
            session = self.days[index]
            stamp = session.opens + (minute + 1) * MINUTE
            cursor = (
                f"historical/{source}/{identity}/{stamp}"
                if identity
                else f"historical/{stamp}"
            )
            if local and not identity:
                cursor = f"11111111-1111-4111-8111-111111111111/{plan.content_sha256}/{stamp}"
            if identity == "legacy":
                cursor = f"historical/{source}/{stamp}"
            return h.bar(
                session,
                seq,
                minute=minute,
                source=source,
                product="underlying",
                cursor=cursor,
                close="3" if local else "1",
            )

        seq = 1
        for index, identity in enumerate(ids):
            n = (self.days[index].closes - self.days[index].opens) // MINUTE
            self.history.publish(
                self.part(index),
                BytesIO(b"".join(frame(index, seq + i, i, identity) for i in range(n))),
            )
            seq += n
        self.history.trim(all_cold=True)
        h.private_json(
            window,
            dict(
                series="daily",
                start=str(self.days[0].day),
                end=str(self.days[len(ids) - 1].day),
                mode="warmup",
            ),
        )
        tail.write_bytes(frame(len(ids), 1, 0, tail_id, True))
        decision._consume(
            plan,
            tail,
            dbfile,
            follow=False,
            stopped=lambda: False,
            history=(self.config, window),
        )
        with closing(sqlite3.connect(dbfile)) as db:
            return db.execute("SELECT input_kind FROM trial_frames").fetchall()

    def test_historical_warmup_cannot_become_a_continuous_paper_catalog(self):
        self.assertEqual(self._warm([None], None), [("other",)])

    def test_contract_switch_between_immutable_sessions_blocks_warmup(self):
        with self.assertRaisesRegex(decision.DecisionError, "contract identity"):
            self._warm([500, 501], 501)

    def test_contract_switch_at_local_join_blocks_warmup(self):
        with self.assertRaisesRegex(decision.DecisionError, "contract identity"):
            self._warm([500], 501)

    def test_legacy_unidentified_radar_cursor_cannot_seed_new_warmup(self):
        with self.assertRaisesRegex(ValueError, "requires a reviewed contract"):
            self._warm(["legacy"], None)

    def test_missing_identity_at_join_blocks_warmup(self):
        with self.assertRaisesRegex(decision.DecisionError, "contract identity"):
            self._warm([500], None)

    def test_matching_contract_history_remains_replay_only(self):
        self.assertEqual(self._warm([500], 500), [("other",)])

    def test_uncertified_legacy_seed_cannot_warm_up_a_new_decision(self):
        with self.assertRaisesRegex(ValueError, "validated seed"):
            self._warm(["legacy"], "checked", "databento")

    def test_certified_seed_can_warm_up_an_offline_decision(self):
        self.assertEqual(self._warm(["checked"], "checked", "databento"), [("other",)])
