"""Synthetic data only: the cold store never needs an account or a network."""

from concurrent.futures import ThreadPoolExecutor
from datetime import date
from hashlib import sha256
from io import BytesIO
import json
import os
from pathlib import Path
import secrets
import shutil
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import pyarrow.parquet as pq

from fertile_finance.data_layer.history_archive import History
from fertile_finance.data_layer.history_partitions import MINUTE, sessions, warmup_start
from fertile_finance.data_layer.history_storage import Drive, Mounted
from fertile_finance.domain.strategy_evaluation import SmaCrossoverPlan
from fertile_finance.runtime import decision

ROOT = Path(__file__).resolve().parents[1]
SYMBOL = "TEST.XNYS"


def private_json(path, row):
    path.write_text(json.dumps(row))
    path.chmod(0o600)


def bar(session, seq, symbol=SYMBOL, *, minute=None, close="9.00", **updates):
    opening = session.opens if minute is None else session.opens + MINUTE * minute
    t = session.closes if minute is None else opening + MINUTE
    record = dict(
        schema_version="1.0",
        channel="bars.1d" if minute is None else "bars.1m",
        source="replay",
        product="test",
        instrument_id=symbol,
        asset_kind="stock",
        venue="XNYS",
        exchange_ts=str(t),
        receive_ts=str(t),
        first_available_ts=str(t),
        epoch="1",
        seq=str(seq),
        cursor=f"synthetic-{seq}",
        revision="0",
        license="synthetic",
        kind="bar_closed",
        payload=dict(
            open_ts=str(opening),
            open=close,
            low=close,
            high=close,
            close=close,
            volume="100",
        ),
    )
    record.update(updates)
    return (json.dumps(record) + "\n").encode()


class ArchiveFixture(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory()))
        # The runner's own toolchain and build cache must not decide which
        # synthetic sessions are hot. The pressure tests supply their own usage.
        usage = type(shutil.disk_usage(self.root))(10_000_000, 1_000_000, 9_000_000)
        self.enterContext(patch("shutil.disk_usage", return_value=usage))
        self.config = self.root / "history.json"
        self.a = self.root / "primary"
        self.b = self.root / "backup"
        for path in (self.a, self.b):
            path.mkdir(mode=0o700)
        self.settings: dict = dict(
            version=1,
            cache=str(self.root / "cache"),
            max_bytes=1_000_000,
            storage=dict(primary=str(self.a), backup=str(self.b)),
            series={
                "daily": dict(
                    source="replay",
                    product="test",
                    license="synthetic",
                    channel="bars.1d",
                    version="v1",
                    basis="raw_unadjusted",
                    hot_sessions=0,
                    archive_remote=True,
                    record_local=True,
                    derive_non_display=True,
                    backup_personal_drive=True,
                )
            },
            catalog_key=secrets.token_hex(32),
        )
        self.days = sessions(date(2025, 11, 24), date(2025, 12, 3))
        self.raw = [
            bar(s, i + 1, close=f"{10 + i}.00") for i, s in enumerate(self.days)
        ]
        self.reset_config()

    def reset_config(self):
        private_json(self.config, self.settings)
        self.history = History(self.config)

    def part(self, index=0, name="daily", symbol=SYMBOL):
        day = self.days[index].day
        (part,) = self.history.window(name, symbol, day, day)
        return part

    def publish(self, index=0):
        return self.history.publish(self.part(index), BytesIO(self.raw[index]))

    def read(self, first=0, last=0, **kwargs):
        return list(
            self.history.read(
                "daily", SYMBOL, self.days[first].day, self.days[last].day, **kwargs
            )
        )

    def cli(self, script, *args):
        env = dict(
            PATH=os.defpath,
            FINANCE_PYTHON=sys.executable,
            FERTILE_DATA_ROOT=str(self.root),
        )
        return subprocess.run(
            [str(ROOT / "scripts" / script), *map(str, args)],
            env=env,
            capture_output=True,
            text=True,
            timeout=45,
        )


class HistoryTests(ArchiveFixture):
    def test_share_class_protection_uses_full_local_symbol(self):
        symbol = "TEST.B.XNYS"
        held = self.root / "held"
        held.write_text("TEST.B\n")
        held.chmod(0o600)
        self.settings["held_file"] = str(held)
        self.reset_config()
        self.history.publish(
            self.part(symbol=symbol),
            BytesIO(bar(self.days[0], 1, symbol=symbol)),
        )
        self.publish()
        state = self.history.trim(all_cold=True)
        self.assertEqual(state["partitions"], 1)
        self.assertTrue(self.history._object(self.part(symbol=symbol).key).exists())
        held.write_text("")
        self.settings["protected"] = ["TEST.B"]
        self.reset_config()
        self.assertEqual(self.history.trim(all_cold=True)["partitions"], 1)

    def test_invalid_as_of_rejected_before_retrieval_or_cache_access(self):
        self.publish()
        for _ in range(2):
            with patch.object(Mounted, "fetch", side_effect=AssertionError):
                for invalid in (float("nan"), True, -1, 2**63, "bad"):
                    with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                        self.read(as_of=invalid)
            self.history.trim(all_cold=True)

    def test_bound_parquet_staging_before_upload(self):
        usage = type(shutil.disk_usage(self.root))(100000, 96000, 4000)
        with patch("shutil.disk_usage", return_value=usage):
            with self.assertRaisesRegex(ValueError, "publication suspended"):
                self.publish()
        self.settings["max_bytes"] = 256
        self.reset_config()
        with self.assertRaisesRegex(ValueError, "partition too large"):
            self.publish()
        self.assertEqual(self.history.status()["partitions"], 0)
        for path in (self.a, self.b, self.history.objects):
            self.assertEqual(list(path.iterdir()), [])

    def test_stream_larger_than_cache_and_detect_replacement_in_use(self):
        items = [self.publish(i) for i in range(len(self.days))]
        self.settings["max_bytes"] = 2 * max(item.size for item in items)
        self.reset_config()
        self.history.trim(all_cold=True)
        self.assertEqual(self.read(0, len(self.days) - 1), self.raw)
        self.assertLessEqual(self.history.status()["bytes"], self.history.budget)
        with self.assertRaisesRegex(ValueError, "changed while in use"):
            with self.history.lease(self.part()) as (path, _):
                changed = self.root / "changed"
                changed.write_bytes(b"x" * items[0].size)
                changed.replace(path)
        self.assertEqual(self.read(), self.raw[:1])

    def test_drive_rejects_unencrypted_or_shared_destination_and_redacts_errors(self):
        cfg = self.root / "rclone.conf"
        self.settings["storage"] = {"rclone_config": str(cfg), "timeout_seconds": 10}

        def pair(role, folder):
            return (
                f"[{role}]\ntype = crypt\nremote = {role}-drive:\npassword = test-only\n"
                f"[{role}-drive]\ntype = drive\nroot_folder_id = {folder}\n"
            )

        primary = pair("history", "synthetic-one")
        backup = pair("history-backup", "synthetic-two")
        cfg.touch(mode=0o600)
        for text in (
            primary + backup.replace("-two", "-one"),
            primary.replace("crypt", "alias") + backup,
            primary + "no_data_encryption = true\n" + backup,
        ):
            cfg.write_text(text)
            with self.assertRaises(ValueError):
                self.reset_config()
        cfg.write_text(primary + backup)
        self.reset_config()
        # A timed-out index check cannot permit an upload.
        with patch(
            "subprocess.run", side_effect=subprocess.TimeoutExpired("sensitive", 10)
        ) as lookup:
            with self.assertRaisesRegex(OSError, "timed out") as failed_lookup:
                self.publish()
        self.assertNotIn("sensitive", str(failed_lookup.exception))
        self.assertEqual(lookup.call_count, 1)
        self.assertIn("lsjson", lookup.call_args.args[0])
        self.assertIn("--stat", lookup.call_args.args[0])
        self.assertEqual(lookup.call_args.kwargs["timeout"], 10)
        self.assertEqual(self.history.status()["partitions"], 0)

        # Reach the actual copy only after both stores report no prior index.
        with patch(
            "subprocess.run",
            side_effect=[
                subprocess.CalledProcessError(4, "lsjson"),
                subprocess.CalledProcessError(4, "lsjson"),
                subprocess.TimeoutExpired("sensitive", 10),
            ],
        ) as run:
            with self.assertRaisesRegex(OSError, "timed out") as failure:
                self.publish()
        self.assertEqual(run.call_count, 3)
        self.assertIn("copyto", run.call_args.args[0])
        self.assertNotIn("sensitive", str(failure.exception))
        self.assertEqual(run.call_args.kwargs["timeout"], 10)
        self.assertIn("--ignore-existing", run.call_args.args[0])
        self.assertEqual(self.history.status()["partitions"], 0)

    @unittest.skipUnless(shutil.which("rclone"), "rclone not installed on this host")
    def test_rclone_crypt_round_trip_offline(self):
        cfg = self.root / "local.conf"
        password = subprocess.run(
            ["rclone", "obscure", "-"],
            input=secrets.token_hex(32),
            text=True,
            capture_output=True,
            check=True,
            timeout=15,
        ).stdout.strip()
        cfg.write_text(
            f"[test]\ntype = crypt\nremote = {self.a}\npassword = {password}\n"
        )
        cfg.chmod(0o600)
        remote = Drive(cfg, "test:", 30)
        source, output = self.root / "source", self.root / "download"
        body = self.raw[0] * 500
        name = sha256(body).hexdigest() + ".parquet"
        source.write_bytes(body)
        remote.put(name, source)
        source.write_bytes(b"conflict")
        remote.put(name, source)
        self.assertEqual(remote.checksum(name), sha256(body).hexdigest())
        remote.fetch(name, output, len(body))
        self.assertEqual(output.read_bytes(), body)
        with self.assertRaisesRegex(ValueError, "oversized"):
            remote.fetch(name, output, 128)
        for path in self.a.rglob("*"):
            if path.is_file():
                self.assertNotEqual(path.name, name)
                self.assertNotIn(self.raw[0], path.read_bytes())

    def test_trading_day_retention_crosses_holiday_and_early_close(self):
        self.settings["series"]["daily"]["hot_sessions"] = 2
        self.reset_config()
        for i in range(4):
            self.publish(i)
        with patch(
            "fertile_finance.data_layer.history_archive.time_ns",
            return_value=self.days[3].closes,
        ):
            # Touch the four entries at a time before the half-day close.
            with patch(
                "fertile_finance.data_layer.history_archive.time_ns",
                return_value=self.days[3].closes - 1,
            ):
                self.read(0, 2)
            self.read(3, 3)
            self.assertEqual(self.history.trim(all_cold=True)["partitions"], 2)
            self.assertTrue(self.history._object(self.part(2).key).exists())
            self.assertTrue(self.history._object(self.part(3).key).exists())

    def test_cli_prefetch_hold_and_status(self):
        self.publish()
        self.history.trim(all_cold=True)
        common = ("finance-history", "--config", self.config)
        day = self.days[0].day
        result = self.cli(
            *common,
            "prefetch",
            "--series",
            "daily",
            "--instrument",
            SYMBOL,
            "--start",
            day,
            "--end",
            day,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(result.stdout)["sessions"], 1)
        result = self.cli(*common, "trim", "--all-cold")
        self.assertEqual(json.loads(result.stdout)["removed_bytes"], 0)
        result = self.cli(*common, "status")
        self.assertEqual(json.loads(result.stdout)["partitions"], 1)

    def test_missing_only_and_rebuild_index_with_signed_receipt(self):
        for i in range(3):
            self.publish(i)
        history = self.history
        with history.lease(self.part(0)) as (path, item):
            with pq.ParquetFile(path) as file:
                self.assertEqual(
                    file.metadata.row_group(0).column(2).compression, "ZSTD"
                )
            self.assertEqual(history.trim(all_cold=True)["partitions"], 1)
            self.assertTrue(path.exists())
        count = []
        orig = Mounted.fetch

        def counted(volume, name, target, limit):
            if name.endswith(".parquet"):
                count.append(name)
            orig(volume, name, target, limit)

        with (
            patch.object(Mounted, "fetch", counted),
            ThreadPoolExecutor(max_workers=4) as executor,
        ):
            results = list(executor.map(lambda _: self.read(0, 2), range(4)))
            self.assertEqual(results, [self.raw[:3]] * 4)
            self.assertCountEqual(count, [self.publish(i).object for i in (1, 2)])
            self.assertNotIn(item.object, count)
        self.settings["cache"] = str(self.root / "replacement")
        self.reset_config()
        self.assertEqual(self.read(0, 2), self.raw[:3])
        with patch.object(
            Mounted, "fetch", side_effect=AssertionError("unnecessary remote I/O")
        ):
            self.assertEqual(self.read(0, 2), self.raw[:3])

    def test_wrong_license_or_coverage_never_uploaded(self):
        session = self.days[0]
        for raw in (
            b"",
            self.raw[0][:-1],
            bar(session, 1, license="different"),
            bar(session, 1, symbol="OTHER.XNYS"),
            self.raw[1],
            self.raw[0] * 2,
        ):
            with self.assertRaises(ValueError):
                self.history.publish(self.part(), BytesIO(raw))
        self.assertEqual(list(self.a.iterdir()), [])
        self.assertEqual(self.history.status()["partitions"], 0)
        for field in (
            "archive_remote",
            "record_local",
            "backup_personal_drive",
            "derive_non_display",
        ):
            self.settings["series"]["daily"][field] = "true"
            with self.assertRaises(ValueError):
                self.reset_config()
            self.settings["series"]["daily"][field] = True
        self.config.chmod(0o644)
        with self.assertRaises(ValueError):
            History(self.config)
        self.settings["storage"]["backup"] = str(self.a)
        with self.assertRaises(ValueError):
            self.reset_config()

    def test_partial_replication_and_conflicting_republish(self):
        original = Mounted.put

        def failed(volume, name, source):
            if volume.root == self.b:
                raise OSError
            original(volume, name, source)

        with patch.object(Mounted, "put", failed), self.assertRaises(OSError):
            self.publish()
        self.assertFalse(list(self.a.rglob("*.json")))
        self.assertEqual(self.history.status()["partitions"], 0)
        self.assertEqual(self.publish(), self.publish())
        with self.assertRaisesRegex(ValueError, "conflicting"):
            self.history.publish(
                self.part(), BytesIO(bar(self.days[0], 1, close="12.00"))
            )
        self.assertEqual(self.read(), self.raw[:1])

    def test_repair_corrupt_cache_fallback_and_fail_closed(self):
        item = self.publish()
        with self.history.lease(self.part()) as (path, _):
            cached = path
        cached.write_bytes(b"x" * item.size)
        Mounted(self.a).path(item.object).write_bytes(b"x" * item.size)
        self.assertEqual(self.read(), self.raw[:1])
        self.assertEqual(self.history.trim(all_cold=True)["unverified"], 1)
        self.assertTrue(cached.exists())
        Mounted(self.b).path(item.key + ".json").write_bytes(b"changed")
        cached.unlink()
        with self.assertRaisesRegex(ValueError, "unverified"):
            self.read()
        self.assertFalse(cached.exists())

    def test_held_hot_prefetch_and_active_leases(self):
        holds = self.root / "held"
        holds.write_text("TEST\n")
        holds.chmod(0o600)
        self.settings["held_file"] = str(holds)
        self.reset_config()
        self.publish()
        self.assertEqual(self.history.trim(all_cold=True)["removed_bytes"], 0)
        holds.write_text("")
        self.settings["series"]["daily"]["hot_sessions"] = None
        self.reset_config()
        self.assertEqual(self.history.trim(all_cold=True)["removed_bytes"], 0)
        self.settings["series"]["daily"]["hot_sessions"] = 0
        self.reset_config()
        self.assertGreater(self.history.trim(all_cold=True)["removed_bytes"], 0)
        day = self.days[0].day
        self.history.prefetch("daily", SYMBOL, day, day)
        self.assertEqual(self.history.trim(all_cold=True)["removed_bytes"], 0)
        with patch(
            "fertile_finance.data_layer.history_archive.time_ns",
            return_value=2_100_000_000_000_000_000,
        ):
            self.assertGreater(self.history.trim(all_cold=True)["removed_bytes"], 0)
        self.publish()
        holds.unlink()
        self.assertEqual(self.history.trim(all_cold=True)["unverified"], 1)

    def test_lru_and_critical_pressure_do_not_remove_pinned_data(self):
        items = [self.publish(i) for i in range(3)]
        self.read(0, 0)
        self.settings["max_bytes"] = sum(x.size for x in items)
        self.reset_config()
        state = self.history.trim()
        self.assertEqual(state["partitions"], 2)
        self.assertFalse(self.history._object(items[1].key).exists())
        self.settings["protected"] = ["TEST.XNYS"]
        self.reset_config()
        usage = type(shutil.disk_usage(self.root))(100000, 96000, 4000)
        with patch("shutil.disk_usage", return_value=usage):
            with self.assertRaisesRegex(ValueError, "suspended"):
                self.read(1, 1)
            self.assertEqual(self.read(0, 0), self.raw[:1])
            self.assertEqual(self.history.status()["partitions"], 2)

    def test_half_day_and_future_publication(self):
        self.settings["series"]["daily"]["channel"] = "bars.1m"
        self.reset_config()
        session = self.days[3]
        self.assertEqual(str(session.day), "2025-11-28")
        self.assertEqual(warmup_start(session.day, "bars.1m", 210), session.day)
        self.assertEqual(warmup_start(session.day, "bars.1m", 211), self.days[2].day)
        lines = [bar(session, i + 1, minute=i) for i in range(210)]
        with self.assertRaises(ValueError):
            self.history.publish(self.part(3), BytesIO(b"".join(lines[:-1])))
        self.history.publish(self.part(3), BytesIO(b"".join(lines)))
        self.assertEqual(self.read(3, 3), lines)
        with self.assertRaises(ValueError):
            self.read(3, 3, as_of=session.closes - 1)

    def test_option_trade_quote_and_delayed_oi(self):
        day = self.days[0]
        for channel, payload in (
            (
                "option.trade_quote",
                dict(
                    price="1.205",
                    size="7",
                    bid="1.20",
                    ask="1.21",
                    bid_size="2",
                    ask_size="3",
                    quote_ts=str(day.closes - 1),
                ),
            ),
            ("option.oi", dict(open_interest="9012")),
            ("option.chain", dict(strike="3.125")),
            ("option.1m", dict(open="1", high="2", low="0", close="1", volume="49")),
        ):
            self.settings["series"]["daily"]["channel"] = channel
            self.reset_config()
            raw = (
                json.dumps(
                    dict(
                        source="replay",
                        product="test",
                        license="synthetic",
                        channel=channel,
                        instrument_id=SYMBOL,
                        contract="synthetic-call",
                        exchange_ts=str(day.closes),
                        first_available_ts=str(day.closes + 1),
                        payload=payload,
                    )
                )
                + "\n"
            ).encode()
            self.history.publish(self.part(), BytesIO(raw))
            with self.assertRaisesRegex(ValueError, "not available"):
                self.read(as_of=day.closes)
            self.history.trim(all_cold=True)
            self.assertEqual(self.read(as_of=day.closes + 1), [raw])


class DecisionHistoryTests(ArchiveFixture):
    def setUp(self):
        super().setUp()
        self.plan = SmaCrossoverPlan(SYMBOL, 2, 3, 4)
        self.plan_path = self.root / "plan.json"
        private_json(self.plan_path, self.plan.as_dict())
        self.window = self.root / "window.json"
        self.tail = self.root / "tail"
        self.db = self.root / decision.STATE_DIRECTORY / decision.DATABASE_NAME
        self.window_for("warmup", 1)

    def window_for(self, mode, last):
        private_json(
            self.window,
            dict(
                series="daily",
                start=str(self.days[0].day),
                end=str(self.days[last].day),
                mode=mode,
            ),
        )

    def consume(self):
        decision._consume(
            self.plan,
            self.tail,
            self.db,
            follow=False,
            stopped=lambda: False,
            history=(self.config, self.window),
        )

    def rows(self, table):
        db = sqlite3.connect(self.db)
        try:
            return db.execute(f"SELECT * FROM {table}").fetchall()
        finally:
            db.close()

    def test_warmup_only_local_frames_commit_and_have_stable_restart(self):
        self.publish()
        self.publish(1)
        self.history.trim(all_cold=True)
        self.tail.write_bytes(bar(self.days[2], 1, close="20.00"))
        private_json(
            self.window, dict(series="daily", end=str(self.days[1].day), mode="warmup")
        )
        self.consume()
        self.window_for("warmup", 1)
        targets = self.rows("execution_targets")
        self.assertEqual(len(targets), 1)
        self.assertEqual(targets[0][0], self.tail.stat().st_size)
        # The API joins decision_checkpoint and decisions on the original plan.
        self.assertEqual(
            self.rows("decision_checkpoint")[0][1], self.plan.content_sha256
        )
        self.assertEqual(self.rows("decisions")[0][1], self.plan.content_sha256)
        with self.assertRaisesRegex(ValueError, "different strategy history"):
            decision._consume(
                self.plan, self.tail, self.db, follow=False, stopped=lambda: False
            )
        with patch.object(Mounted, "fetch", side_effect=OSError):
            self.consume()
        self.assertEqual(self.rows("execution_targets"), targets)
        self.window_for("warmup", 0)
        with self.assertRaisesRegex(ValueError, "different strategy"):
            self.consume()
        self.assertEqual(self.rows("execution_targets"), targets)

    def test_outage_or_gap_blocks_before_first_target(self):
        self.publish()
        self.tail.write_bytes(self.raw[2])
        with self.assertRaisesRegex(ValueError, "unverified"):
            self.consume()
        self.assertFalse(self.db.exists())
        self.publish(1)
        self.tail.write_bytes(self.raw[3])
        with self.assertRaisesRegex(ValueError, "does not join"):
            self.consume()
        self.assertEqual(self.rows("execution_targets"), [])
        self.tail.write_bytes(self.raw[2])
        self.consume()
        self.assertEqual(len(self.rows("execution_targets")), 1)

    def test_asset_kind_changes_cannot_silently_warm_a_strategy(self):
        self.publish()
        self.history.publish(
            self.part(1), BytesIO(bar(self.days[1], 2, asset_kind="etf"))
        )
        self.tail.write_bytes(bar(self.days[2], 1, asset_kind="etf"))
        with self.assertRaisesRegex(ValueError, "asset kind"):
            self.consume()
        self.assertFalse(self.db.exists())

    def test_cli_exact_committed_prefix_does_not_duplicate_or_skip_targets(self):
        replay = self.root / "full"
        original = b"".join(self.raw[:5])
        replay.write_bytes(original)
        initial = self.cli(
            "finance-decision", "--plan", self.plan_path, "--replay", replay
        )
        self.assertEqual(initial.returncode, 0, initial.stderr)
        before = self.rows("execution_targets")
        self.assertEqual(len(before), 3)
        self.window_for("committed", 2)
        split = self.cli(
            "finance-history",
            "--config",
            self.config,
            "split-replay",
            "--series",
            "daily",
            "--instrument",
            SYMBOL,
            "--start",
            self.days[0].day,
            "--end",
            self.days[2].day,
            "--input",
            replay,
            "--tail",
            self.tail,
        )
        self.assertEqual(split.returncode, 0, split.stderr)
        self.assertEqual(replay.read_bytes(), original)
        self.assertEqual(self.tail.read_bytes(), b"".join(self.raw[3:5]))
        self.assertEqual(self.history.trim(all_cold=True)["partitions"], 0)
        with self.tail.open("ab") as stream:
            stream.write(self.raw[5])
        resumed = self.cli(
            "finance-decision",
            "--plan",
            self.plan_path,
            "--replay",
            self.tail,
            "--history-config",
            self.config,
            "--history-window",
            self.window,
        )
        self.assertEqual(resumed.returncode, 0, resumed.stderr)
        self.consume()
        records = self.rows("execution_targets")
        self.assertEqual(records[:-1], before)
        expected = original + self.raw[5]
        self.assertEqual(
            self.rows("decision_checkpoint")[0][-2:],
            (len(expected), sha256(expected).hexdigest()),
        )
        self.assertEqual(len(records), 4)
        self.tail.write_bytes(self.tail.read_bytes().replace(b"13.00", b"20.00"))
        with self.assertRaisesRegex(ValueError, "prefix differs"):
            self.consume()
        self.assertEqual(self.rows("execution_targets"), records)

    def test_committed_prefix_requires_prior_commit_and_exact_hash(self):
        self.window_for("committed", 1)
        self.publish()
        self.publish(1)
        self.tail.write_bytes(self.raw[2])
        with self.assertRaisesRegex(ValueError, "prefix differs"):
            self.consume()
        self.assertEqual(self.rows("execution_targets"), [])
        self.tail.write_bytes(bar(self.days[0], 1, close="20.00") + self.raw[1])
        decision._consume(
            self.plan, self.tail, self.db, follow=False, stopped=lambda: False
        )
        self.tail.write_bytes(self.raw[2])
        with self.assertRaisesRegex(ValueError, "prefix differs"):
            self.consume()
        self.assertEqual(self.rows("execution_targets"), [])

    def test_prefix_boundary_and_metadata_recheck_after_migration(self):
        self.window_for("committed", 1)
        self.publish()
        self.publish(1)
        self.tail.write_bytes(self.raw[0] + self.raw[1])
        decision._consume(
            self.plan, self.tail, self.db, follow=False, stopped=lambda: False
        )
        self.tail.write_bytes(self.raw[2])
        original = decision._SmaReplay.evaluate

        def touch(adapter, event, offset):
            result = original(adapter, event, offset)
            if offset == len(self.raw[0]) + len(self.raw[1]):
                self.tail.chmod(0o600)
            return result

        with patch.object(decision._SmaReplay, "evaluate", touch):
            self.consume()
        self.assertEqual(len(self.rows("execution_targets")), 1)
