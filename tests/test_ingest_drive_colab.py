"""One offline host. No provider, Google session, real identifiers or external data."""

from contextlib import contextmanager
from datetime import date
from decimal import localcontext
from io import BytesIO
import os
from pathlib import Path
import secrets
import stat
import sys
from tempfile import TemporaryDirectory
from threading import Event
from time import time_ns
import unittest
from unittest.mock import Mock, patch
from zipfile import ZipFile, ZipInfo

import pyarrow.parquet as pq

from fertile_finance.data_layer.history_archive import History
from fertile_finance.data_layer.history_partitions import canonical, document
from fertile_finance.data_layer.history_storage import HISTORY_RIGHTS
from fertile_finance.data_layer.ingest_index import Index
from fertile_finance.data_layer.ingest_continuity import checkpoint
from fertile_finance.data_layer.ingest_minutes import (
    MINUTES,
    ledger,
    initialize,
    radar_root,
    session_for,
)
from fertile_finance.data_layer.ingest_universe import Listing
from fertile_finance.data_layer.option_history import runner
from fertile_finance.data_layer.option_history.collect import (
    attempt,
    enqueue,
    next_job,
    plan_demands,
)
from fertile_finance.data_layer.option_history.store import Settings, research
from fertile_finance.data_layer.option_history.terminal import Terminal as HTTPClient
from fertile_finance.data_layer.ingest_snapshots import RequestError
from fertile_finance.data_layer.research_bars import Need, Sources
from fertile_finance.data_layer.research_pool import Pool, Object
from fertile_finance.data_layer.task_demands import (
    Demand,
    cleanup,
    healthy,
    mailbox,
    ib_demand,
    theta_demand,
    option_bounds,
)
from fertile_finance.runtime.research import hosted_task
from fertile_finance.runtime.research.execution_receipts import records
from fertile_finance.runtime.research.drive_colab import clock
from colab_journal_fixture import BeforeCutover
from fertile_finance.runtime.research.machine import DriveColab
from fertile_finance.runtime.research.storage import Local
from fertile_finance.runtime.research.task_ledger import journal
from fertile_finance.runtime.research.task_package import (
    parse,
    digest,
    validate_payload,
)
from fertile_finance.runtime.research.task_storage import TaskDrive

DAY = date(2025, 11, 28)
KEY = "b" * 64
DEMAND = Demand(KEY, 900, 1)
BEFORE = date(2025, 11, 26)
SAMPLE = dict(open="15.01500", high="16.01", low="15.00", close="15.98", volume="0.250")


def required[T](value: T | None) -> T:
    if value is None:
        raise AssertionError("expected an available value")
    return value


def zipped(
    name: str | ZipInfo = "study.py",
    body=b"raise RuntimeError('must never run locally')",
):
    out = BytesIO()
    with ZipFile(out, "w") as archive:
        archive.writestr(name, body)
    return out.getvalue()


def package(**overrides):
    defaults = dict(
        schema="colab-task.v1",
        task_id="synthetic",
        symbols=["SYN"],
        start_date=str(DAY),
        end_date=str(DAY),
        frequency="1m",
        colab=dict(entrypoint="study.py", hardware="CPU", timeout_seconds=180),
        expires_at=clock() + 3600,
        payload_sha256=digest(b"script"),
    )
    return canonical({**defaults, **overrides})


class Packages(unittest.TestCase):
    def test_closed_manifest_dates_sources_and_exact_json(self):
        for fields in (
            dict(unknown=True),
            dict(priority=True),
            dict(priority=1001),
            dict(priority=-1),
            dict(allow_partial_symbols=1),
            dict(symbols=[]),
            dict(symbols=["Syn"]),
            dict(symbols=["SYN", "SYN"]),
            dict(symbols=["../IN"]),
            dict(option_roots=["SYN", "SYN"]),
            dict(asset_type="macro"),
            dict(asset_type="option", option_roots=["A"]),
            dict(start_date="2025-11-29"),
            dict(start_date="2025-11-27", end_date="2025-11-27"),
            dict(expires_at="1"),
            dict(colab=dict(entrypoint="study.py", hardware="CPU", timeout_seconds=59)),
            dict(colab=dict(entrypoint="study.py", hardware="GPU", timeout_seconds=60)),
            dict(colab=dict(entrypoint="/study.py", hardware="T4", timeout_seconds=60)),
            dict(task_id="du" + str(513)),
            dict(frequency="10m"),
            dict(payload_sha256="a"),
            dict(expires_at=True),
        ):
            raw = package(**fields)
            with self.subTest(fields=fields), self.assertRaises(ValueError):
                parse(raw, digest(raw))
        for raw in (
            b'{"schema":"colab-task.v1",' + package()[1:],
            b'{"priority":1.0,' + package()[1:],
            b'{"priority":NaN,' + package()[1:],
        ):
            with self.assertRaises(ValueError):
                parse(raw, digest(raw))
        raw = package(
            asset_type="option", symbols=["SPXW", "SPX"], start_date=str(BEFORE)
        )
        task = parse(raw, digest(raw))
        self.assertEqual(task.days, (BEFORE, DAY))
        self.assertEqual(task.symbols, ())
        self.assertEqual({n.source for n in task.needs()}, {"thetadata"})
        self.assertEqual(task.summary()["option_count"], 2)
        with self.assertRaises(ValueError):
            parse(raw, KEY)

    def test_zip_entrypoint_symlink_duplicate_and_escape(self):
        link = ZipInfo("study.py")
        link.external_attr = (stat.S_IFLNK | 0o777) << 16
        for name in (
            link,
            "../study.py",
            "a/../study.py",
            "/study.py",
            "D:/study.py",
            "a\\study.py",
            "other.py",
        ):
            raw = zipped(name)
            body = package(payload_sha256=digest(raw))
            with self.assertRaises(ValueError):
                validate_payload(parse(body, digest(body)), raw)
        raw = zipped()
        with self.assertWarns(UserWarning):
            out = BytesIO(raw)
            with ZipFile(out, "a") as z:
                z.writestr("study.py", "")
        for raw in (out.getvalue(), b"malformed"):
            body = package(payload_sha256=digest(raw))
            with self.assertRaises(ValueError):
                validate_payload(parse(body, digest(body)), raw)

    def test_remote_mode_and_duplicate_id_resolution(self):
        root = Path(self.enterContext(TemporaryDirectory()))
        config = root / "synthetic.conf"
        config.touch(mode=0o600)
        config.write_text(
            "".join(
                f"[research-{role}]\ntype=drive\nroot_folder_id=synthetic_{role}\n"
                for role in ("in", "out", "data")
            )
        )
        local = Local(root / "state")
        data = TaskDrive(local, config, "research-data")
        name = Need("ibkr", "SYN", DAY, "1m").name
        calls = []

        def remote(*args):
            calls.append(args)
            if args[0] == "backend":
                self.assertEqual(
                    args[1:4], ("copyid", "research-data:", "synthetic_leaf")
                )
                Path(args[4]).write_bytes(b"synthetic")
                return b""
            part = args[-1][1:]
            self.assertIn("/" + part + "/", args)
            leaf = part.endswith(".parquet")
            return canonical(
                [
                    dict(
                        Path=part,
                        ID="synthetic_leaf" if leaf else "synthetic_folder",
                        IsDir=not leaf,
                        Size=9,
                    )
                ]
            )

        with patch.object(TaskDrive, "_call", side_effect=remote):
            self.assertEqual(
                data.fetch_file(name, 9), Object("synthetic_leaf", b"synthetic")
            )
        self.assertEqual(len(calls), 4)
        with (
            patch.object(TaskDrive, "_call", return_value=b"[{},{}]"),
            self.assertRaises(ValueError),
        ):
            data.fetch_file(name, 9)
        with self.assertRaises(ValueError):
            data.fetch_file("../private", 20)
        config.write_text(config.read_text().replace("type=drive", "type=crypt"))
        with self.assertRaises(ValueError):
            TaskDrive(local, config, "research-data")


class Hosted(unittest.TestCase):
    def simulate(self, corrupt, entry):
        # The real loader is under test. All Drive calls and the actual
        # hand-off to arbitrary Python or notebook code are substituted.
        root = Path(self.enterContext(TemporaryDirectory()))
        payload = zipped(entry)
        data = b"synthetic immutable partition"
        relative = Need("thetadata", "SYN", DAY, "1m").name
        index = canonical(
            [dict(id="part", path=relative, size=len(data), sha256=digest(data))]
        )
        claim = digest(b"synthetic claim")
        key = digest(b"synthetic manifest")
        resolved = canonical(
            dict(
                manifest_sha256=key,
                claim_sha256=claim,
                inputs=dict(id="inputs", size=len(index), sha256=digest(index)),
                outbox="result_folder",
                colab=dict(entrypoint=entry),
                deadline=clock() + 60,
            )
        )
        (root / "manifest.json").write_bytes(resolved)
        (root / "payload.zip").write_bytes(payload)
        modules = {
            name: Mock()
            for name in (
                "google.auth",
                "googleapiclient.discovery",
                "googleapiclient.http",
            )
        }
        modules["google.auth"].default.return_value = (object(), None)
        files = modules[
            "googleapiclient.discovery"
        ].build.return_value.files.return_value
        files.get_media.side_effect = lambda *, fileId, **_: fileId
        media = modules["googleapiclient.http"]
        reads = []
        writes = {}

        def fetch(out, token, **_):
            reads.append(token)
            content = {"part": data[::-1] if corrupt else data, "inputs": index}[token]
            out.write(content)
            reader = Mock()
            reader.next_chunk.return_value = (None, True)
            return reader

        def store(*, body, media_body, **_):
            self.assertEqual(body["parents"], ["result_folder"])
            blob = Path(media_body).read_bytes()
            writes[body["name"]] = blob
            result = Mock()
            result.execute.return_value = dict(
                id="synthetic_output", size=str(len(blob))
            )
            return result

        def handoff(args, *, cwd, timeout, check, **_):
            self.assertEqual(cwd, root / "study")
            self.assertTrue(check)
            self.assertGreater(timeout, 0)
            self.assertLessEqual(timeout, 60)
            self.assertIn(str(cwd / entry), args)
            self.assertEqual((root / "data" / relative).read_bytes(), data)
            if entry.endswith(".py"):
                self.assertEqual(args[-1], str(root / "manifest.json"))
            else:
                self.assertIn("--execute", args)
            (root / "outputs" / "report.txt").write_bytes(b"synthetic result")

        media.MediaIoBaseDownload.side_effect = fetch
        media.MediaFileUpload.side_effect = lambda path, **_: path
        files.create.side_effect = store
        with (
            patch.object(hosted_task, "import_module", side_effect=modules.__getitem__),
            patch.object(hosted_task.subprocess, "run", side_effect=handoff) as run,
        ):
            if corrupt:
                with self.assertRaises(ValueError):
                    hosted_task.execute(digest(resolved), digest(payload), root=root)
                run.assert_not_called()
                self.assertFalse(writes)
            else:
                hosted_task.execute(digest(resolved), digest(payload), root=root)
                run.assert_called_once()
                archive = writes["outputs-" + key + ".zip"]
                with ZipFile(BytesIO(archive)) as result:
                    self.assertEqual(result.read("report.txt"), b"synthetic result")
                receipt = document(writes["result-" + key + ".json"])
                self.assertEqual(receipt["claim_sha256"], claim)
                self.assertEqual(receipt["size"], len(archive))
                self.assertEqual(receipt["manifest_sha256"], key)
                self.assertEqual(receipt["output_id"], "synthetic_output")
        self.assertEqual(reads, ["inputs", "part"])

    def test_remote_loader_checks_both_inputs_and_writes_claim_bound_results(self):
        for entry in ("src/main.py", "notebooks/run.ipynb"):
            with self.subTest(entry=entry):
                self.simulate(False, entry)

    def test_corrupt_remote_partition_prevents_any_execution(self):
        self.simulate(True, "src/main.py")


class Memory:
    folder_id = "synthetic_output"

    def __init__(self):
        self.items = {}
        self.reads = []
        self.refuse: str | None = None

    def manifests(self):
        return sorted(k for k in self.items if k.startswith("manifest-"))

    def get(self, name, limit):
        self.reads.append(name)
        data = self.items.get(name)
        if data and len(data) > limit:
            raise ValueError
        return data

    def put(self, name, data):
        if self.refuse and name.startswith(self.refuse):
            raise OSError
        if self.items.setdefault(name, data) != data:
            raise ValueError
        return data

    def fetch_file(self, name, limit):
        data = self.get(name, limit)
        return None if data is None else Object(digest(name.encode()), data)

    def store_file(self, name, data):
        self.put(name, data)
        return required(self.fetch_file(name, len(data)))

    def verify_output(self, key, obj):
        if obj["size"] != len(self.items["outputs-" + key + ".zip"]):
            raise ValueError


@contextmanager
def empty_response():
    yield (), time_ns()


class Terminal:
    def __init__(self, base, code=None):
        self.base = base
        self.code = code
        self.calls = []

    @contextmanager
    def rows(self, path, params):
        self.calls.append((path, params))
        if self.code:
            raise RequestError(self.code)
        sample = dict(
            symbol=params["symbol"],
            expiration="2025-12-19",
            strike="125.375",
            right="call",
            timestamp=f"{DAY}T09:30:00.000",
            open="0.125",
            high="0.15",
            low="0.115",
            close="0.135",
            volume="4",
            count="2",
        )
        yield (
            [
                sample,
                dict(
                    sample,
                    right="put",
                    volume="0",
                    count="0",
                    open="",
                    high="",
                    low="",
                    close="",
                ),
            ],
            time_ns(),
        )


class Ingest(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory())).resolve()
        self.base = radar_root(self.root, create=True)
        for directory in ("primary", "backup"):
            (self.root / directory).mkdir(mode=0o700)

        def series(source, channel):
            return dict(
                source=source,
                product="underlying" if source == "ibkr" else "options",
                license=source + "-approved",
                channel=channel,
                version="v1",
                hot_sessions=0,
                basis="split_adjusted" if channel == "bars.1m" else "native",
                **dict.fromkeys(HISTORY_RIGHTS, True),
            )

        self.config = self.root / "history.json"
        self.config.touch(mode=0o600)
        self.config.write_bytes(
            canonical(
                dict(
                    version=1,
                    cache=str(self.root / "cache"),
                    catalog_key=secrets.token_hex(32),
                    max_bytes=64 * 1024**2,
                    series={
                        "ib-bars": series("ibkr", "bars.1m"),
                        "ib-index": series("ibkr", "ingest.rows"),
                        "theta-index": series("thetadata", "ingest.rows"),
                    },
                    storage={x: str(self.root / x) for x in ("primary", "backup")},
                )
            )
        )
        members = {
            name: Listing(name, "NASDAQ", "stock", idx)
            for idx, name in enumerate(("AAA", "SYN", "ZZZ"), 1)
        }
        initialize(
            self.base,
            members,
            "a" * 64,
            BEFORE,
            "ibkr-approved",
            files=[],
            seed_license=None,
            price_format=None,
            no_seed=True,
        )
        self.cfg = Settings(
            "thetadata-approved",
            ("SYN", "AAA", "ZZZ"),
            ohlc="focus",
            history_start="2025-11-01",
            min_free_mb=128,
        )
        with research(self.base, self.cfg, write=True):
            pass
        self.inbox = Memory()
        self.data = Memory()
        self.outbox = Memory()
        self.sources = Sources(self.base, History(self.config), self.cfg)
        self.pool = Pool(self.data, self.sources)
        self.local = Local(self.root / "drive-colab")
        self.tasks = self.enterContext(journal(self.local))
        self.health = self.root / "health"
        self.health.touch(mode=0o600)
        self.sample()

    def sample(self, **changes):
        now = clock()
        sample = dict(
            schema="production-backfill.v1",
            observed=now,
            valid_until=now + 30,
            cpu_bps=100,
            load_bps=100,
            memory=2**31,
            swap=0,
            disk=2**32,
            cache_disk=2**32,
            io_ms=3,
            clock_error=1,
            ibkr_ready=True,
            theta_ready=True,
        )
        self.health.write_bytes(canonical({**sample, **changes}))

    def job(self, symbol="SYN", *, empty=False, full=False, day=DAY):
        ib_demand(self.base, "ibkr-approved", DEMAND, day, symbol, time_ns())
        cleanup(self.base, KEY, "ibkr")
        session = session_for(day)
        expected = (session.closes - session.opens) // (60 * 10**9)
        bars = (
            {}
            if empty
            else {str(571 + i): SAMPLE for i in range(expected if full else 1)}
        )
        presence = "b" * len(bars) + "n" * (expected - len(bars))
        meta = dict(
            schema="settled-sparse.v1",
            presence=presence,
            expected=expected,
            observed=len(bars),
            confirmations=2,
            observed_bar=SAMPLE if bars else None,
        )
        with ledger(self.base, MINUTES, write=True) as db, db:
            db.execute(
                """UPDATE jobs SET state=?,actual=?,due_ms=NULL,cause=?,updated_ns=?,daily=?,bars=?
                WHERE day=? AND symbol=?""",
                (
                    "complete" if full else "sparse",
                    len(bars),
                    None
                    if full
                    else "no_trade_confirmed"
                    if empty
                    else "settled_sparse",
                    session.closes + 10**10,
                    canonical(meta).decode(),
                    canonical(bars),
                    str(day),
                    symbol,
                ),
            )

    def test_ibkr_idempotent_no_watermark_clobber_and_reference_boundary(self):
        for _ in range(2):
            ib_demand(self.base, "ibkr-approved", DEMAND, DAY, "SYN", time_ns())
        with ledger(self.base, MINUTES, write=True) as db, db:
            self.assertEqual(
                tuple(db.execute("SELECT state,expected FROM jobs").fetchone()),
                ("waiting", 210),
            )
            self.assertEqual(
                db.execute("SELECT count(*) FROM task_demands").fetchone()[0], 1
            )
            self.assertEqual(
                db.execute("SELECT planned_through FROM handoff").fetchone()[0],
                str(BEFORE),
            )
            db.execute("UPDATE jobs SET state='running',tries=3,due_ms=777")
            db.execute(
                "CREATE TABLE reference_scope(symbol TEXT PRIMARY KEY,since TEXT,venue TEXT)"
            )
            db.executemany(
                "INSERT INTO reference_scope VALUES(?,?,?)",
                [("SPX", str(DAY), "CBOE"), ("VX-20251128", str(BEFORE), "CFE")],
            )
        for day, symbol in [
            (BEFORE, "SYN"),
            (DAY, "VX-20251128"),
            (DAY, "VIX"),
            (DAY, "UNKNOWN"),
            (date(2025, 11, 27), "SYN"),
        ]:
            with self.assertRaises(ValueError):
                ib_demand(self.base, "ibkr-approved", DEMAND, day, symbol, time_ns())
        ib_demand(
            self.base, "ibkr-approved", Demand("c" * 64, 1, 2), DAY, "SYN", time_ns()
        )
        cleanup(self.base, KEY, "ibkr")
        with ledger(self.base, MINUTES) as db:
            self.assertEqual(
                tuple(db.execute("SELECT state,tries,due_ms FROM jobs").fetchone()),
                ("running", 3, 777),
            )
            self.assertEqual(
                db.execute("SELECT task_sha256 FROM task_demands").fetchone()[0],
                "c" * 64,
            )
        self.job("SPX", empty=True)
        need = Need("ibkr", "SPX", DAY, "1m")
        data = self.sources.resolve(need, DEMAND, time_ns())
        self.assertIsNotNone(data)
        self.pool.publish(need, required(data))
        self.assertEqual(pq.read_table(BytesIO(self.data.items[need.name])).num_rows, 0)

    def test_cash_index_volume_stays_null_on_minutes_and_daily_even_if_staging_has_zero(
        self,
    ):
        with ledger(self.base, MINUTES, write=True) as db, db:
            db.execute(
                "CREATE TABLE reference_scope(symbol TEXT PRIMARY KEY,since TEXT,venue TEXT)"
            )
            db.execute(
                "INSERT INTO reference_scope VALUES(?,?,?)", ("SPX", str(DAY), "CBOE")
            )
        with patch.dict(SAMPLE, volume="0"):
            self.job("SPX", full=True)
            self.job("SYN", full=True)
        for symbol in ("SPX", "SYN"):
            for frequency in ("1m", "1d"):
                need = Need("ibkr", symbol, DAY, frequency)
                self.pool.publish(
                    need, required(self.sources.resolve(need, DEMAND, time_ns()))
                )
                table = pq.read_table(BytesIO(self.data.items[need.name]))
                count = 210 if frequency == "1m" else 1
                self.assertEqual(table.num_rows, count)
                self.assertEqual(
                    table["volume"].to_pylist(),
                    [None if symbol == "SPX" else "0"] * count,
                )
                self.assertEqual(table["close"][0].as_py(), SAMPLE["close"])

    def test_control_root_rejects_network_volume_and_unexpected_permissions(self):
        state = Local(self.root / "other")
        state.root.chmod(0o500)
        with self.assertRaises(ValueError), journal(state):
            self.fail("unexpected control root mode")
        state.root.chmod(0o700)
        fake_mounts = (
            "1 0 0:1 / / rw - ext4 local rw\n2 1 0:2 / "
            + str(state.root)
            + " rw - nfs remote rw"
        )
        with (
            patch.object(Path, "read_text", return_value=fake_mounts),
            self.assertRaises(ValueError),
            journal(state),
        ):
            self.fail("network lock accepted")
        self.assertFalse(any(state.root.iterdir()))

    def test_equity_sparse_and_empty_dual_archive_and_pool_only(self):
        for symbol in ("SYN", "AAA", "ZZZ"):
            self.job(symbol, full=symbol == "AAA", empty=symbol == "ZZZ")
        for symbol in ("SYN", "AAA", "ZZZ"):
            need = Need("ibkr", symbol, DAY, "1m")
            self.assertIsNone(self.pool.lookup(need))
            result = self.pool.publish(
                need, required(self.sources.resolve(need, DEMAND, time_ns()))
            )
            table = pq.read_table(BytesIO(self.data.items[need.name]))
            self.assertEqual(table.schema.metadata[b"validity_flags"], b"{}")
            self.assertEqual(table.num_rows, {"SYN": 1, "AAA": 210, "ZZZ": 0}[symbol])
            if table.num_rows:
                self.assertEqual(table["open"][0].as_py(), SAMPLE["open"])
            with patch.object(History, "published", side_effect=AssertionError):
                self.assertEqual(result, self.pool.lookup(need))
        with ledger(self.base, MINUTES, write=True) as db, db:
            self.assertEqual(
                db.execute("SELECT count(archive) FROM jobs").fetchone()[0], 3
            )
            db.execute("DELETE FROM jobs")
        backup = self.root / "backup"
        for path in backup.glob("*.parquet"):
            path.unlink()
        self.data.items.clear()
        for symbol in ("SYN", "AAA", "ZZZ"):
            need = Need("ibkr", symbol, DAY, "1d")
            with localcontext() as ctx:
                ctx.prec = 2
                self.pool.publish(
                    need, required(self.sources.resolve(need, DEMAND, time_ns()))
                )
            table = pq.read_table(BytesIO(self.data.items[need.name]))
            self.assertEqual(table.num_rows, int(symbol != "ZZZ"))
            if symbol == "AAA":
                self.assertEqual(table["volume"][0].as_py(), "52.500")
        self.assertEqual(
            sorted(p.name for p in backup.iterdir()),
            sorted(p.name for p in (self.root / "primary").iterdir()),
        )
        with ledger(self.base, MINUTES) as db:
            self.assertFalse(db.execute("SELECT 1 FROM jobs").fetchone())
        self.data.items[need.name] = b"truncated"
        with self.assertRaises(ValueError):
            self.pool.lookup(need)

    def test_offline_gateway_restores_from_dated_archive_without_minutes_db(self):
        self.setup_cli()
        self.job()
        task = self.submit()
        need = next(task.needs())
        self.assertIsNotNone(self.sources.resolve(need, DEMAND, time_ns()))
        checkpoint(self.base, Index(self.sources.history, "ib-index", "minutes"))
        (self.base / MINUTES).rename(self.root / "previous")
        self.sample(ibkr_ready=False, theta_ready=False)
        c = self.owner()
        with patch(
            "fertile_finance.data_layer.research_bars.ib_demand",
            side_effect=AssertionError,
        ):
            c.poll()
            c.close()
        self.assertEqual(self.tasks.status(task.sha)["state"], "COMPLETED")
        self.assertFalse((self.base / MINUTES).exists())
        self.assertEqual(pq.read_table(BytesIO(self.data.items[need.name])).num_rows, 1)

    def test_large_mixed_window_interleaves_queues_and_does_not_restart_the_watermark(
        self,
    ):
        task = self.submit(end_date="2025-12-19", option_roots=["SYN"])
        c = self.owner()
        c.poll()
        self.assertEqual(self.tasks.status(task.sha)["state"], "PULLING_BOTH")
        with ledger(self.base, MINUTES) as db, mailbox(self.base) as other:
            for queue in (db, other):
                self.assertEqual(
                    queue.execute("SELECT count(*) FROM task_demands").fetchone()[0], 4
                )
            self.assertEqual(
                db.execute("SELECT planned_through FROM handoff").fetchone()[0],
                str(BEFORE),
            )
        pending = self.tasks.pending(task.sha, 8)
        self.assertTrue(all(not r["checked"] for r in pending))
        self.assertEqual([r["source"] for r in pending], ["ibkr", "thetadata"] * 4)
        c.close()

    def test_theta_http_no_report_never_confirms_an_empty_trading_day(self):
        from history_health import supervisor

        supervisor(self)
        terminal = HTTPClient(self.base, self.cfg, Event())
        with patch("http.client.HTTPConnection") as factory:
            response = (
                factory.return_value.getresponse.return_value.__enter__.return_value
            )
            response.status = 472
            with (
                self.assertRaises(RequestError) as raised,
                terminal.rows("history/ohlc", {}),
            ):
                self.fail("unreported cannot be accepted as zero rows")
            self.assertEqual(raised.exception.status, 472)
        need = Need("thetadata", "SYN", DAY, "1m")
        self.assertIsNone(self.sources.resolve(need, DEMAND, time_ns()))
        with research(self.base, self.cfg, write=True) as db:
            self.assertTrue(plan_demands(db, self.cfg, self.base, time_ns()))
            job = required(next_job(db, time_ns(), 0, prioritize=True))
            self.assertEqual(
                attempt(db, self.cfg, Terminal(self.base, 472), job, DAY), "unreported"
            )
            self.assertFalse(self.sources.ready_locally(need))
            # Only a successfully parsed, closed, zero-row batch can pass.
            with patch.object(terminal, "rows", return_value=empty_response()):
                self.assertEqual(attempt(db, self.cfg, terminal, job, DAY), "ok")
        self.pool.publish(need, required(self.sources.resolve(need, DEMAND, time_ns())))
        table = pq.read_table(BytesIO(self.data.items[need.name]))
        self.assertEqual(table.num_rows, 0)
        self.assertEqual(
            document(table.schema.metadata[b"coverage"])["status"], "empty"
        )

    def test_theta_writer_pauses_resumes_and_honors_throttle_on_reopen(self):
        terminal = Terminal(self.base, 429)
        theta_demand(self.base, self.cfg, DEMAND, DAY, "ZZZ", time_ns())
        with research(self.base, self.cfg, write=True) as db, db:
            enqueue(db, DAY, "AAA", "oi")

        def drain_once():
            with (
                patch.dict(os.environ, FINANCE_BACKFILL_HEALTH=str(self.health)),
                patch.object(runner, "Terminal", return_value=terminal),
                research(self.base, self.cfg, write=True) as db,
            ):
                return runner.drain(
                    db, self.cfg, self.base, Event(), limit=1, follow=False, emit=Mock()
                )

        for sample in (dict(cpu_bps=7501), dict(theta_ready=False)):
            self.sample(**sample)
            self.assertEqual(drain_once()["attempted"], 0)
        self.assertEqual(terminal.calls, [])
        self.sample(ibkr_ready=False)
        result = drain_once()
        self.assertEqual(result["attempted"], 1)
        self.assertEqual(result["failures"], {"throttled": 1})
        path, params = terminal.calls[0]
        self.assertEqual((path, params["symbol"]), ("history/ohlc", "ZZZ"))
        self.assertEqual(drain_once()["attempted"], 0)
        self.assertEqual(len(terminal.calls), 1)

    def test_theta_priority_live_split_backoff_no_second_writer(self):
        now = time_ns()
        with research(self.base, self.cfg, write=True) as db:
            with db:
                enqueue(db, DAY, "AAA", "oi")
            theta_demand(self.base, self.cfg, DEMAND, DAY, "ZZZ", now)
            theta_demand(self.base, self.cfg, Demand("d" * 64, 800, 2), DAY, "SYN", now)
            self.assertTrue(plan_demands(db, self.cfg, self.base, now))
            self.assertIsNone(next_job(db, now, 0, prioritize=True, background=False))
            job = required(next_job(db, now, 0, prioritize=True))
            self.assertEqual(job[1:3], ("ZZZ", "ohlc"))
            self.assertEqual(
                attempt(db, self.cfg, Terminal(self.base, 570), job, DAY), "split"
            )
            first = required(next_job(db, now, 1, prioritize=True))
            self.assertEqual(first[1], "ZZZ")
            self.assertEqual(first[3], job[3])
            self.assertLess(first[4], job[4])
            self.assertEqual(
                attempt(db, self.cfg, Terminal(self.base, 429), first, DAY), "throttled"
            )
            self.assertIsNone(next_job(db, now, 2, prioritize=True))
        with research(self.base, self.cfg, write=True) as db:
            self.assertIsNone(next_job(db, now, 3, prioritize=True))
            self.assertTrue(plan_demands(db, self.cfg, self.base, now))
            self.assertEqual(
                required(next_job(db, now + 61 * 10**9, 3, prioritize=True))[1], "ZZZ"
            )
            cleanup(self.base, KEY, "thetadata")
            self.assertEqual(
                required(next_job(db, now + 61 * 10**9, 3, prioritize=True))[1], "SYN"
            )
            self.assertFalse(db.execute("SELECT 1 FROM schedules").fetchone())
            # Reserve the protected intraday turns even if an old task is due.
            hot = session_for(DAY).opens + 90 * 10**9
            with db:
                db.execute("DELETE FROM terminal_pause")
                db.execute(
                    "UPDATE work SET day=?,next_ns=0 WHERE kind='ohlc'", (str(BEFORE),)
                )
                enqueue(db, DAY, "SYN", "ohlc_live", 570 * 60000, 571 * 60000)
            self.assertEqual(
                required(next_job(db, hot, 0, prioritize=True))[2], "ohlc_live"
            )

    def test_theta_exact_contracts_and_settled_coverage(self):
        need = Need("thetadata", "SYN", DAY, "1m")
        self.assertIsNone(self.sources.resolve(need, DEMAND, time_ns()))
        terminal = Terminal(self.base)
        with research(self.base, self.cfg, write=True) as db:
            plan_demands(db, self.cfg, self.base, time_ns())
            job = required(next_job(db, time_ns(), 0, prioritize=True))
            self.assertEqual(attempt(db, self.cfg, terminal, job, DAY), "ok")
            self.assertEqual(terminal.calls[0][0], "history/ohlc")
        for freq in ("1m", "1d"):
            need = Need("thetadata", "SYN", DAY, freq)
            self.pool.publish(
                need, required(self.sources.resolve(need, DEMAND, time_ns()))
            )
            table = pq.read_table(BytesIO(self.data.items[need.name]))
            self.assertEqual(table["strike"].to_pylist(), ["125.375"] * 2)
            self.assertEqual(table["right"].to_pylist(), ["C", "P"])
            self.assertEqual(table["volume"].to_pylist(), ["4", "0"])
            self.assertEqual(table["open"].to_pylist(), ["0.125", None])
            if freq == "1m":
                with research(self.base, self.cfg, write=True) as db, db:
                    db.execute("DELETE FROM option_bars")
                    db.execute("DELETE FROM work")
        with ledger(self.base, MINUTES) as db:
            self.assertFalse(db.execute("SELECT 1 FROM jobs").fetchone())

    def submit(self, **changes):
        payload = zipped()
        raw = package(payload_sha256=digest(payload), **changes)
        self.inbox.put(digest(payload) + ".zip", payload)
        self.inbox.put("manifest-" + digest(raw) + ".json", raw)
        return parse(raw, digest(raw))

    def owner(self):
        machine = DriveColab(
            self.local, digest(("fixture" + "@" + "research.invalid").encode())
        )
        return BeforeCutover(
            self.tasks,
            self.pool,
            self.inbox,
            self.outbox,
            machine,
            self.health,
            Event(),
        )

    def setup_cli(self):
        script = self.root / "colab"
        script.write_text("#!" + sys.executable + "\n" + FAKE_CLI)
        script.chmod(0o700)
        self.enterContext(
            patch.dict(
                os.environ,
                dict(
                    PATH=str(self.root),
                    HOME=str(self.root),
                    FERTILE_SYNTHETIC_GUARD="do-not-forward",
                    IB_SYNTHETIC_GUARD="private",
                ),
            )
        )
        self.outbox = ResultBox(self.root)

    def test_mixed_missing_health_idempotence_claim_cli_receipt_and_reuse(self):
        self.setup_cli()
        task = self.submit(option_roots=["SYN"])
        c = self.owner()
        with self.assertRaises(BlockingIOError), journal(self.local):
            self.fail("duplicate consumer")
        self.sample(cpu_bps=8000)
        c.poll()
        self.assertEqual(self.tasks.status(task.sha)["reason"], "resources")
        self.assertFalse((self.root / "calls").exists())
        self.sample(ibkr_ready=False)
        c.poll()
        self.assertEqual(self.tasks.status(task.sha)["state"], "PULLING_THETADATA")
        with ledger(self.base, MINUTES) as db:
            self.assertFalse(db.execute("SELECT 1 FROM jobs").fetchone())
        c.close()
        self.sample()
        c = self.owner()
        c.poll()
        c.poll()
        self.assertEqual(self.tasks.status(task.sha)["state"], "PULLING_BOTH")
        with mailbox(self.base) as db:
            self.assertEqual(
                db.execute("SELECT count(*) FROM task_demands").fetchone()[0], 1
            )
        with ledger(self.base, MINUTES) as db:
            self.assertEqual(
                db.execute("SELECT count(*) FROM task_demands").fetchone()[0], 1
            )
        self.job()
        self.sample()
        c.poll()
        self.assertEqual(self.tasks.status(task.sha)["verified"], 1)
        self.assertFalse((self.root / "calls").exists())
        with research(self.base, self.cfg, write=True) as db:
            self.assertTrue(plan_demands(db, self.cfg, self.base, time_ns()))
            job = required(next_job(db, time_ns(), 0, prioritize=True))
            self.assertEqual(attempt(db, self.cfg, Terminal(self.base), job, DAY), "ok")
        self.sample()
        c.poll()
        self.assertEqual(self.tasks.status(task.sha)["state"], "RUNNING_COLAB")
        c.close()
        self.assertEqual(self.tasks.status(task.sha)["state"], "COMPLETED")
        self.assertIsNone(self.tasks.active())
        self.assertFalse((self.local.root / "active.json").exists())
        self.assertFalse((self.root / "running").exists())
        calls = (self.root / "calls").read_text().splitlines()
        self.assertEqual(calls.count("new"), 1)
        self.assertEqual(calls.count("stop"), 1)
        self.assertEqual(calls.count("upload"), 2)
        self.assertIn("claim-" + task.sha + ".json", self.outbox.items)
        self.assertIn("receipt-" + task.sha + ".json", self.outbox.items)
        manifest = document((self.root / "manifest.json").read_bytes())
        self.assertEqual(manifest["option_roots"], ["SYN"])
        self.assertNotIn("history", str(manifest))
        self.assertNotIn(str(self.root), str(manifest))
        with mailbox(self.base) as db:
            self.assertFalse(db.execute("SELECT 1 FROM task_demands").fetchone())
        c = self.owner()
        c.poll()
        self.assertEqual((self.root / "calls").read_text().splitlines(), calls)
        repeat = self.submit(task_id="reuse", option_roots=["SYN"])
        with patch.object(Sources, "resolve", side_effect=AssertionError):
            c.poll()
            c.close()
        self.assertEqual(self.tasks.status(repeat.sha)["state"], "COMPLETED")

    def test_blocked_partial_and_receipt_retry_are_independent(self):
        self.setup_cli()
        self.job("AAA")
        ib_demand(self.base, "ibkr-approved", DEMAND, DAY, "SYN", time_ns())
        with ledger(self.base, MINUTES, write=True) as db, db:
            db.execute(
                "UPDATE jobs SET state='blocked',cause='not_entitled',due_ms=NULL WHERE symbol='SYN'"
            )
        task = self.submit()
        self.outbox.refuse = "receipt-"
        c = self.owner()
        c.poll()
        self.assertEqual(self.tasks.status(task.sha)["state"], "BLOCKED")
        self.assertFalse((self.root / "calls").exists())
        self.outbox.refuse = None
        partial = self.submit(
            task_id="partial", symbols=["AAA", "SYN"], allow_partial_symbols=True
        )
        save = self.tasks.save
        snapshots = []

        def capture(*args, **kwargs):
            save(*args, **kwargs)
            row = self.tasks.status(partial.sha)
            snapshots.append((row["required"], row["verified"], row["excluded"]))
            list(records(self.local.root / "colab-tasks-v1.sqlite", "synthetic"))

        with patch.object(self.tasks, "save", side_effect=capture):
            c.poll()
        self.assertIn((1, 1, 1), snapshots)
        c.close()
        receipt = document(self.outbox.items["receipt-" + task.sha + ".json"])
        self.assertEqual(
            receipt["missing"],
            [dict(source="ibkr", symbol="SYN", day=str(DAY), cause="not_entitled")],
        )
        self.assertEqual(self.tasks.status(partial.sha)["state"], "COMPLETED")
        manifest = document((self.root / "manifest.json").read_bytes())
        self.assertEqual(manifest["symbols"], ["AAA"])
        self.assertEqual(manifest["excluded"], [dict(source="ibkr", symbol="SYN")])
        with ledger(self.base, MINUTES) as db:
            self.assertEqual(
                db.execute("SELECT task_sha256 FROM task_demands").fetchone()[0], KEY
            )

    def test_option_denied_and_exhausted_never_try_ib(self):
        for reason in ("denied", "unreported"):
            with research(self.base, self.cfg, write=True) as db, db:
                lo, hi, _ = option_bounds(self.cfg, DAY, "SYN")
                enqueue(db, DAY, "SYN", "ohlc", lo, hi)
                db.execute(
                    "UPDATE work SET state=?,reason=?,attempts=5",
                    ("blocked" if reason == "denied" else "retry", reason),
                )
            task = self.submit(asset_type="option", task_id=reason)
            c = self.owner()
            c.poll()
            c.close()
            self.assertEqual(
                self.tasks.status(task.sha)["reason"],
                "denied" if reason == "denied" else "retry_exhausted",
            )
            with ledger(self.base, MINUTES) as db:
                self.assertFalse(db.execute("SELECT 1 FROM jobs").fetchone())

    def test_conflict_cancel_expiry_and_no_reversal(self):
        task = self.submit()
        c = self.owner()
        c.poll()
        conflict = self.submit(priority=1)
        self.inbox.put(
            "cancel-" + task.sha + ".json",
            canonical(dict(schema="colab-cancel.v1", manifest_sha256=task.sha)),
        )
        expired = self.submit(task_id="expired", expires_at=1)
        c.poll()
        c.close()
        for item, expected in [
            (conflict, "CONFLICT"),
            (task, "CANCELLED"),
            (expired, "BLOCKED"),
        ]:
            self.assertEqual(self.tasks.status(item.sha)["state"], expected)
            self.assertIn("receipt-" + item.sha + ".json", self.outbox.items)
            with self.assertRaises(ValueError):
                self.tasks.move(item, "CHECKING_DATA", clock())
        with ledger(self.base, MINUTES) as db:
            self.assertFalse(db.execute("SELECT 1 FROM task_demands").fetchone())

    def test_ambiguous_stop_and_controller_crash_do_not_reallocate(self):
        self.setup_cli()
        self.job()
        task = self.submit()
        (self.root / "stop-blocked").touch()
        c = self.owner()
        c.poll()
        c.executor.shutdown(wait=True)
        # Discard the in-memory future and resume from only the two journals.
        self.assertIsNotNone(self.tasks.active())
        self.assertTrue((self.root / "running").exists())
        c = self.owner()
        c.poll()
        self.assertEqual(self.tasks.status(task.sha)["reason"], "verifying_release")
        self.assertIsNotNone(self.local.get("active.json"))
        (self.root / "stop-blocked").unlink()
        c.poll()
        c.close()
        self.assertEqual(self.tasks.status(task.sha)["state"], "COMPLETED")
        self.assertEqual((self.root / "calls").read_text().splitlines().count("new"), 1)
        self.assertIsNone(self.local.get("active.json"))
        self.assertIsNone(self.tasks.active())

    def test_claim_failure_consumes_attempt_without_allocation(self):
        self.setup_cli()
        self.job()
        self.outbox.refuse = "claim-"
        task = self.submit()
        c = self.owner()
        c.poll()
        c.close()
        self.assertEqual(self.tasks.status(task.sha)["state"], "FAILED")
        self.assertNotIn("new", (self.root / "calls").read_text().splitlines())

    def test_ready_pool_loss_repairs_from_history_and_confirms_before_stop(self):
        self.setup_cli()
        self.job()
        task = self.submit()
        need = next(task.needs())
        (self.root / "usage-mismatch").touch()
        c = self.owner()
        c.poll()
        self.assertEqual(self.tasks.status(task.sha)["state"], "READY_FOR_COLAB")
        original = self.data.items.pop(need.name)
        with ledger(self.base, MINUTES, write=True) as db, db:
            db.execute("DELETE FROM jobs")
        (self.root / "usage-mismatch").unlink()
        active_at_confirmation = []
        verify = self.outbox.verify_output

        def check(key, obj):
            active_at_confirmation.append((self.root / "running").exists())
            verify(key, obj)

        with (
            patch.object(self.outbox, "verify_output", side_effect=check),
            patch(
                "fertile_finance.data_layer.research_bars.ib_demand",
                side_effect=AssertionError,
            ),
        ):
            c.poll()
            c.close()
        self.assertEqual(active_at_confirmation, [True, False])
        self.assertEqual(self.data.items[need.name], original)
        self.assertEqual(self.tasks.status(task.sha)["state"], "COMPLETED")
        self.assertIsNone(self.tasks.active())

    def test_waiting_interest_reconciles_a_lost_mailbox_without_resetting_lease(self):
        task = self.submit()
        c = self.owner()
        c.poll()
        self.assertEqual(self.tasks.status(task.sha)["state"], "PULLING_IBKR")
        cleanup(self.base, task.sha, "ibkr")
        with ledger(self.base, MINUTES, write=True) as db, db:
            db.execute("UPDATE jobs SET state='running',tries=3,due_ms=777")
        with patch.object(Pool, "lookup", side_effect=AssertionError):
            c.poll()
        with self.tasks.write() as db:
            db.execute("UPDATE parts SET probed=probed-301")
        c.poll()
        c.close()
        with ledger(self.base, MINUTES) as db:
            self.assertEqual(
                db.execute("SELECT task_sha256 FROM task_demands").fetchone()[0],
                task.sha,
            )
            self.assertEqual(
                tuple(db.execute("SELECT state,tries,due_ms FROM jobs").fetchone()),
                ("running", 3, 777),
            )

    def test_deadline_and_cancellation_stop_once_without_relaunch(self):
        self.setup_cli()
        self.job()
        for error, reason, state in (
            (TimeoutError, "timeout", "FAILED"),
            (InterruptedError, "cancelled", "CANCELLED"),
        ):
            task = self.submit(task_id=reason)
            c = self.owner()
            with patch.object(DriveColab, "_exec", side_effect=error):
                c.poll()
                c.close()
            self.assertEqual(self.tasks.status(task.sha)["reason"], reason)
            self.assertEqual(self.tasks.status(task.sha)["state"], state)
            self.assertFalse((self.root / "running").exists())
            self.assertIsNone(self.tasks.active())
            self.assertIsNone(self.local.get("active.json"))
        calls = (self.root / "calls").read_text().splitlines()
        self.assertEqual(calls.count("new"), 2)
        self.assertEqual(calls.count("stop"), 2)

    def test_reap_retries_keep_worker_outcome_across_restart(self):
        self.setup_cli()
        self.job()
        for error, reason, state in (
            (TimeoutError, "timeout", "FAILED"),
            (InterruptedError, "cancelled", "CANCELLED"),
        ):
            for step in ("recover", "_result"):
                task = self.submit(task_id=reason + "-" + step.strip("_"))
                c = self.owner()
                with patch.object(DriveColab, "_exec", side_effect=error):
                    c.poll()
                    c.executor.shutdown(wait=True)
                for _ in range(2):
                    target = c.machine if step == "recover" else c
                    with patch.object(target, step, side_effect=OSError("temporary")):
                        c.close()
                    self.assertEqual(
                        self.tasks.status(task.sha)["state"], "RUNNING_COLAB"
                    )
                    self.assertEqual(self.tasks.outcome(task.sha), reason)
                    c = self.owner()
                c.close()
                row = self.tasks.status(task.sha)
                self.assertEqual((row["state"], row["reason"]), (state, reason))
                receipt = document(self.outbox.items["receipt-" + task.sha + ".json"])
                self.assertEqual((receipt["state"], receipt["reason"]), (state, reason))
                self.assertIsNone(self.tasks.active())
        calls = (self.root / "calls").read_text().splitlines()
        self.assertEqual(calls.count("new"), 4)
        self.assertEqual(calls.count("stop"), 4)

    def test_each_committed_partition_has_consistent_export_before_progress(self):
        self.job("AAA")
        task = self.submit(symbols=["AAA", "SYN"])
        c = self.owner()
        self.addCleanup(c.executor.shutdown)
        path = self.local.root / "colab-tasks-v1.sqlite"
        observed = []
        save = self.tasks.save

        def check(*args, **kwargs):
            save(*args, **kwargs)
            (row,) = records(path, "synthetic")
            count = self.tasks.db.execute(
                "SELECT COUNT(*) FROM parts WHERE task=? AND state='verified'",
                (task.sha,),
            ).fetchone()[0]
            self.assertEqual(row["verified_count"], count)
            observed.append(count)

        with patch.object(self.tasks, "save", side_effect=check):
            c.poll()
            self.assertIn(1, observed)
            self.job("SYN")
            self.sample()
            with patch.object(self.tasks, "progress", side_effect=InterruptedError):
                c.poll()
        self.assertIn(2, observed)
        self.assertEqual(next(records(path, "synthetic"))["verified_count"], 2)
        self.tasks.finish(task, "CANCELLED", "cancelled", clock())
        with self.tasks.db as db:
            db.execute(
                "UPDATE task_status SET verified=1 WHERE manifest_sha256=?", (task.sha,)
            )
        with self.assertRaisesRegex(ValueError, "partition count mismatch"):
            list(records(path, "synthetic"))

    def test_unavailable_source_is_not_partial_and_tampered_pool_is_not_executed(self):
        self.setup_cli()
        self.job()
        task = self.submit(allow_partial_symbols=True, option_roots=["SYN"])
        c = self.owner()
        self.sample(theta_ready=False)
        c.poll()
        self.assertEqual(self.tasks.status(task.sha)["verified"], 1)
        self.assertEqual(self.tasks.status(task.sha)["excluded"], 0)
        self.assertEqual(self.tasks.status(task.sha)["reason"], "resources")
        self.assertFalse((self.root / "calls").exists())
        self.inbox.put(
            "cancel-" + task.sha + ".json",
            canonical(dict(schema="colab-cancel.v1", manifest_sha256=task.sha)),
        )
        self.data.items[next(task.needs()).name] = b"wrong"
        other = self.submit(task_id="tampered")
        c.poll()
        c.close()
        self.assertEqual(self.tasks.status(other.sha)["state"], "BLOCKED")
        self.assertFalse((self.root / "calls").exists())

    def test_execution_failure_stops_and_nonzero_usage_prevents_allocation(self):
        self.setup_cli()
        self.job()
        task = self.submit()
        (self.root / "usage-mismatch").touch()
        c = self.owner()
        c.poll()
        self.assertEqual(self.tasks.status(task.sha)["state"], "READY_FOR_COLAB")
        self.assertIsNone(self.tasks.active())
        (self.root / "usage-mismatch").unlink()
        (self.root / "error").touch()
        c.poll()
        c.close()
        self.assertEqual(self.tasks.status(task.sha)["state"], "FAILED")
        calls = (self.root / "calls").read_text().splitlines()
        self.assertEqual(calls.count("new"), 1)
        self.assertEqual(calls.count("stop"), 1)
        self.assertFalse((self.root / "running").exists())

    def test_health_is_strict_and_per_source(self):
        self.sample(theta_ready=False)
        self.assertTrue(healthy(self.health, "ibkr", clock()))
        self.assertFalse(healthy(self.health, "thetadata", clock()))
        self.assertFalse(healthy(self.health, "ibkr", clock() + 31))
        for bad in (
            dict(load_bps=8600),
            dict(cpu_bps=-1),
            dict(memory=1),
            dict(cache_disk=0),
            dict(swap=10**9),
            dict(clock_error=2),
            dict(io_ms=51),
            dict(ibkr_ready=1),
            dict(unknown=True),
            dict(disk=0),
        ):
            self.sample(**bad)
            self.assertFalse(healthy(self.health, "ibkr", clock()))
        self.sample()
        self.health.chmod(0o644)
        self.assertFalse(healthy(self.health, "ibkr", clock()))


class ResultBox(Memory):
    def __init__(self, root):
        super().__init__()
        self.root = root

    def get(self, name, limit):
        if name.startswith("result-") and (self.root / name).exists():
            self.items[name] = (self.root / name).read_bytes()
            self.items["outputs-" + name[7:-5] + ".zip"] = b"output"
        return super().get(name, limit)

    def put(self, name, data):
        if name.startswith("claim-") and not self.refuse:
            (self.root / "claim").write_bytes(data)
        return super().put(name, data)


# A real subprocess implementing just the versioned CLI protocol. It never
# imports the submitted code and cannot speak to Google or a broker.
FAKE_CLI = r"""
import json, os, sys
from pathlib import Path
assert not any(k.startswith(("FERTILE_", "IB_")) for k in os.environ)
root=Path(os.environ["HOME"])
assert sys.argv[1]=="--config"
action=sys.argv[3]
args=sys.argv[4:]
running=root/"running"
with (root/"calls").open("a") as log:
    print(action,file=log)
if action=="version":
    print("Version: 0.8.1")
elif action=="whoami":
    print("Email: FIXTURE"+"@"+"research.invalid")
elif action=="sessions":
    if running.exists():
        name,hardware=running.read_text().split()
        print(f"[{name}] synthetic-endpoint | Hardware: {hardware} | Shape: default | Variant: python")
    else:
        print("[colab] No active sessions found on server.")
elif action=="usage":
    print("Active assignments:",int(running.exists())+int((root/"usage-mismatch").exists()))
elif action=="new":
    assert (root/"claim").exists()
    assert (Path(sys.argv[2]).parent/"active.json").exists()
    assert not running.exists() and args[0]=="-s"
    running.write_text(args[1]+" "+(args[3] if len(args)>2 else "CPU"))
elif action=="upload":
    name=Path(args[2]).name
    assert name in ("manifest.json","payload.zip") and args[3]=="/content/"+name
    (root/name).write_bytes(Path(args[2]).read_bytes())
elif action=="exec":
    if (root/"error").exists():
        raise SystemExit(2)
    manifest=json.loads((root/"manifest.json").read_text())
    body=dict(schema="colab-result.v1",manifest_sha256=manifest["manifest_sha256"],
        claim_sha256=manifest["claim_sha256"],output_id="synthetic_output",size=6)
    (root/("result-"+manifest["manifest_sha256"]+".json")).write_text(json.dumps(body))
elif action=="stop":
    if (root/"stop-blocked").exists():
        raise SystemExit(1)
    assert running.read_text().split()[0]==args[1]
    running.unlink()
else:
    raise SystemExit(1)
"""
