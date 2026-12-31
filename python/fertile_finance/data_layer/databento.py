"""One private US-equities writer. Stock requests never enter the IBKR ledger."""

from contextlib import contextmanager, nullcontext
from datetime import date, datetime
from pathlib import Path
from threading import Event, Thread
from time import time_ns

from ..core.source_events import classify, record
from . import backfill, databento_feed as feed
from .databento_hot import HOT, L1, SECOND, HotCache, integer
from .databento_l1 import book, latest
from .databento_store import (
    MINI,
    ListingConflict,
    START,
    actions,
    cancel,
    check,
    demand,
    ready,
    references,
    resolve,
    stage,
    store,
)
from .history_archive import History, _locked
from .history_partitions import Series, document
from .history_storage import external, file_version, private
from .ingest_minutes import NY
from .ingest_universe import file_digest, input_file, table

__all__ = [
    "actions",
    "cancel",
    "demand",
    "ready",
    "resolve",
    "run",
    "HotCache",
    "latest",
]


class _Guard:
    """A changed grant, history permission or credential requires a clean restart."""

    def __init__(self):
        self.versions = {}
        self.stopped = Event()
        self.client = None
        self.live_ns = 0
        self.lagged = False

    def observed(self, msg, now):
        # Bars carry the open, trades and quotes carry the publisher receive time.
        kind = str(msg.rtype)
        if kind == "ohlcv-1m":
            self.lagged = now - msg.ts_event > 120 * SECOND
        elif kind in ("mbp-0", "mbp-1"):
            self.lagged = now - msg.ts_recv > 60 * SECOND
        elif kind == "system":
            code = str(getattr(msg, "code", ""))
            if code == "slow_reader_warning":
                self.lagged = True
            elif code == "heartbeat":
                self.lagged = False
        self.live_ns = now

    def realtime(self):
        if not self.live_ns or not 0 <= time_ns() - self.live_ns < 60 * SECOND:
            raise backfill.Deferred("unavailable")
        if self.lagged:
            raise backfill.Deferred("realtime")

    def read(self, path: Path):
        revision = file_version(path.lstat())
        self.versions[path] = revision
        return private(path, expected_version=revision)

    def check(self):
        if self.stopped.is_set() or any(
            file_version(path.lstat()) != old for path, old in self.versions.items()
        ):
            raise RuntimeError("Databento authorization changed")

    def close(self):
        self.stopped.set()
        client = self.client
        if client is not None:
            client.terminate()

    def watch(self):
        while not self.stopped.wait(1):
            try:
                self.check()
            except (OSError, RuntimeError):
                self.close()
                return


def _settings(base: Path, config: Path, guard: _Guard):
    cfg = document(guard.read(config))
    if (
        set(cfg)
        - {
            "live",
            "history_start",
            "credential",
            "unmetered_only",
            "actions",
            "files",
            "hot",
        }
        != {"version", "history", "series", "definitions"}
        or type(cfg["version"]) is not int
        or cfg["version"] != 1
        or not isinstance(cfg["series"], list)
        or not cfg["series"]
        or len(set(cfg["series"])) != len(cfg["series"])
    ):
        raise ValueError("invalid Databento configuration")
    guard.read(Path(cfg["history"]))
    history = History(Path(cfg["history"]))
    selected = {name: history.series[name] for name in cfg["series"]}
    for series in selected.values():
        check(series)
    if len({(s.product, s.channel) for s in selected.values()}) != len(selected):
        raise ValueError("select one immutable version per product and schema")
    if "live" in cfg:
        feed.live_config(selected[cfg["live"]["series"]], cfg["live"])
    if "history_start" in cfg:
        if cfg.get("unmetered_only") is not True or not isinstance(
            cfg["history_start"], dict
        ):
            raise ValueError("explicit unmetered subscription required")
        for alias, start in cfg["history_start"].items():
            if date.fromisoformat(start) < START[selected[alias].product]:
                raise ValueError("invalid history start")
    secret = b""
    if "live" in cfg or "history_start" in cfg:
        secret = guard.read(Path(cfg["credential"])).removesuffix(b"\n")
        if not secret or not secret.isascii() or not all(32 < b < 127 for b in secret):
            raise ValueError("invalid credential file")
        feed.sdk()
    hot = None
    if "hot" in cfg:
        (minute,) = [s for s in selected.values() if s.product == MINI]
        hot = HotCache(base, minute, cfg["hot"])
    for item in cfg.get("files", []):
        series = selected[item["series"]]
        if set(item) - {"schema"} != {"series", "path"} or (
            "schema" in item
            and (hot is None or series.product != MINI or item["schema"] not in HOT)
        ):
            raise ValueError("invalid equity input")
    guard.check()
    return cfg, history, selected, secret, hot


@contextmanager
def _rows(path: Path, series: Series, schema: str):
    if path.name.endswith((".dbn", ".dbn.zst")):
        with input_file(path):
            yield feed.dbn(path, series, schema)
    else:
        with table(path) as rows:
            yield rows


def _fine(rows, schema: str, hot: HotCache):
    """The explicit whitelist applies to every row, even for an approved file."""
    groups = {}
    count = 0
    for row in rows:
        day = datetime.fromtimestamp(integer(row["ts_event"]) // SECOND, NY).date()
        symbol = row["symbol"].replace(" ", ".")
        if symbol not in hot.symbols:
            raise ValueError("unapproved hot symbol")
        group = groups.setdefault((day, symbol), [])
        group.append({"schema": schema, **row, "symbol": symbol})
        if len(group) >= 4096:
            if hot.write(symbol, schema, day, group):
                count += len(group)
            group.clear()
    for (day, symbol), batch in groups.items():
        if batch and hot.write(symbol, schema, day, batch):
            count += len(batch)
    return count


def _inputs(base, cfg, history, selected, hot, cached, guard, follow):
    counts = dict(bars=0, hot=0)
    for kind in ("definitions", "actions"):
        if kind in cfg:
            path = Path(cfg[kind])
            rev = file_version(path.lstat())
            if cached.get(kind) == rev:
                continue
            guard.check()
            version = file_digest(path)
            with store(base) as db:
                if db.execute(
                    "SELECT 1 FROM imports WHERE feed=? AND key=?", (kind, version)
                ).fetchone():
                    cached[kind] = rev
                    continue
                references(db, path, kind, history.secret)
                if file_digest(path) != version:
                    raise ValueError("equity reference changed during ingestion")
                guard.check()
                db.execute("INSERT INTO imports VALUES(?,?)", (kind, version))
            cached[kind] = rev
    for item in cfg.get("files", []):
        series = selected[item["series"]]
        path = Path(item["path"])
        schema = item.get(
            "schema", "ohlcv-1m" if series.channel == "bars.1m" else "ohlcv-1d"
        )
        key = (series.identity, schema, path)
        guard.check()
        try:
            rev = file_version(path.lstat())
            if cached.get(key) == rev:
                continue
            with store(base) as db:
                version = "file:" + schema + ":" + file_digest(path)
                # The immutable import ledger cannot prove that a hot chunk still
                # resides locally. An explicit submission must recheck admission.
                if (
                    schema not in HOT
                    and db.execute(
                        "SELECT 1 FROM imports WHERE feed=? AND key=?",
                        (series.identity, version),
                    ).fetchone()
                ):
                    cached[key] = rev
                    continue
                with _rows(path, series, schema) as rows:
                    if schema in HOT:
                        counts["hot"] += _fine(rows, schema, hot)
                    else:
                        counts["bars"] += stage(
                            db, series, history.secret, rows, now=time_ns()
                        )
                if version != "file:" + schema + ":" + file_digest(path):
                    raise ValueError("equity input changed during ingestion")
                guard.check()
                if schema not in HOT:
                    db.execute(
                        "INSERT INTO imports VALUES(?,?)", (series.identity, version)
                    )
            cached[key] = rev
        except Exception as exc:
            if not follow:
                raise
            record("databento", classify(exc))
    return counts


def _publish(base: Path, history: History, alias: str, guard: _Guard):
    series = history.series[alias]
    with store(base) as db:
        db.execute("DELETE FROM interest WHERE expires<=?", (time_ns(),))
        pending = list(
            db.execute(
                """SELECT day,symbol FROM received r WHERE feed=? AND actual=expected AND archive IS NULL
               AND NOT EXISTS (SELECT 1 FROM archive_review a WHERE (a.feed,a.day,a.symbol)=(r.feed,r.day,r.symbol))
               AND NOT EXISTS (SELECT 1 FROM interest i WHERE (i.feed,i.day,i.symbol)=(r.feed,r.day,r.symbol))
               ORDER BY day ASC,symbol LIMIT 100""",
                (series.identity,),
            )
        )
        urgent = list(
            db.execute(
                """SELECT day,symbol FROM interest JOIN received USING(feed,day,symbol)
               WHERE feed=? AND actual=expected AND archive IS NULL
               AND NOT EXISTS (SELECT 1 FROM archive_review a WHERE (a.feed,a.day,a.symbol)=(received.feed,received.day,received.symbol))
               GROUP BY day,symbol ORDER BY max(priority) DESC, day DESC,symbol LIMIT 100""",
                (series.identity,),
            )
        )
    count = 0
    # Keep at least 20 of 100 seals for ordinary work under sustained pressure.
    for day, symbol in dict.fromkeys(urgent[:80] + pending + urgent[80:]):
        guard.check()
        try:
            if resolve(base, history, alias, symbol, date.fromisoformat(day)):
                count += 1
        except ListingConflict as exc:
            with store(base) as db:
                db.execute(
                    "INSERT OR REPLACE INTO archive_review VALUES(?,?,?,?)",
                    (series.identity, day, symbol, str(exc)),
                )
            record("databento", "data_anomaly")
        if count >= 100:
            break
    return count


def run(base: Path, config: Path, *, follow: bool = False, on_quote=None) -> dict:
    """One pass is finite. A separate live receiver is enabled only with follow."""
    guard = _Guard()
    cfg, history, selected, credential, hot = _settings(base, config, guard)
    cached = {}

    def receive():
        while not guard.stopped.is_set():
            live = cfg["live"]
            try:
                guard.check()
                series = selected[live["series"]]
                endpoint = (
                    book(base, series, guard)
                    if L1.intersection(live["schemas"])
                    else nullcontext()
                )
                with endpoint as update:

                    def publish_quote(symbol, schema, values):
                        if update:
                            update(symbol, schema, values)
                        if on_quote:
                            on_quote(symbol, schema, values)

                    feed.stream(
                        base,
                        series,
                        history.secret,
                        live,
                        credential,
                        hot,
                        publish_quote,
                        guard,
                    )
            except Exception as exc:
                record("databento", classify(exc))
            guard.stopped.wait(15)

    # Distinct lock file, never acquire the radar owner's directory lock.
    with _locked(external(base / "databento.lock"), blocking=False):
        with store(base, create=True):
            pass
        receiver = None
        if follow:
            Thread(target=guard.watch, daemon=True, name="equities-grant").start()
        try:
            while True:
                guard.check()
                if follow and "live" in cfg and receiver is None:
                    # Preload only the roster. A multi-year file backlog must not
                    # defer the live subscription until every export is consumed.
                    _inputs(
                        base,
                        {**cfg, "files": []},
                        history,
                        selected,
                        hot,
                        cached,
                        guard,
                        follow,
                    )
                    receiver = Thread(target=receive, daemon=True, name="equities-live")
                    receiver.start()
                counts: dict = _inputs(
                    base, cfg, history, selected, hot, cached, guard, follow
                )
                if hot:
                    try:
                        hot.trim()
                    except (OSError, ValueError) as exc:
                        if not follow:
                            raise
                        record("databento", classify(exc))
                counts["published"] = 0
                for alias, series in selected.items():
                    guard.check()
                    try:
                        count = _publish(base, history, alias, guard)
                        counts["published"] += count
                        if count < 100 and alias in cfg.get("history_start", {}):
                            new = feed.collect(
                                base,
                                history.secret,
                                series,
                                date.fromisoformat(cfg["history_start"][alias]),
                                credential,
                                unmetered_only=cfg["unmetered_only"],
                                authorize=guard.check,
                                realtime=guard.realtime if receiver else None,
                            )
                            counts["bars"] += new
                            if new:
                                counts["published"] += _publish(
                                    base, history, alias, guard
                                )
                    except backfill.Deferred as exc:
                        counts["waiting"] = str(exc)
                    except Exception as exc:
                        record("databento", classify(exc))
                        if not follow:
                            raise
                if counts["bars"]:
                    record("databento", "persist", new_rows=counts["bars"])
                if not follow:
                    return counts
                guard.stopped.wait(5)
        finally:
            guard.close()
            if receiver:
                receiver.join(timeout=5)
