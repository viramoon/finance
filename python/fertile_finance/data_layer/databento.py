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
from .ingest_universe import SYMBOL, file_digest, input_file, table

__all__ = [
    "actions",
    "cancel",
    "demand",
    "ready",
    "request_plan",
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


_MINI_MODES = frozenset({"off", "live_only", "history_only", "live_and_history"})
_END_MODES = frozenset({"continuous", "fixed"})
_TICK_MODES = frozenset({"off", "live", "history", "live_and_history"})
_FLAT_TICK_KEYS = frozenset(
    {
        "trades_live",
        "trades_history",
        "tick_trades_live",
        "tick_trades_history",
        "live_trades",
        "mbp1_live",
        "mbp1_history",
        "tick_mbp1_live",
        "tick_mbp1_history",
        "l1",
        "live_l1",
    }
)
_OPTIONAL_KEYS = (
    frozenset(
        {
            "live",
            "history_start",
            "history_end",
            "history_end_mode",
            "mini_mode",
            "ticks",
            "credential",
            "unmetered_only",
            "actions",
            "files",
            "hot",
        }
    )
    | _FLAT_TICK_KEYS
)


def _iso_day(value, label: str) -> date:
    if not isinstance(value, str):
        raise ValueError(f"invalid {label}")
    try:
        parsed = date.fromisoformat(value)
    except ValueError:
        raise ValueError(f"invalid {label}") from None
    if parsed.isoformat() != value:
        raise ValueError(f"invalid {label}")
    return parsed


def _parse_ticks(cfg: dict) -> dict[str, bool]:
    resolved: dict[str, bool | None] = {
        "trades_live": None,
        "trades_history": None,
        "mbp1_live": None,
        "mbp1_history": None,
    }

    def set_flag(name: str, value) -> None:
        if type(value) is not bool:
            raise ValueError("invalid Databento tick configuration")
        if resolved[name] is not None and resolved[name] != value:
            raise ValueError("conflicting Databento tick configuration")
        resolved[name] = value

    if "ticks" in cfg:
        raw = cfg["ticks"]
        if not isinstance(raw, dict) or (
            set(raw)
            - {
                "trades",
                "mbp1",
                "mbp-1",
                "trades_live",
                "trades_history",
                "mbp1_live",
                "mbp1_history",
            }
        ):
            raise ValueError("invalid Databento tick configuration")
        if "trades" in raw:
            mode = raw["trades"]
            if not isinstance(mode, str) or mode not in _TICK_MODES:
                raise ValueError("invalid Databento tick configuration")
            set_flag("trades_live", mode in ("live", "live_and_history"))
            set_flag("trades_history", mode in ("history", "live_and_history"))
        for mbp_key in ("mbp1", "mbp-1"):
            if mbp_key in raw:
                mode = raw[mbp_key]
                if not isinstance(mode, str) or mode not in _TICK_MODES:
                    raise ValueError("invalid Databento tick configuration")
                set_flag("mbp1_live", mode in ("live", "live_and_history"))
                set_flag("mbp1_history", mode in ("history", "live_and_history"))
        for key in ("trades_live", "trades_history", "mbp1_live", "mbp1_history"):
            if key in raw:
                set_flag(key, raw[key])

    for key, target in (
        ("trades_live", "trades_live"),
        ("tick_trades_live", "trades_live"),
        ("live_trades", "trades_live"),
        ("trades_history", "trades_history"),
        ("tick_trades_history", "trades_history"),
        ("mbp1_live", "mbp1_live"),
        ("tick_mbp1_live", "mbp1_live"),
        ("l1", "mbp1_live"),
        ("live_l1", "mbp1_live"),
        ("mbp1_history", "mbp1_history"),
        ("tick_mbp1_history", "mbp1_history"),
    ):
        if key in cfg:
            set_flag(target, cfg[key])

    return {k: bool(v) for k, v in resolved.items()}


def _live_symbols_from_definitions(
    path: Path, *, now_ns: int | None = None
) -> list[str]:
    """Return only point-in-time active live symbols; fail closed to empty."""
    now = time_ns() if now_ns is None else now_ns
    today = datetime.fromtimestamp(now // SECOND, NY).date()
    latest: dict[tuple[str, date], tuple[int, date | None, bool]] = {}
    try:
        with table(path) as rows:
            for row in rows:
                symbol = (row.get("symbol") or "").strip()
                if not SYMBOL.fullmatch(symbol):
                    continue
                since_raw = (row.get("since") or "").strip()
                until_raw = (row.get("until") or "").strip()
                if not since_raw:
                    continue
                since = _iso_day(since_raw, "definition since")
                until = _iso_day(until_raw, "definition until") if until_raw else None
                if until is not None and until < since:
                    continue
                avail_raw = (row.get("available_ns") or "").strip()
                if avail_raw:
                    available = integer(avail_raw)
                    if available <= 0 or available > now:
                        continue
                else:
                    available = 0
                key = (symbol, since)
                prev = latest.get(key)
                if prev is None or available > prev[0]:
                    latest[key] = (available, until, False)
                elif available == prev[0] and until != prev[1]:
                    latest[key] = (available, prev[1], True)
    except (OSError, ValueError, KeyError, TypeError):
        return []
    active = {
        symbol
        for (symbol, since), (_, until, conflict) in latest.items()
        if not conflict and since <= today and (until is None or today <= until)
    }
    return sorted(active)


def _parse_history_windows(
    cfg: dict, selected: dict[str, Series], mini_mode: str | None
) -> tuple[dict[str, date], dict[str, date | None]]:
    starts: dict[str, date] = {}
    ends: dict[str, date | None] = {}
    if "history_start" in cfg:
        if cfg.get("unmetered_only") is not True or not isinstance(
            cfg["history_start"], dict
        ):
            raise ValueError("explicit unmetered subscription required")
        for alias, raw_start in cfg["history_start"].items():
            if alias not in selected:
                raise ValueError("invalid history start")
            start = _iso_day(raw_start, "history start")
            if start < START[selected[alias].product]:
                raise ValueError("invalid history start")
            starts[alias] = start
            ends[alias] = None

    if mini_mode in ("off", "live_only"):
        for alias, series in selected.items():
            if series.product == MINI and alias in starts:
                raise ValueError("invalid Databento configuration")

    end_modes: dict[str, str] = {}
    if "history_end_mode" in cfg:
        raw_modes = cfg["history_end_mode"]
        if not isinstance(raw_modes, dict):
            raise ValueError("invalid history end mode")
        for alias, mode in raw_modes.items():
            if (
                alias not in selected
                or not isinstance(mode, str)
                or mode not in _END_MODES
            ):
                raise ValueError("invalid history end mode")
            end_modes[alias] = mode

    if "history_end" in cfg:
        raw_ends = cfg["history_end"]
        if not isinstance(raw_ends, dict):
            raise ValueError("invalid history end")
        for alias, raw_end in raw_ends.items():
            if alias not in selected:
                raise ValueError("invalid history end")
            mode = end_modes.get(alias)
            if raw_end is None or raw_end == "" or raw_end == "continuous":
                if mode == "fixed":
                    raise ValueError("invalid history end")
                if alias in starts:
                    ends[alias] = None
                continue
            end = _iso_day(raw_end, "history end")
            if mode == "continuous":
                if alias in starts:
                    ends[alias] = None
                continue
            if alias not in starts or end < starts[alias]:
                raise ValueError("invalid history end")
            ends[alias] = end

    for alias, mode in end_modes.items():
        if mode == "fixed" and ends.get(alias) is None:
            raise ValueError("invalid history end")

    return starts, ends


def _settings(base: Path, config: Path, guard: _Guard, *, require_sdk: bool = True):
    cfg = document(guard.read(config))
    if (
        set(cfg) - _OPTIONAL_KEYS != {"version", "history", "series", "definitions"}
        or type(cfg["version"]) is not int
        or cfg["version"] != 1
        or not isinstance(cfg["series"], list)
        or not cfg["series"]
        or len(set(cfg["series"])) != len(cfg["series"])
    ):
        raise ValueError("invalid Databento configuration")
    mini_mode = cfg.get("mini_mode")
    if mini_mode is not None and (
        not isinstance(mini_mode, str) or mini_mode not in _MINI_MODES
    ):
        raise ValueError("invalid Databento configuration")
    guard.read(Path(cfg["history"]))
    history = History(Path(cfg["history"]))
    selected = {name: history.series[name] for name in cfg["series"]}
    for series in selected.values():
        check(series)
    if len({(s.product, s.channel) for s in selected.values()}) != len(selected):
        raise ValueError("select one immutable version per product and schema")
    ticks = _parse_ticks(cfg)
    starts, ends = _parse_history_windows(cfg, selected, mini_mode)
    active_symbols = _live_symbols_from_definitions(Path(cfg["definitions"]))
    active_set = set(active_symbols)

    live: dict | None = None
    if "live" in cfg:
        raw_live = cfg["live"]
        if raw_live is not None:
            if (
                not isinstance(raw_live, dict)
                or set(raw_live) != {"series", "schemas", "symbols"}
                or not isinstance(raw_live.get("schemas"), list)
                or not isinstance(raw_live.get("symbols"), list)
                or raw_live.get("series") not in selected
                or selected[raw_live["series"]].product != MINI
            ):
                raise ValueError("invalid live equity grant")
            schemas = list(raw_live["schemas"])
            if ticks["trades_live"] and "trades" not in schemas:
                schemas.append("trades")
            if ticks["mbp1_live"] and "mbp-1" not in schemas and "tbbo" not in schemas:
                schemas.append("mbp-1")
            if mini_mode in ("off", "history_only") and "ohlcv-1m" in schemas:
                raise ValueError("invalid Databento configuration")
            raw_symbols = list(raw_live["symbols"])
            if raw_symbols == ["ALL_SYMBOLS"]:
                effective_symbols = ["ALL_SYMBOLS"] if active_symbols else []
            else:
                if len(set(raw_symbols)) != len(raw_symbols) or any(
                    not isinstance(s, str) or not SYMBOL.fullmatch(s)
                    for s in raw_symbols
                ):
                    raise ValueError("invalid live equity grant")
                effective_symbols = [s for s in raw_symbols if s in active_set]
            if effective_symbols:
                live = {**raw_live, "schemas": schemas, "symbols": effective_symbols}
                feed.live_config(selected[live["series"]], live)
                if "trades" in live["schemas"]:
                    ticks["trades_live"] = True
                if "mbp-1" in live["schemas"] or "tbbo" in live["schemas"]:
                    ticks["mbp1_live"] = True
    elif (ticks["trades_live"] or ticks["mbp1_live"]) and active_symbols:
        mini_aliases = [
            alias for alias, series in selected.items() if series.product == MINI
        ]
        if not mini_aliases:
            for alias, series in history.series.items():
                if series.product == MINI:
                    check(series)
                    selected[alias] = series
                    mini_aliases.append(alias)
                    break
        if not mini_aliases:
            raise ValueError("live ticks require an EQUS.MINI series")
        schemas = []
        if ticks["mbp1_live"]:
            schemas.append("mbp-1")
        if ticks["trades_live"]:
            schemas.append("trades")
        live = dict(
            series=mini_aliases[0],
            symbols=active_symbols,
            schemas=schemas,
        )
        feed.live_config(selected[live["series"]], live)

    secret = b""
    if live is not None or starts:
        if "credential" not in cfg:
            raise ValueError("invalid credential file")
        secret = guard.read(Path(cfg["credential"])).removesuffix(b"\n")
        if not secret or not secret.isascii() or not all(32 < b < 127 for b in secret):
            raise ValueError("invalid credential file")
        if require_sdk:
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
    resolved = dict(cfg)
    if live is not None:
        resolved["live"] = live
    else:
        resolved.pop("live", None)
    resolved["_active_live_symbols"] = active_symbols
    resolved["_history_starts"] = starts
    resolved["_history_ends"] = ends
    resolved["_ticks"] = ticks
    resolved["_mini_mode"] = mini_mode
    return resolved, history, selected, secret, hot


def request_plan(base: Path, config: Path) -> dict:
    """Resolve the offline live subscription and historical backfill request plan."""
    guard = _Guard()
    cfg, _, selected, _, _ = _settings(base, config, guard, require_sdk=False)
    live = cfg.get("live")
    active_symbols: list[str] = cfg["_active_live_symbols"]
    starts: dict[str, date] = cfg["_history_starts"]
    ends: dict[str, date | None] = cfg["_history_ends"]
    ticks: dict[str, bool] = cfg["_ticks"]
    mini_aliases = [
        alias for alias, series in selected.items() if series.product == MINI
    ]
    mini_live = bool(live is not None and "ohlcv-1m" in live["schemas"])
    mini_hist = any(alias in starts for alias in mini_aliases)
    resolved_mini_mode = cfg["_mini_mode"] or (
        "live_and_history"
        if mini_live and mini_hist
        else "live_only"
        if mini_live
        else "history_only"
        if mini_hist
        else "off"
    )
    unsupported_history_ticks: list[str] = []
    if ticks["trades_history"]:
        unsupported_history_ticks.append("trades")
    if ticks["mbp1_history"]:
        unsupported_history_ticks.append("mbp-1")
    return {
        "series": list(cfg["series"]),
        "mini_mode": resolved_mini_mode,
        "active_live_symbols": list(active_symbols),
        "live": dict(live) if live is not None else None,
        "ticks": dict(ticks),
        "tick_capabilities": {
            "trades": {"live": True, "history": False},
            "mbp-1": {"live": True, "history": False},
        },
        "unsupported_history_ticks": unsupported_history_ticks,
        "history": {
            alias: {
                "product": selected[alias].product,
                "schema": "ohlcv-1d"
                if selected[alias].channel == "bars.1d"
                else "ohlcv-1m",
                "start": starts[alias].isoformat(),
                "end": end.isoformat()
                if (end := ends.get(alias)) is not None
                else None,
                "end_mode": "fixed" if ends.get(alias) else "continuous",
                "unmetered_only": bool(cfg.get("unmetered_only")),
            }
            for alias in cfg["series"]
            if alias in starts
        },
    }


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
                starts: dict[str, date] = cfg["_history_starts"]
                ends: dict[str, date | None] = cfg["_history_ends"]
                for alias, series in selected.items():
                    guard.check()
                    try:
                        count = _publish(base, history, alias, guard)
                        counts["published"] += count
                        if count < 100 and alias in starts:
                            new = feed.collect(
                                base,
                                history.secret,
                                series,
                                starts[alias],
                                credential,
                                unmetered_only=cfg["unmetered_only"],
                                end=ends.get(alias),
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
