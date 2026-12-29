"""Verified listings. Preserve the original pair, effective dates, and observation times."""

from collections.abc import Callable
from contextlib import closing
from dataclasses import asdict, dataclass
from datetime import date, datetime, timedelta
from hashlib import sha256
from functools import cached_property
import json
from pathlib import Path
import re
import sqlite3
from tempfile import TemporaryDirectory
import time
from urllib.request import HTTPRedirectHandler, Request, build_opener
from zoneinfo import ZoneInfo

from ..core.contract_spec import (
    Unverified,
    at_zone,
    canonical,
    fingerprint,
    require,
    time_ns,
)
from .ingest_universe import listing, roster, table

BASE = "https://www.nasdaqtrader.com/dynamic/SymDir/"
FILES = ("nasdaqlisted.txt", "otherlisted.txt")
MAX = 8 * 1024 * 1024
ZONE = "America/New_York"
HEADER = "symbol,venue,asset,since,until,available_ns,version"
PERMITTED = {
    "databento.definition",
    "databento.corporate_action",
    "nasdaq.notice",
    "sec.filing",
}
TOKEN = re.compile(r"[a-zA-Z0-9][a-zA-Z0-9@_.-]{0,159}")
EXCEPTIONS = {
    "identity_conflict",
    "symbol_reuse",
    "unexpected_listing",
    "complex_action",
}


class Direct(HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        raise Unverified("directory_redirect")


def download(name: str) -> bytes:
    require(name in FILES, "invalid_directory")
    url = BASE + name
    request = Request(
        url, headers={"Accept": "text/plain", "Accept-Encoding": "identity"}
    )
    with build_opener(Direct()).open(request, timeout=15) as source:
        require(
            source.geturl() == url and source.status == 200, "directory_unavailable"
        )
        raw = source.read(MAX + 1)
        require(
            0 < len(raw) <= MAX
            and (
                not source.headers.get("Content-Length")
                or int(source.headers["Content-Length"]) == len(raw)
            ),
            "incomplete_directory",
        )
        return raw


@dataclass(frozen=True)
class Pair:
    day: str
    received: int
    listed: bytes
    other: bytes
    securities: dict
    stats: dict

    @cached_property
    def version(self):
        return fingerprint([sha256(b).hexdigest() for b in (self.listed, self.other)])


def fetch(fetch_file: Callable[[str], bytes] = download, *, clock=time.time_ns):
    bodies = [fetch_file(name) for name in FILES]
    received = time_ns(clock())
    local = at_zone(received, ZONE)
    with TemporaryDirectory() as tmp:
        paths = []
        for name, raw in zip(FILES, bodies, strict=True):
            require(
                type(raw) is bytes and 0 < len(raw) <= MAX and b"\x00" not in raw,
                "incomplete_directory",
            )
            path = Path(tmp) / name
            path.touch(mode=0o600)
            path.write_bytes(raw)
            paths.append(path)
        records, _, stats = roster(None, *paths)
        require(not stats.get("duplicates"), "duplicate_security")
        day = date.fromisoformat(str(stats["directory_day"]))
        require(0 <= (local.date() - day).days <= 4, "stale_directory")
        securities = {}
        for i, path in enumerate(paths):
            with table(path, "|") as rows:
                for row in rows:
                    symbol = row["ACT Symbol" if i else "Symbol"].strip()
                    if symbol.startswith("File Creation Time"):
                        text = symbol.split(":", 1)[1].replace(":", "").replace(" ", "")
                        generated = datetime.strptime(text, "%m%d%Y%H%M").replace(
                            tzinfo=ZoneInfo(ZONE)
                        )
                        require(generated <= local, "future_directory")
                    elif symbol in records and row["Test Issue"] == "N":
                        item = records[symbol]
                        issuer = row["Security Name"].strip()
                        require(
                            issuer
                            and issuer.isprintable()
                            and len(issuer) <= 512
                            and symbol not in securities,
                            "invalid_issuer",
                        )
                        status = row.get("Financial Status", "N")
                        require(status in set("NDEQGHJK"), "invalid_status")
                        securities[symbol] = {
                            "issuer": issuer,
                            "venue": item.venue,
                            "asset": item.asset,
                            "financial_status": status,
                        }
        require(len(securities) == len(records), "incomplete_directory")
        return Pair(str(day), received, bodies[0], bodies[1], securities, stats)


@dataclass(frozen=True, kw_only=True)
class Fact:
    """Normalized signed-input boundary. The directory itself contains no IPO date."""

    identity: str
    symbol: str
    issuer: str
    venue: str
    asset: str
    effective: str
    action: str
    available: int
    evidence: str
    source: str
    old_symbol: str = ""
    trading: str = "active"

    def validate(self, pair: Pair):
        listing(self.symbol, self.venue, self.asset)
        require(
            TOKEN.fullmatch(self.identity)
            and TOKEN.fullmatch(self.evidence)
            and self.issuer
            and self.issuer.isprintable()
            and self.action
            in {"list", "rename", "delist", "resume", "suspend", "correction"}
            and self.source in PERMITTED
            and time_ns(self.available) <= pair.received
            and date.fromisoformat(self.effective).isoformat()
            == self.effective
            <= pair.day,
            "unverified_event",
        )
        require(
            self.trading
            == (
                "halted"
                if self.action == "suspend"
                else "inactive"
                if self.action == "delist"
                else "active"
            ),
            "trading_state",
        )
        if self.action == "delist":
            require(
                self.symbol not in pair.securities
                or pair.securities[self.symbol]["issuer"] != self.issuer,
                "delist_conflict",
            )
        else:
            item = pair.securities.get(self.symbol)
            require(
                item
                and all(
                    item[key] == getattr(self, key)
                    for key in ("venue", "asset", "issuer")
                ),
                "directory_conflict",
            )
        if self.action == "rename":
            listing(self.old_symbol, self.venue, self.asset)
            require(
                self.old_symbol != self.symbol
                and self.old_symbol not in pair.securities,
                "rename_conflict",
            )
        else:
            require(not self.old_symbol, "unexpected_alias")


def _visible(db, now: int):
    versions = db.execute(
        """SELECT data FROM (
       SELECT data,row_number() OVER (PARTITION BY symbol,since ORDER BY known DESC,id DESC) AS n
       FROM listing_revisions WHERE known<=?) WHERE n=1""",
        (time_ns(now),),
    )
    return [json.loads(r[0]) for r in versions]


def _append(db, record):
    version = fingerprint(record)
    row = {**record, "version": version}
    db.execute(
        "INSERT INTO listing_revisions VALUES(?,?,?,?,?)",
        (version, row["symbol"], row["since"], row["available_ns"], canonical(row)),
    )
    return row


def _apply(db, pair: Pair, f: Fact, current: dict, identities: set):
    f.validate(pair)
    start = f.effective
    at = pair.received
    data = asdict(f)
    common = dict(
        available_ns=at,
        source=f.source,
        source_available=f.available,
        directory=pair.version,
        evidence=f.evidence,
        action=f.action,
    )
    changes = []
    if f.action != "list":
        previous = current.get(f.old_symbol or f.symbol)
        if previous is None:
            raise Unverified("unresolved_predecessor")
        require(
            previous
            and (previous["identity"], previous["asset"]) == (f.identity, f.asset)
            and previous["since"] <= start,
            "unresolved_predecessor",
        )
        if f.action == "delist":
            require(
                (previous["issuer"], previous["venue"]) == (f.issuer, f.venue),
                "delist_identity",
            )
        if f.action == "correction":
            require(previous["since"] == start, "correction_period")
        else:
            require(previous["since"] < start, "overlapping_event")
            end = str(date.fromisoformat(start) - timedelta(days=1))
            changes.append({**previous, **common, "until": end})
            if f.action == "suspend":
                require(previous["trading"] == "active", "state_conflict")
            if f.action == "resume":
                require(previous["trading"] == "halted", "state_conflict")
        del current[previous["symbol"]]
        identities.discard(f.identity)
    if f.action != "delist":
        require(
            f.symbol not in current and f.identity not in identities,
            "identity_reuse",
        )
        past = db.execute(
            "SELECT data FROM listing_revisions WHERE symbol=? AND since>=? LIMIT 1",
            (f.symbol, start),
        ).fetchone()
        require(not past or f.action == "correction", "overlapping_event")
        if f.action == "list":
            prior = db.execute(
                """SELECT data FROM listing_revisions WHERE symbol=? AND since<?
                ORDER BY since DESC,known DESC LIMIT 1""",
                (f.symbol, start),
            ).fetchone()
            if prior:
                row = json.loads(prior[0])
                require(
                    row["until"]
                    and row["until"] < start
                    and row["identity"] != f.identity,
                    "overlapping_event",
                )
        fields = ("symbol", "identity", "issuer", "asset", "venue", "trading")
        opened = {**{k: data[k] for k in fields}, **common, "since": start, "until": ""}
        current[f.symbol] = opened
        identities.add(f.identity)
        changes.append(opened)
    result = []
    for row in changes:
        row.pop("version", None)
        result.append(_append(db, row))
    return result


class ListingBook:
    def __init__(self, path: Path):
        require(not path.is_symlink(), "invalid_directory_path")
        self.path = path
        if not path.exists():
            path.touch(mode=0o600)
        with closing(self.connect()) as db:
            db.executescript("""
              CREATE TABLE IF NOT EXISTS directory_pair(
                version TEXT PRIMARY KEY,day TEXT,known INTEGER,listed BLOB,other BLOB,stats BLOB);
              CREATE TABLE IF NOT EXISTS listing_revisions(
                id TEXT PRIMARY KEY,symbol TEXT,since TEXT,known INTEGER,data BLOB,UNIQUE(symbol,since,known));
              CREATE INDEX IF NOT EXISTS listing_visible ON listing_revisions(symbol,since,known);
              CREATE TABLE IF NOT EXISTS listing_events(
                id TEXT PRIMARY KEY,known INTEGER,body BLOB);
              CREATE TABLE IF NOT EXISTS listing_issues(
                id TEXT PRIMARY KEY,reason TEXT,known INTEGER);
              CREATE TABLE IF NOT EXISTS listing_commits(
                generation TEXT PRIMARY KEY,known INTEGER,body BLOB);
              CREATE TABLE IF NOT EXISTS public_reviews(
                id TEXT PRIMARY KEY,created INTEGER,attempts INTEGER,retry INTEGER,status TEXT,verified TEXT);
            """)

    def connect(self):
        return sqlite3.connect(self.path, timeout=5, isolation_level="IMMEDIATE")

    def members(self, day: str, at: int):
        date.fromisoformat(day)
        with closing(self.connect()) as db:
            return sorted(
                [
                    r
                    for r in _visible(db, at)
                    if r["trading"] == "active"
                    and r["since"] <= day
                    and (not r["until"] or day <= r["until"])
                ],
                key=lambda r: r["symbol"],
            )

    def commit(self, pair: Pair, facts: list[Fact], *, min_rows: int = 1000):
        require(
            len(pair.securities) >= min_rows and len(facts) <= 100000, "short_directory"
        )
        revision = fingerprint(
            [pair.version, sorted(fingerprint(asdict(f)) for f in facts)]
        )
        with closing(self.connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            old = db.execute(
                "SELECT body FROM listing_commits WHERE generation=?", (revision,)
            ).fetchone()
            latest = db.execute(
                "SELECT generation,known FROM listing_commits ORDER BY known DESC,rowid DESC LIMIT 1"
            ).fetchone()
            if old:
                require(latest and latest[0] == revision, "stale_directory")
                return json.loads(old[0])
            require(not latest or latest[1] < pair.received, "stale_directory")
            last = db.execute(
                "SELECT day,known,stats FROM directory_pair ORDER BY known DESC LIMIT 1"
            ).fetchone()
            if last:
                count = json.loads(last[2])["count"]
                require(
                    last[0] <= pair.day
                    and last[1] <= pair.received
                    and abs(len(pair.securities) - count) * 100 <= max(200, count * 10),
                    "abnormal_directory",
                )
            db.execute(
                "INSERT OR IGNORE INTO directory_pair VALUES(?,?,?,?,?,?)",
                (
                    pair.version,
                    pair.day,
                    pair.received,
                    pair.listed,
                    pair.other,
                    canonical({**pair.stats, "count": len(pair.securities)}),
                ),
            )
            active = {
                r["symbol"]: r for r in _visible(db, pair.received) if not r["until"]
            }
            identities = {row["identity"] for row in active.values()}
            changes = []
            failures = {}
            for fact in sorted(
                facts,
                key=lambda f: (
                    f.effective,
                    f.action != "delist",
                    f.available,
                    f.identity,
                ),
            ):
                event = fingerprint(asdict(fact))
                if db.execute(
                    "SELECT 1 FROM listing_events WHERE id=?", (event,)
                ).fetchone():
                    continue
                db.execute("SAVEPOINT fact")
                try:
                    applied = _apply(db, pair, fact, active, identities)
                    db.execute(
                        "INSERT INTO listing_events VALUES(?,?,?)",
                        (event, pair.received, canonical(asdict(fact))),
                    )
                    changes.extend(applied)
                except (ValueError, TypeError, sqlite3.IntegrityError) as exc:
                    db.execute("ROLLBACK TO fact")
                    active = {
                        r["symbol"]: r
                        for r in _visible(db, pair.received)
                        if not r["until"]
                    }
                    identities = {row["identity"] for row in active.values()}
                    code = str(exc) if isinstance(exc, Unverified) else "invalid_event"
                    failures[event] = code
                    db.execute(
                        "INSERT OR REPLACE INTO listing_issues VALUES(?,?,?)",
                        (event, code, pair.received),
                    )
                finally:
                    db.execute("RELEASE fact")
            result = dict(
                generation=revision,
                version=pair.version,
                known=pair.received,
                changes=changes,
                failures=failures,
                unresolved=len(set(pair.securities) - set(active)),
                missing=len(set(active) - set(pair.securities)),
            )
            db.execute(
                "INSERT INTO listing_commits VALUES(?,?,?)",
                (revision, pair.received, canonical(result)),
            )
            return result

    def export(self, at: int):
        """Every visible revision, with last-known intervals resolved by the existing reader."""
        with closing(self.connect()) as db:
            rows = [
                json.loads(raw)
                for (raw,) in db.execute(
                    "SELECT data FROM listing_revisions WHERE known<=? ORDER BY symbol,since,known",
                    (time_ns(at),),
                )
            ]
        index = []
        data = [HEADER]
        for row in rows:
            index.append(row)
            if row["trading"] != "active":
                continue
            data.append(
                ",".join(str(row[k]) for k in HEADER.split(",") if k != "version")
                + ","
                + row["version"]
            )
        return ("\n".join(data) + "\n").encode(), canonical(index)

    def review(
        self,
        pair: Pair,
        symbol: str,
        reason: str,
        evidence_version: str,
        *,
        candidate: Callable,
        verify: Callable,
        now: int,
        limit: int = 3,
    ):
        """Only facts independently reconstructed from an approved source can be applied."""
        require(
            reason in EXCEPTIONS
            and symbol in pair.securities
            and evidence_version
            and pair.received <= time_ns(now)
            and 0 < limit <= 10,
            "not_public_exception",
        )
        row = pair.securities[symbol]
        public = dict(
            symbol=symbol, issuer=row["issuer"], market=row["venue"], day=pair.day
        )
        key = fingerprint([public, reason, evidence_version])
        with closing(self.connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            old = db.execute(
                "SELECT attempts,retry,verified FROM public_reviews WHERE id=?", (key,)
            ).fetchone()
            if old and old[2]:
                return Fact(**json.loads(old[2]))
            if old and now < old[1]:
                return None
            if (
                db.execute(
                    "SELECT coalesce(sum(attempts),0) FROM public_reviews WHERE created>=?",
                    (now - 86400 * 10**9,),
                ).fetchone()[0]
                >= limit
            ):
                return None
            attempt = 1 if not old else old[0] + 1
            retry = now + min(86400, 300 * 2 ** min(attempt, 9)) * 10**9
            db.execute(
                "INSERT OR REPLACE INTO public_reviews VALUES(?,?,?,?,?,NULL)",
                (key, now, attempt, retry, "pending"),
            )
        fact = None
        try:
            hint = candidate(public)
            keys = {
                "event",
                "old_symbol",
                "new_symbol",
                "market",
                "public_id",
                "effective",
                "url",
                "uncertain",
            }
            require(
                isinstance(hint, dict)
                and set(hint) == keys
                and hint["uncertain"] == []
                and hint["market"] == row["venue"]
                and hint["new_symbol"] == symbol
                and hint["event"] in ("list", "rename", "correction")
                and re.fullmatch(
                    r"https://(?:www\.sec\.gov/Archives/edgar/|www\.nasdaqtrader\.com/(?:TraderNews|dynamic)/)[a-zA-Z0-9_./-]{1,220}",
                    hint["url"],
                )
                and ".." not in hint["url"],
                "unverified_candidate",
            )
            # Never dereference the model-supplied URL. The independent reader
            # selects a pre-authorized notice by public symbol and filing date.
            url, verified = verify(public)
            verified.validate(pair)
            require(
                verified.source in ("nasdaq.notice", "sec.filing")
                and url == hint["url"]
                and (
                    verified.action,
                    verified.old_symbol,
                    verified.symbol,
                    verified.identity,
                    verified.effective,
                    verified.venue,
                )
                == tuple(
                    hint[k]
                    for k in (
                        "event",
                        "old_symbol",
                        "new_symbol",
                        "public_id",
                        "effective",
                        "market",
                    )
                ),
                "not_confirmed",
            )
            fact = verified
        except (KeyError, TypeError, ValueError, OSError, RuntimeError, AttributeError):
            pass
        with closing(self.connect()) as db, db:
            db.execute(
                "UPDATE public_reviews SET status=?,verified=? WHERE id=? AND attempts=?",
                (
                    "verified" if fact else "waiting",
                    canonical(asdict(fact)) if fact else None,
                    key,
                    attempt,
                ),
            )
        return fact
