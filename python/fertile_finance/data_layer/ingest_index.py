"""Small authenticated, append-only coverage records on the existing two replicas.

The directory contains only explicitly licensed market metadata. No SQLite file,
executable statement, account or local pathname crosses the storage boundary.
The ordinary History cache remains responsible for the actual data partitions.
"""

from contextlib import closing
from hashlib import sha256
import hmac
import os
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import zlib

from .history_archive import History, _locked
from .history_partitions import canonical, document
from .history_storage import digest, external

MAX_INDEX = 16 * 1024**2


def key(value):
    return sha256(canonical(value)).hexdigest()


class Index:
    """One writer per licensed data set. Readers can reconstruct a lost index."""

    def __init__(self, history: History, alias: str, kind: str):
        series = history.series[alias]
        if (
            series.channel != "ingest.rows"
            or (series.source, series.product)
            != (
                ("ibkr", "underlying")
                if kind == "minutes"
                else ("thetadata", "options")
            )
            or kind not in ("minutes", "study", "tape", "snapshots")
        ):
            raise ValueError("unexpected coverage series")
        self.history = history
        self.alias = alias
        self.series = series
        self.kind = kind
        self.identity = key(["ingest-index.v1", series.identity, kind])
        self.path = external(history.root / (self.identity + ".sqlite"))
        self.path.touch(mode=0o600, exist_ok=True)
        info = self.path.lstat()
        if info.st_nlink != 1 or info.st_uid != os.getuid() or info.st_mode & 0o077:
            raise ValueError("unsafe coverage index")
        with self.connect() as db, db:
            db.execute("""CREATE TABLE IF NOT EXISTS position(
                id INTEGER PRIMARY KEY CHECK(id=1), sequence INTEGER, digest TEXT, owner BLOB)""")
            db.execute("""CREATE TABLE IF NOT EXISTS coverage(
                day TEXT, symbol TEXT, data BLOB, PRIMARY KEY(day,symbol)) WITHOUT ROWID""")

    def connect(self):
        return closing(sqlite3.connect(self.path, timeout=10))

    def position(self):
        with self.connect() as db:
            row = db.execute(
                "SELECT sequence,digest,owner FROM position WHERE id=1"
            ).fetchone()
        return (row[0], row[1], document(row[2])) if row else (0, None, {})

    def find(self, day, symbol):
        with self.connect() as db:
            row = db.execute(
                "SELECT data FROM coverage WHERE day=? AND symbol=?", (str(day), symbol)
            ).fetchone()
        return document(row[0]) if row else None

    def records(self):
        with self.connect() as db:
            for (raw,) in db.execute("SELECT data FROM coverage ORDER BY day,symbol"):
                yield document(raw)

    def sign(self, batch):
        raw = canonical(batch)
        if len(raw) > MAX_INDEX:
            raise ValueError("coverage update too large")
        body = zlib.compress(raw)
        return hmac.digest(self.history.secret, body, "sha256") + body

    def decode(self, raw, n, prior):
        body = raw[32:]
        if not hmac.compare_digest(
            raw[:32], hmac.digest(self.history.secret, body, "sha256")
        ):
            raise ValueError("unauthenticated coverage")
        stream = zlib.decompressobj()
        data = stream.decompress(body, MAX_INDEX + 1)
        if len(data) > MAX_INDEX or not stream.eof or stream.unused_data:
            raise ValueError("invalid coverage record")
        batch = document(data)
        if (batch["identity"], batch["sequence"], batch["previous"]) != (
            self.identity,
            n,
            prior,
        ):
            raise ValueError("wrong coverage chain")
        return batch

    def sync(self, *, owner=None, changes=None, repair=False):
        """Publish changes only after replaying every witnessed predecessor.

        If interrupted between the two index writes, the next production pass
        completes the same signed bytes before appending anything else.
        """
        with (
            _locked(self.path.with_suffix(".lock")),
            TemporaryDirectory(dir=self.history.root) as temp,
        ):
            n, prior, current = self.position()
            path = Path(temp) / "coverage"
            copies = self.history.volumes
            if n:
                last = key([self.identity, n]) + ".json"
                if any(replica.checksum(last) != prior for replica in copies):
                    raise ValueError("missing or changed coverage predecessor")
            batch: dict
            while True:
                name = key([self.identity, n + 1]) + ".json"
                present = [v for v in copies if v.exists(name)]
                if present:
                    present[0].fetch(name, path, MAX_INDEX + 65536)
                    raw = path.read_bytes()
                    batch = self.decode(raw, n + 1, prior)
                    if len(present) != len(copies) and not repair:
                        raise ValueError("incomplete coverage replicas")
                elif owner is not None:
                    changes = [
                        row
                        for row in changes or []
                        if row != self.find(row["day"], row["symbol"])
                    ]
                    if not changes and current == owner:
                        break
                    batch = dict(
                        identity=self.identity,
                        sequence=n + 1,
                        previous=prior,
                        owner=owner if owner != current else None,
                        changes=changes,
                    )
                    raw = self.sign(batch)
                    path.write_bytes(raw)
                else:
                    break
                expected = digest(path)
                for replica in copies:
                    if replica not in present:
                        replica.put(name, path)
                    if replica.checksum(name) != expected:
                        raise ValueError("conflicting coverage replicas")
                current = batch["owner"] or current
                with self.connect() as db, db:
                    db.executemany(
                        "INSERT OR REPLACE INTO coverage VALUES(?,?,?)",
                        (
                            (row["day"], row["symbol"], canonical(row))
                            for row in batch["changes"]
                        ),
                    )
                    db.execute(
                        "INSERT OR REPLACE INTO position VALUES(1,?,?,?)",
                        (n + 1, expected, canonical(current)),
                    )
                n, prior = n + 1, expected
                if not present:
                    break
            return n
