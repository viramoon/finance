"""Append-only contract terms and corporate identity. One SQLite transaction per batch."""

from collections.abc import Iterable
from contextlib import closing
from itertools import batched
from pathlib import Path
import sqlite3

from ..core.contract_spec import ContractSpec, Unverified, canonical, require, time_ns


class ContractCatalog:
    def __init__(self, path: Path):
        self.path = path
        require(not path.is_symlink(), "invalid_catalog")
        if not path.exists():
            path.touch(mode=0o600, exist_ok=True)
        require(
            path.absolute() == path.resolve()
            and path.is_file()
            and path.stat().st_nlink == 1
            and not path.stat().st_mode & 0o077,
            "invalid_catalog",
        )
        with closing(self.connect()) as db:
            db.executescript("""
                CREATE TABLE IF NOT EXISTS contract_specs(
                    version TEXT PRIMARY KEY, identity TEXT NOT NULL, asset TEXT NOT NULL,
                    source TEXT NOT NULL, source_id TEXT NOT NULL, underlying TEXT NOT NULL,
                    effective INTEGER NOT NULL, until_ns INTEGER NOT NULL,
                    available INTEGER NOT NULL, revision INTEGER NOT NULL, body BLOB NOT NULL,
                    UNIQUE(identity,effective,revision));
                CREATE INDEX IF NOT EXISTS contract_change ON contract_specs(asset,source,available);
                CREATE INDEX IF NOT EXISTS contract_versions ON contract_specs(identity,available);
                CREATE TABLE IF NOT EXISTS contract_names(
                    name TEXT NOT NULL, version TEXT NOT NULL REFERENCES contract_specs(version),
                    PRIMARY KEY(name,version)) WITHOUT ROWID;
                CREATE TABLE IF NOT EXISTS contract_quarantine(
                    source TEXT, evidence_id TEXT, observed_ns INTEGER, reason TEXT, body BLOB,
                    PRIMARY KEY(source,evidence_id,observed_ns)) WITHOUT ROWID;
            """)

    def connect(self):
        db = sqlite3.connect(self.path, timeout=10, isolation_level="IMMEDIATE")
        db.execute("PRAGMA foreign_keys=ON")
        return db

    def append(self, specs: Iterable[ContractSpec]) -> int:
        added = 0
        with closing(self.connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            for spec in specs:
                version = spec.version
                body = canonical(spec.as_record())
                old = db.execute(
                    "SELECT asset, source, source_id, underlying FROM contract_specs WHERE identity=? LIMIT 1",
                    (spec.contract_id,),
                ).fetchone()
                identity = (spec.asset, spec.source, spec.source_id, spec.underlying_id)
                require(old is None or old == identity, "identity_changed")
                try:
                    n = db.execute(
                        """INSERT INTO contract_specs VALUES(?,?,?,?,?,?,?,?,?,?,?)
                      ON CONFLICT(version) DO NOTHING""",
                        (
                            version,
                            spec.contract_id,
                            *identity,
                            spec.valid_from,
                            spec.valid_until,
                            spec.available_ns,
                            spec.revision_ns,
                            body,
                        ),
                    ).rowcount
                except sqlite3.IntegrityError as exc:
                    raise Unverified("conflicting_revision") from exc
                if not n:
                    continue
                db.executemany(
                    "INSERT INTO contract_names VALUES(?,?)",
                    (
                        (name, version)
                        for name in {
                            spec.name,
                            spec.original,
                            spec.root,
                            spec.source_id,
                            *spec.aliases,
                        }
                    ),
                )
                added += 1
        return added

    def quarantine(
        self, source: str, evidence_id: str, observed: int, reason: str, payload: dict
    ):
        with closing(self.connect()) as db, db:
            db.execute(
                "INSERT OR IGNORE INTO contract_quarantine VALUES(?,?,?,?,?)",
                (source, evidence_id, time_ns(observed), reason, canonical(payload)),
            )

    @staticmethod
    def _checked(row):
        spec = ContractSpec.decode(row[1])
        require(spec.version == row[0], "catalog_digest")
        return spec

    def version(self, version: str) -> ContractSpec:
        with closing(self.connect()) as db:
            row = db.execute(
                "SELECT version,body FROM contract_specs WHERE version=?", (version,)
            ).fetchone()
            require(row, "missing_spec")
            return self._checked(row)

    def versions(self, versions: Iterable[str]) -> dict[str, ContractSpec]:
        """Fetch exact immutable versions, releasing each read lock before decoding."""
        wanted = set(versions)
        if not wanted:
            return {}
        specs = {}
        with closing(self.connect()) as db:
            for batch in batched(wanted, 128):
                placeholders = ",".join("?" for _ in batch)
                rows = db.execute(
                    f"SELECT version,body FROM contract_specs WHERE version IN ({placeholders})",
                    batch,
                ).fetchall()
                require(len(rows) == len(batch), "missing_spec")
                for row in rows:
                    specs[row[0]] = self._checked(row)
        return specs

    def find(
        self,
        at: int,
        *,
        known_at: int | None = None,
        name: str | None = None,
        asset: str | None = None,
        source: str | None = None,
        venue: str | None = None,
        contract_id: str | None = None,
        underlying_id: str | None = None,
        source_id: str | None = None,
    ) -> list[ContractSpec]:
        """Rank *before* filtering names and end times so retired aliases cannot resurface."""
        cutoff = time_ns(at if known_at is None else known_at)
        filters = ["effective<=?", "available<=?"]
        args: list[object] = [time_ns(at), cutoff]
        for key, value in (
            ("asset", asset),
            ("source", source),
            ("identity", contract_id),
            ("underlying", underlying_id),
            ("source_id", source_id),
        ):
            if value is not None:
                filters.append(key + "=?")
                args.append(value)
        if name is not None:
            filters.append(
                "identity IN (SELECT identity FROM contract_specs JOIN contract_names USING(version) WHERE name=?)"
            )
            args.append(name)
        sql = (
            """WITH visible AS (
                  SELECT *, row_number() OVER (PARTITION BY identity ORDER BY effective DESC,revision DESC) AS rank
                  FROM contract_specs WHERE """
            + " AND ".join(filters)
            + """
                ) SELECT version,body FROM visible WHERE rank=1 AND until_ns>?"""
        )
        args.append(at)
        if name is not None:
            sql += " AND version IN (SELECT version FROM contract_names WHERE name=?)"
            args.append(name)
        with closing(self.connect()) as db:
            matches = [
                self._checked(row)
                for row in db.execute(sql + " ORDER BY identity", args)
            ]
        return [s for s in matches if venue is None or s.venue == venue]

    def unique(self, at: int, **filters) -> ContractSpec:
        matches = self.find(at, **filters)
        require(matches, "missing_spec")
        require(len(matches) == 1, "ambiguous_contract")
        return matches[0]

    def timeline(self, name: str, asset: str, source: str):
        """Fetch the complete bounded set once per history slice. Include retired aliases."""
        with closing(self.connect()) as db:
            rows = db.execute(
                """SELECT version, body FROM contract_specs
                WHERE source=? AND asset=? AND identity IN
                (SELECT identity FROM contract_names JOIN contract_specs USING(version) WHERE name=?)
                ORDER BY effective DESC,revision DESC LIMIT 1025""",
                (source, asset, name),
            ).fetchall()
        require(len(rows) <= 1024, "too_many_revisions")
        return tuple(self._checked(row) for row in rows)

    def generation(self, asset: str, source: str, through: int):
        """Append cursor including only revisions possibly visible on the requested day."""
        with closing(self.connect()) as db:
            return db.execute(
                """SELECT COALESCE(MAX(rowid),0) FROM contract_specs
                WHERE asset=? AND source=? AND available<=? AND effective<=?""",
                (asset, source, time_ns(through), through),
            ).fetchone()[0]

    def option_multiplier(
        self, name: str, at: int, *, known_at: int | None = None
    ) -> int | None:
        try:
            return self.unique(
                at, known_at=known_at, name=name, asset="option", source="thetadata"
            ).option_point(name, at, known_at=known_at)
        except Unverified:
            return None
