"""Bounded exact-row Parquet partitions and a disposable point-in-time index."""

from collections.abc import Callable, Iterator
from contextlib import closing, contextmanager
import hashlib
import os
from pathlib import Path
import shutil
import sqlite3

import pyarrow as pa
import pyarrow.parquet as pq

from ..core.macro_event import FutureFiscalPeriod, check_event, lane, nanos, row_digest
from .history_storage import digest
from .macro_seed import MAX_LINE, MAX_LOCATIONS, MIB, SeedError, audit_seed, document

RAW_LIMIT = 8 * MIB
ROW_LIMIT = 16_384
PART_LIMIT = 16 * MIB
SCHEMA = pa.schema(
    [
        ("available_ns", pa.int64()),
        ("row_sha256", pa.binary(32)),
        ("frame", pa.binary()),
        ("quarantined", pa.bool_()),
    ]
)


def check_space(folder: Path, budget: int):
    usage = shutil.disk_usage(folder)
    if (
        sum(p.stat().st_size for p in folder.iterdir() if p.is_file()) > budget
        or usage.free < PART_LIMIT
        or usage.used * 100 >= 95 * usage.total
    ):
        raise ValueError("macro staging budget or disk limit reached")


@contextmanager
def projection(folder: Path, budget: int, previous: Path | None = None):
    path = folder / "projection.sqlite"
    check_space(folder, budget)
    path.touch(mode=0o600, exist_ok=False)
    if previous is not None:
        size = previous.stat().st_size
        if size > budget or shutil.disk_usage(folder).free < size + PART_LIMIT:
            raise ValueError("insufficient projection space")
        shutil.copyfile(previous, path)
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("PRAGMA temp_store=MEMORY")
        page_size = db.execute("PRAGMA page_size").fetchone()[0]
        db.execute(f"PRAGMA max_page_count={max(1, budget // page_size)}")
        db.executescript("""
            CREATE TABLE IF NOT EXISTS quarantine_receipts(
                digest BLOB PRIMARY KEY) WITHOUT ROWID;
            CREATE TABLE IF NOT EXISTS events(
                series TEXT NOT NULL, measure TEXT NOT NULL, period TEXT NOT NULL,
                lane TEXT NOT NULL, available INTEGER NOT NULL, recorded INTEGER NOT NULL,
                release_id TEXT NOT NULL, batch INTEGER NOT NULL, digest BLOB NOT NULL,
                frame BLOB NOT NULL, UNIQUE(series,measure,period,lane,available));
            CREATE INDEX IF NOT EXISTS by_time ON events(available,series,measure,period,lane);
            CREATE INDEX IF NOT EXISTS by_release ON events(release_id,available);
            CREATE UNIQUE INDEX IF NOT EXISTS by_news ON events(series,available) WHERE lane='news';
            """)
        yield db
    check_space(folder, budget)
    with path.open("rb") as stream:
        os.fsync(stream.fileno())


def _index(
    db: sqlite3.Connection,
    event: dict,
    raw: bytes,
    batch: int,
    recorded: int,
    allow_body: bool,
    excluded: bool,
) -> tuple[bytes, int]:
    if "body" in event["details"] and not allow_body:
        raise ValueError("no grant for news bodies")
    checksum = bytes.fromhex(row_digest(event))
    if excluded:
        # Only the canonical receipt belongs here. No quarantined fields,
        # values or payloads enter the event index used for research.
        added = db.execute(
            "INSERT INTO quarantine_receipts VALUES(?) ON CONFLICT DO NOTHING",
            (checksum,),
        ).rowcount
        return checksum, added
    details = event["details"]
    if details.get("review_schema") == "macro-evidence.v1":
        # Idempotence is per reviewed snapshot, even if a resubmission changes its clock.
        for prior, frame in db.execute(
            "SELECT digest, frame FROM events WHERE series=? AND measure=? AND period=?",
            (event["series"], event["measure"], event["period"]),
        ):
            old = document(frame)["details"]
            if (
                old.get("review_schema") == "macro-evidence.v1"
                and old.get("snapshot_id") == details["snapshot_id"]
                and prior != checksum
            ):
                raise ValueError("conflicting snapshot; quarantine this batch")
    key = (
        event["series"],
        event["measure"],
        event["period"],
        lane(event),
        nanos(event["available_ns"]),
    )
    if key[3] == "calendar":
        # Pre-upgrade indexes stored moves as forecast and other ICS rows as
        # observations. Never duplicate an immutable receipt under its new lane.
        for prior, frame in db.execute(
            """SELECT digest,frame FROM events WHERE series=? AND measure=? AND period=?
               AND available=? AND lane!='calendar'""",
            (*key[:3], key[4]),
        ):
            if lane(document(frame)) == "calendar":
                if prior != checksum:
                    raise ValueError("ambiguous macro vintage; quarantine this batch")
                return checksum, 0
    added = db.execute(
        """INSERT INTO events VALUES(?,?,?,?,?,?,?,?,?,?)
           ON CONFLICT DO NOTHING""",
        (*key, recorded, event["release_id"], batch, checksum, raw),
    ).rowcount
    if not added:
        prior = db.execute(
            """SELECT digest FROM events WHERE series=? AND measure=? AND period=?
               AND lane=? AND available=?""",
            key,
        ).fetchone()
        if prior != (checksum,):
            raise ValueError("ambiguous macro vintage; quarantine this batch")
    return checksum, added


def stage(
    folder: Path,
    budget: int,
    previous: Path | None,
    *,
    source: str,
    archive: Path,
    archive_sha256: str | None,
    authorize: Callable[[], None],
    sequence: int,
    recorded: int,
    allow_body: bool,
) -> dict:
    parts = []
    pending = []
    size = added = quarantine_added = 0
    news_body = False
    with projection(folder, budget, previous) as db:

        def write():
            nonlocal size
            if not pending:
                return
            authorize()
            check_space(folder, budget)
            path = folder / "partition.tmp"
            table = pa.Table.from_arrays(
                [[item[index] for item in pending] for index in range(len(SCHEMA))],
                schema=SCHEMA,
            )
            pq.write_table(
                table,
                path,
                compression="zstd",
                use_dictionary=False,
                write_statistics=False,
            )
            os.chmod(path, 0o600)
            with path.open("rb") as stream:
                os.fsync(stream.fileno())
            checksum = digest(path)
            total = path.stat().st_size
            if total > PART_LIMIT:
                raise ValueError("macro partition too large")
            path.replace(folder / (checksum + ".parquet"))
            clocks = [x[0] for x in pending]
            parts.append(
                {
                    "sha256": checksum,
                    "bytes": total,
                    "rows": len(pending),
                    "first_ns": str(min(clocks)),
                    "last_ns": str(max(clocks)),
                }
            )
            pending.clear()
            size = 0
            db.commit()

        def consume(row: dict, raw: bytes, excluded: bool):
            nonlocal size, added, quarantine_added, news_body
            news_body |= "body" in row["details"]
            if size + len(raw) > RAW_LIMIT or len(pending) >= ROW_LIMIT:
                write()
            checksum, novel = _index(
                db, row, raw, sequence, recorded, allow_body, excluded
            )
            if excluded:
                quarantine_added += novel
            else:
                added += novel
            pending.append((nanos(row["available_ns"]), checksum, raw, excluded))
            size += len(raw)

        report = audit_seed(
            archive,
            source=source,
            archive_sha256=archive_sha256,
            consume=consume,
            authorize=authorize,
        )
        if not report["eligible"]:
            raise SeedError("no_eligible_events")
        write()
    return {
        "stream": report["streams"][source],
        "edition": report["edition"],
        "archive_sha256": report["archive_sha256"],
        "parts": parts,
        "news_body": news_body,
        "added": added,
        "quarantine_added": quarantine_added,
    }


def rebuild(
    folder: Path,
    budget: int,
    batches: list[dict],
    fetch: Callable[[dict, Path], None],
    allow_body: bool,
) -> None:
    """Replay authenticated bytes in commit order so the original admission wins."""
    path = folder / "restore.parquet"
    with projection(folder, budget) as db:
        for batch in batches:
            checksum = hashlib.sha256()
            rows = added = size = quarantined = quarantine_added = 0
            locations = []
            recorded = nanos(batch["recorded_ns"])
            for part in batch["parts"]:
                check_space(folder, budget)
                fetch(part, path)
                check_space(folder, budget)
                if (
                    digest(path) != part["sha256"]
                    or path.stat().st_size != part["bytes"]
                ):
                    raise ValueError("damaged macro partition")
                with pq.ParquetFile(path) as parquet:
                    if (
                        parquet.schema_arrow != SCHEMA
                        or parquet.metadata.num_rows != part["rows"]
                        or not 1 <= part["rows"] <= ROW_LIMIT
                    ):
                        raise ValueError("invalid macro partition schema")
                    for chunk in parquet.iter_batches(
                        batch_size=512, use_threads=False
                    ):
                        for ts, stored, raw, excluded in zip(
                            *[a.to_pylist() for a in chunk.columns], strict=True
                        ):
                            if len(raw) > MAX_LINE or not raw.endswith(b"\n"):
                                raise ValueError("invalid macro frame")
                            event = document(raw)
                            try:
                                check_event(event)
                                invalid = False
                            except FutureFiscalPeriod:
                                invalid = True
                            if invalid is not excluded:
                                raise ValueError("macro quarantine mismatch")
                            quarantined += invalid
                            if invalid and len(locations) < MAX_LOCATIONS:
                                locations.append(rows + 1)
                            actual, new = _index(
                                db,
                                event,
                                raw,
                                batch["sequence"],
                                recorded,
                                allow_body,
                                excluded,
                            )
                            if (
                                ts != nanos(event["available_ns"])
                                or stored != actual
                                or event["source"] != batch["source"]
                            ):
                                raise ValueError("invalid macro derivation")
                            checksum.update(raw)
                            if invalid:
                                quarantine_added += new
                            else:
                                added += new
                            rows += 1
                            size += len(raw)
                path.unlink()
                db.commit()
            spec = batch["stream"]
            if (
                rows != spec["rows"]
                or size != spec["bytes"]
                or added != batch["added"]
                or quarantine_added != batch["quarantine_added"]
                or quarantined != spec["quarantined"]
                or rows - quarantined != spec["eligible"]
                or locations != spec["future_fiscal_period_lines"]
                or (len(locations) < quarantined) != spec["locations_truncated"]
                or checksum.hexdigest() != spec["sha256"]
            ):
                raise ValueError("restored stream differs from approved stream")


def query(
    path: Path,
    sequence: int,
    *,
    cutoff: int,
    visibility: str,
    latest: bool,
    series: str | None,
    measure: str | None,
    period: str | None,
    release_id: str | None,
) -> Iterator[tuple[dict, int, int, str]]:
    if visibility not in {"public", "recorded"} or type(latest) is not bool:
        raise ValueError("explicit visibility and query mode required")
    params: dict[str, object] = {"cutoff": cutoff, "sequence": sequence}
    filters = ["e.available<=:cutoff", "e.batch<=:sequence"]
    if visibility == "recorded":
        filters.append("e.recorded<=:cutoff")
    if latest:
        if release_id is not None:
            raise ValueError("choose observation history or one announcement")
        # Apply the visibility predicate inside the anti-join too. Never filter
        # gaps before selecting the winning revision: omission stops carry.
        filters.append(
            """NOT EXISTS(SELECT 1 FROM events AS f
            WHERE f.series=e.series AND f.measure=e.measure AND f.period=e.period
            AND (CASE WHEN e.measure='schedule' THEN logical_lane(f.frame)=logical_lane(e.frame)
                      ELSE f.lane=e.lane END)
            AND f.available>e.available AND f.available<=:cutoff
            AND f.batch<=:sequence"""
            + (" AND f.recorded<=:cutoff" if visibility == "recorded" else "")
            + ")"
        )
        # News is keyed by its stable event ID (=series). A later correction
        # or withdrawal supersedes the old version even if the period changed.
        filters.append(
            """(e.lane!='news' OR NOT EXISTS(SELECT 1 FROM events AS n
            WHERE n.lane='news' AND n.series=e.series AND n.available>e.available
            AND n.available<=:cutoff AND n.batch<=:sequence"""
            + (" AND n.recorded<=:cutoff" if visibility == "recorded" else "")
            + "))"
        )
    for key, value in (
        ("series", series),
        ("measure", measure),
        ("period", period),
        ("release_id", release_id),
    ):
        if value is not None:
            if not isinstance(value, str) or not value or len(value) > 512:
                raise ValueError("invalid macro filter")
            filters.append(f"e.{key}=:{key}")
            params[key] = value
    sql = (
        """SELECT e.frame,e.recorded,e.batch,e.digest FROM events AS e WHERE """
        + " AND ".join(filters)
        + """
          ORDER BY e.available,e.series,e.measure,e.period,e.lane"""
    )
    with closing(
        sqlite3.connect(path.as_uri() + "?mode=ro&immutable=1", uri=True)
    ) as db:
        db.execute("PRAGMA trusted_schema=OFF")
        db.execute("PRAGMA temp_store=MEMORY")
        # Interpret previous and current calendar indexes without rewriting a
        # signed checkpoint. Reviewed forecasts retain their separate lane.
        db.create_function(
            "logical_lane", 1, lambda frame: lane(document(frame)), deterministic=True
        )
        for raw, recorded, batch, checksum in db.execute(sql, params):
            yield document(raw), recorded, batch, checksum.hex()
