"""A separate authority freezes and records exposure across plan versions."""

from datetime import date
from pathlib import Path
import sqlite3

from ...core.research_plan import check_digest, digest, encode
from ...core.study_evidence import EvidencePlan, timestamp, utc_day
from .exchange import Exchange, Conflict, Release, access, check_grant, put


def disclosure(ex: Exchange, m: Release, selection: str, grant: Path | None) -> dict:
    cohort = check_grant(ex, m.request, grant, "holdout")
    p = m.plan
    return {
        "release": m.key,
        "selection": check_digest(selection),
        "cohort": digest(
            encode(
                [
                    "parquet" if p.source == "projection" else p.source,
                    cohort or p.source_sha256,
                ]
            )
        ),
        "partition": p.holdout,
        "after": p.validation_end,
        "through": utc_day(timestamp(p.scope.as_of_ns))
        if isinstance(p, EvidencePlan)
        else p.holdout_end,
    }


def _conflicts(proposed: dict, prior: dict) -> bool:
    if set(prior) != set(proposed):
        raise Conflict("Ambiguous holdout disclosure")
    for key in ("release", "selection", "cohort", "partition"):
        check_digest(prior[key])
    low, high = prior["after"], prior["through"]
    if (
        date.fromisoformat(low).isoformat() != low
        or date.fromisoformat(high).isoformat() != high
        or low >= high
    ):
        raise Conflict("Invalid holdout interval")
    return proposed != prior and (
        proposed["partition"] == prior["partition"]
        or (
            proposed["cohort"] == prior["cohort"]
            and proposed["after"] < high
            and low < proposed["through"]
        )
    )


def exposure(
    ex: Exchange,
    m: Release,
    selection: str,
    grant: Path | None,
    *,
    reserve: sqlite3.Connection | None = None,
) -> None:
    """Reserve on one authorized local ledger. Drive is a witness, never a mutex."""
    record = disclosure(ex, m, selection, grant)
    raw = encode(record)
    key = digest(raw)

    def witnessed() -> bool:
        records = ex.records(ex.outputs, "v2-open-")
        if any(_conflicts(record, prior) for prior in records.values()):
            raise Conflict("An overlapping window was already opened")
        return records.get(key) == record

    with access(
        ex.outputs,
        lambda: check_grant(ex, m.request, grant, "holdout"),
        m.request.expires_at,
    ):
        if reserve is not None:
            witnessed()
            with reserve:
                reserve.execute("BEGIN IMMEDIATE")
                reserve.execute(
                    """INSERT OR IGNORE INTO reveals
                    (key,cohort,partition,after,through) VALUES(?,?,?,?,?)""",
                    (
                        key,
                        record["cohort"],
                        record["partition"],
                        record["after"],
                        record["through"],
                    ),
                )
                if reserve.execute(
                    """SELECT 1 FROM reveals WHERE key!=? AND
                        (partition=? OR (cohort=? AND after<? AND through>?)) LIMIT 1""",
                    (
                        key,
                        record["partition"],
                        record["cohort"],
                        record["through"],
                        record["after"],
                    ),
                ).fetchone():
                    raise Conflict("Prior local disclosure")
            put(ex.outputs, "v2-open-" + key + ".json", raw)
        if not witnessed():
            raise Conflict("Unconfirmed holdout disclosure")
