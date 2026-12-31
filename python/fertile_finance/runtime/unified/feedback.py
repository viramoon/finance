"""Private, bounded review summaries. No bars, credentials, arbitrary logs or plans."""

from collections import Counter, defaultdict
import re

from ..lab_files import check, decode, digest, encode, load, locked, store, Refused
from ..strategy_library import _private
from .data import day_ns
from .forms import plain, SHA
from .ledger import _folders, _head, _history

SCHEMA = "research-feedback.v1"
CATEGORIES = ("framework", "data")
NOTE = re.compile(r"data-only/feedback/([0-9a-f]{64})\.json")
IDENT = re.compile(r"[a-zA-Z0-9][a-zA-Z0-9_.-]{0,119}")
STATUSES = ("blocked", "issue", "pending", "clear")
DISPLAY = (*STATUSES, "resumed")
OPTIONAL = ("code", "reproduce", "workaround")
BASE = {"observation", "impact", "follow_up", "status"}
LIMIT = 65536


def validate(note):
    """One immutable audit per study, round and kind, independent of a calculation."""
    check(
        isinstance(note, dict)
        and set(note)
        == {"schema", "study", "round", "kind", "failure_count", "feedback"}
    )
    check(
        note["schema"] == SCHEMA
        and isinstance(note["study"], str)
        and IDENT.fullmatch(note["study"])
        and note["kind"] in ("sdk", "descriptive", "interruption")
        and type(note["round"]) is int
        and 1 <= note["round"] <= 1000000
        and type(note["failure_count"]) is int
        and 0 <= note["failure_count"] <= 1000000
    )
    feedback = note["feedback"]
    check(isinstance(feedback, dict) and set(feedback) == set(CATEGORIES))
    for item in feedback.values():
        check(isinstance(item, dict) and BASE <= set(item) <= BASE.union(OPTIONAL))
        status = item["status"]
        check(
            status in STATUSES
            and (status != "pending" or note["kind"] == "interruption")
        )
        for k in (BASE - {"status"}) | set(OPTIONAL):
            text = plain(item.get(k, ""), limit=4096, empty=True)
            check(
                not re.search(
                    r"(?i)\b(?:bearer\s+|password\s*[:=]|token\s*[:=]|api[_-]?key\s*[:=])|(?:^|\s)/(home|workspace|run|etc|tmp)/",
                    text,
                )
            )
        check(
            not item.get("code") or re.fullmatch("[a-z][a-z0-9_.-]{0,63}", item["code"])
        )
        if status != "pending":
            check(item["observation"].strip())
        if status in ("blocked", "issue"):
            check(item["impact"].strip() and item["follow_up"].strip())
    check(len(encode(note)) <= LIMIT)
    return note


def identity(note):
    return digest([note[k] for k in ("study", "round", "kind")])


def record(root, note, *, outgoing=None):
    """An explicit export sends only reviewed fields, never the research journal."""
    validate(note)
    key = identity(note)
    with locked(root):
        store(root, f"research-feedback/{key}.json", note)
    if outgoing is not None:
        path = f"data-only/feedback/{digest(note)}.json"
        raw = encode(note)
        outgoing.put_bytes(path, raw, immutable=True)
        check(outgoing.get_bytes(path, max_bytes=LIMIT) == raw, "conflict")
    return key


def receive(root, inbox, *, limit=32):
    """Import whitelisted notes only, without modifying any study or control state."""
    check(type(limit) is int and 1 <= limit <= 128)
    counts = dict(imported=0, invalid=0)
    candidates = []
    paths = inbox.list_files("data-only/feedback")
    check(len(paths) == len(set(paths)))
    for name in paths:
        m = NOTE.fullmatch(name)
        if m and not (root / "feedback-import" / (m[1] + ".json")).exists():
            candidates.append((name, m[1]))
    from ..lab_files import optional

    cursor = optional(root / "feedback-cursor.json") or ""
    candidates.sort(key=lambda pair: (pair[1] <= cursor, pair[1]))
    for name, expected in candidates[:limit]:
        with locked(root):
            store(root, "feedback-cursor.json", expected, replace=True)
        try:
            raw = inbox.get_bytes(name, max_bytes=LIMIT)
            note = validate(decode(raw))
            check(digest(note) == expected and encode(note) == raw)
            key = record(root, note)
            with locked(root):
                store(root, f"feedback-import/{expected}.json", key)
            counts["imported"] += 1
        except (Refused, KeyError, TypeError, ValueError, RecursionError):
            counts["invalid"] += 1
    return counts


def transfer(root, plan, outcome):
    """One DataPlan has a single approved route. Do not disclose the instrument."""
    from ...data_layer.market_requirements import requirements

    kind = requirements([plan.requirement])[0].asset.kind
    source = {
        "stock": "databento",
        "etf": "databento",
        "index": "ibkr_reference",
        "future": "ibkr_reference",
    }[kind]
    entry = {
        k: outcome[k] for k in ("request", "state", "code", "required", "verified")
    }
    progress = {k: entry[k] for k in ("required", "verified", "state", "code")}
    if entry["state"] == "pending" and 0 < entry["verified"] < entry["required"]:
        progress["state"] = "partial"
    entry.update(
        expires_at=plan.expires_at,
        frequency=plan.frequency,
        start_date=plan.start_date,
        end_date=plan.end_date,
        instrument_count=1,
        source_coverage=[dict(source=source, **progress)],
    )
    _check_transfer(plan.key, entry)
    with locked(root):
        store(root, f"market-progress/{plan.key}.json", entry, replace=True)


def _files(root, name):
    parent = root / name
    if parent.exists():
        _private(parent, directory=True)
        for path in sorted(parent.glob("*.json")):
            check(SHA.fullmatch(path.stem))
            yield path.stem, load(path, LIMIT)


def _notes(root):
    rows = {}
    for key, note in _files(root, "research-feedback"):
        check(identity(validate(note)) == key)
        rows[key] = {**note, "linked": False}
    for folder in _folders(root):
        for row in _history(folder, _head(folder)):
            note: dict = dict(
                schema=SCHEMA,
                study=folder.name,
                round=row["number"],
                kind="sdk",
                failure_count=row["failure_count"],
                feedback=row["feedback"],
            )
            key = identity(note)
            # Native reviews are authoritative. Imported annotations can add
            # reproduction details only to a matching, reviewed round.
            prior = rows.get(key)
            if (
                prior
                and prior["failure_count"] == note["failure_count"]
                and all(
                    prior["feedback"][k][field] == note["feedback"][k][field]
                    for k in CATEGORIES
                    for field in BASE
                )
            ):
                note["feedback"] = prior["feedback"]
            rows[key] = {**note, "linked": True}
    return rows.values()


def groups(notes):
    """Group repeated reports by category and declared code, or normalized observation."""
    totals = Counter()
    bucket = defaultdict(list)
    notes = list(notes)
    completed = defaultdict(list)
    rounds = set()
    for note in notes:
        key = (note["study"], note["round"])
        rounds.add(key)
        if note["kind"] != "interruption":
            completed[key].append(note)
    totals["rounds"] = len(rounds)
    totals["records"] = len(notes)
    for note in notes:
        totals["failures"] += note["failure_count"]
        final = completed[(note["study"], note["round"])]
        for category, d in note["feedback"].items():
            status = d["status"]
            check(status in STATUSES)
            # A later reviewed result proves that work resumed, not that the
            # underlying issue was fixed. Keep the interruption as evidence.
            if (
                note["kind"] == "interruption"
                and status == "blocked"
                and final
                and all(
                    r["feedback"][category]["status"] in ("clear", "issue")
                    for r in final
                )
            ):
                status = "resumed"
                d = dict(d, status=status)
            totals[status] += 1
            if status == "clear":
                continue
            code = d.get("code", "")
            key = digest(
                [
                    category,
                    code,
                    "" if code else " ".join(d["observation"].casefold().split()),
                ]
            )
            bucket[key].append((category, d, note))
    results = []
    for key, rows in bucket.items():
        rows.sort(
            key=lambda r: (
                DISPLAY.index(r[1]["status"]),
                -r[2]["round"],
                r[2]["study"],
            )
        )
        category, issue, _ = rows[0]
        status = issue["status"]
        priority = (
            1
            if status == "blocked"
            else 2
            if status == "issue" and len(rows) > 1
            else 3
            if status == "issue"
            else 4
        )
        refs = [
            dict(
                kind=r["kind"],
                study=r["study"],
                round=r["round"],
                linked=r.get("linked", False),
            )
            for _, _, r in rows[:12]
        ]
        results.append(
            dict(
                id=key,
                category=category,
                status=status,
                priority=priority,
                occurrences=len(rows),
                studies=len({r["study"] for _, _, r in rows}),
                refs=refs,
                **{
                    k: issue.get(k, "")
                    for k in ("observation", "impact", "follow_up", *OPTIONAL)
                },
            )
        )
    results.sort(key=lambda i: (i["priority"], -i["occurrences"], i["id"]))
    return {k: totals[k] for k in ("rounds", "records", "failures", *DISPLAY)}, results


def _check_transfer(key, row):
    from ..research.market_reasons import REASONS

    base = {"request", "state", "code", "required", "verified", "expires_at"}
    extra = {
        "frequency",
        "start_date",
        "end_date",
        "instrument_count",
        "source_coverage",
    }
    check(key == row["request"] and set(row) in (base, base | extra))
    check(
        row["state"] in ("ready", "pending", "blocked")
        and row["code"] in (*REASONS, "verified")
    )
    check(
        all(
            type(row[k]) is int and 0 <= row[k] < 2**53
            for k in ("required", "verified", "expires_at")
        )
    )
    check(0 < row["required"] <= 100000 and row["verified"] <= row["required"])
    check(
        (row["state"] == "ready") == (row["code"] == "verified")
        and (row["state"] != "ready" or row["verified"] == row["required"])
        and (row["state"] == "pending")
        == (row["code"] in ("missing", "syncing", "deferred"))
    )
    if set(row) == base:
        return
    check(
        row["frequency"] in ("1d", "1m")
        and type(row["instrument_count"]) is int
        and row["instrument_count"] == 1
        and day_ns(row["start_date"]) <= day_ns(row["end_date"])
    )
    coverage = row["source_coverage"]
    check(isinstance(coverage, list) and len(coverage) == 1)
    piece = coverage[0]
    check(
        set(piece) == {"source", "required", "verified", "state", "code"}
        and piece["source"] in ("databento", "ibkr_reference")
    )
    state = (
        "partial"
        if row["state"] == "pending" and 0 < row["verified"] < row["required"]
        else row["state"]
    )
    check(
        piece["state"] == state
        and piece["code"] == row["code"]
        and all(
            type(piece[k]) is int and piece[k] == row[k]
            for k in ("required", "verified")
        )
    )


def report(root):
    """Read only under the strategy lab lock. Keep counts even when bounding detail."""
    counts, issues = groups(_notes(root))
    transfers = []
    for key, row in _files(root, "market-progress"):
        _check_transfer(key, row)
        transfers.append(row)
    transfers.sort(
        key=lambda t: (t["state"] == "ready", -t["expires_at"], t["request"])
    )
    kept = []
    size = 0
    for issue in issues[:100]:
        size += len(encode(issue))
        if size > 600000:
            break
        kept.append(issue)
    return dict(
        schema="lab-feedback.v1",
        **counts,
        groups=kept,
        group_count=len(issues),
        transfers=transfers[:100],
        transfer_count=len(transfers),
    )
