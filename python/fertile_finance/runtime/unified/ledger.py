"""Append-only research intents, execution evidence and independent reviews.

The mutable head is installed last. Interrupted writes are unreferenced, so the
reader can never combine part of one attempt with another review.
"""

from __future__ import annotations

from contextlib import contextmanager
from dataclasses import fields
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import time

from ..lab_files import check, digest, encode, load, locked, optional, store
from ..strategy_library import _private, _publish, _read as read_file
from . import blobs
from .data import INPUT_ERRORS, Source, from_pin, local, require, utc
from .forms import (
    ID,
    RELATED,
    SHA,
    identified,
    feedback,
    plain,
    reference,
    reading_projection,
    slug,
    strategy_only,
    validated_exhibits,
)

LIMIT = 3 * 1024**2
EMPTY = dict(status="pending", observation="", impact="", follow_up="")
REVIEW = {"reject", "revise", "retain", "inconclusive"}
DELIVERY = "research-round.v1"


def _object(root, path, value):
    raw = encode(value)
    if len(raw) > blobs.BLOCK_BYTES:
        return blobs.save(root / path, value, encoded=raw)
    key = digest(value)
    store(root, f"{path}/objects/{key}.json", value)
    return key


def _read(folder, key):
    check(isinstance(key, str) and SHA.fullmatch(key), "conflict")
    if (folder / "objects" / (key + ".chunks")).exists():
        return blobs.read(folder, key)
    item = load(folder / "objects" / (key + ".json"))
    check(key == digest(item), "conflict")
    return item


def _head(folder):
    return optional(folder / "head.json") or {"rounds": [], "pending": None}


def _summary(header, rows):
    return {**identified("study_run", header), "rounds": rows}


def _checked(row):
    return {**row, "digest": digest(row)}


def _round(folder, node):
    intent = _read(folder, node["intent"])
    outcome = _read(folder, node["outcome"])
    check(outcome["intent"] == node["intent"], "conflict")
    review = node.get("review")
    if review is None:
        decision = dict(
            verdict="pending",
            finding="",
            counterexample="",
            next_step="",
            feedback=dict(framework=EMPTY, data=EMPTY),
        )
    else:
        decision = _read(folder, review)
        check(decision.pop("outcome") == node["outcome"], "conflict")
    record = _checked({**intent["display"], **outcome["display"], **decision})
    check(
        record["digest"] == node["digest"] and "projection_digest" not in record,
        "conflict",
    )
    return record


def verified_source(transport, pins, data, *, transfer, primary=None):
    """Recheck every dependency, then identify the actual buy-and-hold source."""
    require(
        isinstance(pins, dict) and 1 <= len(pins) <= 32, "source references missing"
    )
    matched = None
    for alias, pin in pins.items():
        slug(alias)
        require(
            set(pin) <= {v.name for v in fields(Source)} | {"manifest"},
            "unsupported pin",
        )
        q = from_pin(transport, pin)
        require(
            digest(q.pin()) == digest(pin)
            and (not transfer or q.manifest.envelope.license.cross_device),
            "no current cross-device permission" if transfer else "input changed",
        )
        if (
            (primary is None or alias == primary)
            and q.ref.id == data["domain"]
            and q.ref.hex_digest == data["digest"]
            and q.ref.version_key == data["version"]
            and q.request.instrument == data["instrument"]
            and q.request.clock == data["clock"]
            and q.request.as_of == data["as_of"]
            and (q.request.frequency or "event") == data["frequency"]
            and list(q.fields) == data["fields"]
            and q.request.start <= data["start"] <= data["end"] <= q.request.end
        ):
            matched = q
    if matched is None:
        raise ValueError("no matching primary input")
    return matched


def round_source(transport, folder, node, row, *, transfer=False):
    """Use the verified intent, never today's binding or the first sorted alias."""
    intent = _read(folder, node["intent"])
    header = _header(folder)
    check(intent["header"] == digest(header), "conflict")
    plan = intent["plan"]
    primary = None
    if plan["schema"] == DELIVERY:
        pins = plan["inputs"]
        # A received round has no graph. Its approved envelope commits to
        # the exact pins and the sample identifies the primary among them.
        envelope = dict(schema=DELIVERY, header=header, round=row, inputs=pins)
        check(node.get("received") == digest(envelope), "conflict")
        transfer = True
    else:
        check("received" not in node, "conflict")
        if plan["schema"] == "research-idea.v1":
            pins = plan["inputs"]
            primary = slug(plan["graph"]["primary"])
            check(row["scope"] == digest(plan), "conflict")
        else:
            check(plan["schema"] == "research-comparison.v1", "unavailable")
            pins = {"primary": plan["query"]}
    return verified_source(
        transport, pins, row["data"], transfer=transfer, primary=primary
    )


def _reading_round(root, folder, node, row):
    """Project only verified archived rows, before measuring the page."""
    if not any(
        "benchmark_return" in p
        for t in row["trials"]
        for curve in (t["curve"], t["result"].get("equity_curve", []))
        for p in curve
    ):
        return row
    try:
        if round_source(local(root), folder, node, row).may_display_close():
            return row
    except INPUT_ERRORS:
        # Losing today's grant must not hide the archived review or feedback.
        pass
    trials = []
    for t in row["trials"]:
        run = t["result"]
        if "equity_curve" in run:
            run = {**run, "equity_curve": strategy_only(run["equity_curve"])}
        trials.append({**t, "curve": strategy_only(t["curve"]), "result": run})
    return reading_projection({**row, "trials": trials})


def _history(folder, head):
    rows = []
    parent = None
    for i, node in enumerate(head["rounds"], 1):
        r = _round(folder, node)
        check(r["number"] == i and r["parent"] == parent, "conflict")
        check(r["verdict"] != "pending" or i == len(head["rounds"]), "conflict")
        parent = r["digest"]
        rows.append(r)
    return rows


def _folders(root):
    parent = root / "studies"
    if parent.exists() or parent.is_symlink():
        _private(parent, directory=True)
        for f in sorted(parent.iterdir()):
            check(ID.fullmatch(f.name), "conflict")
            _private(f, directory=True)
            if (f / "header.json").exists():
                yield f


def _header(folder):
    hdr = load(folder / "header.json")
    check(
        hdr["id"] == folder.name
        and set(hdr) == {"id", "title", "question", "documents"},
        "conflict",
    )
    return hdr


def _root(scope, models, studies, more=None):
    return dict(
        schema="strategy-studies.v1",
        scope=scope,
        studies=studies,
        models=models,
        next_cursor=more,
    )


def read_studies(root, scope, models, *, cursor=None, paged=True):
    """Read under the caller's lab lock. Pages are bounded at complete rounds."""
    models = [identified("model_artifact", m) for m in models]
    if paged and len(encode(models)) > 384 * 1024:
        from .model_evidence import without_series

        # The active-model index repeats on each page. Reserve room for one
        # complete round including its original epoch and calibration series.
        models = [without_series(m) for m in models]
    states = []
    queue = []
    headers = {}
    for f in _folders(root):
        h = _header(f)
        head = _head(f)
        nodes = head["rounds"]
        if not nodes:
            continue
        states.append([h, [n["digest"] for n in nodes]])
        headers[f.name] = h
        for n, node in enumerate(nodes):
            queue.append(
                (
                    node["registered_at"],
                    f.name,
                    n,
                    f,
                    node,
                    nodes[n - 1]["digest"] if n else None,
                )
            )
    stamp = digest([scope, models, states])
    queue.sort(reverse=True)
    if cursor is not None:
        check(isinstance(cursor, str) and SHA.fullmatch(cursor))
        offset = next(
            (
                i
                for i, t in enumerate(queue)
                if digest([stamp, t[4]["digest"]]) == cursor
            ),
            None,
        )
        check(offset is not None, "conflict")
        queue = queue[offset:]
    size = len(encode(_root(scope, models, []))) + 256
    rows: dict[str, list] = {}
    more = None
    for registered, id, n, f, node, parent in queue:
        r = _round(f, node)
        check(
            r["number"] == n + 1
            and r["registered_at"] == registered
            and r["parent"] == parent,
            "conflict",
        )
        r = _reading_round(root, f, node, r)
        extra = len(encode(r)) + 2
        if id not in rows:
            extra += len(encode(_summary(headers[id], []))) + 2
        if paged and (
            size + extra > LIMIT
            or (id not in rows and len(rows) == 50)
            or len(rows.get(id, [])) == 64
        ):
            check(rows, "conflict")
            more = digest([stamp, r["digest"]])
            break
        size += extra
        rows.setdefault(id, []).append(r)
    result = _root(
        scope,
        models,
        [
            _summary(headers[k], sorted(v, key=lambda x: x["number"]))
            for k, v in rows.items()
        ],
        more,
    )
    check(not paged or len(encode(result)) <= LIMIT, "conflict")
    return result


def recoverable(root):
    """Discover interrupted attempts and reviews without reading arbitrary logs."""
    out = []
    with locked(root):
        for folder in _folders(root):
            head = _head(folder)
            node = head["pending"]
            state = "execution"
            if not node:
                if not head["rounds"] or head["rounds"][-1].get("review"):
                    continue
                node = head["rounds"][-1]
                state = "review"
            intent = _read(folder, node["intent"])
            out.append(
                dict(
                    id=folder.name,
                    intent=node["intent"],
                    state=state,
                    registered_at=intent["display"]["registered_at"],
                    failures=[_read(folder, k)["kind"] for k in node["failures"]],
                )
            )
    return out


def _save_series(folder, series):
    # Never retain ephemeral factors, which may be identical to raw prices.
    return blobs.save(folder, {k: v for k, v in series.items() if k != "intermediate"})


def _sync_directory(folder):
    fd = os.open(folder, os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


class Ledger:
    def __init__(
        self, root: Path, id, *, title=None, question=None, documents=None, _defer=False
    ):
        self.root = root
        self.path = "studies/" + slug(id)
        self.folder = root / self.path
        self._initial = None
        with locked(root):
            header = None
            if title is not None or question is not None or documents is not None:
                refs = [reference(**d) for d in (documents or [])]
                require(
                    len(refs) <= 32 and len(set(map(digest, refs))) == len(refs),
                    "invalid document links",
                )
                header = dict(
                    id=id,
                    title=plain(title, 256),
                    question=plain(question),
                    documents=refs,
                )
                if not _defer:
                    store(root, self.path + "/header.json", header)
            self.header = (
                header if _defer and header is not None else _header(self.folder)
            )
            if _defer:
                # Implicit declarations reserve nothing while checking data.
                self._initial = digest(self._current())

    def put(self, value):
        return _object(self.root, self.path, value)

    def head(self, head):
        store(self.root, self.path + "/head.json", head, replace=True)

    def snapshot(self):
        with locked(self.root):
            return _summary(self.header, _history(self.folder, _head(self.folder)))

    def rounds(self):
        return self.snapshot()["rounds"]

    def pending(self):
        with locked(self.root):
            node = _head(self.folder)["pending"]
            if not node:
                return None
            return {
                **_read(self.folder, node["intent"]),
                "intent": node["intent"],
                "failures": [_read(self.folder, k) for k in node["failures"]],
            }

    def _current(self):
        """Under the root lock, distinguish a new id from an explicit empty study."""
        for folder in (self.folder.parent, self.folder):
            if not folder.exists() and not folder.is_symlink():
                return None
            _private(folder, directory=True)
        check(
            read_file(self.folder / "header.json", 4 * 1024**2) == encode(self.header),
            "conflict",
        )
        try:
            head = load(self.folder / "head.json")
        except FileNotFoundError:
            check(
                all(p.name == "header.json" for p in self.folder.iterdir()), "conflict"
            )
            return {"rounds": [], "pending": None}
        check(
            type(head) is dict
            and set(head) == {"rounds", "pending"}
            and type(head["rounds"]) is list
            and (head["pending"] is None or bool(head["pending"])),
            "conflict",
        )
        return head

    def _registration(self, plan, details, resume, evaluation_defaults=None):
        head = self._current() if self._initial is not None else _head(self.folder)
        require(
            self._initial is None or digest(head) == self._initial,
            "study changed during preflight; check its current state",
        )
        new = head is None
        if new:
            head = {"rounds": [], "pending": None}
        rows = _history(self.folder, head)
        prev = rows[-1] if rows else None
        require(
            not prev or prev["verdict"] != "pending", "review the completed round first"
        )
        pending = head["pending"]
        if pending:
            intent = _read(self.folder, pending["intent"])
            check(intent["header"] == digest(self.header), "conflict")
            require(
                resume and digest(plan) == digest(intent["plan"]),
                "different intent pending; resume it or record an abort",
            )
            if "evaluation_defaults" in intent:
                require(
                    evaluation_defaults is not None
                    and encode(intent["evaluation_defaults"])
                    == encode(evaluation_defaults),
                    "changed evaluation defaults for pending research",
                )
            if details:
                display = intent["display"]
                keys = set(details)
                if self._initial is not None:
                    # An omitted link in a fresh declaration is also a change.
                    keys.update(k for k in RELATED if k in display)
                require(
                    details == {k: display.get(k) for k in keys},
                    "research intent changed",
                )
        else:
            require(not resume, "no pending intent to resume")
        return head, prev, new

    def check_registration(self, plan, details, *, resume=False):
        with locked(self.root):
            self._registration(plan, details, resume)

    @contextmanager
    def _target(self, new):
        if not new:
            yield self
            return
        # Publish the first header and pending intent together, never overwrite a
        # concurrent creator or remove an existing directory after a failed write.
        with TemporaryDirectory(dir=self.root) as tmp:
            staged = Ledger(
                Path(tmp),
                self.header["id"],
                title=self.header["title"],
                question=self.header["question"],
                documents=self.header["documents"],
            )
            yield staged
            parent = self.folder.parent
            if parent.exists() or parent.is_symlink():
                _private(parent, directory=True)
                _publish(staged.folder, self.folder)
                _sync_directory(parent)
            else:
                _sync_directory(staged.folder.parent)
                _publish(staged.folder.parent, parent)
                _sync_directory(self.root)

    def register(self, plan, details, *, resume=False, evaluation_defaults=None):
        with locked(self.root):
            head, prev, new = self._registration(
                plan, details, resume, evaluation_defaults
            )
            if head["pending"]:
                self._initial = None
                return head["pending"]["intent"]
            display = dict(
                number=len(head["rounds"]) + 1,
                parent=prev["digest"] if prev else None,
                registered_at=utc(time.time_ns()),
                **details,
            )
            record = dict(header=digest(self.header), plan=plan, display=display)
            # These local instructions for deriving a later design are bound by
            # the intent digest, outside the computation scope and public display.
            if evaluation_defaults is not None:
                record["evaluation_defaults"] = evaluation_defaults
            with self._target(new) as target:
                key = target.put(record)
                head["pending"] = dict(intent=key, failures=[])
                target.head(head)
            self._initial = None
            return key

    def failed(self, key, exc):
        # Never copy arbitrary exception strings, source, file paths or private records.
        with locked(self.root):
            head = _head(self.folder)
            pending = head["pending"]
            if pending and pending["intent"] == key:
                pending["failures"].append(
                    self.put(
                        dict(
                            intent=key,
                            at=utc(time.time_ns()),
                            kind=type(exc).__name__[:96],
                        )
                    )
                )
                self.head(head)

    def _commit(self, head, node, review=None):
        if review:
            node["review"] = self.put(dict(outcome=node["outcome"], **review))
        intent = _read(self.folder, node["intent"])
        result = _read(self.folder, node["outcome"])
        preview = {
            **intent["display"],
            **result["display"],
            **(
                review
                or dict(
                    verdict="pending",
                    finding="",
                    counterexample="",
                    next_step="",
                    feedback=dict(framework=EMPTY, data=EMPTY),
                )
            ),
        }
        node["digest"] = digest(preview)
        record = _round(self.folder, node)
        self.head(head)
        return record

    def _finish(self, head, key, display, metrics, review=None, series=None):
        node = head["pending"]
        require(node and node["intent"] == key, "intent no longer pending")
        intent = _read(self.folder, key)
        require(intent["header"] == digest(self.header), "changed research question")
        display = dict(display, failure_count=len(node["failures"]))
        node["outcome"] = self.put(
            dict(
                intent=key,
                failures=node["failures"],
                display=display,
                metrics=self.put(metrics),
                series=_save_series(self.folder, series)
                if series is not None
                else None,
            )
        )
        node["registered_at"] = intent["display"]["registered_at"]
        head["pending"] = None
        head["rounds"].append(node)
        return self._commit(head, node, review)

    def finish(self, key, display, metrics, series=None):
        validated_exhibits(display["exhibits"])
        with locked(self.root):
            return self._finish(
                _head(self.folder), key, display, metrics, series=series
            )

    def present(self, key, previous, exhibits, tables, stats):
        """Attach views only if this is still the exact unreviewed result."""
        validated_exhibits(exhibits)
        with locked(self.root):
            head = _head(self.folder)
            node = head["rounds"][-1]
            require(
                node["intent"] == key
                and not node.get("review")
                and node["digest"] == previous,
                "reviewed or superseded presentation",
            )
            _round(self.folder, node)
            outcome = _read(self.folder, node["outcome"])
            outcome["display"]["exhibits"] = exhibits
            outcome["presentation"] = stats
            if tables:
                outcome["appendices"] = blobs.save(self.folder, tables)
            else:
                outcome.pop("appendices", None)
            node["outcome"] = self.put(outcome)
            return self._commit(head, node)

    def appendices(self, number):
        with locked(self.root):
            node = _head(self.folder)["rounds"][number - 1]
            _round(self.folder, node)
            key = _read(self.folder, node["outcome"]).get("appendices")
            return blobs.read(self.folder, key) if key else None

    def retained(self, number):
        with locked(self.root):
            require(
                type(number) is int and number > 0, "expected a positive round number"
            )
            node = _head(self.folder)["rounds"][number - 1]
            _round(self.folder, node)
            outcome = _read(self.folder, node["outcome"])
            return _read(self.folder, node["intent"])["plan"], outcome.get("series")

    def series(self, key):
        return blobs.read(self.folder, key)

    def metrics(self, number):
        with locked(self.root):
            require(
                type(number) is int and number > 0, "expected a positive round number"
            )
            node = _head(self.folder)["rounds"][number - 1]
            outcome = _read(self.folder, node["outcome"])
            result = _read(self.folder, outcome["metrics"])
            if "presentation" in outcome:
                result["presentation"] = outcome["presentation"]
            return result

    def abort(self, *, reason, framework, data, next_step, counterexample):
        decision = dict(
            verdict="aborted",
            finding=plain(reason),
            counterexample=plain(counterexample),
            next_step=plain(next_step),
            feedback=feedback(framework, data, "aborted"),
        )
        with locked(self.root):
            head = _head(self.folder)
            require(head["pending"], "no pending execution to abort")
            key = head["pending"]["intent"]
            intent = _read(self.folder, key)
            sample = intent["plan"]["sample"]
            display = dict(
                scope=digest(intent["plan"]),
                data={**sample, "validation_start": sample["start"]},
                trials=[],
                models=[],
                venue="local_worker",
                exhibits=[],
            )
            return self._finish(head, key, display, {}, decision)

    def review(
        self,
        *,
        verdict,
        finding,
        counterexample,
        next_step,
        framework,
        data,
        intent=None,
    ):
        require(verdict in REVIEW, "unknown review decision")
        decision = dict(
            verdict=verdict,
            finding=plain(finding),
            counterexample=plain(counterexample),
            next_step=plain(next_step),
            feedback=feedback(framework, data, verdict),
        )
        with locked(self.root):
            head = _head(self.folder)
            require(
                head["rounds"] and not head["pending"], "no completed round to review"
            )
            node = head["rounds"][-1]
            require(
                not node.get("review") and (intent is None or intent == node["intent"]),
                "round already reviewed or superseded",
            )
            _round(self.folder, node)
            return self._commit(head, node, decision)
