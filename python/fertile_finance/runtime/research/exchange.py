"""Append-only study exchange on the existing input and result remotes.

A directory listing is an observation, never a claim or a lock. Old objects
are checked against the local witnessed set. Ambiguity stops that stream.
"""

from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import asdict, dataclass, replace
import fcntl
import os
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import re
import time

from ...core.research_plan import (
    TEMPLATE,
    MAX_PART,
    MAX_RECORD,
    Plan,
    check_digest,
    check_int,
    decode,
    digest,
    encode,
    verify,
)
from ...core.study_request import Control, Directive, Request
from ...core.study_evidence import EvidenceRequest, EvidencePlan, load_request
from .package import DAILY_ENTRY, SEARCH, EngineChanged, checked_source, worker_package
from .publish import authorize, destination, load_plan, prepare
from .storage import Drive, Folder, Local, external, read_file


class Conflict(ValueError):
    """A witnessed object changed, disappeared or has more than one identity."""


class MissingInput(ValueError):
    """No development bytes were downloaded. Do not charge a payload reservation."""


class Stopped(ValueError):
    """Controls published without moving any data or granting work."""


class RequiresPublication(Conflict):
    """Only an authorized publisher may send this mixed control suffix."""


def _protect_possible_peers(
    r: Request,
    changes: list[Control],
    present: set[int],
    uncertain: frozenset[int],
    cuts: list[Control],
) -> list[Control]:
    """A peer may already have any subset of the unacknowledged writes."""

    def prefix(revisions: set[int]) -> int:
        return next(
            (c.revision - 1 for c in changes if c.revision not in revisions),
            len(changes),
        )

    possible = present | uncertain
    # Only contiguous histories can spend. Such a history must include all
    # confirmed revisions and cannot cross a command we never attempted.
    first = max(present, default=0)
    last = prefix(possible)
    if first > last:
        return []
    peer = Directive.replay(r, changes[:first])
    if peer.state != "active":
        # A pause can end only at a resume. A zero limit can never increase.
        resume = next((c for c in changes[first:last] if c.action == "resume"), None)
        if resume is None:
            return []
        peer = Directive.replay(r, changes[: resume.revision])
    if not peer.limit:
        return []

    # Prefer the latest effective cut. Anyone already beyond it has it.
    # For an earlier prefix this either tightens authority or leaves a gap.
    for cut in reversed(cuts):
        if cut.revision <= peer.revision:
            break
        # Adding this revision must not complete the prefix of a later
        # grant, even if every other uncertain upload actually succeeded.
        through = prefix(possible | {cut.revision})
        if not any(
            c.action in ("resume", "priority") for c in changes[cut.revision : through]
        ):
            return [cut]
    return []


def _stops(
    r: Request,
    changes: list[Control],
    existing: list[Control],
    missing: list[Control],
    *,
    uncertain: frozenset[int] = frozenset(),
) -> tuple[list[Control], bool]:
    """Return safe writes and whether a mixed suffix still needs admission."""
    start = missing[0].revision - 1
    pending = changes[start:]
    restrictions = {"pause", "cancel", "lower_budget"}
    cuts = [c for c in pending if c.action in restrictions]
    if not cuts:
        # An earlier budget cut does not make a later resume a stop.
        return [], bool(uncertain)
    if len(cuts) == len(pending):
        return missing, False
    if len(existing) != start or any(
        c.revision in uncertain and c.action not in restrictions for c in missing
    ):
        present = {c.revision for c in existing}
        return _protect_possible_peers(r, changes, present, uncertain, cuts), True
    end = next(c.revision - 1 for c in pending if c.action not in restrictions)
    writes = changes[start:end]
    after_prefix = Directive.replay(r, changes[:end])
    if (
        after_prefix.state == "active"
        and after_prefix.limit
        and cuts[-1].revision > end
    ):
        # An active peer must not keep spending past a blocked stop. Write
        # the actual later restriction first, leaving the intervening grant
        # absent. All protocol versions reject a non-contiguous history.
        writes.append(cuts[-1])
    return writes, True


@contextmanager
def access(folder: Folder, check: Callable[[], object], expires_at: int):
    """Non-recursive local authority check around every Drive subprocess."""
    check()
    saved = folder.check, folder.expires_at, folder.deadline

    def guard():
        saved[0]()
        check()

    try:
        folder.check = guard
        folder.expires_at = min(expires_at, folder.expires_at)
        folder.deadline = min(
            folder.deadline, time.monotonic() + expires_at - time.time()
        )
        yield
        guard()
    finally:
        folder.check, folder.expires_at, folder.deadline = saved


def private_json(path: Path) -> dict:
    def unique(pairs):
        obj = dict(pairs)
        if len(obj) != len(pairs):
            raise ValueError("Duplicate policy key")
        return obj

    def reject(_):
        raise ValueError("Unexpected policy number")

    result = json.loads(
        read_file(external(path), MAX_RECORD, private=True),
        object_pairs_hook=unique,
        parse_float=reject,
        parse_constant=reject,
    )
    if not isinstance(result, dict):
        raise ValueError("Expected a private record")
    return result


def _local_code(template: str) -> tuple[bytes, str, str]:
    package = worker_package(template)
    runner = digest(package)
    search = checked_source(SEARCH)
    from ...domain.research_search import SEARCH_VERSION

    parts = [runner, SEARCH_VERSION, digest(search)]
    if template == TEMPLATE:
        parts.extend([digest(checked_source(DAILY_ENTRY)), "exchange.v2"])
    else:
        parts.append("exchange.v3")
    return package, runner, digest(encode(parts))


def engine(template: str = TEMPLATE) -> str:
    return _local_code(template)[2]


def _entries(folder: Local, prefix: str) -> Iterator[os.DirEntry[str]]:
    """An inaccessible or interrupted inventory must never look empty."""
    try:
        fd = os.open(folder.root, os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            info = os.fstat(fd)
            if info.st_uid != os.getuid() or info.st_mode & 0o777 not in (0o500, 0o700):
                raise Conflict("Local inventory unavailable")
            with os.scandir(fd) as entries:
                for entry in entries:
                    if entry.name.startswith(prefix):
                        yield entry
        finally:
            os.close(fd)
    except OSError:
        raise Conflict("Local inventory unavailable") from None


def _witness_directory(state: Local) -> Local:
    path = state.root / "witness"
    if state.get("exchange.id") is not None:
        return Local(path, create=False)
    # Preloaded development bytes and health measurements can precede the
    # first binding. A ledger or previous verification cannot.
    for entry in _entries(state, ""):
        if re.fullmatch(
            r"charges\.sqlite(?:-wal|-shm|-journal)?", entry.name
        ) or re.fullmatch(
            r"(?:verified|replayed|report)-[0-9a-f]{64}\.json", entry.name
        ):
            raise Conflict("Missing exchange identity")
    cache = Local(path)
    if any(_entries(cache, "")):
        raise Conflict("Unbound witness history")
    return cache


def names(folder: Folder, prefix: str) -> dict[str, str]:
    """Full metadata reconciliation. Fetch new payloads incrementally by ID."""
    if isinstance(folder, Drive):
        rows = json.loads(
            folder._call(
                "lsjson",
                folder.remote,
                "--files-only",
                "--include",
                "/" + prefix + "*.json",
            )
        )
        if not isinstance(rows, list) or len(rows) > 10000:
            raise Conflict("Invalid or excessive Drive inventory")
        listing = {}
        for row in rows:
            name = row["Path"]
            if (
                name in listing
                or row["IsDir"]
                or not name.startswith(prefix)
                or not re.fullmatch(r"[a-z0-9.-]{1,161}", name)
                or not re.fullmatch(r"[a-zA-Z0-9_][a-zA-Z0-9_-]{9,159}", row["ID"])
                or type(row["Size"]) is not int
                or not 0 < row["Size"] <= MAX_RECORD
                or not isinstance(row.get("ModTime"), str)
            ):
                raise Conflict("Ambiguous Drive inventory")
            listing[name] = digest(encode([row["ID"], row["Size"], row["ModTime"]]))
        return listing
    if not isinstance(folder, Local):
        raise TypeError("Unsupported study transport")
    listing = {}
    for path in _entries(folder, prefix):
        if not path.name.endswith(".json"):
            continue
        if len(listing) >= 10000:
            raise Conflict("Inventory needs archival")
        info = path.stat(follow_symlinks=False)
        listing[path.name] = digest(
            encode([info.st_ino, info.st_size, info.st_mtime_ns])
        )
    return listing


def put(folder: Folder, name: str, data: bytes) -> bytes:
    # The local test transport serializes creation of a single immutable object.
    # It does not lock claim selection or result projection across participants.
    if isinstance(folder, Local):
        fd = os.open(folder.root, os.O_DIRECTORY)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX)
            return folder.put(name, data)
        finally:
            os.close(fd)
    return folder.put(name, data)


class Exchange:
    def __init__(self, inputs: Folder, outputs: Folder, state: Local):
        self.inputs = inputs
        self.outputs = outputs
        self.state = state
        # A bound controller must recover its original inventory, including
        # any byte-verified controls that do not yet have a listing stamp.
        self.cache = _witness_directory(state)
        self.identity = digest(
            encode(
                [
                    str(x.root) if isinstance(x, Local) else destination(x)
                    for x in (inputs, outputs)
                ]
            )
        )
        if inputs is outputs or (
            isinstance(inputs, Local)
            and isinstance(outputs, Local)
            and inputs.root == outputs.root
        ):
            raise ValueError("Separate publisher and result areas required")
        self.state.put("exchange.id", self.identity.encode())

    @classmethod
    def connect(cls, state: Local, config: Path | None, fixture: Path | None):
        if (config is None) == (fixture is None):
            raise ValueError(
                "Specify dedicated Drive configuration or isolated fixture"
            )
        if config is not None:
            return cls(
                Drive(state, config, "research-in"),
                Drive(state, config, "research-out"),
                state,
            )
        assert fixture is not None
        root = Local(fixture)
        return cls(Local(root.root / "input"), Local(root.root / "output"), state)

    @contextmanager
    def authorized(self, r: Request, grant: Path | None, *purposes: str):
        def check():
            for purpose in purposes:
                check_grant(self, r, grant, purpose)

        with (
            access(self.inputs, check, r.expires_at),
            access(self.outputs, check, r.expires_at),
        ):
            yield

    def receipt(self, key: str) -> bytes:
        """Re-resolve one immutable receipt even on a warm observer."""
        prefix = f"v2-result-{check_digest(key)}"
        name = prefix + ".json"
        listing = names(self.outputs, prefix)
        if set(listing) != {name}:
            raise Conflict("Missing or ambiguous result")
        stamp = listing[name].encode()
        witnessed = self.cache.get(name + ".seen")
        if witnessed is None:
            raw = verify(self.outputs.require(name), key)
            self.cache.put(name, raw)
            self.cache.put(name + ".seen", stamp)
        elif witnessed != stamp:
            raise Conflict("Receipt identity changed")
        else:
            raw = self.cache.require(name)
        return verify(raw, key)

    def _witnessed(self, prefix: str):
        control = prefix.startswith("v2-control-")
        for path in _entries(self.cache, prefix):
            if path.name.endswith(".json.seen"):
                yield path.name[:-5]
            elif control and path.name.endswith(".json"):
                # Direct byte verification can precede a conflicting listing.
                yield path.name

    def records(
        self, folder: Folder, prefix: str, *, ephemeral=False
    ) -> dict[str, dict]:
        listing = names(folder, prefix)
        records = {}
        missing = not ephemeral and set(self._witnessed(prefix)) - listing.keys()
        if missing and not prefix.startswith("v2-control-"):
            raise Conflict("Object missing since last synchronization")
        # A partial control listing may be the only evidence of a competing
        # writer. Keep that evidence before rejecting the missing originals.
        for name, meta in sorted(listing.items()):
            key = check_digest(name.removeprefix(prefix).removesuffix(".json"))
            records[key] = self._record(folder, name, key, meta)
        if missing:
            raise Conflict("Control readback failed (missing witnessed object)")
        return records

    def _record(self, folder: Folder, name: str, key: str, meta: str) -> dict:
        witness = self.cache.get(name + ".seen")
        if witness is not None:
            if witness != meta.encode():
                raise Conflict("An immutable object was replaced")
            raw = self.cache.require(name)
        else:
            raw = folder.require(name)
            verify(raw, key)
            self.cache.put(name, raw)
            self.cache.put(name + ".seen", meta.encode())
        record = decode(verify(raw, key))
        if not isinstance(record, dict):
            raise Conflict("Invalid exchange object")
        return record

    def manifests(self, *, isolate=False) -> dict[str, "Release"]:
        found = {}
        ids = {}
        blocked = set()
        releases = (
            (version, record)
            for version in ("v2", "v3")
            for record in self.records(self.inputs, version + "-release-").values()
        )
        for version, record in releases:
            release = Release.load(record)
            if release.request.schema != "research." + version:
                raise Conflict("Wrong discovery namespace")
            r = release.request
            identity = (r.research_id, r.version)
            first = ids.setdefault(identity, r.key)
            if first != r.key or r.key in found or identity in blocked:
                if not isolate:
                    raise Conflict("Plan version or release conflict")
                blocked.add(identity)
                found.pop(first, None)
                continue
            found[r.key] = release
        return found

    @staticmethod
    def _control(r: Request, record: object) -> Control:
        if not isinstance(record, dict) or record.get("digest") != r.key:
            raise Conflict("Control not bound to release")
        fields = {k: v for k, v in record.items() if k != "digest"}
        if not isinstance(fields.get("observed"), list):
            raise Conflict("Invalid control witness")
        fields["observed"] = tuple(fields["observed"])
        return Control(**fields)

    def _controls(self, r: Request) -> list[Control]:
        records = self.records(self.inputs, f"v2-control-{r.key}-")
        changes = (self._control(r, record) for record in records.values())
        return sorted(changes, key=lambda x: x.revision)

    def _intent(self, r: Request, change: Control) -> tuple[str, bytes]:
        record = {"digest": r.key, **asdict(change)}
        return f"v2-intent-{r.key}-{change.revision}.json", encode(
            {
                "exchange": self.identity,
                "record": record,
                "sha256": digest(encode(record)),
            }
        )

    def _intents(self, r: Request) -> dict[int, Control]:
        """Private retry bytes, never proof of delivery or a grant."""
        archive = {}
        for path in _entries(self.cache, f"v2-intent-{r.key}-"):
            raw = self.cache.require(path.name)
            envelope = decode(raw)
            if not isinstance(envelope, dict):
                raise Conflict("Invalid control intent")
            change = self._control(r, envelope.get("record"))
            if (path.name, raw) != self._intent(r, change):
                raise Conflict("Invalid control intent")
            archive[change.revision] = change
        return archive

    def _history(self, r: Request) -> tuple[list[Control], dict[int, Control]]:
        actual = self._controls(r)
        intents = self._intents(r)
        for c in actual:
            original = intents.get(c.revision)
            # Control equality deliberately ignores observed for SQL commands.
            if original is not None and asdict(c) != asdict(original):
                raise Conflict("Control differs from original intent")
        return actual, intents

    def directive(self, r: Request, *, require_settled: bool = False) -> Directive:
        actual, intents = self._history(r)
        if require_settled and intents.keys() - {c.revision for c in actual}:
            raise Conflict("Unconfirmed control intent")
        return Directive.replay(r, actual)

    def confirm_no_controls(self, keys: set[str]) -> None:
        """Check revision zero with one inventory, after independent stops."""
        if not keys:
            return
        prefix = "v2-control-"
        scope = prefix + (
            check_digest(next(iter(keys))) + "-" if len(keys) == 1 else ""
        )
        conflict = False
        for name, meta in names(self.inputs, scope).items():
            owner, _, suffix = name.removeprefix(prefix).partition("-")
            if owner in keys:
                # Retain every conflicting object, even on a cold publisher.
                key = check_digest(suffix.removesuffix(".json"))
                self._record(self.inputs, name, key, meta)
                conflict = True
        if conflict:
            raise Conflict("Cannot overwrite another control history")
        for name in self._witnessed(scope):
            if name.removeprefix(prefix).partition("-")[0] in keys:
                raise Conflict("Object missing since last synchronization")
        for entry in _entries(self.cache, "v2-intent-"):
            if entry.name.removeprefix("v2-intent-").partition("-")[0] in keys:
                raise Conflict("Cannot discard a control intent")

    def tighten(
        self,
        r: Request,
        changes: list[Control],
        *,
        grant: Path | None = None,
        publishing: bool = False,
    ) -> bool:
        """Input writers can always reduce authority, even for an old engine."""
        if not changes:
            self.confirm_no_controls({r.key})
            return False
        try:
            return self.control(r, changes, grant=grant, restrictions_only=True)
        except RequiresPublication:
            # A full sync can still send the suffix after normal admission.
            if publishing:
                return False
            raise

    def control(
        self,
        r: Request,
        changes: list[Control],
        *,
        grant: Path | None = None,
        restrictions_only: bool = False,
    ) -> bool:
        changes = list(Directive.replay(r, changes).changes)
        existing, intents = self._history(r)
        present = {c.revision for c in existing}
        if len(existing) != len(present) or any(
            c.revision > len(changes) or changes[c.revision - 1] != c
            for c in (*existing, *intents.values())
        ):
            raise Conflict("Cannot overwrite another control history")
        # A writer may finish an interrupted, matching suffix. Readers still
        # reject any gap and cannot spend while a stop is only partly visible.
        missing = [c for c in changes if c.revision not in present]
        if not missing:
            return True
        writes, pending = missing, False
        if restrictions_only:
            writes, pending = _stops(
                r,
                changes,
                existing,
                missing,
                uncertain=frozenset(intents.keys() - present),
            )
            if not writes and not pending:
                return False
        # An acceptance in the same wall-clock second as a control must also
        # have been visible before that control. Only capture metadata. A
        # missing report grant must never delay a stop.
        observed = ()
        if (
            writes
            and writes[0] == missing[0]
            and missing[0].revision not in intents
            and changes[-1].action != "cancel"
        ):
            prefix = f"v2-event-{r.key}-"
            try:
                with self.authorized(r, grant, "report"):
                    seen = names(self.outputs, prefix)
                    if len(seen) <= 512:
                        observed = tuple(
                            sorted(
                                check_digest(name[len(prefix) : -5]) for name in seen
                            )
                        )
            except (ValueError, TypeError, KeyError, IndexError, RuntimeError, OSError):
                observed = ()
        # An incomplete control suffix must fail closed. Never make a transient
        # resume visible before a later pause in the same synchronization.
        expected = list(existing)
        for change in reversed(writes):
            emitted = intents.get(change.revision) or replace(
                change, observed=observed if change == missing[0] else ()
            )
            # Persist the exact observed set before attempting an upload.
            # A later listing may show only a different writer's object.
            if not self.cache.root.stat().st_mode & 0o200:
                raise Conflict("Control storage is read-only")
            key, intent = self._intent(r, emitted)
            if self.cache.put(key, intent) != intent:
                raise Conflict("Control intent readback failed")
            intents[change.revision] = emitted
            raw = encode({"digest": r.key, **asdict(emitted)})
            name = f"v2-control-{r.key}-{digest(raw)}.json"
            verified = put(self.inputs, name, raw)
            if verified != raw:
                # Do not expose an earlier grant before verifying its later cut.
                raise OSError("Control acknowledgement unavailable")
            # A later listing can be empty or show only another writer.
            self.cache.put(name, verified)
            expected.append(emitted)
        # Local inbox commands omit the same-second witnesses. Readback must
        # match the complete objects, including these witnesses, even for a gap.
        expected.sort(key=lambda c: c.revision)
        actual = self._controls(r)
        if [asdict(c) for c in actual] != [asdict(c) for c in expected]:
            raise Conflict("Control readback failed")
        after = self._intents(r)
        if after.keys() != intents.keys() or any(
            asdict(after[i]) != asdict(c) for i, c in intents.items()
        ):
            raise Conflict("Control intent changed during publication")
        if pending:
            raise RequiresPublication("Pending controls require authorized publication")
        return True

    def publish(
        self,
        r: Request,
        *,
        source: Local | None = None,
        grant: Path | None = None,
        changes: list[Control] | None = None,
    ) -> "Release":
        """No grants, production paths, package bytes or controller ledgers travel."""
        changes = changes or []
        directive = Directive.replay(r, changes)
        stopped = directive.state != "active" or not directive.limit
        if (
            changes
            and self.tighten(r, changes, grant=grant, publishing=True)
            and stopped
        ):
            # Withdraw the specific request even when another version conflicts.
            previous = self.manifests(isolate=True).get(r.key)
            if previous is None:
                raise Stopped("Control-only publication")
            return previous
        releases = self.manifests()
        previous = releases.get(r.key)
        if any(
            (m.request.research_id, m.request.version) == (r.research_id, r.version)
            and m.request.key != r.key
            for m in releases.values()
        ):
            raise Conflict("Version already in use")

        def permission():
            check_grant(self, r, grant, "publish")

        permission()
        if previous is not None:
            previous.checked_worker()
        else:
            engine(r.template)
        with access(self.inputs, permission, r.expires_at):
            self.control(r, changes, grant=grant)
        if previous is not None:
            return previous
        if stopped:
            raise Stopped("Control-only publication")
        if isinstance(r, EvidenceRequest):
            return self.publish_projection(r, source, permission)
        if r.snapshot == "synthetic":
            study = prepare(
                seed=r.seed,
                train=r.train,
                validation=r.validation,
                cost_bps=r.cost_bps,
                lookbacks=r.lookbacks,
                retries=r.retries,
                expires_at=r.expires_at,
            )
            plan, development = study.plan, study.study
        else:
            if source is None or not isinstance(self.inputs, Drive):
                raise PermissionError("Approved snapshot and destinations required")
            plan = load_plan(source, r.snapshot)
            r.bind(plan)
            check_grant(self, r, grant, "publish")
            verify(worker_package(), plan.runner)
            development = source.require(f"part-{plan.study}.bin", MAX_PART)
        r.bind(plan)
        check_panel(r, plan, development)
        release = Release.local(r, plan)
        # A real tuning publisher must not even open the final partition.
        with access(self.inputs, permission, r.expires_at):
            for name, content in (
                (f"part-{plan.study}.bin", development),
                (f"v2-input-{plan.key}.json", encode(asdict(plan))),
                (f"v2-release-{release.key}.json", encode(release.record())),
            ):
                plan.require_time()
                permission()
                release.checked_worker()
                put(self.inputs, name, content)
            return self.manifests()[r.key]

    def publish_projection(
        self, r: EvidenceRequest, source: Local | None, permission: Callable
    ):
        """A publisher with real inputs never receives a path to the evaluator vault."""
        permission()
        from ...data_layer.event_projection import filename, index
        from ...domain.event_trial import preflight
        from .event_inputs import approved_projection, synthetic_plan

        with TemporaryDirectory(dir=self.state.root) as temp:
            if r.snapshot == "synthetic":
                local = Local(Path(temp) / "development")
                plan = synthetic_plan(r, local, Local(Path(temp) / "generated"))
            else:
                if source is None or not isinstance(self.inputs, Drive):
                    raise PermissionError(
                        "Approved event vault and destinations required"
                    )
                local = source
                plan = approved_projection(r, local)
            r.bind(plan)
            plan.require_time()
            release = Release.local(r, plan)
            raw = local.require(f"part-{plan.study}.bin")
            preflight(plan, raw, local.require, r.train, r.validation, check=permission)
            with access(self.inputs, permission, r.expires_at):
                for key, size, _ in index(plan, raw, final=False):
                    permission()
                    name = filename(key)
                    data = verify(local.require(name, size), key)
                    put(self.inputs, name, data)
                for name, data in (
                    (f"part-{plan.study}.bin", raw),
                    (f"v2-input-{plan.key}.json", encode(asdict(plan))),
                    (f"v3-release-{release.key}.json", encode(release.record())),
                ):
                    permission()
                    release.checked_worker()
                    put(self.inputs, name, data)
            return self.manifests()[r.key]


@dataclass(frozen=True)
class Release:
    request: Request
    plan: Plan
    engine: str

    @property
    def key(self) -> str:
        return digest(encode(self.record()))

    def record(self) -> dict:
        return {
            "request": asdict(self.request),
            "plan": asdict(self.plan),
            "engine": self.engine,
            "protocol": protocol(self.request, self.plan),
        }

    @classmethod
    def load(cls, m: dict) -> "Release":
        if set(m) != {"request", "plan", "engine", "protocol"}:
            raise Conflict("Unknown manifest key")
        raw = encode(m["request"])
        r = load_request(raw, digest(raw))
        raw = encode(m["plan"])
        plan = (EvidencePlan if isinstance(r, EvidenceRequest) else Plan).load(
            raw, digest(raw)
        )
        r.bind(plan)
        if encode(m["protocol"]) != encode(protocol(r, plan)):
            raise Conflict("Unknown design or selection rule")
        return cls(r, plan, check_digest(m["engine"]))

    def load_input(self, ex: Exchange, grant: Path | None) -> bytes:
        with access(
            ex.inputs,
            lambda: check_grant(ex, self.request, grant, "research"),
            self.request.expires_at,
        ):
            return self._load_input(ex)

    @classmethod
    def local(cls, request: Request, plan: Plan) -> "Release":
        _, runner, identity = _local_code(request.template)
        if plan.runner != runner:
            raise Conflict("Unsupported engine")
        return cls(request, plan, identity)

    def checked_worker(self, reason: str = "Unsupported engine") -> bytes:
        package, runner, identity = _local_code(self.request.template)
        if (self.plan.runner, self.engine) != (runner, identity):
            raise Conflict(reason)
        return package

    def supported(self) -> bool:
        try:
            self.checked_worker()
        except (Conflict, EngineChanged):
            return False
        return True

    def _load_input(self, ex: Exchange) -> bytes:
        self.checked_worker()
        p = self.plan
        plan = ex.inputs.get(f"v2-input-{p.key}.json")
        if plan is None:
            raise MissingInput("Missing plan")
        verify(plan, p.key)
        if p.source == "synthetic" and not isinstance(p, EvidencePlan):
            authorize(p, None)
        key = f"part-{p.study}.bin"
        limit = MAX_RECORD if isinstance(p, EvidencePlan) else MAX_PART
        data = ex.state.get(key, limit)
        if data is None:
            if self.request.compute == "data_local":
                raise MissingInput("Preload the verified input on this node")
            data = ex.inputs.get(key, limit)
            if data is None:
                raise MissingInput("Missing development input")
            verify(data, p.study)
            ex.state.put(key, data)
        if isinstance(p, EvidencePlan):
            from ...data_layer.event_projection import index
            from .event_inputs import verify_simulation

            index(p, data, final=False)
            if p.source == "synthetic":
                # A synthetic label never authorizes the use of an externally
                # supplied, unreviewed projection.
                if not isinstance(self.request, EvidenceRequest):
                    raise Conflict("Unexpected projection")
                verify_simulation(self.request, p)
        else:
            check_panel(self.request, p, data)
        return data


def protocol(r: Request, p: Plan) -> dict:
    """Compile the closed template. Consumers must reproduce all these rules."""
    if isinstance(r, EvidenceRequest):
        return {
            "hypothesis": "positive_paired_rolling_loss_reduction"
            if r.baseline == "matched-probability-v1"
            else "positive_paired_rolling_hit_advantage",
            "alternative": "baseline_or_friction_explains_hit_rate",
            "reject_if": [
                "nonpositive_paired_advantage",
                "nonpositive_net_when_measured",
            ],
            "scope": asdict(r.scope),
            "design": r.design,
            "permission": "generated"
            if p.source == "synthetic"
            else "separate_grants_per_purpose",
            "objective": "maximum_validation_rolling_advantage_then_shortest_window",
            "bounds": "nonoverlap_utc_decision_dates_no_labels_across_splits",
            "rounds": (r.trials + r.batch_size - 1) // r.batch_size,
            "limits": {"attempts": r.limit, "attempt_seconds": p.attempt_seconds},
            "report": "event-evidence.v1",
        }
    return {
        "hypothesis": "positive_forward_rank_ic_and_net_excess",
        "alternative": "market_drift_or_costs",
        "reject_if": ["nonpositive_holdout_rank_ic", "net_no_better_than_equal_weight"],
        "role": "point_in_time_equity_members",
        "calendar": "ordered_snapshot_decision_instants_utc",
        "as_of": "observation_and_membership_published_by_decision",
        "permission": "generated"
        if p.source == "synthetic"
        else "separate_grants_per_purpose",
        "baseline": "equal_weight_members",
        "objective": "max_validation_rank_ic_1_then_smallest_lag",
        "conditions": ["complete_panel", "common_warmup", "train_labels_end_in_train"],
        "phases": [
            "validate_inputs",
            "fit_and_validate",
            "freeze",
            "holdout",
            "cpu_replay",
        ],
        "rounds": (r.trials + r.batch_size - 1) // r.batch_size,
        "limits": {
            "attempts": r.limit,
            "attempt_seconds": p.attempt_seconds,
            "concurrency_per_local_root": 1,
        },
        "checkpoint": "end_of_candidate_or_final",
        "stop": [
            "expiry",
            "control",
            "resource_veto",
            "budget",
            "denied",
            "divergence",
        ],
        "failure": "retain_charge_replay_or_quarantine",
        "counterexamples": ["noise", "boundary", "regime_shift"],
        "report": "study-evidence.v2",
    }


def check_panel(r: Request, p: Plan, data: bytes):
    from ...data_layer.research_snapshot import panel

    _, training, validation = panel(p, data)
    if (training, validation) != (r.train, r.train + r.validation):
        raise ValueError("Different split than approved")


def check_grant(
    ex: Exchange,
    r: Request,
    path: Path | None,
    purpose: str,
    *,
    now: Callable = time.time,
):
    if now() >= r.expires_at:
        raise PermissionError("Expired study")
    if r.snapshot == "synthetic":
        return
    if (
        path is None
        or not isinstance(ex.inputs, Drive)
        or not isinstance(ex.outputs, Drive)
    ):
        raise PermissionError("Missing study approval")
    grant = private_json(path)
    if grant.get("schema") == "study-policy-grant.v1":
        from .policy_grant import verify_exchange_policy_grant

        return verify_exchange_policy_grant(
            ex.inputs, ex.outputs, ex.state.root, grant, r, purpose, now=now
        )
    required = {
        "schema",
        "request",
        "snapshot",
        "expires_at",
        "input",
        "output",
        "purposes",
        "derive_non_display",
        "retain_outputs",
        "cross_device",
        "redistribute",
        "cohort",
        "sole_evaluator",
    }
    if set(grant) != required:
        raise PermissionError("Unrecognized study permission")
    check_int(grant["expires_at"], low=r.expires_at, high=2**40)
    allowed = grant["purposes"]
    if (
        grant["schema"] != "study-grant.v2"
        or grant["request"] != r.key
        or grant["snapshot"] != r.snapshot
        or grant["input"] != destination(ex.inputs)
        or grant["output"] != destination(ex.outputs)
        or not isinstance(allowed, list)
        or purpose not in allowed
        or not set(allowed) <= {"publish", "research", "report", "holdout", "gpu"}
        or grant["derive_non_display"] is not True
        or grant["retain_outputs"] is not True
        or grant["cross_device"] is not True
        or grant["redistribute"] is not False
        or type(grant["sole_evaluator"]) is not bool
        or (purpose == "holdout" and not grant["sole_evaluator"])
    ):
        raise PermissionError("Insufficient study permission")
    return check_digest(grant["cohort"])
