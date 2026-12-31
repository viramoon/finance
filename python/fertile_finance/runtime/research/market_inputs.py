"""Trusted market-data preflight for v4 drafts, before freezing the Drive plan."""

from collections import Counter, defaultdict
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
import sqlite3
from pathlib import Path
from time import time_ns

from ...core.epoch import unix_nanos
from ...core.object_ref import ObjectRef
from ...core.research_plan import digest, encode
from ...core.study_v4 import StudyRequestV4
from ...data_layer.history_partitions import document
from ...data_layer.market_requirements import (
    Binding,
    Catalog,
    Part,
    Rule,
    bar_rows,
    requirements,
)
from ...data_layer.research_bars import SyncPending
from ...data_layer.research_drive_snapshot import (
    DriveResearchSnapshotPublisher,
    PublishedSnapshotManifest,
    SnapshotLicenseGateError,
    TransportUnavailableError,
    _manifest_relpath_for_ref,
)
from ...data_layer.task_demands import Blocked, Demand, release, healthy
from .policy_grant import ensure_no_self_authorization
from .storage import Local
from .data_request import MarketRequest, route_digest
from .market_quality import delivery_cutoff, reserve, validate_rows
from .market_reasons import REASONS


SECOND = 1_000_000_000
MAX_ROWS = 500_000
INPUT_ERRORS = (
    SyncPending,
    ValueError,
    OSError,
    sqlite3.Error,
    TransportUnavailableError,
)
PENDING = {"syncing", "deferred", "missing"}


def kind(b):
    return (
        "dataset_options"
        if b.part.asset.kind == "option" and b.part.dataset != "option_ohlc"
        else "dataset_bars"
    )


def provenance(b):
    return dict(
        source=b.series.source,
        product=b.series.product.removeprefix("equs."),
        version=b.series.version,
        stream=b.access.feed.stream,
        basis=b.series.basis,
        volume=b.volume,
    )


def topics(bindings):
    first = bindings[0]
    return (
        first.part.dataset,
        digest(encode(provenance(first))),
        route_digest([b.part for b in bindings]),
    )


@dataclass
class _Batch:
    parts: list[Part]
    bindings: list[Binding] = field(default_factory=list)
    gaps: Counter = field(default_factory=Counter)
    verified: int = 0
    ref: ObjectRef | None = None
    key: str = ""

    def report(self):
        state, code = summary(self.gaps)
        return dict(
            **self.parts[0].route,
            required=len(self.parts),
            verified=self.verified,
            state=state,
            code=code,
            provenance=provenance(self.bindings[0])
            if len(self.bindings) == len(self.parts)
            else None,
            output=self.ref,
        )


def summary(gaps):
    if not gaps:
        return "ready", "verified"
    # Hold the aggregate open so all authorized providers can finish.
    waiting = sorted(set(gaps) & PENDING)
    return ("pending", waiting[0]) if waiting else ("blocked", sorted(gaps)[0])


def _status(frequencies, instruments: int, verified: int, gaps: Counter) -> dict:
    required = sum(frequencies.values())
    ready = verified == required > 0 and not gaps
    return {
        "schema": "market-coverage.v1",
        "instrument_count": instruments,
        "partitions": dict(sorted(frequencies.items())),
        "verified": verified,
        "required": required,
        "ready": ready,
        "state": summary(gaps)[0],
        "gaps": [
            {"code": key, "reason": REASONS[key], "count": n}
            for key, n in sorted(gaps.items())
        ],
    }


def legacy_market_status(summary: Mapping, progress: Mapping) -> dict:
    """Project old owner-side read models. Never copy arbitrary text into status."""
    freq = summary["frequency"]
    if summary["schema"] != "colab-task.v1" or freq not in ("1m", "1d"):
        raise ValueError("unknown market summary")
    required, verified = progress["required"], progress["verified"]
    counts = (summary["symbol_count"], summary["option_count"], required, verified)
    if any(type(n) is not int or n < 0 for n in counts) or verified > required:
        raise ValueError("invalid coverage counts")
    stage = progress["state"]
    if (
        stage in ("READY_FOR_COLAB", "RUNNING_COLAB", "COMPLETED")
        and verified == required > 0
    ):
        gaps = Counter()
    else:
        reason = progress.get("reason", "")
        if stage in (
            "PULLING_BOTH",
            "PULLING_IBKR",
            "PULLING_THETADATA",
            "PULLING_DATABENTO",
        ):
            code = "missing"
        elif stage in ("SYNCING_CLOUD", "CHECKING_DATA", "DISCOVERED"):
            code = "syncing"
        else:
            code = reason if reason in REASONS else "invalid"
        gaps = Counter({code: max(1, required - verified)})
    return _status({freq: required}, sum(counts[:2]), verified, gaps)


@dataclass(frozen=True)
class Prepared:
    status: dict
    plan: StudyRequestV4 | None = None
    datasets: tuple[dict, ...] = ()
    expires_at: int = 0


def _code(error: Exception) -> str:
    if isinstance(
        error, (SyncPending, OSError, sqlite3.Error, TransportUnavailableError)
    ):
        return "syncing"
    if isinstance(error, SnapshotLicenseGateError):
        return "permission"
    if isinstance(error, Blocked) and str(error) in REASONS:
        return str(error)
    return "invalid"


def compile_draft(draft: Mapping):
    """Check the complete workload locally before extracting its public-data fields."""
    data = dict(draft)
    ensure_no_self_authorization(data)
    if data.get("dataset_refs", []) != []:
        raise ValueError("frozen input references cannot be replaced")
    rows = data.pop("market_requirements")
    parts = requirements(rows)
    slot = ObjectRef("dataset_bars", "feeds/market/pending", 1, "sha256:" + "0" * 64)
    data["dataset_refs"] = [slot.to_dict()]
    request = StudyRequestV4.compile(encode(data))
    if request.execution_venue != "hosted_colab":
        raise ValueError("market drafts require a hosted_colab plan")
    return request, rows, parts


class MarketPreparer:
    """On the data owner only. A caller cannot supply grants or a remote path."""

    def __init__(
        self,
        catalog: Catalog,
        publisher: DriveResearchSnapshotPublisher,
        *,
        private_dir: Path,
        health: Path,
        dev_cutoff_ns: int,
        reserve_new_history: bool = False,
        factor_rule: Callable[[StudyRequestV4, Part], Rule] | None = None,
    ):
        self.reserve_new_history = reserve_new_history is True
        self.catalog = catalog
        self.publisher = publisher
        self.journal = Local(private_dir)
        self.health = health
        self.dev_cutoff_ns = unix_nanos(dev_cutoff_ns)
        self.factor_rule = factor_rule

    def _minute_index(self):
        index = defaultdict(list)
        for manifest in self.publisher.dev_bar_manifests():
            env = manifest.envelope
            if (
                manifest.frequency == "1m"
                and env.quality_status == "verified"
                and env.review_state == "approved"
                and "minute_history" in env.topics
                and len(env.dependencies) == 1
                and env.dependencies[0].kind == "dataset_bars"
            ):
                index[env.dependencies[0].id].append(env)
        return index

    def _clear(self, task: str):
        release(self.catalog.sources.base, task)

    def prepare(self, draft: Mapping) -> Prepared:
        """Compile without staging strategy code on any market-data queue."""
        request, _, parts = compile_draft(draft)
        scope = [[p.group, str(p.day)] for p in parts]
        task = digest(encode([request.key, scope]))
        with self.journal.locked():
            return self._prepare(
                request, task, parts, time_ns(), request.priority, request.expires_at
            )

    def prepare_data(
        self,
        request: MarketRequest,
        *,
        default_priority=1,
        default_ttl_days=1,
        cancelled=False,
    ) -> Prepared:
        """Process a manifest with no compute authority. Pin receiver defaults on first use."""
        with self.journal.locked():
            key = f"terms-{request.key}.json"
            saved = self.journal.get(key)
            if saved is None:
                priority, expires = request.applied(default_priority, default_ttl_days)
                self.journal.put(key, encode(dict(priority=priority, expires=expires)))
            else:
                terms = document(saved)
                priority, expires = terms["priority"], terms["expires"]
            return self._prepare(
                request,
                request.key,
                request.parts,
                time_ns(),
                priority,
                expires,
                cancelled,
            )

    def _prepare(
        self,
        request: StudyRequestV4 | MarketRequest,
        task: str,
        parts: tuple[Part, ...],
        now: int,
        priority: int,
        expires: int,
        cancelled=False,
    ) -> Prepared:
        frequencies = Counter(p.frequency for p in parts)
        count = len({p.asset for p in parts})
        groups = defaultdict(list)
        for part in parts:
            groups[part.group].append(part)
        missing = {}
        index = None
        imported = {}
        results = {}
        data_only = isinstance(request, MarketRequest)
        reserve_new = self.reserve_new_history and request.as_of_ns is None
        cutoff = (
            min(self.dev_cutoff_ns, int(request.as_of_ns))
            if request.as_of_ns is not None
            else self.dev_cutoff_ns
        )

        def finish(plan=None):
            reports = tuple(item.report() for item in results.values())
            gaps = sum((item.gaps for item in results.values()), Counter())
            status = _status(
                frequencies,
                count,
                sum(item.verified for item in results.values()),
                gaps,
            )
            status["datasets"] = [
                {
                    k: r[k]
                    for k in (
                        "dataset",
                        "frequency",
                        "required",
                        "verified",
                        "state",
                        "code",
                    )
                }
                for r in reports
            ]
            return Prepared(status, plan, reports, expires)

        def stop(code):
            self._clear(task)
            for item in results.values():
                item.gaps = Counter({code: len(item.parts)})
                item.ref = None
                item.verified = 0
            return finish()

        for group, selection in sorted(groups.items()):
            results[group] = _Batch(selection)
        if cancelled:
            return stop("cancelled")
        if expires <= now // SECOND or cutoff > now:
            return stop("expired" if expires <= now // SECOND else "as_of")
        if len(groups) > 64:
            return stop("limit")
        for group, item in results.items():
            for part in item.parts:
                try:
                    rule = (
                        self.factor_rule(request, part)
                        if self.factor_rule and isinstance(request, StudyRequestV4)
                        else Rule()
                    )
                    b = self.catalog.resolve(
                        part, rule, as_of_ns=cutoff, now_ns=now, data_only=data_only
                    )
                    if self.catalog.due(b) > cutoff:
                        raise Blocked("as_of")
                    item.bindings.append(b)
                except INPUT_ERRORS as error:
                    item.gaps[_code(error)] += 1
            if item.gaps:
                continue
            try:
                first = item.bindings[0]
                if any(
                    b.series != first.series or b.access != first.access
                    for b in item.bindings
                ):
                    raise Blocked("identity_conflict")
                item.key = digest(
                    encode(
                        [
                            cutoff,
                            first.access.policy.to_dict(),
                            group,
                            reserve_new,
                            [b.fingerprint for b in item.bindings],
                        ]
                    )
                )
                # A failed source cannot pin a partial selection for other sources.
                name = digest(encode([task, group]))
                try:
                    self.journal.put(
                        f"selection-{name}.json",
                        encode(
                            dict(
                                snapshot=item.key,
                                **provenance(first),
                                partitions=[
                                    [str(b.part.day), b.definition]
                                    for b in item.bindings
                                ],
                            )
                        ),
                    )
                except ValueError:
                    raise Blocked("identity_conflict") from None
                item.ref = self._cached(item, now, data_only=data_only)
                if item.ref:
                    item.verified = len(item.parts)
                    continue
            except INPUT_ERRORS as error:
                item.gaps[_code(error)] += len(item.parts)
                continue
            n = 0
            for b in item.bindings:
                try:
                    if (
                        index is None
                        and b.series.source == "databento"
                        and b.series.channel == "bars.1m"
                    ):
                        index = self._minute_index()
                    reused = self.catalog.minute_input(
                        b, index or {}, self.publisher, cutoff, now, data_only=data_only
                    )
                    if reused is not None:
                        evidence, imported[b.fingerprint] = reused
                    else:
                        evidence = self.catalog.read(b, now)
                    if evidence is None:
                        if "backfill" not in b.access.operations:
                            raise Blocked("permission")
                        # Different requested granularities can share one native job.
                        interest = (
                            b.series.identity,
                            b.access.feed.stream,
                            b.part.asset.id,
                            b.definition,
                            b.part.day,
                        )
                        missing.setdefault(interest, []).append((item, b))
                        continue
                    bound = (
                        delivery_cutoff(self.journal, b, evidence, cutoff, now)
                        if reserve_new
                        else cutoff
                    )
                    for _ in bar_rows(b, evidence, bound):
                        n += 1
                        if n > MAX_ROWS:
                            raise Blocked("limit")
                    item.verified += 1
                except INPUT_ERRORS as error:
                    item.gaps[_code(error)] += 1

        demand = Demand.for_request(task, priority, now, expires)
        for same in missing.values():
            b = same[0][1]
            try:
                checked = time_ns()
                if checked // SECOND >= expires:
                    return stop("expired")
                if not healthy(self.health, b.need.source, checked // SECOND):
                    raise Blocked("deferred")
                if reserve_new:
                    reserve(
                        self.journal,
                        b,
                        checked,
                        expires * SECOND,
                        self.catalog.sources.base,
                    )
                self.catalog.queue(b, demand, checked, expires * SECOND)
                code = "missing"
            except INPUT_ERRORS as error:
                code = _code(error)
            for item, _ in same:
                item.gaps[code] += 1

        # A study cannot freeze partial inputs. Independent data deliveries can
        # publish their complete datasets even while a different route waits.
        if data_only or not any(item.gaps for item in results.values()):
            for item in results.values():
                if item.gaps or item.ref is not None:
                    continue
                if time_ns() // SECOND >= expires:
                    return stop("expired")
                try:
                    item.ref = self._publish(
                        item.key,
                        item.bindings,
                        cutoff,
                        now,
                        index or {},
                        imported,
                        data_only=data_only,
                        reserve_new=reserve_new,
                    )
                except INPUT_ERRORS as error:
                    item.gaps[_code(error)] += 1

        if time_ns() // SECOND >= expires:
            return stop("expired")
        if not any(set(item.gaps) & PENDING for item in results.values()):
            self._clear(task)
        if isinstance(request, MarketRequest) or any(
            item.gaps for item in results.values()
        ):
            return finish()
        data = request.to_canonical_dict()
        data["dataset_refs"] = [
            item.ref.to_dict() for item in results.values() if item.ref
        ]
        plan = StudyRequestV4.compile(encode(data), now_ts=time_ns() // SECOND)
        self.journal.put(f"frozen-{task}.json", encode({"key": plan.key}))
        return finish(plan)

    def _cached(self, batch: _Batch, now: int, *, data_only=False) -> ObjectRef | None:
        """Recover approved publications even when the owner journal was rebuilt."""
        from ..unified.cleaning import read_cleaning

        first = batch.bindings[0]
        coordinates = (kind(first), f"feeds/market/{batch.key}", 1)
        dev = self.publisher.development
        name = f"snapshot-{batch.key}.json"
        raw = self.journal.get(name)
        path = _manifest_relpath_for_ref(*coordinates)
        if not dev.exists(path):
            if raw is not None:
                raise SyncPending()
            return None
        manifest = PublishedSnapshotManifest.decode_and_verify(
            dev.get_bytes(path, max_bytes=32 * 1024**2)
        )
        env = manifest.envelope
        ref = env.ref
        if (
            (ref.kind, ref.id, ref.version) != coordinates
            or raw is not None
            and ObjectRef.from_dict(document(raw)) != ref
            or env.source != first.series.source
            or env.license != first.access.policy
            or env.quality_status != "verified"
            or env.review_state != "approved"
            or env.visibility_partition != "dev"
            or env.topics != tuple(sorted(topics(batch.bindings)))
            or manifest.frequency != first.part.frequency
        ):
            raise Blocked("identity_conflict")
        if not read_cleaning(dev, manifest):
            # A crash between the manifest and cleaning proof must resume publication.
            if raw is not None:
                raise SyncPending()
            return None
        self.publisher.verify_dev_input(ref, now, data_only=data_only)
        if raw is None:
            self.journal.put(name, encode(ref.to_dict()))
        return ref

    def _publish(
        self,
        key: str,
        bindings: list[Binding],
        cutoff: int,
        now: int,
        index: dict,
        imported: dict,
        *,
        data_only=False,
        reserve_new=False,
    ) -> ObjectRef:
        rows = []
        stored_cutoff = cutoff
        dependencies = []
        for b in bindings:
            if b.fingerprint in imported:
                reused = self.catalog.minute_input(
                    b, index, self.publisher, cutoff, now, data_only=data_only
                )
                if reused is None or reused[1] != imported[b.fingerprint]:
                    raise Blocked("identity_conflict")
                evidence, ref = reused
                dependencies.append(ref)
            else:
                evidence = self.catalog.read(b, now)
            if evidence is None:
                raise SyncPending()
            bound = (
                delivery_cutoff(self.journal, b, evidence, cutoff, now)
                if reserve_new
                else cutoff
            )
            stored_cutoff = max(stored_cutoff, bound)
            for row in bar_rows(b, evidence, bound):
                if (
                    not isinstance(row["exchange_ts_ns"], int)
                    or row["exchange_ts_ns"] > cutoff
                ):
                    raise Blocked("as_of")
                if len(rows) >= MAX_ROWS:
                    raise Blocked("limit")
                rows.append(row)
        first = bindings[0]
        proof = validate_rows(rows, bindings, stored_cutoff)
        # Same manifest bytes after a crash between upload and receipt.
        stamp = f"published-{key}.json"
        prior = self.journal.get(stamp)
        if prior is None:
            self.journal.put(stamp, encode({"at": now}))
        else:
            now = document(prior)["at"]
        columns = primary_key = None
        if kind(first) == "dataset_options":
            from ...data_layer.option_history.market import publication

            spec = publication(first)
            columns, primary_key = spec["columns"], spec["primary_key"]
        report = self.publisher.publish_dataset(
            export_target="research_node_cross_device" if data_only else "hosted_colab",
            kind=kind(first),
            topics=topics(bindings),
            columns=columns,
            primary_key=primary_key,
            object_id=f"feeds/market/{key}",
            version=1,
            source=first.series.source,
            license_policy=first.access.policy,
            dev_cutoff_ns=stored_cutoff,
            frequency=first.part.frequency,
            rows=rows,
            created_at_ns=now,
            dependencies=tuple(dependencies),
        )
        if not report.dev_manifest or report.holdout_manifest:
            raise Blocked("invalid")
        ref = report.dev_manifest.envelope.ref
        self.publisher.verify_dev_input(ref, time_ns(), data_only=data_only)
        from ..unified.cleaning import publish_cleaning

        publish_cleaning(self.publisher.development, report.dev_manifest, **proof)
        self.journal.put(f"snapshot-{key}.json", encode(ref.to_dict()))
        return ref
