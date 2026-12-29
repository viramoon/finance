"""Trusted market-data preflight for v4 drafts, before freezing the Drive plan."""

from collections import Counter, defaultdict
from collections.abc import Callable, Mapping
from dataclasses import dataclass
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
    SnapshotLicenseGateError,
    TransportUnavailableError,
)
from ...data_layer.task_demands import Blocked, Demand, cleanup, healthy
from .policy_grant import ensure_no_self_authorization
from .storage import Local
from .data_request import DataPlan
from .market_quality import delivery_cutoff, reserve, validate_rows


REASONS = {
    "catalog_missing": "历史标的目录未就绪",
    "unlisted": "该日期尚未上市、已退市或不在名录",
    "identity_conflict": "标的身份或版本不一致",
    "outside_lifecycle": "超出合约存续或可用历史范围",
    "ambiguous_source": "无法唯一确定行情口径",
    "basis_conflict": "价格或成交量口径不符",
    "insufficient_granularity": "可用行情粒度或深度不足",
    "permission": "缺少有效的研究或托管计算授权",
    "unconfigured": "所需行情尚未配置",
    "contract": "合约信息不一致",
    "as_of": "该研究时点尚不可见",
    "partial_coverage": "交易时段覆盖不完整",
    "no_observations": "未发现可用成交记录",
    "syncing": "等待归档或同步核验",
    "deferred": "等待采集资源或实时任务让行",
    "missing": "已登记待补交易日",
    "invalid": "数据核验未通过",
    "expired": "任务已过期",
    "limit": "请缩小研究范围或拆分任务",
}
SECOND = 1_000_000_000
MAX_ROWS = 500_000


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
        "state": "ready"
        if ready
        else (
            "pending" if set(gaps) <= {"syncing", "deferred", "missing"} else "blocked"
        ),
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
    dataset: ObjectRef | None = None


def _code(error: Exception) -> str:
    if isinstance(error, (SyncPending, OSError, TransportUnavailableError)):
        return "syncing"
    if isinstance(error, SnapshotLicenseGateError):
        return "permission"
    if isinstance(error, Blocked) and str(error) in REASONS:
        return str(error)
    return "invalid"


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
        for source in ("databento", "ibkr", "thetadata"):
            cleanup(self.catalog.sources.base, task, source)

    def prepare(self, draft: Mapping) -> Prepared:
        """Retry a draft until ready. Never re-resolve already frozen v4 inputs."""
        data = dict(draft)
        ensure_no_self_authorization(data)
        if data.get("dataset_refs", []) != []:
            raise ValueError("frozen input references cannot be replaced")
        parts = requirements(data.pop("market_requirements"))
        # Validate the complete v4 shape before recording interest. This symbolic
        # slot only satisfies the draft validator and is never sent to a worker.
        slot = ObjectRef(
            "dataset_bars", "feeds/market/pending", 1, "sha256:" + "0" * 64
        )
        data["dataset_refs"] = [slot.to_dict()]
        request = StudyRequestV4.compile(encode(data))
        if request.execution_venue != "hosted_colab":
            raise ValueError("market drafts require a hosted_colab plan")
        scope = [[p.asset.id, str(p.day), p.frequency] for p in parts]
        task = digest(encode([request.key, scope]))
        with self.journal.locked():
            return self._prepare(request, task, parts, time_ns())

    def prepare_data(self, request: DataPlan) -> Prepared:
        """Owner-only preparation. No compute identity, grants or workload in the wire format."""
        parts = requirements([request.requirement])
        with self.journal.locked():
            return self._prepare(request, request.key, parts, time_ns())

    def _prepare(
        self,
        request: StudyRequestV4 | DataPlan,
        task: str,
        parts: tuple[Part, ...],
        now: int,
    ) -> Prepared:
        frequencies = Counter(p.frequency for p in parts)
        count = len({p.asset for p in parts})
        verified = 0
        gaps = Counter()

        def result(plan=None):
            return Prepared(_status(frequencies, count, verified, gaps), plan)

        data_only = isinstance(request, DataPlan)
        reserve_new = data_only and self.reserve_new_history
        cutoff = (
            self.dev_cutoff_ns
            if isinstance(request, DataPlan)
            else min(self.dev_cutoff_ns, int(request.as_of_ns))
        )
        if request.expires_at <= now // SECOND or cutoff > now:
            self._clear(task)
            gaps["expired" if request.expires_at <= now // SECOND else "as_of"] = len(
                parts
            )
            return result()
        groups = defaultdict(list)
        for part in parts:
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
                groups[(b.series.identity, part.asset.kind, part.frequency)].append(b)
            except (ValueError, OSError) as error:
                gaps[_code(error)] += 1
        if data_only and len(groups) > 1:
            gaps["identity_conflict"] += 1
        if gaps or len(groups) > 64:
            self._clear(task)
            if len(groups) > 64:
                gaps["limit"] += 1
            return result()

        batches = {}
        for bindings in groups.values():
            policy = bindings[0].access.policy.to_dict()
            key = digest(encode([cutoff, policy, [b.fingerprint for b in bindings]]))
            if data_only:
                key = digest(encode(["data_only", key, reserve_new]))
            batches[key] = bindings
        # Keep the mapping even across retries while a partition is missing.
        try:
            audit = []
            for key, bindings in batches.items():
                first = bindings[0]
                selection = {
                    "snapshot": key,
                    "source": first.series.source,
                    "product": first.series.product,
                    "version": first.series.version,
                    "stream": first.access.feed.stream,
                    "basis": first.series.basis,
                    "volume": first.volume,
                    "frequency": first.part.frequency,
                    "partitions": [
                        [b.part.asset.id, str(b.part.day), b.definition]
                        for b in bindings
                    ],
                }
                audit.append(selection)
            self.journal.put(f"selection-{task}.json", encode(audit))
        except ValueError:
            self._clear(task)
            gaps["identity_conflict"] += 1
            return result()

        refs: dict[str, ObjectRef] = {}
        missing = {}
        index = None
        imported = {}
        for key, bindings in batches.items():
            try:
                ref = self._cached(key, now, data_only=data_only)
            except (ValueError, OSError) as error:
                gaps[_code(error)] += len(bindings)
                continue
            if ref is not None:
                refs[key] = ref
                verified += len(bindings)
                continue
            n = 0
            for b in bindings:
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
                        # Different requested granularities can require one native stream.
                        interest = (b.series.identity, b.part.asset.id, b.part.day)
                        missing.setdefault(interest, []).append(b)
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
                    verified += 1
                except (SyncPending, ValueError, OSError) as error:
                    gaps[_code(error)] += 1
        if gaps:
            if set(gaps) != {"syncing"}:
                self._clear(task)
            return result()
        if missing:
            demand = Demand(task, max(1, request.priority * 100), now // 1_000_000)
            for same in missing.values():
                b = same[0]
                try:
                    checked = time_ns()
                    if checked // SECOND >= request.expires_at:
                        self._clear(task)
                        gaps["expired"] += len(same)
                        return result()
                    if not healthy(self.health, b.need.source, checked // SECOND):
                        raise Blocked("deferred")
                    if reserve_new:
                        reserve(
                            self.journal,
                            b,
                            checked,
                            request.expires_at * SECOND,
                            self.catalog.sources.base,
                        )
                    self.catalog.queue(b, demand, checked, request.expires_at * SECOND)
                    gaps["missing"] += len(same)
                except (SyncPending, ValueError, OSError) as error:
                    gaps[_code(error)] += len(same)
            if data_only and set(gaps) - {"missing", "syncing", "deferred"}:
                self._clear(task)
            return result()

        self._clear(task)
        # Strict barrier: no publication while any requested partition is missing.
        try:
            for key, bindings in batches.items():
                if key not in refs:
                    refs[key] = self._publish(
                        key,
                        bindings,
                        cutoff,
                        now,
                        index or {},
                        imported,
                        data_only=data_only,
                    )
        except (SyncPending, ValueError, OSError) as error:
            gaps[_code(error)] += 1
            return result()
        if time_ns() // SECOND >= request.expires_at:
            gaps["expired"] += 1
            return result()
        if isinstance(request, DataPlan):
            return Prepared(result().status, dataset=next(iter(refs.values())))
        data = request.to_canonical_dict()
        data["dataset_refs"] = [refs[key].to_dict() for key in batches]
        plan = StudyRequestV4.compile(encode(data), now_ts=time_ns() // SECOND)
        self.journal.put(f"frozen-{task}.json", encode({"key": plan.key}))
        return result(plan)

    def _cached(self, key: str, now: int, *, data_only=False) -> ObjectRef | None:
        raw = self.journal.get(f"snapshot-{key}.json")
        if raw is None:
            return None
        ref = ObjectRef.from_dict(document(raw))
        if (ref.kind, ref.id, ref.version) != (
            "dataset_bars",
            f"feeds/market/{key}",
            1,
        ):
            raise Blocked("identity_conflict")
        self.publisher.verify_dev_input(ref, now, data_only=data_only)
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
                if data_only and self.reserve_new_history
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
        proof = {}
        if data_only:
            proof = validate_rows(rows, bindings, stored_cutoff)
            # Same manifest bytes after a crash between upload and receipt.
            stamp = f"published-{key}.json"
            prior = self.journal.get(stamp)
            if prior is None:
                self.journal.put(stamp, encode({"at": now}))
            else:
                now = document(prior)["at"]
        report = self.publisher.publish_dataset(
            export_target="research_node_cross_device" if data_only else "hosted_colab",
            kind="dataset_bars",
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
        if data_only:
            from ..unified.cleaning import publish_cleaning

            publish_cleaning(self.publisher.development, report.dev_manifest, **proof)
        self.journal.put(f"snapshot-{key}.json", encode(ref.to_dict()))
        return ref
