"""Local append-only audit journal for an explicitly reviewed F8 catalog.

Only offline Python callers supply typed evaluations. The command-line reader
cannot manufacture a transition and a distributed receipt cannot select a factor.
"""

from collections.abc import Mapping
from dataclasses import dataclass, fields, is_dataclass
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
import re
import time

from ...core.research_plan import (
    MAX_PART,
    MAX_RECORD,
    check_digest,
    check_int,
    decode,
    digest,
    encode,
    verify,
)
from ...core.study_evidence import load_request, timestamp
from ...domain.factor_approvals import FactorResearchCatalog, ResearchState
from ...domain.factor_evaluation import (
    Distribution,
    EvaluationWindow,
    FactorEvaluation,
    PortfolioPeriod,
    PortfolioSummary,
    SessionEvaluation,
    WindowEvaluation,
)
from ...domain.factor_read import (
    FactorReadEvaluation,
    FactorReadPermission,
    publish_factor_read_snapshot,
)
from ...domain.research_factors import FactorDefinition
from .exchange import Release, engine, private_json
from .reporting import evidence_record
from .storage import Local, external

EMPTY = "0" * 64
# This budget applies only to a single private F8 evaluation. The journal,
# linked studies and API projection keep their own limits.
MAX_EVALUATION_PARTS = 4
TYPES: dict[str, type] = {
    cls.__name__: cls
    for cls in (
        Distribution,
        EvaluationWindow,
        FactorEvaluation,
        PortfolioPeriod,
        PortfolioSummary,
        SessionEvaluation,
        WindowEvaluation,
        FactorDefinition,
    )
}


def _freeze(value):
    """Preserve decimal scale, date semantics, typed parameters and integer horizons."""
    if value is None or type(value) in (bool, str, int):
        return value
    if type(value) is Decimal and value.is_finite():
        return ["decimal", str(value)]
    if isinstance(value, date):
        return [type(value).__name__, value.isoformat()]
    if isinstance(value, tuple):
        return ["tuple", [_freeze(x) for x in value]]
    if isinstance(value, Mapping):
        return ["mapping", [[_freeze(k), _freeze(value[k])] for k in sorted(value)]]
    name = type(value).__name__
    if is_dataclass(value) and TYPES.get(name) is type(value):
        return [
            name,
            {
                field.name: _freeze(getattr(value, field.name))
                for field in fields(value)
                if field.init
            },
        ]
    raise ValueError("Unsupported factor evidence type")


def _read(value):
    if value is None or type(value) in (bool, str, int):
        return value
    if not isinstance(value, list) or len(value) != 2:
        raise ValueError("Unknown factor encoding")
    tag, data = value
    if tag == "decimal":
        return Decimal(data)
    if tag == "datetime":
        return datetime.fromisoformat(data)
    if tag == "date":
        return date.fromisoformat(data)
    if tag == "tuple":
        return tuple(_read(x) for x in data)
    if tag == "mapping":
        return {_read(k): _read(v) for k, v in data}
    if tag not in TYPES or not isinstance(data, dict):
        raise ValueError("Unknown evidence type")
    return TYPES[tag](**{k: _read(v) for k, v in data.items()})


def _thaw(raw, kind):
    result = _read(raw)
    if type(result) is not kind or encode(_freeze(result)) != encode(raw):
        raise ValueError("Inconsistent factor evidence")
    return result


def _store_evaluation(store: Local, raw: bytes) -> str:
    """Keep the journal identity equal to the digest of the full typed report."""
    if len(raw) > MAX_EVALUATION_PARTS * MAX_PART:
        raise ValueError("Oversized factor evaluation")
    key = digest(raw)
    if len(raw) > MAX_PART:
        parts = []
        for offset in range(0, len(raw), MAX_PART):
            data = raw[offset : offset + MAX_PART]
            part = digest(data)
            store.write_part(f"evaluation-part-{part}.bin", data)
            parts.append(part)
        raw = encode(
            {"schema": "factor-evaluation-parts.v1", "size": len(raw), "parts": parts}
        )
    store.put(f"evaluation-{key}.json", raw)
    return key


def _load_evaluation(store: Local, key: str) -> bytes:
    blob = store.require(f"evaluation-{check_digest(key)}.json", MAX_PART)
    # The original typed encoding always starts with an array. Only a bounded
    # object can be a part index. Never interpret a damaged report as a prefix.
    if not blob.startswith(b"{"):
        return verify(blob, key)
    if len(blob) > MAX_RECORD:
        raise ValueError("Oversized factor evaluation index")
    index = decode(blob)
    if (
        set(index) != {"schema", "size", "parts"}
        or index["schema"] != "factor-evaluation-parts.v1"
    ):
        raise ValueError("Invalid factor evaluation index")
    size, parts = index["size"], index["parts"]
    check_int(size, low=MAX_PART + 1, high=MAX_EVALUATION_PARTS * MAX_PART)
    if not isinstance(parts, list) or len(parts) != (size - 1) // MAX_PART + 1:
        raise ValueError("Invalid factor evaluation part count")
    blocks = []
    for i, part in enumerate(parts):
        limit = min(MAX_PART, size - i * MAX_PART)
        data = store.require(f"evaluation-part-{check_digest(part)}.bin", limit)
        if len(data) != limit:
            raise ValueError("Invalid factor evaluation part size")
        blocks.append(verify(data, part))
    return verify(b"".join(blocks), key)


def study_reference(raw: bytes, definition: FactorDefinition) -> str:
    """Bind an existing daily evidence object. Independent IC is still required."""
    if len(raw) > MAX_PART:
        raise ValueError("Study report too large")
    report = decode(raw)
    if (
        report["schema"] != "study-evidence.v2"
        or report["source"] != "parquet"
        or report["plan"]["source_sha256"] != definition.data_version
        or report["verdict"] != "inconclusive"
    ):
        raise ValueError("Only matching, unrejected daily evidence may be linked")
    request = load_request(encode(report["spec"]), report["request"])
    if request.schema != "research.v2" or request.snapshot != digest(
        encode(report["plan"])
    ):
        raise ValueError("Unexpected study binding")
    check_digest(report["selection"])
    check_digest(report["receipt"])
    release = {
        "request": report["spec"],
        "plan": report["plan"],
        "engine": engine(),
        "protocol": report["protocol"],
    }
    m = Release.load(release)
    if m.key != report["release"]:
        raise ValueError("Wrong study release")
    if not isinstance(report.get("candidates"), list) or not isinstance(
        report.get("final"), dict
    ):
        raise ValueError("Incomplete daily evidence")
    accepted = {row["lag"]: row["result"] for row in report["candidates"]}
    if encode(evidence_record(m, accepted, report["final"])) != raw:
        raise ValueError("Daily report differs from the frozen receipts")
    return "study:" + digest(raw)


@dataclass(frozen=True)
class CatalogView:
    head: str
    revision: int
    catalog: FactorResearchCatalog
    keys: tuple[tuple[str, str], ...]
    evaluations: tuple[FactorReadEvaluation, ...]

    def brief(self):
        return {
            "head": self.head,
            "revision": self.revision,
            "versions": len(self.keys),
            "evaluations": len(self.evaluations),
        }


class DurableFactorCatalog:
    """Use a dedicated 0700 directory. Keep the latest head in a separate audit record."""

    def __init__(self, root: Path):
        if not external(root).is_dir():
            raise ValueError("Create a separate private factor audit directory")
        self.store = Local(root)

    def _apply(self, catalog, keys, evaluations, record):
        if not re.fullmatch("[a-z][a-z0-9-]{0,47}", record["reviewer"]):
            raise ValueError("Supply an offline reviewer role")
        timestamp(record["recorded_ns"])
        item = record["action"]
        if set(item) in ({"register"}, {"register", "approval_horizon"}):
            definition = _thaw(item["register"], FactorDefinition)
            key = definition.factor_id, definition.version
            if key in keys:
                raise ValueError("Definition already registered")
            catalog.register(
                definition, approval_horizon=item.get("approval_horizon", 1)
            )
            keys.add(key)
            return
        if set(item) != {
            "factor_id",
            "version",
            "from",
            "state",
            "reason",
            "evidence_ref",
            "evaluation",
            "study",
        }:
            raise ValueError("Invalid approval action")
        key = item["factor_id"], item["version"]
        entry = catalog.get(*key)
        if entry.state != item["from"]:
            raise ValueError("Outdated approval")
        ref = item["evidence_ref"]
        if item["study"] is not None:
            raw = verify(
                self.store.require(
                    f"linked-{check_digest(item['study'])}.json", MAX_PART
                ),
                item["study"],
            )
            if ref != study_reference(raw, entry.definition):
                raise ValueError("Wrong study reference")
        elif ref is not None and ref.startswith("study:"):
            raise ValueError("Supply the approved daily report bytes")
        evidence = item["evaluation"]
        report = None
        if evidence is not None:
            blob = _load_evaluation(self.store, evidence)
            report = _thaw(decode(blob), FactorEvaluation)
            if report.definition != entry.definition:
                raise ValueError("Evaluation belongs to another factor version")
            evaluations[evidence] = FactorReadEvaluation(evidence, report)
        catalog.transition(
            *key,
            ResearchState(item["state"]),
            reason=item["reason"],
            evidence_ref=ref,
            report=report,
        )

    def _view(self, expected: str | None):
        catalog = FactorResearchCatalog()
        keys = set()
        evaluations = {}
        previous = EMPTY
        entries = sorted(self.store.root.glob("review-*"))
        if len(entries) > 10000:
            raise ValueError("Archive the review journal")
        for i, path in enumerate(entries, 1):
            raw = self.store.require(path.name)
            body = decode(raw)
            key = digest(raw)
            if (
                path.name != f"review-{i:08d}-{key}.json"
                or set(body)
                != {"schema", "previous", "reviewer", "recorded_ns", "action"}
                or body["schema"] != "factor-review.v1"
                or body["previous"] != previous
            ):
                raise ValueError("Broken review chain")
            self._apply(catalog, keys, evaluations, body)
            previous = key
        if expected is not None and previous != check_digest(expected):
            raise ValueError("Review head changed or missing")
        return CatalogView(
            previous,
            len(entries),
            catalog,
            tuple(sorted(keys)),
            tuple(evaluations.values()),
        )

    def read(self, *, expected: str | None = None) -> CatalogView:
        with self.store.locked():
            return self._view(expected)

    def _append(self, current, reviewer, item):
        if current.revision >= 10000:
            raise ValueError("Review journal full")
        body = {
            "schema": "factor-review.v1",
            "previous": current.head,
            "action": item,
            "reviewer": reviewer,
            "recorded_ns": str(time.time_ns()),
        }
        raw = encode(body)
        if len(raw) > 65536:
            raise ValueError("Oversized approval")
        self._apply(current.catalog, set(current.keys), {}, body)
        key = digest(raw)
        self.store.put(f"review-{current.revision + 1:08d}-{key}.json", raw)
        return key

    def register(
        self,
        definition: FactorDefinition,
        *,
        expected: str,
        reviewer: str,
        approval_horizon: int = 1,
    ) -> str:
        with self.store.locked():
            current = self._view(check_digest(expected))
            # Validate before omitting the default: True compares equal to 1.
            current.catalog.register(definition, approval_horizon=approval_horizon)
            if (definition.factor_id, definition.version) in current.keys:
                return expected
            action = {"register": _freeze(definition)}
            if approval_horizon != 1:
                action["approval_horizon"] = approval_horizon
            return self._append(current, reviewer, action)

    def transition(
        self,
        factor_id: str,
        version: str,
        state: ResearchState,
        *,
        expected: str,
        reviewer: str,
        reason: str,
        evidence_ref: str | None = None,
        report: FactorEvaluation | None = None,
        study: bytes | None = None,
    ) -> str:
        with self.store.locked():
            current = self._view(check_digest(expected))
            entry = current.catalog.get(factor_id, version)
            related = None
            if study is not None:
                if evidence_ref is not None:
                    raise ValueError("Only one reference per decision")
                evidence_ref = study_reference(study, entry.definition)
                related = digest(study)
            # Apply the domain guard before writing any evidence.
            current.catalog.transition(
                factor_id,
                version,
                state,
                reason=reason,
                evidence_ref=evidence_ref,
                report=report,
            )
            evidence = None
            if report is not None:
                if (
                    not isinstance(report, FactorEvaluation)
                    or report.definition != entry.definition
                ):
                    raise ValueError("Unexpected factor evidence")
                evidence = _store_evaluation(self.store, encode(_freeze(report)))
            if study is not None:
                self.store.put(f"linked-{related}.json", study)
            return self._append(
                self._view(expected),
                reviewer,
                {
                    "factor_id": factor_id,
                    "version": version,
                    "from": entry.state.value,
                    "state": state.value,
                    "reason": reason,
                    "evidence_ref": evidence_ref,
                    "evaluation": evidence,
                    "study": related,
                },
            )

    def publish(self, data_root: Path, approval: Path):
        if (
            not external(data_root).is_dir()
            or self.store.root.is_relative_to(data_root)
            or data_root.is_relative_to(self.store.root)
            or external(approval).is_relative_to(data_root)
        ):
            raise PermissionError(
                "Keep the private approval store outside the read root"
            )
        with self.store.locked():
            grant = private_json(approval)
            if (
                set(grant)
                != {"schema", "head", "prior_digest", "as_of", "expires_at", "items"}
                or grant["schema"] != "factor-publication.v1"
                or type(grant["expires_at"]) is not int
                or not time.time() < grant["expires_at"] <= 2**40
                or not isinstance(grant["items"], list)
            ):
                raise PermissionError("Review the entire local publication")
            as_of = datetime.fromisoformat(grant["as_of"])
            if as_of.utcoffset() is None or as_of.timestamp() > time.time():
                raise ValueError("Invalid publication time")
            view = self._view(check_digest(grant["head"]))
            permissions = {}
            for row in grant["items"]:
                if not isinstance(row, dict) or set(row) != {
                    "factor_id",
                    "version",
                    "license",
                    "record_local",
                    "derive_non_display",
                    "redistribute",
                }:
                    raise PermissionError("Review all local publication rights")
                item = dict(row)
                key = item.pop("factor_id"), item.pop("version")
                if key in permissions:
                    raise ValueError("Duplicate permission")
                permissions[key] = FactorReadPermission(**item)

            def authorize():
                if (
                    encode(private_json(approval)) != encode(grant)
                    or time.time() >= grant["expires_at"]
                ):
                    raise PermissionError("Publication approval changed or expired")

            snapshots: list[str] = []
            publish_factor_read_snapshot(
                data_root,
                as_of=as_of,
                permissions=permissions,
                factors=[view.catalog.get(*key) for key in view.keys],
                evaluations=view.evaluations,
                prior_digest=check_digest(grant["prior_digest"]),
                authorize=authorize,
                receipt=snapshots.append,
            )
            (published,) = snapshots
            return view.brief() | {"snapshot": published}
