"""Publish reviewed F8 catalog entries and evaluation summaries for the local API."""

from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal
import fcntl
from hashlib import sha256
import json
import os
from pathlib import Path
import re
from tempfile import NamedTemporaryFile

from ..core.read_projection import publish_bytes
from .factor_evaluation import FactorEvaluation
from .factor_projection import evaluation_series, factor_reference, original_summary
from .factor_approvals import RegisteredFactor, ResearchState
from .research_factors import FactorDefinition, _FACTOR_ID, _FACTOR_VERSION


SNAPSHOT_PATH = Path("finance-state/factor-research/read-v1.json")
MAX_BYTES = 4 * 1024 * 1024
MAX_EVALUATION_BYTES = 16 * 1024 * 1024
_SOURCE_COMMIT = re.compile(r"[0-9a-f]{40}")


@dataclass(frozen=True)
class FactorReadPermission:
    """Reviewed permission for all inputs to this factor version."""

    license: str
    record_local: bool
    derive_non_display: bool
    redistribute: bool = False

    def _wire(self, expected_license: str | None):
        if (
            not isinstance(self.license, str)
            or not self.license.strip()
            or (expected_license is not None and self.license != expected_license)
            or self.record_local is not True
            or self.derive_non_display is not True
            or self.redistribute is not False
        ):
            raise ValueError(
                "Factor read publication requires matching local recording and derivation permission"
            )
        return {
            "license": self.license,
            "record_local": self.record_local,
            "derive_non_display": self.derive_non_display,
            "redistribute": self.redistribute,
        }


@dataclass(frozen=True)
class FactorReadEvaluation:
    evaluation_id: str
    report: FactorEvaluation


def _parameter_wire(value):
    if type(value) is bool:
        return {"kind": "boolean", "value": value}
    if type(value) is int:
        return {"kind": "integer", "value": str(value)}
    if isinstance(value, Decimal):
        return {"kind": "decimal", "value": _decimal_wire(value)}
    return {"kind": "text", "value": value}


def _decimal_wire(value: Decimal | None) -> str | None:
    if value is None:
        return None
    if not value.is_finite():
        raise ValueError("A published research metric must be finite")
    _, digits, exponent = value.as_tuple()
    # Check length before converting an accidentally enormous exponent to fixed-point text.
    if max(len(digits) + max(exponent, 0), -exponent + 1) + 2 > MAX_BYTES:
        raise ValueError("Research Decimal text exceeds the snapshot size limit")
    return format(value, "f")


def _permission(permissions, key, expected_license):
    permission = permissions.get(key)
    if not isinstance(permission, FactorReadPermission):
        raise ValueError(
            "Provide reviewed read permission for each factor version and evaluation peer"
        )
    return permission._wire(expected_license)


def _definition_key(definition: FactorDefinition) -> tuple[str, str]:
    return definition.factor_id, definition.version


def _factor_item(entry: RegisteredFactor, access):
    definition = entry.definition
    return {
        "factor_id": definition.factor_id,
        "version": definition.version,
        "state": entry.state.value,
        "access": access,
        "selectable_for_backtest": entry.state == ResearchState.BACKTEST_SELECTABLE,
        "tradable": False,
        "details": {
            "kind": "factor",
            "definition": definition.definition,
            "parameters": {
                name: _parameter_wire(value)
                for name, value in definition.parameters.items()
            },
            "unit": definition.unit,
            "asset_scope": list(definition.asset_scope),
            "data_version": definition.data_version,
            "availability_rule": definition.availability_rule,
            "missing_policy": definition.missing_policy,
            "warmup_sessions": str(definition.warmup_sessions),
            **(
                {"approval_horizon": entry.approval_horizon}
                if entry.approval_horizon != 1
                else {}
            ),
            "history": [
                {
                    "previous": change.previous.value,
                    "current": change.current.value,
                    "reason": change.reason,
                    "evidence_ref": change.evidence_ref,
                }
                for change in entry.history
            ],
        },
    }


def _historical_item(repo_root: Path, permissions):
    from ..data_layer.historical_research import load_factor_momentum_registration

    root = repo_root.resolve()
    entry = load_factor_momentum_registration(root)
    if (
        not _FACTOR_ID.fullmatch(entry.id)
        or not _FACTOR_VERSION.fullmatch(entry.version)
        or not _SOURCE_COMMIT.fullmatch(entry.source_commit)
    ):
        raise ValueError("Invalid historical research identity")
    decision = entry.decision
    return {
        "factor_id": entry.id,
        "version": entry.version,
        "state": entry.state,
        "access": _permission(permissions, (entry.id, entry.version), None),
        "selectable_for_backtest": entry.selectable_for_backtest,
        "tradable": entry.tradable,
        "details": {
            "kind": "historical_research",
            "source_commit": entry.source_commit,
            "summary_ref": entry.summary.relative_to(root).as_posix(),
            "decision": {
                "verdict": decision.verdict,
                "passed": decision.passed,
                "cost_bps": str(decision.cost_bps),
                "rule": decision.rule,
                "comparisons": {
                    name: {
                        "main_sharpe": _decimal_wire(row.main_sharpe),
                        "static_sharpe": _decimal_wire(row.static_sharpe),
                        "difference": _decimal_wire(row.difference),
                        "outperformance": row.outperformance,
                        "flip": row.flip,
                    }
                    for name, row in decision.comparisons.items()
                },
            },
        },
    }


def _evaluation_item(item: FactorReadEvaluation, registered, permissions, definitions):
    evaluation_id, report = item.evaluation_id, item.report
    if not isinstance(evaluation_id, str) or not _FACTOR_ID.fullmatch(evaluation_id):
        raise ValueError("Invalid evaluation_id")
    factor_id, version = key = _definition_key(report.definition)
    if key not in registered or registered[key].definition != report.definition:
        raise ValueError(
            "Published evaluation must match a registered factor and data version"
        )
    access = _permission(permissions, key, report.definition.license)
    peers = {}
    for peer in report.peer_definitions:
        peer_key = _definition_key(peer)
        name = "@".join(peer_key)
        if name in peers:
            raise ValueError("Duplicate evaluation peer")
        if definitions.setdefault(peer_key, peer) != peer:
            raise ValueError("Conflicting evaluation peer definition")
        peers[name] = {
            "factor_id": peer.factor_id,
            "version": peer.version,
            "data_version": peer.data_version,
            "access": _permission(permissions, peer_key, peer.license),
        }
    # Select aggregate fields before serializing so per-asset evidence never reaches the handoff.
    windows = []
    for row in report.windows:
        redundancy = {}
        for name, result in row.redundancy.items():
            if name not in peers:
                raise ValueError(
                    "Each redundancy statistic requires a declared evaluation peer with permission"
                )
            redundancy[name] = _distribution(result)
        windows.append(
            {
                "window": _window_bounds(row.window),
                **evaluation_series(row, _decimal_wire),
                "factor_coverage": _decimal_wire(row.factor_coverage),
                "scored_coverage": _decimal_wire(row.scored_coverage),
                "ic": {
                    str(horizon): _distribution(result)
                    for horizon, result in row.ic.items()
                },
                "redundancy": redundancy,
                "quantiles": [_portfolio_summary(result) for result in row.quantiles],
                "benchmark": _portfolio_summary(row.benchmark),
                "gross_information": _distribution(row.gross_information),
                "net_information": _distribution(row.net_information),
            }
        )
    return {
        "factor_id": factor_id,
        "version": version,
        "data_version": report.definition.data_version,
        "evaluation_id": evaluation_id,
        "access": access,
        "peer_factors": list(peers.values()),
        "cost_bps": _decimal_wire(report.cost_bps),
        "quantile_count": report.quantile_count,
        "windows": windows,
    }


def _window_bounds(window):
    return {
        "name": window.name,
        "phase": window.phase,
        "start": window.start.isoformat(),
        "end": window.end.isoformat(),
    }


def _distribution(result):
    return {
        "count": result.count,
        "mean": _decimal_wire(result.mean),
        "sample_std": _decimal_wire(result.sample_std),
        "ratio": _decimal_wire(result.ratio),
    }


def _portfolio_summary(result):
    return {
        "periods": result.periods,
        "gross_observations": result.gross_observations,
        "net_observations": result.net_observations,
        "turnover_observations": result.turnover_observations,
        "cumulative_gross_return": _decimal_wire(result.cumulative_gross_return),
        "cumulative_net_return": _decimal_wire(result.cumulative_net_return),
        "total_turnover": _decimal_wire(result.total_turnover),
        "total_fee_fraction": _decimal_wire(result.total_fee_fraction),
    }


def _preserve_reviewed(path, prior_digest, as_of, permissions, factors, evaluations):
    """Carry forward only the exact locally reviewed generation and grants."""
    if not re.fullmatch("[a-f0-9]{64}", prior_digest):
        raise ValueError("Expected the previous snapshot digest")
    if not path.exists():
        if prior_digest != "0" * 64:
            raise ValueError("Missing previous factor publication")
        return
    if not path.is_file() or path.stat().st_nlink != 1:
        raise ValueError("Unsafe previous snapshot")
    with path.open("rb") as stream:
        raw = stream.read(MAX_BYTES + 1)
    if len(raw) > MAX_BYTES or sha256(raw).hexdigest() != prior_digest:
        raise ValueError("Review the current snapshot before merging")
    old = json.loads(raw)
    if (
        set(old) != {"schema_version", "as_of", "factors", "evaluations"}
        or old["schema_version"] != 1
        or datetime.fromisoformat(old["as_of"]) > as_of
    ):
        raise ValueError("Stale publication or unexpected factor schema")

    def check(record):
        key = record["factor_id"], record["version"]
        if (
            _permission(permissions, key, record["access"]["license"])
            != record["access"]
            or not _FACTOR_ID.fullmatch(key[0])
            or not _FACTOR_VERSION.fullmatch(key[1])
        ):
            raise ValueError("Reauthorize all retained entries and peers")
        return key

    seen = set()
    for previous in old["factors"]:
        key = check(previous)
        if key in seen or previous["tradable"] is not False:
            raise ValueError("Invalid previous factor record")
        seen.add(key)
        current = factors.setdefault(key, previous)
        if current == previous or (
            "object_ref" not in previous
            and {k: v for k, v in current.items() if k != "object_ref"} == previous
        ):
            continue
        before, after = previous["details"], current["details"]
        if (
            before["kind"] != "factor"
            or after["kind"] != "factor"
            or (before | {"history": []}) != (after | {"history": []})
            or len(before["history"]) >= len(after["history"])
            or after["history"][: len(before["history"])] != before["history"]
        ):
            raise ValueError("Cannot replace a definition or roll back an approval")
    reports = set()
    for row in old["evaluations"]:
        factor = check(row)
        for peer in row["peer_factors"]:
            check(peer)
        if "series_sha256" in row:
            row = _restore_page(path, row)
        key = (*factor, row["evaluation_id"])
        if (
            key in reports
            or factor not in seen
            or factors[factor]["details"]["data_version"] != row["data_version"]
            or (
                evaluations.setdefault(key, row) != row
                and ("object_ref" in row or original_summary(evaluations[key]) != row)
            )
        ):
            raise ValueError("Conflict in previous evaluation")
        reports.add(key)


def publish_factor_read_snapshot(
    data_root: Path,
    *,
    as_of: datetime,
    permissions: Mapping[tuple[str, str], FactorReadPermission],
    factors: Iterable[RegisteredFactor] = (),
    evaluations: Iterable[FactorReadEvaluation] = (),
    historical_repo_root: Path | None = None,
    prior_digest: str | None = None,
    authorize: Callable[[], None] | None = None,
    receipt: Callable[[str], None] | None = None,
) -> Path:
    """Write one complete read snapshot from reviewed offline outputs under an explicit data root."""
    if not data_root.is_absolute() or not data_root.is_dir():
        raise ValueError("Use an existing absolute data root")
    if not isinstance(as_of, datetime) or as_of.utcoffset() is None:
        raise ValueError("as_of must be a timezone-aware publication timestamp")

    registered = {}
    factor_items = {}
    for entry in factors:
        key = _definition_key(entry.definition)
        if key in registered:
            raise ValueError("Duplicate factor version")
        registered[key] = entry
        factor_items[key] = _factor_item(
            entry, _permission(permissions, key, entry.definition.license)
        )
    if historical_repo_root is not None:
        historical = _historical_item(historical_repo_root, permissions)
        key = historical["factor_id"], historical["version"]
        if key in factor_items:
            raise ValueError("Historical registration conflicts with a factor version")
        factor_items[key] = historical

    definitions = {key: entry.definition for key, entry in registered.items()}
    evaluation_items = {}
    for entry in evaluations:
        item = _evaluation_item(entry, registered, permissions, definitions)
        key = item["factor_id"], item["version"], item["evaluation_id"]
        if key in evaluation_items:
            raise ValueError("Duplicate evaluation ID for a factor version")
        evaluation_items[key] = item

    for record in (*factor_items.values(), *evaluation_items.values()):
        record.update(factor_reference(record))
    path = data_root / SNAPSHOT_PATH
    if any(p.is_symlink() for p in (path, *path.parents)):
        raise ValueError("Use a real factor read directory")
    path.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(path.parent, os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        if prior_digest is not None:
            _preserve_reviewed(
                path, prior_digest, as_of, permissions, factor_items, evaluation_items
            )
        # Retained main records still expose all definition fields. A peer
        # cited only by old reports retains just its data version and access.
        for key in definitions.keys() - registered.keys():
            if key in factor_items:
                previous = factor_items[key]
                # A peer declaration carries the definition only. Preserve the
                # approval horizon of its separately registered main record.
                peer = RegisteredFactor(
                    definitions[key],
                    approval_horizon=previous["details"].get("approval_horizon", 1),
                )
                details = _factor_item(peer, previous["access"])["details"]
                if (previous["details"] | {"history": []}) != details:
                    raise ValueError("Conflicting evaluation peer definition")

        identities = {
            key: (item["details"].get("data_version"), item["access"])
            for key, item in factor_items.items()
        }
        for evaluation in evaluation_items.values():
            for peer in evaluation["peer_factors"]:
                key = peer["factor_id"], peer["version"]
                identity = peer["data_version"], peer["access"]
                if identities.setdefault(key, identity) != identity:
                    raise ValueError("Conflicting evaluation peer metadata")
        expected = _replace(path, as_of, factor_items, evaluation_items, authorize)
        os.fsync(fd)
        # A second approved writer may publish immediately after unlock.
        # Bind any receipt to the bytes checked back under this directory lock.
        with path.open("rb") as published:
            if published.read(MAX_BYTES + 1) != expected:
                raise ValueError("Published factor snapshot differs")
        if receipt is not None:
            receipt(sha256(expected).hexdigest())
    finally:
        os.close(fd)
    return path


def _packed(body):
    return json.dumps(
        body, ensure_ascii=False, allow_nan=False, sort_keys=True, separators=(",", ":")
    ).encode()


def _summary(item, digest):
    return {
        **original_summary(item),
        **({"object_ref": item["object_ref"]} if "object_ref" in item else {}),
        "series_sha256": digest,
    }


def _restore_page(path, row):
    key = row["series_sha256"]
    if not isinstance(key, str) or not re.fullmatch("[a-f0-9]{64}", key):
        raise ValueError("Invalid evaluation key")
    page = path.parent / "evaluations" / f"{key}.json"
    if (
        page.parent.is_symlink()
        or page.is_symlink()
        or not page.is_file()
        or page.stat().st_nlink != 1
    ):
        raise ValueError("Unsafe previous evaluation")
    with os.fdopen(os.open(page, os.O_RDONLY | os.O_NOFOLLOW), "rb") as src:
        raw = src.read(MAX_EVALUATION_BYTES + 1)
    if len(raw) > MAX_EVALUATION_BYTES or sha256(raw).hexdigest() != key:
        raise ValueError("Corrupt previous evaluation")
    item = json.loads(raw)
    if "series_sha256" in item or _summary(item, key) != row:
        raise ValueError("Inconsistent previous evaluation")
    return item


def _replace(path, as_of, factor_items, evaluation_items, authorize):
    records = [evaluation_items[key] for key in sorted(evaluation_items)]
    snapshot = {
        "schema_version": 1,
        "as_of": as_of.astimezone(UTC).isoformat(),
        "factors": [factor_items[key] for key in sorted(factor_items)],
        "evaluations": records,
    }
    # Keep small v1 snapshots self-contained. Large observations are private
    # immutable pages reachable only through this same reviewed index.
    split = set()
    size = 0
    for index, row in enumerate(records):
        raw = _packed(row)
        if len(raw) > MAX_EVALUATION_BYTES:
            raise ValueError("Evaluation exceeds 16 MiB")
        size += len(raw)
        if len(raw) >= 512 * 1024:
            split.add(index)
    if size > MAX_BYTES or not split and len(_packed(snapshot)) >= MAX_BYTES:
        split.update(range(len(records)))
    if split:
        if authorize is not None:
            authorize()
        for index in sorted(split):
            row = records[index]
            raw = _packed(row)
            key = sha256(raw).hexdigest()
            publish_bytes(
                path.parent / "evaluations" / f"{key}.json",
                raw,
                limit=MAX_EVALUATION_BYTES,
                immutable=True,
            )
            records[index] = _summary(row, key)
    payload = _packed(snapshot) + b"\n"
    if len(payload) > MAX_BYTES:
        raise ValueError("Factor read index exceeds 4 MiB")

    with NamedTemporaryFile(
        dir=path.parent, prefix=".read-v1-", delete_on_close=False
    ) as pending:
        pending.write(payload)
        pending.flush()
        os.fsync(pending.fileno())
        pending.close()
        if authorize is not None:
            authorize()
        os.replace(pending.name, path)
    return payload
