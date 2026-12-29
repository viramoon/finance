"""Offline production of pinned screener sections and exact correlation tiles.

The caller supplies the *current* local catalog, the already computed scores
and the checked wall clock. No subscriptions, downloads or approval writes.
"""

from collections.abc import Mapping, Sequence
from datetime import UTC, date, datetime
from decimal import Decimal
from hashlib import sha256
from pathlib import Path
import re

from ...core.epoch import unix_nanos
from ...core.object_ref import CatalogIndex, Envelope, ObjectRef
from ...core.read_projection import display_text, exact_text, histogram, publish_bytes
from ...core.research_plan import check_int, decode, encode
from ...core.study_v4 import VERIFICATION_MODES
from ...domain.factor_corr_matrix import encode_correlation_tile_payload
from ...domain.matrix_factor_correlation import ComputedCorrelationMatrixBundle


def _display(catalog: CatalogIndex, ref: ObjectRef, checked_ns: int) -> Envelope:
    unix_nanos(checked_ns)
    stack = [ref]
    checked = set()
    while stack:
        item = stack.pop()
        if item in checked:
            continue
        current = catalog.get(item)
        if (
            current is None
            or current.visibility_partition != "dev"
            or current.quality_status not in {"verified", "synthetic"}
            or current.review_state == "revoked"
            or current.as_of_ns > checked_ns
            or not current.license.display_allowed
            or not current.license.is_active(checked_ns)
        ):
            raise ValueError("Unapproved display dependency")
        for dep in current.dependencies:
            parent = catalog.get(dep)
            if parent is None or not current.license.is_compatible_downstream(
                parent.license
            ):
                raise ValueError("Invalid display permission chain")
            stack.append(dep)
        checked.add(item)
    envelope = catalog.get(ref)
    if envelope is None:
        raise ValueError("Missing pinned object")
    return envelope


def publish_correlations(
    data_root: Path,
    bundle: ComputedCorrelationMatrixBundle,
    *,
    catalog: CatalogIndex,
    checked_ns: int,
) -> Path:
    """Commit exactly the bytes bound to the kernel's matrix ref; publish the index last."""
    matrix = bundle.matrix
    env = _display(catalog, bundle.matrix_ref, checked_ns)
    if (
        env != matrix.envelope
        or bundle.aggregate_receipt.actual_backend != "decimal_exact"
        or not bundle.aggregate_receipt.spotcheck_passed
        # The legacy reuse audit lacks per-tile backend evidence.
        or bundle.reused_tile_coords
        or not bundle.shard_receipts
        or any(
            r.actual_backend != "decimal_exact" or not r.spotcheck_passed
            for r in bundle.shard_receipts
        )
    ):
        raise ValueError("Requires verified exact correlation computation")
    commitment = {
        key: value
        for key, value in matrix.to_dict().items()
        if key not in {"schema_version", "envelope", "max_allowed_abs_diff"}
    }
    commitment.update(
        observations=list(bundle.observation_digests),
        matrix_id=env.ref.id,
        matrix_version=env.ref.version_key,
    )
    manifest = encode(commitment)
    env.ref.verify_bytes(manifest)
    directory = (
        data_root / "finance-state/factor-research/correlations" / env.ref.hex_digest
    )
    for coords, descriptor in matrix.tiles.items():
        tile = bundle.tile_store.read_tile(coords, expected_sha256=descriptor.sha256)
        parsed = decode(tile)
        expected, _, pairs = encode_correlation_tile_payload(
            parsed["values"],
            parsed["pair_counts"],
            is_diagonal_block=coords[0] == coords[1],
            min_valid_pairs=matrix.min_valid_pairs,
        )
        if (
            tile != expected
            or pairs != descriptor.min_pairs
            or list(descriptor.shape) != parsed["shape"]
        ):
            raise ValueError("Inconsistent correlation tile")
        publish_bytes(
            directory / f"{coords[0]}-{coords[1]}.json", tile, limit=32 * 1024 * 1024
        )
    return publish_bytes(directory / "matrix.json", manifest)


def _slug(value):
    if not re.fullmatch(r"[a-z0-9][a-z0-9_.-]{0,63}", display_text(value, 64)):
        raise ValueError("Expected an identifier")
    return value


def _section(folder, ref, snapshot, universe, scores, freshness):
    """Sort ALL eligible non-missing scores first. Limit only the drill-down rows."""
    rows = []
    for symbol, value in scores.items():
        if not re.fullmatch(
            r"[A-Z][A-Z0-9._-]{0,31}", display_text(symbol, 32)
        ) or symbol.endswith((".", "-")):
            raise ValueError("Invalid public instrument")
        if value is not None:
            rows.append((symbol, exact_text(value)))
    rows.sort(key=lambda row: (Decimal(row[1]).copy_negate(), row[0]))
    details = {
        "object_ref": ref.to_dict(),
        "universe": universe,
        "as_of": snapshot,
        "rows": [
            {"instrument": symbol, "rank": rank, "value": value, "freshness": freshness}
            for rank, (symbol, value) in enumerate(rows[:512], 1)
        ],
    }
    wire = encode(details)
    digest = sha256(wire).hexdigest()
    publish_bytes(folder / "sections" / f"{digest}.json", wire)
    return {
        "id": universe,
        "label": universe,
        "rows": [],
        "histogram_bins": histogram(value for _, value in rows),
        "section_sha256": digest,
    }


def publish_screener(
    data_root: Path,
    *,
    as_of: datetime,
    catalog: CatalogIndex,
    checked_ns: int,
    rankings: Sequence[Mapping],
    sections: Mapping[ObjectRef, Mapping[str, Mapping[str, Decimal | str | None]]],
    freshness: str = "unknown",
) -> Path:
    """Project approved point-in-time ranks. Each universe supplies the full eligible score map."""
    if freshness not in {"unknown", "fresh", "stale"} or as_of.utcoffset() is None:
        raise ValueError("Expected a dated publication")
    stamp = as_of.astimezone(UTC)
    cutoff = stamp - datetime(1970, 1, 1, tzinfo=UTC)
    as_of_ns = (
        (cutoff.days * 86400 + cutoff.seconds) * 1_000_000 + cutoff.microseconds
    ) * 1000
    if not 0 <= as_of_ns <= checked_ns:
        raise ValueError("Cannot publish a future screener")
    snapshot = stamp.isoformat()
    folder = data_root / "finance-state/factor-research"
    items = []
    seen = set()
    for record in rankings:
        ref = ObjectRef.from_dict(record["object_ref"])
        env = _display(catalog, ref, checked_ns)
        if (
            ref.kind not in {"factor_definition", "factor_panel"}
            or env.as_of_ns > as_of_ns
            or (ref.id, ref.version_key) in seen
            or not re.fullmatch(r"(?:sha256:)?[0-9a-f]{64}", record["study_digest"])
        ):
            raise ValueError("Invalid factor screener identity")
        seen.add((ref.id, ref.version_key))
        check_int(record["rank"], low=1, high=2**32 - 1)
        check_int(record["horizon_bars"], low=1, high=2**32 - 1)
        start, end = (date.fromisoformat(record[k]) for k in ("start", "end"))
        if (
            start > end
            or end > stamp.date()
            or record["bar_frequency"] not in {"1m", "1d"}
        ):
            raise ValueError("Invalid screener window")
        universes = [
            _section(folder, ref, snapshot, _slug(name), values, freshness)
            for name, values in sorted(sections[ref].items())
        ]
        if (
            not universes
            or Decimal(exact_text(record["turnover"])) < 0
            or Decimal(exact_text(record["rank_ic"])).copy_abs() > 1
        ):
            raise ValueError("Invalid factor screener metrics")
        items.append(
            {
                "rank": record["rank"],
                "title": display_text(record["title"], 160),
                "object_ref": ref.to_dict(),
                "access": env.license.to_dict(),
                "review_state": env.review_state,
                "tradable": False,
                "study_digest": record["study_digest"],
                **{
                    key: exact_text(record[key])
                    for key in ("rank_ic", "icir", "net_return", "turnover")
                },
                **{
                    key: exact_text(record[key])
                    for key in ("gross_return", "max_pairwise_corr", "coverage_ratio")
                    if record.get(key) is not None
                },
                "dataset_window": {
                    "start": start.isoformat(),
                    "end": end.isoformat(),
                    "as_of": snapshot,
                    "bar_frequency": record["bar_frequency"],
                },
                "applicability_bounds": {
                    "asset_scope": [_slug(name) for name in record["asset_scope"]],
                    "universe_id": universes[0]["id"],
                    "horizon_bars": record["horizon_bars"],
                },
                "universes": universes,
            }
        )
    return publish_bytes(
        folder / "screener-v1.json",
        encode(
            {
                "schema_version": 1,
                "as_of": snapshot,
                "freshness": freshness,
                "items": items,
            }
        ),
    )


_GAPS = {"market_closed", "settled_sparse", "pending_backfill", "not_subscribed"}


def _measured_at(value: datetime, cutoff_ns: int) -> str:
    if not isinstance(value, datetime) or value.utcoffset() is None:
        raise ValueError("Expected UTC evidence")
    stamp = value.astimezone(UTC)
    elapsed = stamp - datetime(1970, 1, 1, tzinfo=UTC)
    instant = (
        (elapsed.days * 86_400 + elapsed.seconds) * 1_000_000 + elapsed.microseconds
    ) * 1000
    if not 0 <= instant <= cutoff_ns:
        raise ValueError("Evidence outside as-of interval")
    return stamp.isoformat().replace("+00:00", "Z")


def publish_lineage_metadata(
    release_root: Path,
    *,
    catalog: CatalogIndex,
    checked_ns: int,
    validation: Mapping[ObjectRef, Mapping] | None = None,
    combination_weights: Mapping[ObjectRef, Mapping[ObjectRef, str | Decimal]]
    | None = None,
    gap_counts: Mapping[ObjectRef, Mapping[str, int]] | None = None,
    gap_spans: Mapping[ObjectRef, Sequence[tuple[datetime, datetime, str]]]
    | None = None,
) -> Path:
    """Stage an immutable release's dev evidence. No holdout fields or free-form metadata.

    The release owner supplies actual development results, edge weights and
    evidence intervals independently. Do not infer counts from duration or
    turn absent validation into success. Never overwrite another publication.
    """
    entries: dict[str, dict] = {}
    for ref, values in (validation or {}).items():
        _display(catalog, ref, checked_ns)
        required = {
            "primary_metric",
            "validation_score",
            "validation_passed",
            "verification_mode",
        }
        if not (
            required <= values.keys() <= required | {"deflated_score"}
            and isinstance(values["validation_passed"], bool)
            and values["verification_mode"] in VERIFICATION_MODES
        ):
            raise ValueError("Expected explicit development validation evidence")
        metrics = {
            "primary_metric": _slug(values["primary_metric"]),
            "validation_passed": values["validation_passed"],
            "validation_score": exact_text(values["validation_score"]),
            "verification_mode": values["verification_mode"],
            "holdout_revealed": False,
            "holdout_reveal_count": 0,
        }
        if "deflated_score" in values:
            metrics["multiple_testing_deflated_score"] = exact_text(
                values["deflated_score"]
            )
        entries.setdefault(ref.canonical_uri, {})["validation_and_holdout"] = metrics
    for ref, weights in (combination_weights or {}).items():
        env = _display(catalog, ref, checked_ns)
        if any(dep not in env.dependencies for dep in weights):
            raise ValueError("Unknown weight edge")
        entries.setdefault(ref.canonical_uri, {})["combination_weights"] = {
            dep.canonical_uri: exact_text(weight) for dep, weight in weights.items()
        }
    for ref, counts in (gap_counts or {}).items():
        _display(catalog, ref, checked_ns)
        if not counts.keys() <= _GAPS:
            raise ValueError("Unrecognised gap")
        for n in counts.values():
            check_int(n, low=0, high=2**53 - 1)
        check_int(sum(counts.values()), low=0, high=2**53 - 1)
        entries.setdefault(ref.canonical_uri, {})["data_gaps"] = [
            {"gap_class": reason, "count": n} for reason, n in sorted(counts.items())
        ]
    for ref, spans in (gap_spans or {}).items():
        env = _display(catalog, ref, checked_ns)
        rows = []
        previous = None
        for start, end, reason in spans:
            begin = _measured_at(start, env.as_of_ns)
            finish = _measured_at(end, env.as_of_ns)
            if (
                reason not in _GAPS
                or start >= end
                or len(rows) >= 4096
                or (previous is not None and previous > start)
            ):
                raise ValueError("Invalid or overlapping gap")
            rows.append({"start": begin, "end": finish, "reason": reason})
            previous = end
        entries.setdefault(ref.canonical_uri, {})["gap_spans"] = rows
    path = release_root / "catalog/object-metadata.v1.json"
    if not entries:
        raise ValueError("No evidence supplied")
    wire = encode({"objects": entries})
    return publish_bytes(path, wire, immutable=True)
