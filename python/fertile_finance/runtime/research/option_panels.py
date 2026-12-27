"""Content-checked, development-only event panels for reuse across local studies."""

from dataclasses import dataclass
from decimal import Decimal
from types import MappingProxyType

from ...core.object_ref import (
    CatalogIndex,
    Envelope,
    LicensePolicy,
    ObjectRef,
    check_object_id,
    format_sha256_digest,
)
from ...core.research_plan import decode, digest, encode, verify
from ...domain.factor_dag import (
    FactorObservationSnapshot,
    validate_factor_dag_in_catalog,
)
from ...domain.option_factors import Evidence, Plan, Signal, SCHEMA
from ...domain.option_replay import _wire
from .storage import Folder, Local


@dataclass(frozen=True)
class Published:
    catalog: CatalogIndex
    panels: tuple[FactorObservationSnapshot, ...]
    manifest_sha256: str


def _name(group, version):
    return "option-" + digest(encode([check_object_id(group), version])) + ".json"


def publish(
    store: Folder,
    index: CatalogIndex,
    data: Evidence,
    plans: tuple[Plan, ...],
    *,
    group: str,
    version: str,
    at_ns: int,
) -> Published:
    if (
        not isinstance(store, Local)
        or not plans
        or len(set(p.key for p in plans)) != len(plans)
    ):
        raise ValueError("expected private storage and unique plan keys")
    ordered = sorted(plans, key=lambda p: (p.decision_ns, p.key))
    definitions = tuple(v.definition for v in data.factors.values())
    for definition in definitions:
        validate_factor_dag_in_catalog(definition, index, at_ns=at_ns)
    catalog = index.merge_incremental(d.envelope for d in definitions)
    signals = [data.signal(p) for p in ordered]
    refs: tuple[ObjectRef, ...] = (
        data.refs.bars,
        data.refs.benchmark,
        data.refs.options,
    )
    if data.refs.volatility is not None:
        refs += (data.refs.volatility,)
    upstream = [catalog.resolve(r.kind, r.id, r.version) for r in refs]
    if any(
        env.ref != ref
        or env.visibility_partition != "dev"
        or env.quality_status not in ("verified", "synthetic")
        or env.as_of_ns > at_ns
        or env.as_of_ns >= data.refs.blind_start_ns
        or not env.license.derive_allowed
        for ref, env in zip(refs, upstream, strict=True)
    ):
        raise ValueError("unapproved panel source")
    expiration = min(
        (
            e.license.expires_at_ns
            for e in upstream
            if e.license.expires_at_ns is not None
        ),
        default=None,
    )
    policy = LicensePolicy("option.candidate", False, False, False, True, expiration)
    quality = (
        "synthetic"
        if any(e.quality_status == "synthetic" for e in upstream)
        else "verified"
    )
    panels = []
    partitions = []
    for name, bound in sorted(data.factors.items()):
        values = [
            _wire([s.key, s.contract_id, s.decision_ns, s.values[name]])
            for s in signals
        ]
        payload = encode([SCHEMA, name, bound.instance_digest, values])
        sha = format_sha256_digest(payload)
        ref = ObjectRef("factor_panel", f"{group}/{name}", version, sha)
        env = Envelope(
            ref,
            "option.factor",
            at_ns,
            at_ns,
            policy,
            "dev",
            quality,
            "research_only",
            dependencies=(bound.definition_ref, *refs),
        )
        catalog.register(env)
        panel = bound.create_observation_snapshot(
            envelope=env,
            dataset_snapshot_refs=refs,
            window_start_ns=signals[0].decision_ns,
            window_end_ns=signals[-1].decision_ns,
            decision_cutoff_ns=signals[-1].decision_ns,
            observation_count=sum(s.values[name] is not None for s in signals),
            asset_count=len({s.contract_id for s in signals}),
            partition_manifest_digest=sha,
        )
        panels.append(panel)
        partitions.append(payload)
    # No forward labels, forecasts or trade outcomes in a feature partition.
    doc = encode(
        {
            "schema": SCHEMA,
            "plans": [data.identity(p) for p in ordered],
            "definitions": [
                d.to_dict()
                for d in sorted(definitions, key=lambda d: d.envelope.ref.id)
            ],
            "panels": [p.to_dict() for p in panels],
            "context": [
                _wire({**vars(s), "values": {"age_ns": s.values["age_ns"]}})
                for s in signals
            ],
        }
    )
    with store.locked():
        for payload in partitions:
            store.put("factor-" + digest(payload) + ".json", payload)
        store.put(_name(group, version), doc)
    return Published(catalog, tuple(panels), digest(doc))


def read(
    store: Folder,
    published: Published,
    current: CatalogIndex,
    *,
    group: str,
    version: str,
    at_ns: int,
) -> tuple[Signal, ...]:
    """The trusted catalog and separately pinned manifest bind every partition."""
    if not isinstance(store, Local):
        raise ValueError("local use only")
    tainted = set(current.detect_revoked_or_expired_licenses(at_ns=at_ns))
    for p in published.panels:
        for ref in (p.envelope.ref, *p.envelope.dependencies):
            env = current.get(ref)
            if (
                not env
                or ref in tainted
                or env.as_of_ns > at_ns
                or env != published.catalog.get(ref)
                or env.visibility_partition != "dev"
                or env.review_state == "revoked"
                or not env.license.allows_target("local", at_ns=at_ns)
                or not env.license.derive_allowed
            ):
                raise PermissionError("panel no longer authorized")
    doc = decode(
        verify(
            store.require(_name(group, version), 16 * 1024**2),
            published.manifest_sha256,
        )
    )
    if doc["schema"] != SCHEMA or doc["panels"] != [
        p.to_dict() for p in published.panels
    ]:
        raise ValueError("panel binding mismatch")
    rows = doc["context"]
    for p in published.panels:
        sha = p.envelope.ref.hex_digest
        schema, name, instance, values = decode(
            verify(store.require("factor-" + sha + ".json", 16 * 1024**2), sha)
        )
        if (
            schema != SCHEMA
            or instance != p.parameter_instance_digest
            or p.envelope.ref.id != f"{group}/{name}"
        ):
            raise ValueError("factor identity mismatch")
        for row, (key, cid, when, value) in zip(rows, values, strict=True):
            if (row["key"], row["contract_id"], row["decision_ns"]) != (key, cid, when):
                raise ValueError("panel alignment mismatch")
            row["values"][name] = value
    for row in rows:
        row["values"] = MappingProxyType(
            {k: Decimal(v) if v is not None else None for k, v in row["values"].items()}
        )
        if row["price"] is not None:
            row["price"] = Decimal(row["price"])
    return tuple(Signal(**row) for row in rows)
