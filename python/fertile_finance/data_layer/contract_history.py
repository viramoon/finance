"""Typed PIT partitions. A receipt is scoped to one source, destination and visibility."""

from base64 import b32encode, b32decode
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import date
from decimal import localcontext
import json
import re
from time import time_ns as clock

from ..core.contract_spec import (
    ContractSpec,
    MONEY,
    amount,
    at_zone,
    canonical,
    fingerprint,
    require,
    time_ns,
)
from ..core.option_contract import OptionContract
from .contract_catalog import ContractCatalog
from .option_terms import OptionTerms
from .research_drive_snapshot import ResearchSnapshotTransport, assert_disjoint_targets
from .verified_objects import publish, read_verified

KINDS = {
    "futures_1m": ("ibkr", "future", "ingest.rows"),
    "indexes_1m": ("ibkr", "index", "ingest.rows"),
    "options_prints": ("thetadata", "option", "option.trade_quote"),
    "options_paired_quotes": ("thetadata", "option", "option.trade_quote"),
    "options_chain": ("thetadata", "option", "option.chain"),
    "options_oi": ("thetadata", "option", "option.oi"),
    "options_1m": ("thetadata", "option", "option.1m"),
}
DIGEST = re.compile("[a-f0-9]{64}")
RIGHTS = frozenset(
    {
        "record_local",
        "derive_non_display",
        "retain",
        "primary",
        "secondary",
        "cross_device",
        "research",
    }
)
MAX_ROWS = 250_000


@dataclass(frozen=True)
class Scope:
    """Independent approval for one data set and two specific research destinations."""

    dataset: str
    license_id: str
    approval: str
    starts: int
    expires: int
    dev: str
    holdout: str
    rights: tuple[str, ...]

    def check(
        self, now: int, *, destination: str, visibility: str, use: str = "research"
    ):
        require(
            self.dataset in KINDS
            and self.license_id
            and self.approval
            and self.dev != self.holdout
            and DIGEST.fullmatch(self.dev)
            and DIGEST.fullmatch(self.holdout)
            and time_ns(self.starts) <= time_ns(now) < time_ns(self.expires)
            and visibility in ("dev", "holdout")
            and destination == getattr(self, visibility)
            and use in ("research", "display", "hosted")
            and RIGHTS.union({use}) <= set(self.rights),
            "archive_permission",
        )


@dataclass(frozen=True)
class Sample:
    day: str
    name: str
    event: int
    received: int
    sequence: str
    payload: dict
    source_id: str
    quality: str = "observed"


def segment(name: str) -> str:
    """A reversible component, including numeric, dotted and adjusted listing roots."""
    require(0 < len(name) <= 100 and name.isascii(), "invalid_partition_name")
    return "b32-" + b32encode(name.encode()).decode().rstrip("=").lower()


def original(part: str) -> str:
    require(re.fullmatch("b32-[a-z2-7]{2,160}", part), "invalid_partition_name")
    value = part[4:].upper()
    name = b32decode(value + "=" * (-len(value) % 8)).decode("ascii")
    require(segment(name) == part, "invalid_partition_name")
    return name


def _bar(payload: dict, asset: str):
    require(
        set(payload) >= {"open", "high", "low", "close", "volume"}, "incomplete_bar"
    )
    o, h, lo, c, v = (
        amount(payload[k]) for k in ("open", "high", "low", "close", "volume")
    )
    require(
        lo <= min(o, c) <= max(o, c) <= h and v >= 0 and (asset == "future" or lo > 0),
        "invalid_bar",
    )


def _option(payload: dict, dataset: str):
    if dataset == "options_prints":
        require(
            type(payload.get("correction")) is bool
            and payload["correction"]
            == (payload["condition"] in (40, 41, 42, 43, 44, 117)),
            "invalid_correction",
        )
        if not payload["correction"]:
            size = amount(payload["size"], positive=True)
            require(size == int(size), "fractional_contract")
            amount(payload["price"], positive=True)
    elif dataset == "options_paired_quotes":
        require(
            payload.get("quote_status") == "paired"
            and time_ns(int(payload["quote_ts"]))
            and all(
                amount(payload[k]) >= 0 for k in ("bid", "ask", "bid_size", "ask_size")
            ),
            "incomplete_quote",
        )
    elif dataset == "options_1m":
        _bar(payload, "option")
    elif dataset == "options_oi":
        n = amount(payload["open_interest"])
        require(n >= 0 and n == int(n), "invalid_interest")


def make_rows(
    catalog: ContractCatalog, samples: Sequence[Sample], scope: Scope, *, now: int
):
    source, asset, channel = KINDS[scope.dataset]
    reader = OptionTerms(catalog.path)
    specs = {}
    rows = []
    require(0 < len(samples) <= MAX_ROWS, "partition_size")
    cache = {}
    timelines = {}
    for sample in samples:
        at = time_ns(sample.event)
        available = max(at, time_ns(sample.received))
        require(
            available <= now
            and str(date.fromisoformat(sample.day)) == sample.day
            and sample.sequence
            and sample.source_id,
            "invalid_sample",
        )
        spec = None
        multiplier = None
        reason = None
        premium = None
        if asset == "option":
            contract = OptionContract.from_native(sample.name)
            require(
                str(contract.expiry) >= sample.day and sample.source_id == sample.name,
                "wrong_listing",
            )
            _option(sample.payload, scope.dataset)
            if scope.dataset == "options_paired_quotes":
                require(int(sample.payload["quote_ts"]) == at, "wrong_quote_clock")
            if scope.dataset in ("options_chain", "options_oi"):
                require(
                    sample.payload["expiration"] == str(contract.expiry)
                    and amount(sample.payload["strike"]) == contract.strike
                    and sample.payload["right"] == contract.right,
                    "wrong_listing",
                )
            terms = reader.at(sample.name, at)
            reason = terms.reason
            if terms.version:
                if terms.version not in cache:
                    cache[terms.version] = catalog.version(terms.version)
                spec = cache[terms.version]
                multiplier = terms.multiplier
            if (
                scope.dataset == "options_prints"
                and not sample.payload["correction"]
                and multiplier
            ):
                with localcontext(MONEY):
                    premium = format(
                        amount(sample.payload["price"])
                        * amount(sample.payload["size"])
                        * multiplier,
                        "f",
                    )
        else:
            if sample.name not in timelines:
                timelines[sample.name] = catalog.timeline(sample.name, asset, source)
            visible = {}
            for revision in timelines[sample.name]:
                if revision.valid_from <= at and revision.available_ns <= at:
                    visible.setdefault(revision.contract_id, revision)
            matches = [
                s
                for s in visible.values()
                if s.name == sample.name and at < s.valid_until
            ]
            require(matches, "missing_spec")
            require(len(matches) == 1, "ambiguous_contract")
            spec = matches[0]
            require(spec.source_id == sample.source_id, "reference_mismatch")
            require(
                spec.name == sample.name and at <= spec.market_end, "wrong_contract"
            )
            if sample.quality != "confirmed_gap":
                _bar(sample.payload, asset)
                if asset == "future":
                    for field in ("open", "high", "low", "close"):
                        spec.normalize(sample.payload[field], at)
            else:
                require(
                    sample.payload == {"reason": "no_trade_confirmed"}, "invalid_gap"
                )
        if spec and spec.version not in specs:
            specs[spec.version] = spec.as_record()
        rows.append(
            dict(
                schema=scope.dataset + ".v1",
                source=source,
                product=channel,
                asset=asset,
                authorization=scope.approval,
                license_id=scope.license_id,
                day=sample.day,
                original=spec.original if spec else sample.name,
                name=sample.name,
                underlying_id=spec.underlying_id if spec else None,
                contract_id=spec.contract_id if spec else sample.name,
                source_id=spec.source_id if spec else sample.source_id,
                version=spec.version if spec else None,
                venue=spec.venue if spec else None,
                event_ns=at,
                received_ns=sample.received,
                first_available_ns=available,
                sequence=sample.sequence,
                quality=sample.quality,
                amount_reason=reason,
                premium_multiplier=multiplier,
                premium=premium,
                payload=sample.payload,
            )
        )
    return rows, specs


def _bundle(
    rows: list[dict],
    specs: dict,
    scope: Scope,
    visibility: str,
    cutoff: int,
    proof: str,
):
    source, asset, channel = KINDS[scope.dataset]
    require(0 < len(rows) <= MAX_ROWS and DIGEST.fullmatch(proof), "invalid_partition")
    rows = sorted(rows, key=lambda r: (r["event_ns"], r["name"], r["sequence"]))
    day = rows[0]["day"]
    shard = rows[0]["name"].partition(":")[0] if asset == "option" else rows[0]["name"]
    keys = set()
    versions = {}
    coverage = {}
    for row in rows:
        event = time_ns(row["event_ns"])
        available = time_ns(row["first_available_ns"])
        key = (event, row["name"], row["sequence"])
        require(
            key not in keys
            and row["day"] == day
            and row["source"] == source
            and row["product"] == channel
            and row["asset"] == asset
            and row["schema"] == scope.dataset + ".v1"
            and scope.approval == row["authorization"]
            and scope.license_id == row["license_id"]
            and available == max(event, time_ns(row["received_ns"]))
            and (available <= time_ns(cutoff)) == (visibility == "dev"),
            "invalid_partition_row",
        )
        keys.add(key)
        if asset == "option":
            require(
                OptionContract.from_native(row["name"]).root == shard,
                "mixed_listing_root",
            )
        else:
            require(row["name"] == shard, "mixed_reference")
        payload = row["payload"]
        if asset == "option":
            _option(payload, scope.dataset)
            require(
                str(at_zone(event, "America/New_York").date()) == day,
                "wrong_option_day",
            )
        elif row["quality"] == "confirmed_gap":
            require(payload == {"reason": "no_trade_confirmed"}, "invalid_gap")
        else:
            _bar(payload, asset)
        version = row["version"]
        if version:
            if version not in versions:
                spec = ContractSpec.decode(canonical(specs[version]))
                require(
                    spec.version == version and spec.asset == asset, "invalid_catalog"
                )
                versions[version] = spec
            spec = versions[version]
            require(
                spec.visible(event)
                and spec.name == row["name"]
                and spec.contract_id == row["contract_id"]
                and spec.original == row["original"]
                and spec.source_id == row["source_id"]
                and spec.venue == row["venue"]
                and spec.underlying_id == row["underlying_id"]
                and spec.source == source,
                "contract_mismatch",
            )
            if asset == "option":
                point = spec.option_point(row["name"], event)
                with localcontext(MONEY):
                    premium = (
                        format(
                            amount(payload["price"]) * amount(payload["size"]) * point,
                            "f",
                        )
                        if scope.dataset == "options_prints"
                        and not payload["correction"]
                        else None
                    )
                require(
                    point == row["premium_multiplier"]
                    and row["amount_reason"] is None
                    and row["premium"] == premium,
                    "amount_mismatch",
                )
            else:
                require(
                    event <= spec.market_end
                    and row["premium"] is None
                    and row["premium_multiplier"] is None,
                    "wrong_reference",
                )
                if asset == "future" and row["quality"] != "confirmed_gap":
                    for key_name in ("open", "high", "low", "close"):
                        spec.normalize(payload[key_name], event)
        else:
            require(
                asset == "option"
                and row["underlying_id"] is None
                and row["original"]
                == row["contract_id"]
                == row["source_id"]
                == row["name"]
                and row["amount_reason"]
                and row["premium"] is None
                and row["premium_multiplier"] is None,
                "missing_spec",
            )
        counter = coverage.setdefault(row["name"], [0, 0])
        counter[0] += 1
        counter[1] += int(version is None)
    data = b"".join(canonical(r) + b"\n" for r in rows)
    require(len(data) <= 256 * 1024 * 1024, "oversized_partition")
    objects = {
        "events.jsonl": data,
        "specs.json": canonical({v: specs[v] for v in versions}),
        "contracts.json": canonical(coverage),
    }
    meta = dict(
        schema=scope.dataset + ".v1",
        shard=shard,
        session=day,
        rows=len(rows),
        first=rows[0]["event_ns"],
        last=rows[-1]["event_ns"],
        first_available=min(r["first_available_ns"] for r in rows),
        last_available=max(r["first_available_ns"] for r in rows),
        visibility=visibility,
        dev_cutoff_ns=cutoff,
        approval=scope.approval,
        archive_proof=proof,
        contracts=len(coverage),
    )
    base = f"{source}/{scope.dataset}/{segment(shard)}/{day}/{visibility}"
    return base, meta, objects


class Archive:
    """Use the existing first-locked boundary. No implicit grants or remote discovery."""

    def __init__(
        self,
        *,
        dev: ResearchSnapshotTransport,
        holdout: ResearchSnapshotTransport,
        cutoff: int,
        policy: Callable[[], Scope],
        now: Callable[[], int] = clock,
    ):
        assert_disjoint_targets(dev, holdout)
        self.targets = {"dev": dev, "holdout": holdout}
        self.cutoff = time_ns(cutoff)
        self.policy = policy
        self.now = now
        require(self.cutoff <= now(), "future_boundary")
        self.scope = policy()

    def authorize(self, visibility: str, use: str = "research"):
        grant = self.policy()
        require(grant == self.scope, "policy_changed")
        grant.check(
            self.now(),
            destination=fingerprint(self.targets[visibility].target_identity()),
            visibility=visibility,
            use=use,
        )

    def project(self, catalog: ContractCatalog, samples: Sequence[Sample], proof: str):
        for vis in self.targets:
            self.authorize(vis)
        rows, specs = make_rows(catalog, samples, self.scope, now=self.now())
        receipts = []
        for vis, target in self.targets.items():
            subset = [
                r
                for r in rows
                if (r["first_available_ns"] <= self.cutoff) == (vis == "dev")
            ]
            if not subset:
                continue
            base, meta, objects = _bundle(
                subset, specs, self.scope, vis, self.cutoff, proof
            )
            receipt = publish(
                target, base, objects, meta, lambda v=vis: self.authorize(v)
            )
            self.read(receipt, visibility=vis, as_of=self.now())
            receipts.append(receipt)
        return receipts

    def read(
        self,
        receipt: dict,
        *,
        visibility: str,
        as_of: int,
        use: str = "research",
        underlying_id: str | None = None,
        catalog: ContractCatalog | None = None,
    ):
        require(
            visibility in self.targets and time_ns(as_of) <= self.now(),
            "invalid_cutoff",
        )

        def check():
            self.authorize(visibility, use)

        check()
        meta, objects = read_verified(self.targets[visibility], receipt, check)
        rows = [json.loads(line) for line in objects["events.jsonl"].splitlines()]
        specs = json.loads(objects["specs.json"])
        base, expected, values = _bundle(
            rows, specs, self.scope, visibility, self.cutoff, meta["archive_proof"]
        )
        require(
            receipt["prefix"] == base + "/" + receipt["manifest_sha256"]
            and meta == expected
            and objects == values,
            "manifest_mismatch",
        )
        selected = [
            r
            for r in rows
            if r["first_available_ns"] <= as_of
            and (underlying_id is None or r["underlying_id"] == underlying_id)
        ]
        check()
        if catalog is not None:
            catalog.append(
                ContractSpec.decode(canonical(specs[v]))
                for v in {r["version"] for r in selected if r["version"]}
            )
        return selected
