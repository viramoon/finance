"""Durable, non-blocking continuations for verified Drive market inputs."""

import asyncio
from dataclasses import asdict, replace
from itertools import combinations
import re
import time

from ...core.object_ref import ObjectRef
from ...core.research_plan import check_digest, encode
from ...data_layer.market_requirements import requirements, reference_session
from ...data_layer.research_drive_snapshot import (
    assert_disjoint_targets,
    TransportUnavailableError,
    SnapshotObjectNotFoundError,
    LocalDirectoryTransport,
)
from ..lab_files import Refused, digest, locked, optional, store
from ..research.data_request import DAYS, DataPlan, MAX_RECEIPT, MAX_PLAN, checked
from ..research.data_only import check_receipt, write_verified
from ..research.market_quality import check_bar, expected_closes
from .data import (
    INDEX,
    LARGE_BYTES,
    US_SESSIONS,
    Demand,
    Query,
    Source,
    from_pin,
    utc,
    verified,
    entries,
)
from .cleaning import read_cleaning
from .mirror import _install


def inspect_slice(query, plan):
    """Verify the entire session grid including both endpoints, and never shift a clock.

    A genuine historical delivery after the next open can be inspected as observations.
    Query.sessions and every trading simulation continue to require timely visibility.
    """
    parts = requirements([plan.requirement])
    checked(query.request.cleaning_sha256 and query.cleaning, "no publisher evidence")
    rows = query._read(query.fields)
    # Bind the calendar to the same market session used by expected_closes.
    # A matching closing stamp alone cannot prove the next opening time.
    calendars = ("CMES",) if parts[0].asset.kind == "future" else US_SESSIONS
    after_event = 0
    for (stamp, _, row), end in zip(rows, expected_closes(parts), strict=True):
        check_bar(row, plan.instrument_id, end, query.at)
        checked(stamp == end and row["calendar"] in calendars)
        after_event += int(row["recorded_ts_ns"] > stamp)
    checked(rows)
    facts = {}
    query._checked_sessions(
        rows, minute=plan.frequency == "1m", observations=True, facts=facts
    )
    late = facts["late_for_next_open"]
    return dict(
        rows=len(rows),
        late_for_next_open=late if plan.frequency == "1d" else None,
        received_after_event=after_event,
        usage="observations_only" if late else "audit_before_backtest",
    )


class DataRequests:
    """Each caller key identifies one independent, resumable research input."""

    def __init__(self, workspace, inbox, outbox, development, *, max_bytes=LARGE_BYTES):
        for a, b in combinations((inbox, outbox, development), 2):
            assert_disjoint_targets(a, b)
        for t in (inbox, outbox, development):
            if isinstance(t, LocalDirectoryTransport):
                checked(
                    not (
                        workspace.root.is_relative_to(t.root)
                        or t.root.is_relative_to(workspace.root)
                    )
                )
        checked(type(max_bytes) is int and max_bytes > 0)
        self.ws = workspace
        self.inbox, self.outbox, self.dev = inbox, outbox, development
        self.max_bytes = max_bytes
        self.scope = digest([t.target_identity() for t in (inbox, outbox, development)])

    def _name(self, ticket):
        return "data-only/" + check_digest(ticket) + ".json"

    def _load(self, ticket) -> tuple[DataPlan, dict]:
        item = optional(self.ws.root / self._name(ticket))
        if not isinstance(item, dict) or item.get("scope") != self.scope:
            raise ValueError("unknown or moved request")
        plan = DataPlan.parse(encode(item["plan"]))
        checked(plan.key == ticket)
        return plan, item

    def ensure(
        self,
        study,
        *,
        instrument_id,
        start_date,
        end_date,
        frequency="1d",
        priority=1,
        ttl=DAYS,
        renew=False,
    ):
        """Idempotent even after a timeout. Use an explicit renewal after expiry."""
        checked(
            isinstance(study, str)
            and re.fullmatch("[A-Za-z0-9][A-Za-z0-9_.-]{0,119}", study)
        )
        now = int(time.time())
        checked(type(ttl) is int)
        plan = DataPlan(
            instrument_id, start_date, end_date, frequency, now, now + ttl, priority
        )
        ident = digest([self.scope, plan.requirement])
        name = "market-needs/" + ident + ".json"
        with locked(self.ws.root):
            prev = optional(self.ws.root / name)
            if prev:
                old, item = self._load(prev)
                checked(old.requirement == plan.requirement)
                if not renew:
                    plan = old
                else:
                    checked(
                        old.expires_at <= now or item["state"] == "blocked",
                        "request still live",
                    )
                    checked(old.key != plan.key, "wait for a distinct creation time")
            ticket = plan.key
            item: dict = optional(self.ws.root / self._name(ticket)) or dict(
                plan=dict(schema="market-request.v1", kind="data_only", **asdict(plan)),
                scope=self.scope,
                studies=[],
                state="registered",
                code="not_sent",
            )
            checked(item["scope"] == self.scope)
            if study not in item["studies"]:
                item["studies"].append(study)
            store(self.ws.root, self._name(ticket), item, replace=True)
            store(self.ws.root, name, ticket, replace=True)
        return self.resume(ticket)

    def list(self):
        root = self.ws.root / "data-only"
        if not root.exists():
            return []
        with locked(self.ws.root):
            return [
                self._status(*self._load(p.stem)) for p in sorted(root.glob("*.json"))
            ]

    @staticmethod
    def _status(plan, item):
        return dict(
            ticket=plan.key,
            studies=item["studies"],
            expires_at=plan.expires_at,
            requirement=plan.requirement,
            **{
                k: v
                for k, v in item.items()
                if k
                in (
                    "state",
                    "code",
                    "required",
                    "verified",
                    "source",
                    "usage",
                    "rows",
                    "late_for_next_open",
                    "received_after_event",
                )
            },
        )

    def _adopt(self, plan, evidence=None):
        """Only accept a complete, unambiguous dev object; never use an unbound fallback."""
        if not self.dev.exists(INDEX):
            if evidence:
                raise SnapshotObjectNotFoundError("development index still syncing")
            return None
        ref = ObjectRef.from_dict(evidence["ref"]) if evidence else None
        if ref:
            checked(
                ref.kind == "dataset_bars"
                and re.fullmatch(r"feeds/market/[a-f0-9]{64}", ref.id)
            )
        parts = requirements([plan.requirement])
        start = utc(next(expected_closes(parts)))[:10]
        end = utc(reference_session(parts[-1].day, parts[-1].asset.symbol).closes)[:10]
        matches = []
        found = False
        for candidate, entry in entries(self.dev):
            if (
                (ref and candidate != ref)
                or candidate.kind != "dataset_bars"
                or not candidate.id.startswith("feeds/market/")
            ):
                continue
            found = True
            flags = entry["license_flags"]
            if not ref and (
                flags.get("revoked")
                or not flags.get("derive_allowed")
                or not flags.get("cross_device")
                or (
                    flags.get("expires_at_ns") is not None
                    and flags["expires_at_ns"] <= time.time_ns()
                )
            ):
                continue
            m = verified(self.dev, candidate, entry)
            symbols = {s for part in m.partition_details.values() for s in part.symbols}
            if (
                m.frequency != plan.frequency
                or plan.instrument_id.upper() not in symbols
                or utc(min(p.start_ts_ns for p in m.partitions))[:10] > start
                or utc(max(p.end_ts_ns for p in m.partitions))[:10] < end
            ):
                continue
            c = read_cleaning(self.dev, m)
            if not c:
                if ref:
                    raise SnapshotObjectNotFoundError("cleaning evidence still syncing")
                continue
            checked(
                c
                and (
                    not evidence
                    or (
                        evidence["manifest"] == m.manifest_digest
                        and evidence["cleaning_sha256"] == digest(c)
                    )
                )
            )
            matches.append(
                Source(
                    candidate.id,
                    plan.instrument_id,
                    start,
                    end,
                    kind=candidate.kind,
                    frequency=m.frequency,
                    digest=candidate.digest,
                    version=candidate.version,
                    cleaning_sha256=digest(c),
                )
            )
        if not ref and len(matches) != 1:
            return None
        if ref and not found:
            raise SnapshotObjectNotFoundError("referenced snapshot still syncing")
        checked(len(matches) == 1, "unverified data_only receipt")
        s = matches[0]
        checks = _install(
            self.ws.root,
            self.dev,
            [s],
            self.max_bytes,
            lambda q: inspect_slice(q, plan),
        )
        return dict(
            state="ready",
            code="verified",
            source=asdict(s),
            required=len(parts),
            verified=len(parts),
            **checks[0],
        )

    def _step(self, plan, item):
        if "pin" in item or item["state"] == "ready":
            src = Source(**(item.get("pin") or item["source"]))
            local = Query(self.ws.transport, src)
            remote = Query(self.dev, src)
            checked(local.pin() == remote.pin())
            return dict(
                state="ready",
                code="verified",
                source=asdict(src),
                **inspect_slice(local, plan),
            )
        if self.outbox.exists(plan.receipt):
            value = check_receipt(
                plan, self.outbox.get_bytes(plan.receipt, max_bytes=MAX_RECEIPT)
            )
            checked(value["state"] in ("ready", "blocked"))
            if value["state"] == "ready":
                return self._adopt(plan, value["dataset"])
            return dict(
                state="blocked",
                code=value["code"],
                required=value["required"],
                verified=value["verified"],
            )
        if plan.expires_at <= int(time.time()):
            return dict(state="blocked", code="expired")
        if not self.inbox.exists(plan.path):
            found = self._adopt(plan)
            if found:
                return found
            write_verified(self.inbox, plan.path, plan.encode(), immutable=True)
        checked(self.inbox.get_bytes(plan.path, max_bytes=MAX_PLAN) == plan.encode())
        if self.outbox.exists(plan.progress):
            value = check_receipt(
                plan, self.outbox.get_bytes(plan.progress, max_bytes=MAX_RECEIPT)
            )
            checked(value["state"] == "pending")
            return dict(
                state="waiting",
                code=value["code"],
                required=value["required"],
                verified=value["verified"],
            )
        return dict(state="waiting", code="submitted")

    def resume(self, ticket):
        plan, item = self._load(ticket)
        try:
            step = self._step(plan, item)
            if step is None:
                raise ValueError("incomplete receipt")
        except SnapshotObjectNotFoundError:
            # An outbox and its development mirror can synchronize in either order.
            # A disappearance after adoption is not an initial replication delay.
            step = (
                dict(state="blocked", code="verification_failed")
                if "pin" in item
                else dict(state="waiting", code="syncing")
                if plan.expires_at > int(time.time())
                else dict(state="blocked", code="expired")
            )
        except (OSError, TransportUnavailableError):
            step = (
                dict(state="waiting", code="offline")
                if plan.expires_at > int(time.time())
                else dict(state="blocked", code="expired")
            )
        except (
            KeyError,
            ValueError,
            TypeError,
            OverflowError,
            ArithmeticError,
            Refused,
            RecursionError,
        ):
            step = dict(state="blocked", code="verification_failed")
        with locked(self.ws.root):
            _, current = self._load(ticket)
            if current["state"] != item["state"] and current["state"] in (
                "ready",
                "blocked",
            ):
                return self._status(plan, current)
            for k in (
                "source",
                "rows",
                "late_for_next_open",
                "received_after_event",
                "usage",
            ):
                current.pop(k, None)
            if step["state"] == "ready":
                current["pin"] = step["source"]
            current.update(step)
            store(self.ws.root, self._name(ticket), current, replace=True)
            return self._status(plan, current)

    async def wait(self, ticket, *, timeout=300, interval=15):
        """Yield to other studies. A timeout returns the durable ticket, not a new request."""
        checked(
            type(timeout) is int
            and 0 <= timeout <= 3600
            and type(interval) is int
            and 1 <= interval <= 300
        )
        end = time.monotonic() + timeout
        while True:
            progress = await asyncio.to_thread(self.resume, ticket)
            left = end - time.monotonic()
            if progress["state"] != "waiting" or left <= 0:
                return progress
            await asyncio.sleep(min(interval, left))


def _limits(demand):
    parts = requirements(
        [
            {
                k: getattr(demand, k)
                for k in ("instrument_id", "frequency", "start_date", "end_date")
            }
        ]
    )
    return utc(next(expected_closes(parts)))[:10], utc(
        reference_session(parts[-1].day, parts[-1].asset.symbol).closes
    )[:10]


def pinned_demands(workspace, idea, plan):
    """Reopen without touching the inbox. Do not silently switch releases."""
    sources = {}
    for key, item in idea.data.items():
        if isinstance(item, Demand):
            s = from_pin(workspace.transport, plan["inputs"][key]).request
            checked(
                s.instrument == item.instrument_id
                and s.frequency == item.frequency
                and (s.start, s.end) == _limits(item)
                and s.max_age_days == item.max_age_days
                and s.max_age_seconds == item.max_age_seconds
                and s.clock == "recorded",
                "changed market demand",
            )
            sources[key] = replace(s, fields=())
        else:
            sources[key] = item
    return replace(idea, data=sources)


def resolve_demands(workspace, idea, desk):
    """Advance only expressly declared data_only requests, then pin their exact deliveries."""
    from .forms import plain, slug, related

    checked(
        isinstance(desk, DataRequests)
        and desk.ws.root == workspace.root
        and workspace._transport is None,
        "supply this private workspace's request desk",
    )
    slug(idea.id)
    plain(idea.title, 256)
    for text in (
        idea.hypothesis,
        idea.question,
        idea.method_text(),
        idea.expected,
        idea.change,
    ):
        plain(text)
    related(idea.plan_digests, idea.transfer_requests)
    # A typo on a normal Source never becomes a demand, even in a mixed request.
    for item in idea.data.values():
        if not isinstance(item, Demand):
            checked(isinstance(item, Source))
            Query(workspace.transport, item)
    states = {}
    sources = {}
    tickets = list(idea.transfer_requests)
    for key, item in idea.data.items():
        if not isinstance(item, Demand):
            sources[key] = item
            continue
        state = desk.ensure(idea.id, **item.options())
        if state["ticket"] not in tickets:
            tickets.append(state["ticket"])
        if state["state"] == "ready":
            if state["usage"] == "observations_only" and not idea.evaluate.observations:
                state = {**state, "state": "blocked", "code": "observations_only"}
            else:
                src = Source(**state["source"])
                checked(
                    (src.start, src.end) == _limits(item) and src.clock == "recorded"
                )
                sources[key] = replace(
                    src,
                    max_age_days=item.max_age_days,
                    max_age_seconds=item.max_age_seconds,
                )
        states[key] = state
    if any(s["state"] != "ready" for s in states.values()):
        return dict(
            state="blocked"
            if any(s["state"] == "blocked" for s in states.values())
            else "waiting",
            requests=states,
        )
    return replace(idea, data=sources, transfer_requests=tuple(tickets))
