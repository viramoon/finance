"""Durable, non-blocking continuations for verified Drive market inputs."""

import asyncio
from dataclasses import asdict, replace
from itertools import combinations
import re
from secrets import token_hex
import time

from ...core.object_ref import ObjectRef
from ...core.research_plan import check_digest, encode, decode, digest as hash_bytes
from ...data_layer.market_requirements import requirements, reference_session
from ...data_layer.research_drive_snapshot import (
    assert_disjoint_targets,
    TransportUnavailableError,
    SnapshotObjectNotFoundError,
    LocalDirectoryTransport,
)
from ..lab_files import Refused, digest, locked, optional, store
from ..research.data_request import (
    MAX_TTL,
    MarketRequest,
    route_digest,
    MAX_RECEIPT,
    MAX_PLAN,
    checked,
)
from ..research.market_requests import check_receipt, write_verified, migrated_request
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


def inspect_slice(query, parts, *, per_source=False):
    """Verify the entire session grid including both endpoints, and never shift a clock.

    A genuine historical delivery after the next open can be inspected as observations.
    Query.sessions and every trading simulation continue to require timely visibility.
    """
    part = parts[0]
    checked(query.request.cleaning_sha256 and query.cleaning, "no publisher evidence")
    rows = query._read(query.fields)
    if part.asset.kind == "option":
        checked(len(rows) == query.cleaning["output_rows"])
        checked(
            all(
                r["instrument_id"] == part.asset.id
                or r["instrument_id"].startswith(part.asset.id + ":")
                for _, _, r in rows
            )
        )
        return dict(
            rows=len(rows),
            usage="observations_only",
            late_for_next_open=None,
            received_after_event=sum(
                r["recorded_ts_ns"] > event for event, _, r in rows
            ),
        )
    # Bind the calendar to the same market session used by expected_closes.
    # A matching closing stamp alone cannot prove the next opening time.
    calendars = ("CMES",) if parts[0].asset.kind == "future" else US_SESSIONS
    after_event = 0
    for (stamp, _, row), end in zip(rows, expected_closes(parts), strict=True):
        check_bar(row, part.asset.id, end, query.at)
        checked(stamp == end and row["calendar"] in calendars)
        after_event += int(row["recorded_ts_ns"] > stamp)
    checked(rows)
    facts = {}
    query._checked_sessions(
        rows, minute=part.frequency == "1m", observations=True, facts=facts
    )
    late = facts["late_for_next_open"]
    return dict(
        rows=len(rows),
        late_for_next_open=late if per_source or part.frequency == "1d" else None,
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

        self._migrate()

    def _migrate(self):
        """Record old-to-new ticket links locally. Never redispatch a settled job."""
        old = self.ws.root / "data-only"
        if not old.exists():
            return
        from ..strategy_library import _private

        _private(old, directory=True)
        marker = f"market-cutover/{self.scope}.json"
        if optional(self.ws.root / marker):
            return
        with locked(self.ws.root):
            for path in sorted(old.glob("*.json")):
                item = optional(path)
                if (
                    not item
                    or item.get("scope") != self.scope
                    or item.get("state") in ("blocked", "ready")
                ):
                    continue
                plan = migrated_request(encode(item["plan"]), path.stem)
                if plan.expires_at is None or plan.expires_at <= int(time.time()):
                    continue
                name = self._name(plan.key)
                if optional(self.ws.root / name) is None:
                    store(
                        self.ws.root,
                        name,
                        dict(
                            plan=decode(plan.encode()),
                            studies=item["studies"],
                            state="waiting",
                            code="syncing",
                            scope=self.scope,
                            migrated=True,
                        ),
                    )
                store(self.ws.root, f"market-cutover/{path.stem}.json", plan.key)
            store(self.ws.root, marker, True)

    def _canonical(self, ticket):
        return (
            optional(self.ws.root / f"market-cutover/{check_digest(ticket)}.json")
            or ticket
        )

    def _name(self, ticket):
        return "market/" + check_digest(ticket) + ".json"

    def _load(self, ticket) -> tuple[MarketRequest, dict]:
        item = optional(self.ws.root / self._name(ticket))
        if not isinstance(item, dict) or item.get("scope") != self.scope:
            raise ValueError("unknown or moved request")
        plan = MarketRequest.parse(encode(item["plan"]))
        checked(plan.key == ticket)
        return plan, item

    def ensure(
        self,
        study,
        *,
        start_date,
        end_date,
        requirements=None,
        instrument_id=None,
        frequency=None,
        as_of_ns=None,
        priority=None,
        ttl=None,
        renew=False,
    ):
        """Submit exactly one v2 manifest. A lone instrument is a bar shorthand."""
        checked(
            isinstance(study, str)
            and re.fullmatch("[A-Za-z0-9][A-Za-z0-9_.-]{0,119}", study)
        )
        now = int(time.time())
        checked(ttl is None or type(ttl) is int)
        separate = requirements is not None
        if requirements is None:
            checked(instrument_id is not None)
            requirements = [
                dict(
                    instrument_id=instrument_id,
                    frequency="1d" if frequency is None else frequency,
                )
            ]
        else:
            checked(instrument_id is None and frequency is None)
        plan = MarketRequest(
            start_date,
            end_date,
            requirements,
            now,
            None if ttl is None else now + ttl,
            priority,
            as_of_ns,
            token_hex(32) if separate else None,
        )
        ident = digest(
            [
                self.scope,
                study if separate else None,
                plan.start_date,
                plan.end_date,
                plan.requirements,
                plan.as_of_ns,
            ]
        )
        name = "market-needs/" + ident + ".json"
        with locked(self.ws.root):
            prev = optional(self.ws.root / name)
            if prev:
                old, item = self._load(prev)
                checked(
                    old.requirements == plan.requirements
                    and old.as_of_ns == plan.as_of_ns
                )
                if not renew:
                    plan = old
                else:
                    checked(
                        item.get(
                            "expires_at", old.expires_at or old.created_at + MAX_TTL
                        )
                        <= now
                        or item["state"] == "blocked",
                        "request still live",
                    )
                    checked(old.key != plan.key, "wait for a distinct creation time")
            ticket = plan.key
            item: dict = optional(self.ws.root / self._name(ticket)) or dict(
                plan=decode(plan.encode()),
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

    def prepare_study(self, draft, *, renew=False):
        """Send only market fields to the owner. Return a frozen v4 plan locally."""
        from ..research.market_inputs import compile_draft
        from ...core.study_v4 import StudyRequestV4

        request, rows, _ = compile_draft(draft)
        ttl = min(MAX_TTL, request.expires_at - int(time.time()))
        checked(ttl > 0, "expired study")
        state = self.ensure(
            request.key,
            requirements=rows,
            start_date=min(r["start_date"] for r in rows),
            end_date=max(r["end_date"] for r in rows),
            priority=request.priority,
            ttl=ttl,
            as_of_ns=request.as_of_ns,
            renew=renew,
        )
        if state["state"] != "ready":
            return state, None
        refs = []
        for src in state["sources"]:
            query = Query(self.dev, Source(**src))
            if not query.manifest.envelope.license.allows_target(
                "hosted_colab", at_ns=time.time_ns()
            ):
                return dict(state, state="blocked", code="permission"), None
            checked(query.at <= int(request.as_of_ns), "future observation")
            refs.append(query.ref.to_dict())
        fields = request.to_canonical_dict()
        fields["dataset_refs"] = refs
        return state, StudyRequestV4.compile(encode(fields), now_ts=int(time.time()))

    def cancel(self, ticket):
        """Withdraw only this manifest. The publisher acknowledges the terminal state."""
        ticket = self._canonical(ticket)
        with locked(self.ws.root):
            _, item = self._load(ticket)
            if item["state"] != "ready":
                item["cancelled"] = True
                store(self.ws.root, self._name(ticket), item, replace=True)
        return self.resume(ticket)

    def list(self):
        root = self.ws.root / "market"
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
            expires_at=item.get("expires_at", plan.expires_at),
            start_date=plan.start_date,
            end_date=plan.end_date,
            requirements=plan.requirements,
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
                    "sources",
                    "datasets",
                    "usage",
                    "rows",
                    "late_for_next_open",
                    "received_after_event",
                )
            },
        )

    def _source(self, plan, parts, record):
        """Match publisher lineage, exact time range and cleaning proof before downloading."""
        evidence = record["output"] if record else None
        ref = ObjectRef.from_dict(evidence["ref"]) if evidence else None
        part = parts[0]
        option = part.asset.kind == "option"
        if option and not ref:
            return None
        start = utc(next(expected_closes(parts)))[:10]
        end = utc(reference_session(parts[-1].day, part.asset.symbol).closes)[:10]
        matches = []
        found = False
        for candidate, entry in entries(self.dev):
            if (
                (ref and candidate != ref)
                or (not ref and candidate.kind != "dataset_bars")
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
            env = m.envelope
            if m.frequency != part.frequency or (
                plan.as_of_ns is not None and env.as_of_ns > int(plan.as_of_ns)
            ):
                continue
            if record:
                checked(
                    env.source == part.source
                    and part.dataset in env.topics
                    and route_digest(parts) in env.topics
                    and hash_bytes(encode(record["provenance"])) in env.topics
                )
            elif env.topics:
                if route_digest(parts) not in env.topics or env.source != part.source:
                    continue
            elif (
                part.product_explicit
                or part.version
                or plan.as_of_ns
                or len(plan.requirements) > 1
            ):
                continue
            if option:
                start = utc(min(p.start_ts_ns for p in m.partitions))[:10]
                end = utc(max(p.end_ts_ns for p in m.partitions))[:10]
            else:
                symbols = {
                    s for detail in m.partition_details.values() for s in detail.symbols
                }
                if (
                    part.asset.id.upper() not in symbols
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
                not evidence
                or (
                    evidence["manifest"] == m.manifest_digest
                    and evidence["cleaning_sha256"] == digest(c)
                )
            )
            matches.append(
                Source(
                    candidate.id,
                    part.asset.id,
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
        checked(len(matches) == 1, "unverified market delivery")
        return matches[0]

    def _adopt(self, plan, datasets=None, pins=None):
        if not self.dev.exists(INDEX):
            if datasets or pins:
                raise SnapshotObjectNotFoundError("development index still syncing")
            return None
        groups = plan.groups
        sources = []
        for i, parts in enumerate(groups):
            s = (
                Source(**pins[i])
                if pins
                else self._source(plan, parts, datasets[i] if datasets else None)
            )
            if not s:
                return None
            sources.append(s)

        def inspect(query, parts):
            facts = inspect_slice(query, parts, per_source=len(groups) > 1)
            if len(groups) > 1:
                facts["digest"] = query.ref.digest
            return facts

        if pins:
            details = []
            for s, parts in zip(sources, groups, strict=True):
                local, remote = Query(self.ws.transport, s), Query(self.dev, s)
                checked(local.pin() == remote.pin())
                details.append(inspect(local, parts))
        else:
            by_domain = {
                s.domain: parts for s, parts in zip(sources, groups, strict=True)
            }
            checked(len(by_domain) == len(groups))
            details = _install(
                self.ws.root,
                self.dev,
                sources,
                self.max_bytes,
                lambda q: inspect(q, by_domain[q.request.domain]),
            )
        result: dict = dict(
            state="ready",
            code="verified",
            sources=[asdict(s) for s in sources],
            required=len(plan.parts),
            verified=len(plan.parts),
        )
        if len(sources) == 1:
            result.update(source=asdict(sources[0]), **details[0])
        else:
            for i, (s, detail) in enumerate(zip(sources, details, strict=True)):
                checked(s.digest == detail["digest"])
                if datasets:
                    evidence = datasets[i]["output"]
                    checked(
                        s.digest == evidence["ref"]["digest"]
                        and s.cleaning_sha256 == evidence["cleaning_sha256"]
                    )
            result.update(
                source_checks=details,
                rows=sum(d["rows"] for d in details),
                usage="observations_only"
                if any(d["usage"] == "observations_only" for d in details)
                else "audit_before_backtest",
            )
        if datasets:
            result.update(datasets=datasets)
        return result

    def _step(self, plan, item):
        if "pins" in item:
            return self._adopt(plan, item.get("datasets"), item["pins"])
        if self.outbox.exists(plan.receipt):
            value = check_receipt(
                plan, self.outbox.get_bytes(plan.receipt, max_bytes=MAX_RECEIPT)
            )
            checked(value["state"] in ("ready", "blocked"))
            if value["state"] == "ready":
                delivery = self._adopt(plan, value["datasets"])
                if delivery is None:
                    raise ValueError("missing market delivery")
                return dict(delivery, expires_at=value["expires_at"])
            return value
        if item.get("cancelled"):
            write_verified(
                self.inbox, plan.cancellation, plan.cancel_bytes(), immutable=True
            )
            if not self.inbox.exists(plan.path):
                return dict(state="blocked", code="cancelled")
            return dict(state="waiting", code="cancelling")
        if item.get("expires_at", plan.expires_at or plan.created_at + MAX_TTL) <= int(
            time.time()
        ):
            return dict(state="blocked", code="expired")
        if not self.inbox.exists(plan.path):
            if item.get("migrated"):
                # Only the owner knows whether an old ticket is already settled.
                return dict(state="waiting", code="syncing")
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
            return dict(value, state="waiting")
        return dict(state="waiting", code="submitted")

    def resume(self, ticket):
        ticket = self._canonical(ticket)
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
                if "pins" in item
                else dict(state="waiting", code="syncing")
                if item.get("expires_at", plan.expires_at or plan.created_at + MAX_TTL)
                > int(time.time())
                else dict(state="blocked", code="expired")
            )
        except (OSError, TransportUnavailableError):
            step = (
                dict(state="waiting", code="offline")
                if item.get("expires_at", plan.expires_at or plan.created_at + MAX_TTL)
                > int(time.time())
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
                "sources",
                "rows",
                "late_for_next_open",
                "received_after_event",
                "usage",
            ):
                current.pop(k, None)
            if step["state"] == "ready":
                current["pins"] = step["sources"]
            # These numbers attest to this read only. Never persist or replay them
            # from a ticket listing, an offline step or a concurrent completion.
            source_checks = step.pop("source_checks", None)
            current.update(step)
            store(self.ws.root, self._name(ticket), current, replace=True)
            status = self._status(plan, current)
            if source_checks is not None:
                status["source_checks"] = source_checks
            return status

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
    """Advance only expressly declared market requests, then pin their exact deliveries."""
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
