"""Finite peer, publication, reconciliation and inspection commands. No daemon."""

import argparse
from collections import Counter
from dataclasses import asdict
import json
import os
from pathlib import Path
import sqlite3
import sys
from tempfile import TemporaryDirectory
import time

from ...core.research_plan import check_digest, check_int, encode
from ...core.study_request import Directive, example
from ...core.study_evidence import CATEGORIES, sample_request
from .events import View
from .brief import latest
from .exchange import Exchange, Release, RequiresPublication, engine, private_json
from .node import Node, qualify
from .package import EngineChanged
from .publish import prepare
from .reporting import inactive, propagate_stops, snapshot, sync, weekly
from .resources import Monitor, Policy, Sample
from .storage import Local, external
from .sensors import measure


def demo() -> dict:
    """The publisher exits before either empty peer discovers the request."""
    with TemporaryDirectory() as directory:
        area = Path(directory).resolve()
        shared = area / "exchange"
        publisher = Exchange.connect(Local(area / "publisher"), None, shared)
        m = publisher.publish(example(int(time.time()) + 3600))
        del publisher
        counts = Counter()
        for role in ("first", "second", "second", "returning"):
            peer = Exchange.connect(Local(area / role), None, shared)
            with peer.state.locked():
                node = Node(peer, Monitor(peer.state, None, None, isolated=True))
                try:
                    counts[node.once()] += 1
                finally:
                    node.close()
        ex = Exchange.connect(Local(area / "observer"), None, shared)
        v = View.read(ex, m, int(time.time()))
        progress = snapshot(
            ex, v, None, monitor=Monitor(ex.state, None, None, isolated=True)
        )
        if (
            counts != {"accepted": 4}
            or progress["status"] != "complete"
            or len(progress["accepted"]) != 3
            or progress["verdict"] != "simulation"
        ):
            raise ValueError("Synthetic peer acceptance failed")
        return {
            "source": "synthetic",
            "transport": "isolated",
            "completed": counts["accepted"],
            "status": progress["status"],
            "verdict": progress["verdict"],
            "candidates": len(v.results),
            "holdout": "cpu_verified",
            "duplicates": v.duplicates,
            "failures": v.failures,
        }


class _Parser(argparse.ArgumentParser):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **(kwargs | {"allow_abbrev": False}))

    def error(self, message):
        self.exit(2, '{"status":"blocked","reason":"invalid_arguments"}\n')


def parser():
    p = _Parser(description=__doc__, prog="study")
    commands = p.add_subparsers(dest="operation", required=True)
    commands.add_parser("demo")
    factors = commands.add_parser("factors")
    factors.add_argument("--root", type=Path, required=True)
    factors.add_argument("--head", type=check_digest)
    factors.add_argument("--data-root", type=Path)
    factors.add_argument("--approval", type=Path)
    sensor = commands.add_parser("measure")
    for name in ("root", "signals", "policy"):
        sensor.add_argument("--" + name, type=Path, required=True)
    spec = commands.add_parser("example")
    spec.add_argument("--expires-at", type=int)
    spec.add_argument("--template", choices=tuple(CATEGORIES))
    tape = commands.add_parser("macro-input", allow_abbrev=False)
    for name in ("spec", "tape", "config", "output"):
        tape.add_argument("--" + name, required=True, type=Path)
    for name in ("tape-sha256", "checkpoint"):
        tape.add_argument("--" + name, required=True, type=check_digest)
    review = commands.add_parser("review-input", allow_abbrev=False)
    for name in ("spec", "records"):
        review.add_argument("--" + name, required=True, type=Path)
    review.add_argument("--input-sha256", required=True, type=check_digest)
    projection = commands.add_parser("project", allow_abbrev=False)
    for name in ("spec", "records", "approval", "source", "holdout-source"):
        projection.add_argument("--" + name, required=True, type=Path)
    check = commands.add_parser("qualify")
    check.add_argument("--root", required=True, type=Path)
    for name in ("worker", "sync", "inspect", "weekly"):
        sub = commands.add_parser(name)
        sub.add_argument("--root", required=True, type=Path)
        if name in ("weekly", "sync"):
            sub.add_argument("--paper", type=Path, action="append", default=[])
            sub.add_argument("--coverage", type=Path)
            sub.add_argument("--end", type=int)
            sub.add_argument("--start", type=int)
            sub.add_argument("--cadence", type=int, default=60)
        if name == "weekly":
            continue
        sub.add_argument("--drive-config", type=Path)
        sub.add_argument(
            "--fixture", type=Path, help="synthetic transport, no real input"
        )
        sub.add_argument("--grant", type=Path)
        if name == "inspect":
            sub.add_argument("--brief", action="store_true")
        if name != "inspect":
            sub.add_argument(
                "--source", type=Path, help="separate approved input vault"
            )
            sub.add_argument("--policy", type=Path)
            sub.add_argument("--health", type=Path)
        if name == "worker":
            sub.add_argument("--steps", default=1, type=int)
            sub.add_argument("--proof", type=Path)
            sub.add_argument("--phase", choices=("candidate", "holdout"))
        sub.add_argument("--request", type=check_digest)
        if name == "sync":
            sub.add_argument("--registry", type=Path, required=True)
            sub.add_argument("--observe-only", action="store_true")
            sub.add_argument("--verify", action="store_true")
            sub.add_argument("--verify-existing", action="store_true")
            sub.add_argument("--stops-only", action="store_true")
    return p


def launch(a: argparse.Namespace) -> dict:
    if a.operation == "factors":
        from .factor_store import DurableFactorCatalog

        store = DurableFactorCatalog(a.root)
        if a.data_root is None and a.approval is None:
            return store.read(expected=a.head).brief()
        if a.data_root is None or a.approval is None or a.head is not None:
            raise ValueError("Publish with a separate read root and reviewed approval")
        return store.publish(a.data_root, a.approval)
    if a.operation == "sync":
        if a.stops_only and (a.observe_only or a.verify or a.verify_existing):
            raise ValueError("A stop pass cannot observe or verify")
        if a.verify_existing and not (a.verify and a.request):
            raise ValueError("Verification requires one existing request")
    if a.operation == "worker" and a.phase is not None:
        if (a.phase == "holdout") != (a.source is not None):
            raise PermissionError("Only the evaluator uses a separate input vault")
        if a.request is None:
            raise PermissionError("Scope the role to one approved request")
    if a.operation == "measure":
        return measure(a.root, a.signals, a.policy)
    if a.operation == "demo":
        return demo()
    if a.operation == "macro-input":
        from .macro_projection import macro_input

        return macro_input(
            spec=a.spec,
            tape=a.tape,
            tape_sha256=a.tape_sha256,
            config=a.config,
            checkpoint=a.checkpoint,
            output=a.output,
        )
    if a.operation == "review-input":
        from .macro_projection import review

        return review(a.spec, a.records, a.input_sha256)
    if a.operation == "project":
        from .event_inputs import project

        return project(
            spec=a.spec,
            records=a.records,
            approval=a.approval,
            source=a.source,
            holdout_source=a.holdout_source,
        )
    if a.operation == "example":
        expires = a.expires_at if a.expires_at is not None else int(time.time()) + 86400
        spec = sample_request(a.template, expires) if a.template else example(expires)
        return {"content": encode(asdict(spec)).decode()}
    if a.operation == "qualify":
        state = Local(a.root)
        r = example(int(time.time()) + 600)
        sample = prepare(expires_at=r.expires_at)
        with state.locked():
            return qualify(state, Release(r, sample.plan, engine()), sample.study)
    is_fixture = getattr(a, "fixture", None) is not None
    if not is_fixture:
        # A failed mount must never cause creation on the system partition.
        if not external(a.root).is_dir():
            raise PermissionError("A pre-existing local data root is required")
        if a.operation == "worker":
            if a.policy is None or a.health is None:
                raise PermissionError("Worker policy missing")
            p = Policy(**private_json(a.policy))
            s = Sample(**private_json(a.health))
            if (
                (p.require_mount and not a.root.is_mount())
                or not s.mounted
                or s.disk < p.min_disk
                or (s.valid_until is not None and time.time() >= s.valid_until)
            ):
                raise PermissionError("Disk or health sample unavailable")
    with Local(a.root).locked():
        state = Local(a.root)
        ex = None
        if a.operation != "weekly":
            config = a.drive_config
            if not is_fixture and config is None:
                configured = os.getenv("FINANCE_RESEARCH_DRIVE_CONFIG")
                if not configured:
                    raise PermissionError("No dedicated Drive transport configured")
                config = Path(configured)
            ex = Exchange.connect(state, config, a.fixture)
            if a.operation == "sync" and not a.observe_only and not a.verify_existing:
                pending = propagate_stops(
                    ex,
                    a.registry,
                    a.request,
                    publishing=not a.stops_only,
                    grant=a.grant,
                )
                if a.stops_only:
                    if pending:
                        return {"stops": "requires_publication", "pending": pending}
                    return {"stops": "synchronized"}
        week = None
        if a.operation in ("weekly", "sync"):
            end = a.end if a.end is not None else int(time.time())
            start = a.start if a.start is not None else end - 7 * 86400
            week = weekly(
                state,
                start=start,
                end=end,
                cadence=a.cadence,
                paper=a.paper,
                coverage=a.coverage,
            )
            if a.operation == "weekly":
                return week
        assert ex is not None
        if a.operation == "inspect":
            items = []
            for key, m in ex.manifests().items():
                if a.request and key != a.request:
                    continue
                try:
                    with ex.authorized(m.request, a.grant, "report"):
                        if a.brief:
                            items.append({"digest": key, "summary": latest(ex, m)})
                            continue
                        view = View.read(ex, m, int(time.time()))
                        progress = snapshot(ex, view, a.grant)
                except PermissionError:
                    reason = (
                        "expired"
                        if time.time() >= m.request.expires_at
                        else "permission"
                    )
                    progress = inactive(Directive.replay(m.request, []), reason)
                items.append({"digest": key, "progress": progress})
            return {"items": items}
        source = None
        if a.source is not None:
            if not external(a.source).is_dir() or a.source == a.root:
                raise PermissionError("Separate existing input vault required")
            source = Local(a.source)
        if a.operation == "sync":
            verifier = (
                Monitor(state, a.policy, a.health, isolated=is_fixture)
                if a.verify
                else None
            )
            receipts = sync(
                ex,
                a.registry,
                grant=a.grant,
                source=source,
                monitor=verifier,
                week=week,
                publish=not a.observe_only,
                only=a.request,
                verify_existing=a.verify_existing,
            )
            return {"studies": receipts, "weekly": week}
        check_int(a.steps, low=1, high=1000)
        monitor = Monitor(state, a.policy, a.health, isolated=is_fixture)
        node = Node(
            ex,
            monitor,
            grant=a.grant,
            final_source=source,
            proof=a.proof,
            only=a.request,
            phase=a.phase,
        )
        try:
            counts = Counter()
            for _ in range(a.steps):
                status = node.once()
                counts[status] += 1
                if status != "accepted":
                    break
            return {
                "outcomes": dict(counts),
                "waiting": dict(Counter(node.skips.values())),
            }
        finally:
            node.close()


def main() -> int:
    a = parser().parse_args()
    try:
        result = launch(a)
    except EngineChanged:
        print('{"status":"blocked","reason":"restart_required"}', file=sys.stderr)
        return 2
    except RequiresPublication:
        print('{"status":"blocked","reason":"requires_publication"}', file=sys.stderr)
        return 2
    except (
        ValueError,
        TypeError,
        KeyError,
        AttributeError,
        IndexError,
        OSError,
        RuntimeError,
        sqlite3.Error,
        ImportError,
        RecursionError,
        ArithmeticError,
    ):
        print(
            '{"status":"blocked","reason":"check_local_permissions_inputs_or_transport"}',
            file=sys.stderr,
        )
        return 2
    if result.get("stops") == "requires_publication":
        print(json.dumps(result, separators=(",", ":"), allow_nan=False))
        return 1
    print(json.dumps(result, sort_keys=True, allow_nan=False))
    if "restart_required" in result.get("waiting", {}):
        return 1
    if set(result.get("outcomes", {})) - {"idle", "accepted"} or set(
        result.get("studies", {}).values()
    ) & {
        "permission",
        "conflict",
        "review",
        "verification_deferred",
        "restart_required",
    }:
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
