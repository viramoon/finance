"""Evaluate an ordered stream of closed bars and persist decisions locally."""

import argparse
from collections.abc import Callable
from contextlib import ExitStack, closing
from dataclasses import dataclass
from hashlib import sha256
import json
from pathlib import Path
import os
import signal
import sqlite3
import stat
import sys
import time

from . import diagnostics, targets, trial
from .minute_inputs import MinuteInputs
from .replay_wait import file_waiter
from .strategy_library import checked_file, load_plan as load_minute_plan
from ..domain.minute_strategy import Candle, MinuteEvaluator, MinutePlan
from ..domain.accounting import token
from ..core.market_protocol import AssetKind, BarClosed, Event, Kind, ProtocolError
from ..domain.strategy_evaluation import (
    ClosedBar,
    SmaCrossoverPlan,
    _unique_object,
    open_evaluator,
)
from ..domain.strategy_plan import BUNDLE_PLAN_VERSION, checked_bundle_plan


STATE_DIRECTORY = Path("finance-state/decisions")
DATABASE_NAME = "decisions.sqlite3"
_MAX_FRAME_BYTES = 1024 * 1024
_POLL_SECONDS = 0.1
_INTERRUPTIONS = {Kind.GAP, Kind.RESET, Kind.CORRECTION}


class DecisionError(ValueError):
    """The decision stream could not be consumed safely."""


@dataclass(frozen=True, slots=True)
class _Checkpoint:
    offset: int
    prefix_sha256: str


@dataclass(slots=True)
class _ReplayFile:
    path: Path
    fd: int
    previous: os.stat_result
    recheck_prefix: bool = False
    base: int = 0
    prefix_hash: Callable = sha256

    def check(self, offset: int) -> None:
        info = self.path.stat()
        if (
            not os.path.samestat(self.previous, info)
            or info.st_size < offset - self.base
        ):
            raise DecisionError("replay was replaced or truncated")
        if info.st_size <= self.previous.st_size and (
            info.st_mtime_ns != self.previous.st_mtime_ns
            or info.st_ctime_ns != self.previous.st_ctime_ns
        ):
            # An ordinary append grows the file. A same-size modification can
            # also be a harmless metadata update, so compare the prefix first.
            self.recheck_prefix = True
        self.previous = info

    def verify(self, checkpoint: _Checkpoint, raw: bytes) -> None:
        # Buffered readline can already hold later frames. Read exactly this
        # frame again without moving the reader, even after a normal append.
        actual = os.pread(self.fd, len(raw), checkpoint.offset - self.base - len(raw))
        self.check(checkpoint.offset)
        if actual != raw:
            raise DecisionError("replay frame changed before commit")
        if not self.recheck_prefix:
            return
        digest = self.prefix_hash()
        offset = self.base
        while offset < checkpoint.offset:
            chunk = os.pread(
                self.fd,
                min(_MAX_FRAME_BYTES, checkpoint.offset - offset),
                offset - self.base,
            )
            if not chunk:
                raise DecisionError("replay was replaced or truncated")
            digest.update(chunk)
            offset += len(chunk)
        self.recheck_prefix = False
        self.check(checkpoint.offset)
        if self.recheck_prefix or digest.hexdigest() != checkpoint.prefix_sha256:
            raise DecisionError("replay prefix changed before commit")


def _open_store(
    connection: sqlite3.Connection, replay, warmup: str | None = None
) -> _Checkpoint:
    connection.execute("""
        CREATE TABLE IF NOT EXISTS decision_checkpoint (
            id INTEGER PRIMARY KEY CHECK (id = 1),
            plan_sha256 TEXT NOT NULL,
            replay_offset INTEGER NOT NULL CHECK (replay_offset >= 0),
            replay_sha256 TEXT NOT NULL
        );
        """)
    # The read API matches plan_sha256 against the published SMA plan. Bind
    # warmup independently, and seed the prefix so older binaries fail closed.
    connection.execute("""CREATE TABLE IF NOT EXISTS decision_warmup (
        id INTEGER PRIMARY KEY CHECK (id = 1), input_sha256 TEXT NOT NULL)""")
    with connection:
        created = connection.execute(
            "INSERT OR IGNORE INTO decision_checkpoint VALUES (1, ?, 0, ?)",
            (replay.checkpoint_identity, warmup or sha256().hexdigest()),
        )
        if created.rowcount and warmup:
            connection.execute("INSERT INTO decision_warmup VALUES(1,?)", (warmup,))
        stored = connection.execute(
            "SELECT input_sha256 FROM decision_warmup WHERE id=1"
        ).fetchone()
        if (stored[0] if stored else None) != warmup:
            raise DecisionError(
                "decision store belongs to a different strategy history"
            )
        plan_hash, offset, digest = connection.execute(
            "SELECT plan_sha256, replay_offset, replay_sha256 FROM decision_checkpoint WHERE id = 1"
        ).fetchone()
    if plan_hash != replay.checkpoint_identity:
        raise DecisionError(
            "decision store belongs to a different strategy plan or indicator evaluator"
        )
    replay.initialize(connection)
    targets.initialize(connection)
    trial.setup(connection, decisions=True)
    return _Checkpoint(offset, digest)


def _commit(
    connection: sqlite3.Connection,
    replay,
    prior: _Checkpoint,
    checkpoint: _Checkpoint,
    frame,
    decision,
    *,
    source: _ReplayFile,
    raw: bytes,
    progress: trial.Decisions,
):
    # Allocate only new frames. Rebuilding indicator history must neither
    # certify legacy targets nor hold a database write lock during allocation.
    sma = isinstance(replay, _BarReplay)
    executable = decision if sma else replay.execution_targets(frame, decision)
    with connection:
        updated = connection.execute(
            """UPDATE decision_checkpoint SET replay_offset = ?, replay_sha256 = ?
               WHERE id = 1 AND replay_offset = ? AND replay_sha256 = ?""",
            (
                checkpoint.offset,
                checkpoint.prefix_sha256,
                prior.offset,
                prior.prefix_sha256,
            ),
        )
        if updated.rowcount != 1:
            raise DecisionError(
                "decision checkpoint moved during evaluation; another process owns the stream"
            )
        replay.record(connection, checkpoint.offset, frame, decision)
        targets.record(
            connection,
            checkpoint.offset,
            replay.plan_sha256,
            frame,
            executable,
            sma_available=replay.decision_ts if sma else None,
        )
        trial.record_frame(
            connection,
            checkpoint.offset,
            replay.plan_sha256,
            (
                frame.exchange_ts.integer
                if isinstance(frame.payload, BarClosed)
                else None
            )
            if sma
            else frame.ts_event,
            "session"
            if not sma
            else (
                "ib_strategy"
                if isinstance(replay, _MinuteReplay)
                else ("ib_minutes" if replay.minute_catalog is not None else "other")
            ),
            progress.follow,
        )
        if sma:
            replay.certify(connection, checkpoint)
        # Evaluation and SQLite writes can both block. Fail inside the
        # transaction so no target from a displaced frame becomes visible.
        source.verify(checkpoint, raw)
        if progress.follow:
            progress.stage_frame(
                checkpoint.offset,
                caught_up=source.base + source.previous.st_size == checkpoint.offset,
            )
    progress.offset = checkpoint.offset
    return executable


def _replay_error_path(error: ProtocolError) -> str:
    if error.kind == "unknown_field":
        # Schema validation appends one escaped input key to a fixed object location.
        return f"{error.path.rpartition('/')[0]}/<field>"
    if error.kind == "duplicate_field":
        # Duplicate detection precedes schema validation, so any ancestor can be an input key.
        for prefix in (
            "/payload/replacement/payload",
            "/payload/replacement",
            "/payload",
        ):
            if error.path.startswith(prefix + "/"):
                return f"{prefix}/<field>"
        return "/<field>"
    return error.path or "/"


def _decode(
    raw: bytes, offset: int, previous: Event | None, plan: SmaCrossoverPlan | MinutePlan
) -> Event:
    try:
        event = Event.from_json(raw)
        event.validate_successor(previous)
    except ProtocolError as error:
        if isinstance(plan, MinutePlan) and error.path == "/seq":
            diagnostics.log("feed", "invalid_minute_sequence")
        raise DecisionError(
            f"invalid replay frame at byte {offset} ({error.kind}, {_replay_error_path(error)})"
        ) from None
    if event.instrument_id != plan.instrument_id:
        raise DecisionError(
            f"instrument differs from the strategy plan at byte {offset}"
        )
    if event.asset_kind not in (AssetKind.STOCK, AssetKind.ETF):
        raise DecisionError(f"strategy requires a stock or ETF at byte {offset}")
    if event.kind in _INTERRUPTIONS:
        raise DecisionError(
            f"{event.kind} at byte {offset} requires a reviewed replay baseline"
        )
    return event


class _BarReplay:
    def __init__(self, plan, evaluator):
        self.plan = plan
        self.plan_sha256 = plan.content_sha256
        self.checkpoint_identity = self.plan_sha256
        self.evaluator = evaluator
        self.previous = None
        self.minute_catalog = None
        self.contract_id: str | None = None
        self.started = False
        self.decision_ts = 0
        self.license = None
        self.history_boundary: Callable | None = None

    def close(self):
        """The in-process evaluator holds no external resources."""

    def initialize(self, connection):
        connection.execute("""
            CREATE TABLE IF NOT EXISTS decisions (
                replay_offset INTEGER PRIMARY KEY,
                plan_sha256 TEXT NOT NULL,
                source TEXT NOT NULL,
                product TEXT NOT NULL,
                channel TEXT NOT NULL,
                instrument_id TEXT NOT NULL,
                epoch TEXT NOT NULL,
                seq TEXT NOT NULL,
                cursor TEXT NOT NULL,
                license TEXT NOT NULL,
                exchange_ts TEXT NOT NULL,
                first_available_ts TEXT NOT NULL,
                decision_ts TEXT NOT NULL,
                target_shares TEXT NOT NULL,
                UNIQUE (epoch, seq)
            )
        """)

        connection.execute("""
            CREATE TABLE IF NOT EXISTS sma_replay_license (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                license TEXT NOT NULL,
                replay_offset INTEGER NOT NULL CHECK (replay_offset > 0),
                replay_sha256 TEXT NOT NULL
            )
        """)

    def certify(self, connection, checkpoint):
        connection.execute(
            """
            INSERT INTO sma_replay_license (id, license, replay_offset, replay_sha256)
            SELECT id, ?, replay_offset, replay_sha256 FROM decision_checkpoint
            WHERE id = 1 AND replay_offset = ? AND replay_sha256 = ?
            ON CONFLICT(id) DO UPDATE SET
                license = excluded.license,
                replay_offset = excluded.replay_offset,
                replay_sha256 = excluded.replay_sha256
            WHERE sma_replay_license.license != excluded.license
                OR sma_replay_license.replay_offset != excluded.replay_offset
                OR sma_replay_license.replay_sha256 != excluded.replay_sha256
        """,
            (self.license, checkpoint.offset, checkpoint.prefix_sha256),
        )

    def decode(self, raw, offset):
        event = _decode(raw, offset, self.previous, self.plan)
        if self.history_boundary is not None:
            self.history_boundary(event)
            self.history_boundary = None
        if self.license is None:
            self.license = event.license
        elif event.license != self.license:
            raise DecisionError(f"replay license changed at byte {offset}")
        catalog = trial.minute_catalog(event, self.plan_sha256)
        # Resetting sequence numbers after pre-roll must not reset the
        # underlying contract or turn mixed evidence into a Paper feed.
        identity = None
        if event.stream_key[:3] == (
            "ibkr",
            "underlying",
            "bars.1m",
        ) and event.cursor.startswith("historical/ibkr/"):
            tokens = event.cursor.split("/")
            if len(tokens) == 4:
                identity = tokens[2]
                if (
                    not identity.isascii()
                    or not identity.isdecimal()
                    or not 0 < int(identity) < 2**31
                ):
                    raise DecisionError("invalid historical IBKR contract")
            elif len(tokens) != 3:
                raise DecisionError("invalid historical IBKR cursor")
        if self.started and identity != self.contract_id:
            raise DecisionError("historical IBKR contract identity changed or missing")
        self.contract_id = identity
        if not self.started:
            self.minute_catalog = catalog if event.seq.integer == 1 else None
            self.started = True
        elif (
            catalog != self.minute_catalog
            or self.previous is None
            or (
                self.previous.exchange_ts is None
                or event.exchange_ts is None
                or event.exchange_ts.integer <= self.previous.exchange_ts.integer
            )
        ):
            # Once a stream contains a different source, the later bars may
            # still be replayed but cannot authorize intraday execution.
            self.minute_catalog = None
        self.previous = event
        if isinstance(event.payload, BarClosed):
            if event.exchange_ts is None:
                raise DecisionError("closed bar requires an exchange timestamp")
            self.decision_ts = max(
                self.decision_ts,
                event.exchange_ts.integer,
                event.first_available_ts.integer,
            )
            return event, self.decision_ts
        return event, None

    def record(self, connection, offset, event, decision):
        if decision is not None:
            connection.execute(
                """INSERT INTO decisions (
                    replay_offset, plan_sha256, source, product, channel, instrument_id,
                    epoch, seq, cursor, license, exchange_ts, first_available_ts, decision_ts, target_shares
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (
                    offset,
                    self.plan_sha256,
                    *event.stream_key,
                    event.epoch,
                    event.seq,
                    event.cursor,
                    event.license,
                    str(decision.ts_event),
                    event.first_available_ts,
                    str(self.decision_ts),
                    format(decision.target_shares, "f"),
                ),
            )


class _SmaReplay(_BarReplay):
    def __init__(self, plan):
        super().__init__(plan, open_evaluator(plan))

    def evaluate(self, event, _offset):
        if isinstance(event.payload, BarClosed):
            return self.evaluator.evaluate(
                ClosedBar(
                    event.instrument_id,
                    event.exchange_ts.integer,
                    event.payload.close.decimal,
                )
            )
        return None


class _MinuteReplay(_BarReplay):
    def __init__(self, plan):
        super().__init__(plan, MinuteEvaluator(plan))
        from .minute_session import MinuteClock

        self.clock = MinuteClock()
        self.inputs = MinuteInputs(plan)

    def initialize(self, connection):
        super().initialize(connection)
        connection.execute("""
            CREATE TABLE IF NOT EXISTS minute_decisions (
                replay_offset INTEGER PRIMARY KEY, trace TEXT UNIQUE NOT NULL,
                plan_sha256 TEXT NOT NULL, signal_ns TEXT NOT NULL,
                target_shares TEXT, reference TEXT NOT NULL, instrument_id TEXT NOT NULL,
                max_position_usd TEXT NOT NULL, evidence TEXT NOT NULL
            ) STRICT
        """)

    def decode(self, raw, offset):
        try:
            target, references = self.inputs.unpack(raw)
        except ValueError:
            raise DecisionError(f"invalid_paper_reference at byte {offset}") from None
        event, available = super().decode(target, offset)
        if (
            self.minute_catalog is None
            or event.asset_kind != self.plan.spec["asset"]
            or event.venue != self.plan.instrument_id.rsplit(".", 1)[1]
            or not isinstance(event.payload, BarClosed)
            or event.payload.low.decimal <= 0
        ):
            raise DecisionError(f"invalid_minute at byte {offset}")
        try:
            self.inputs.check(event, references)
        except ValueError:
            raise DecisionError(f"invalid_paper_reference at byte {offset}") from None
        return event, available

    def evaluate(self, event, offset):
        end = event.exchange_ts.integer
        bar = event.payload
        try:
            session, minute, remaining = self.clock.advance(end)
        except (ValueError, KeyError, OverflowError, OSError):
            raise DecisionError(f"minute_gap at byte {offset}") from None
        return self.evaluator.evaluate(
            Candle(
                bar.open.decimal,
                bar.high.decimal,
                bar.low.decimal,
                bar.close.decimal,
                bar.volume.decimal,
            ),
            end,
            session,
            minute,
            remaining,
            references=self.inputs.candles,
        )

    def record(self, connection, offset, event, decision):
        super().record(connection, offset, event, decision)
        if self.plan.instruments is not None:
            self.evaluator.evidence["binding"] = self.inputs.audit()
        end = event.exchange_ts.integer
        connection.execute(
            "INSERT INTO minute_decisions VALUES(?,?,?,?,?,?,?,?,?)",
            (
                offset,
                token("decision", self.plan_sha256, end),
                self.plan_sha256,
                str(end),
                None if decision is None else format(decision.target_shares, "f"),
                str(event.payload.close),
                self.plan.instrument_id,
                self.plan.spec["risk"]["max_position_usd"],
                json.dumps(
                    self.evaluator.evidence,
                    sort_keys=True,
                    separators=(",", ":"),
                    allow_nan=False,
                ),
            ),
        )


def _load_plan(raw, *, pinned=False):
    try:
        plan = json.loads(raw, object_pairs_hook=_unique_object)
    except (UnicodeError, ValueError, RecursionError):
        raise DecisionError("Invalid compiled strategy plan JSON") from None
    if isinstance(plan, dict) and plan.get("plan_version") == BUNDLE_PLAN_VERSION:
        return plan
    if isinstance(plan, dict) and plan.get("kind") in ("PaperStrategy", "PaperBinding"):
        return load_minute_plan(raw, pinned=pinned)
    return SmaCrossoverPlan.from_json(raw)


def _replay_adapter(plan, *, stopped=None):
    if isinstance(plan, SmaCrossoverPlan):
        return _SmaReplay(plan)
    if isinstance(plan, MinutePlan):
        return _MinuteReplay(plan)
    plan = checked_bundle_plan(plan)
    try:
        from .decision_bundle import BundleDecisionReplay
    except ImportError:
        raise DecisionError(
            "StrategyBundle replay requires the source-built Nautilus Python environment"
        ) from None
    return BundleDecisionReplay(plan, stopped=stopped)


def _consume(
    plan: SmaCrossoverPlan | MinutePlan | dict,
    replay_path: Path,
    database: Path,
    *,
    follow: bool,
    stopped: Callable[[], bool],
    history: tuple[Path, Path] | None = None,
    wait_for_input: Callable[[float], None] | None = None,
) -> None:
    # Read-only, nonblocking open also lets us reject non-regular inputs such as FIFOs.
    with (
        closing(_replay_adapter(plan, stopped=stopped)) as adapter,
        os.fdopen(os.open(replay_path, os.O_RDONLY | os.O_NONBLOCK), "rb") as replay,
    ):
        opened = os.fstat(replay.fileno())
        if not stat.S_ISREG(opened.st_mode):
            raise DecisionError("replay must be a regular file")
        source = _ReplayFile(replay_path, replay.fileno(), opened)
        if history is not None:
            if isinstance(plan, MinutePlan):
                raise DecisionError("PaperStrategy requires a contiguous session feed")
            try:
                from .decision_history import prepare

                source.base, prefix = prepare(*history, plan, adapter, stopped)
            except (KeyError, TypeError, RecursionError, ImportError):
                raise DecisionError(
                    "invalid history input or unavailable history dependencies"
                ) from None
            source.prefix_hash = prefix.copy
            source.check(source.base)
        database.parent.parent.mkdir(exist_ok=True)
        database.parent.mkdir(exist_ok=True)
        with closing(sqlite3.connect(database)) as connection, ExitStack() as lifecycle:
            warmup = (
                source.prefix_hash().hexdigest()
                if history and not source.base
                else None
            )
            checkpoint = _open_store(connection, adapter, warmup)
            if source.base > checkpoint.offset or (
                source.base == checkpoint.offset
                and source.prefix_hash().hexdigest() != checkpoint.prefix_sha256
            ):
                raise DecisionError(
                    "history prefix differs from the committed checkpoint"
                )
            if (
                source.base
                and source.base == checkpoint.offset
                and isinstance(adapter, _SmaReplay)
            ):
                # A fully archived prefix can have an empty local tail.
                # Its hash and byte length have already been verified above.
                with connection:
                    adapter.certify(connection, checkpoint)
                    source.verify(checkpoint, b"")
            progress = lifecycle.enter_context(
                trial.Decisions(connection, adapter.plan_sha256, follow)
            )
            progress.offset = checkpoint.offset
            digest = source.prefix_hash()
            partial = bytearray()
            wait = wait_for_input or time.sleep
            while not stopped():
                cursor = source.base + replay.tell()
                start = cursor - len(partial)
                if follow and start < checkpoint.offset:
                    progress.beat("rebuilding", checkpoint.offset)
                source.check(cursor)
                raw = replay.readline(_MAX_FRAME_BYTES + 1 - len(partial))
                if len(partial) + len(raw) > _MAX_FRAME_BYTES:
                    raise DecisionError(
                        f"replay frame exceeds {_MAX_FRAME_BYTES} bytes at byte {start}"
                    )
                if not raw.endswith(b"\n"):
                    if start < checkpoint.offset:
                        raise DecisionError(
                            "replay ended before the committed checkpoint"
                        )
                    if not follow:
                        if raw:
                            raise DecisionError(
                                f"unterminated replay frame at byte {start}"
                            )
                        progress.beat("finished", checkpoint.offset)
                        return
                    # Retain only the unfinished line. Rewinding to the
                    # start on each short write would reread a growing tail.
                    partial.extend(raw)
                    progress.beat(
                        "partial_input" if partial else "following", checkpoint.offset
                    )
                    wait(_POLL_SECONDS)
                    continue

                if partial:
                    partial.extend(raw)
                    raw = bytes(partial)
                    partial.clear()
                digest.update(raw)
                consumed = _Checkpoint(source.base + replay.tell(), digest.hexdigest())
                if start < checkpoint.offset < consumed.offset or (
                    consumed.offset == checkpoint.offset and consumed != checkpoint
                ):
                    raise DecisionError(
                        "replay prefix differs from the committed checkpoint"
                    )
                frame, available = adapter.decode(raw, start)
                if (
                    available is not None
                    and follow
                    and consumed.offset > checkpoint.offset
                ):
                    while not stopped() and available > time.time_ns():
                        source.check(consumed.offset)
                        progress.beat("awaiting_time", checkpoint.offset)
                        remaining = available - time.time_ns()
                        if remaining > 0:
                            time.sleep(min(_POLL_SECONDS, remaining / 1_000_000_000))
                    if stopped():
                        return
                    source.check(consumed.offset)
                started = time.monotonic_ns()
                try:
                    decision = adapter.evaluate(frame, start)
                except InterruptedError:
                    if stopped():
                        return
                    raise
                if stopped():
                    return
                if consumed.offset > checkpoint.offset:
                    executable = _commit(
                        connection,
                        adapter,
                        checkpoint,
                        consumed,
                        frame,
                        decision,
                        source=source,
                        raw=raw,
                        progress=progress,
                    )
                    checkpoint = consumed
                    sma = isinstance(adapter, _BarReplay)
                    if not sma or isinstance(frame.payload, BarClosed):
                        diagnostics.decision(
                            adapter, frame, decision, sma, started, executable
                        )
                elif consumed == checkpoint and isinstance(adapter, _BarReplay):
                    # A legacy store can be certified only after rebuilding
                    # its complete committed prefix and checking its digest.
                    with connection:
                        adapter.certify(connection, checkpoint)
                        source.verify(checkpoint, raw)
            progress.beat("stopped", checkpoint.offset)


def main() -> int:
    parser = argparse.ArgumentParser(prog="finance-decision", description=__doc__)
    parser.add_argument(
        "--plan", type=Path, required=True, help="compiled strategy plan JSON"
    )
    parser.add_argument(
        "--replay",
        type=Path,
        required=True,
        help="append-only F1 events or StrategyBundle sessions",
    )
    parser.add_argument(
        "--follow", action="store_true", help="wait for complete appended frames"
    )
    parser.add_argument(
        "--history-config", type=Path, help="private archive configuration"
    )
    parser.add_argument(
        "--history-window", type=Path, help="approved strategy history window"
    )
    args = parser.parse_args()
    if bool(args.history_config) != bool(args.history_window):
        parser.error("supply --history-config and --history-window together")

    stopping = False

    def request_stop(_signum, _frame):
        nonlocal stopping
        stopping = True

    signal.signal(signal.SIGTERM, request_stop)
    signal.signal(signal.SIGINT, request_stop)

    try:
        configured_root = Path(os.environ.get("FERTILE_DATA_ROOT", ""))
        if not configured_root.is_absolute():
            raise DecisionError(
                "FERTILE_DATA_ROOT must be an absolute path to an existing directory"
            )
        root = configured_root.resolve(strict=True)
        if not root.is_dir():
            raise DecisionError("FERTILE_DATA_ROOT must be a directory")
        state_directory = root / STATE_DIRECTORY
        resolved_state_directory = state_directory.resolve()
        if not resolved_state_directory.is_relative_to(root):
            raise DecisionError(
                "decision state directory must stay under FERTILE_DATA_ROOT"
            )
        database = state_directory / DATABASE_NAME
        if database.is_symlink():
            raise DecisionError("decision database must not be a symlink")
        for input_path in (args.plan, args.replay):
            if input_path.resolve(strict=True).is_relative_to(
                resolved_state_directory
            ) or (database.exists() and input_path.samefile(database)):
                raise DecisionError(
                    "inputs must be outside the decision state directory"
                )
        plan = _load_plan(args.plan.read_bytes())
        if args.follow and isinstance(plan, MinutePlan):
            verified = checked_file(args.plan)
            if verified.content_sha256 != plan.content_sha256:
                raise DecisionError("strategy_not_verified")
            plan = verified
        history = (
            (args.history_config, args.history_window) if args.history_config else None
        )
        with file_waiter(args.replay if args.follow else None) as wait:
            _consume(
                plan,
                args.replay,
                database,
                follow=args.follow,
                stopped=lambda: stopping,
                history=history,
                wait_for_input=wait,
            )
    except (ValueError, sqlite3.Error, OSError) as error:
        reason = str(error).split(" ", 1)[0]
        diagnostics.log(
            "decision",
            reason
            if reason
            in {
                "minute_gap",
                "invalid_minute",
                "strategy_not_verified",
                "invalid_paper_strategy",
                "paper_binding_required",
                "invalid_paper_binding",
                "invalid_paper_reference",
                "binding_not_pinned",
            }
            else "decision_failed",
        )
        print(f"finance-decision: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
