"""Warm strategy state without committing orders, or restore an exact F1 prefix."""

from datetime import date, timedelta
from hashlib import sha256
from pathlib import Path
from time import time_ns

from ..core.market_protocol import BarClosed, Event, U64Text
from ..data_layer.history_archive import History
from ..data_layer.history_partitions import (
    MINUTE,
    canonical,
    document,
    sessions,
    warmup_start,
)
from ..data_layer.history_storage import private
from ..domain.strategy_evaluation import SmaCrossoverPlan


def _bundle_frames(archive, name, days, members, recipes, cutoff):
    # Membership is supplied locally, as known at each session open. No cash,
    # holdings, pending orders, plan or account state is uploaded to a remote.
    if not isinstance(members, dict) or members.keys() != {str(s.day) for s in days}:
        raise ValueError("history requires point-in-time members for each session")
    kinds = {}
    for session in days:
        day = str(session.day)
        snapshot = members[day]
        if (
            not isinstance(snapshot, dict)
            or snapshot.keys() != {"members", "first_available_ts"}
            or U64Text(snapshot["first_available_ts"]).integer > session.opens
        ):
            raise ValueError("history membership unavailable at the open")
        ids = snapshot["members"]
        if not isinstance(ids, list) or len(set(ids)) != len(ids):
            raise ValueError("invalid or duplicate history member")
        bars = {}
        for symbol in ids:
            (raw,) = archive.read(name, symbol, session.day, session.day, as_of=cutoff)
            event = Event.from_json(raw)
            if not isinstance(event.payload, BarClosed):
                raise ValueError("expected daily history bars")
            if kinds.setdefault(symbol, event.asset_kind) != event.asset_kind:
                raise ValueError("historical asset kind changed")
            bars[symbol] = {
                **{
                    field: str(getattr(event.payload, field))
                    for field in ("open", "high", "low", "close", "volume")
                },
                "first_available_ts": str(event.first_available_ts),
            }
        yield (
            canonical(
                {
                    "schema": "fertile.finance/decision-session/v1",
                    "warmup": True,
                    "session": day,
                    "members": ids,
                    "bars": bars,
                    "cash": "0",
                    "sleeves": {
                        k: {"shares": {}, "sessions_held": {}, "exited": []}
                        for k in recipes
                    },
                    "pending_reductions": [],
                }
            )
            + b"\n"
        )


def prepare(config: Path, window: Path, plan, adapter, stopped):
    archive = History(config)
    request = document(private(window))
    sma = isinstance(plan, SmaCrossoverPlan)
    fields = {"series", "start", "end", "mode"}
    if not sma:
        fields.update(("members", "universe"))
    if request.get("mode") == "warmup" and "start" not in request:
        series = archive.series[request["series"]]
        bars = plan.slow_period - 1 if sma else adapter.warmup_sessions
        request["start"] = str(
            warmup_start(date.fromisoformat(request["end"]), series.channel, bars)
        )
    if request.keys() != fields or request["series"] not in archive.series:
        raise ValueError("invalid strategy history window")
    name = request["series"]
    mode = request["mode"]
    series = archive.series[name]
    start, end = (
        date.fromisoformat(request["start"]),
        date.fromisoformat(request["end"]),
    )
    days = sessions(start, end)
    cutoff = time_ns()
    if mode not in ("warmup", "committed") or not series.channel.startswith("bars."):
        raise ValueError("expected a bar history warmup or committed prefix")
    if sma:
        rows = archive.read(name, plan.instrument_id, start, end, as_of=cutoff)
    else:
        if (
            mode != "warmup"
            or series.channel != "bars.1d"
            or series.basis != "raw_split_free_reviewed"
            or series.basis != plan["bundle"]["spec"]["data"]["price_basis"]
            or series.version != plan["inputs"]["bars"]["id"]
            or request["universe"] != plan["inputs"]["universe"]["id"]
            or len(days) < adapter.warmup_sessions
        ):
            raise ValueError("bundle requires sufficient reviewed daily warmup history")
        rows = _bundle_frames(
            archive, name, days, request["members"], adapter.recipes, cutoff
        )

    offset = 0
    fingerprint = sha256()
    kind = None
    for raw in rows:
        if stopped():
            raise InterruptedError("history preparation interrupted")
        frame, _ = adapter.decode(raw, offset)
        if sma:
            if (
                mode == "warmup"
                and frame.cursor.startswith("historical/databento/")
                and frame.cursor != f"historical/databento/checked/{frame.exchange_ts}"
            ):
                raise ValueError(
                    "historical Databento warmup requires a validated seed"
                )
            if (
                mode == "warmup"
                and frame.cursor.startswith("historical/ibkr/")
                and len(frame.cursor.split("/")) != 4
            ):
                raise ValueError(
                    "historical IBKR warmup requires a reviewed contract identity"
                )
            if kind is not None and frame.asset_kind != kind:
                raise ValueError("historical asset kind changed")
            kind = frame.asset_kind
        adapter.evaluate(frame, offset)  # deliberately no record/commit/target
        fingerprint.update(raw)
        offset += len(raw)
    if sma:
        last = adapter.previous
        following = sessions(
            days[-1].day + timedelta(days=1), days[-1].day + timedelta(days=14)
        )[0]
        first_close = (
            following.opens + MINUTE
            if series.channel == "bars.1m"
            else following.closes
        )

        def boundary(event):
            if (
                event.stream_key != last.stream_key
                or event.asset_kind != last.asset_kind
                or not isinstance(event.payload, BarClosed)
                or event.exchange_ts is None
                or event.exchange_ts.integer != first_close
                or event.payload.open_ts.integer != following.opens
                or event.first_available_ts.integer < adapter.decision_ts
            ):
                raise ValueError("history does not join the next closed local bar")

        adapter.history_boundary = boundary
    if mode == "committed":
        # Preserve the original logical byte offsets and the unmodified hash.
        return offset, fingerprint
    # Independent pre-roll for a fresh local stream. Bind each subsequent
    # restart to the exact inputs and their licensed version, including members.
    seed = sha256(
        canonical(
            [
                "fertile.finance/history-warmup/v1",
                adapter.checkpoint_identity,
                series.identity,
                request,
                fingerprint.hexdigest(),
            ]
        )
    )
    if sma:
        adapter.previous = None
    return 0, seed
