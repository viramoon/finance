"""Copy one approved, settled IB collector stream to a private F1 input.

This process has no broker client. It never writes to the collector, decisions
database or an order ledger. Historical imports cannot stand in for live bars.
"""

import argparse
from datetime import datetime, timezone
import fcntl
from importlib import import_module
import json
import os
from pathlib import Path
import re
import stat
import sys
import time
from uuid import UUID
from zoneinfo import ZoneInfo

from ..core.market_protocol import Event
from ..domain.strategy_evaluation import SmaCrossoverPlan, _unique_object
from . import diagnostics
from .minute_inputs import MinuteInputs, collector_digest
from .strategy_library import LibraryError, _read, checked_file, compiler
from .execution_checks import Halt, require
from .trial import minute_catalog

NS = 1_000_000_000
MINUTE = 60 * NS
SPEC = "1-MINUTE-LAST"
EASTERN = ZoneInfo("America/New_York")


def document(path, *, private=False):
    require(path.is_absolute() and path.resolve() == path, "unsafe_feed_path")
    fd = os.open(path, os.O_NOFOLLOW | os.O_RDONLY | os.O_NONBLOCK)
    with os.fdopen(fd, "rb") as stream:
        meta = os.fstat(fd)
        require(
            stat.S_ISREG(meta.st_mode) and meta.st_size <= 1_048_576,
            "invalid_feed_file",
        )
        if private:
            require(
                meta.st_uid == os.getuid()
                and meta.st_nlink == 1
                and stat.S_IMODE(meta.st_mode) == 0o600,
                "unsafe_grant",
            )
        value = json.loads(stream.read(1_048_577), object_pairs_hook=_unique_object)
    require(isinstance(value, dict), "invalid_feed_file")
    return value


def grant_label(path):
    grant = document(path, private=True)
    label = grant.get("license")
    require(
        set(grant)
        == {
            "source",
            "product",
            "license",
            "display_live",
            "derive_non_display",
            "record_local",
            "backup_personal_drive",
        }
        and grant.get("source") == "ibkr"
        and grant.get("product") == "underlying"
        and grant.get("derive_non_display") is True
        and grant.get("record_local") is True
        and grant.get("display_live") is True
        and grant.get("backup_personal_drive") is False
        and isinstance(label, str)
        and re.fullmatch(r"[a-z0-9][a-z0-9_.-]{0,63}", label),
        "missing_feed_permissions",
    )
    return label


def collector_id(root):
    metadata = document(root / "catalog/.finance-collector/source.json")
    require(
        metadata == document(root / "finance-state/collector/catalog.json")
        and set(metadata) == {"id", "source", "spec"}
        and metadata.get("source") == "ib"
        and metadata.get("spec") == SPEC
        and str(UUID(metadata["id"])) == metadata["id"],
        "wrong_collector",
    )
    return metadata["id"]


def timestamp(text):
    dt = datetime.fromisoformat(text)
    require(dt.tzinfo is not None, "invalid_collector_time")
    elapsed = dt.astimezone(timezone.utc) - datetime(1970, 1, 1, tzinfo=timezone.utc)
    return (elapsed.days * 86_400 + elapsed.seconds) * NS + elapsed.microseconds * 1000


def latest(root, instrument, now, *, streamed=False):
    state = root / "finance-state/collector"
    status = document(state / "status.json")
    require(status.get("source") in ("ib", "ib-realtime"), "wrong_collector")
    if status["source"] != "ib-realtime" or status["state"] != "ready":
        return None
    if not 0 <= now - timestamp(status["updated_at"]) < 11 * NS:
        return None
    rows = [v for v in status["instruments"] if v["instrument"] == instrument]
    require(len(rows) == 1, "missing_instrument")
    item = rows[0]
    if item["stale"] is not False:
        return None
    end = timestamp(item["last_bar_at"])
    require(end % MINUTE == 0, "invalid_minute")
    if not 0 <= now - end <= 90 * NS:
        return None
    if streamed:
        start = status.get("subscription_ns")
        require(
            isinstance(start, str) and re.fullmatch("[1-9][0-9]{0,18}", start),
            "missing_subscription_boundary",
        )
        if int(start) > end - MINUTE:
            return None
    published = document(state / "watermarks.json").get(instrument)
    if type(published) is not int or published != end:
        return None
    return end


def expected(calendar, after, end):
    # Use the project's XNYS holiday/early-close calendar. Extended-hours
    # collector rows are deliberately outside this strategy stream.
    start = end - MINUTE if after is None else after
    require(0 <= end - start <= 14 * 86_400 * NS, "feed_baseline_required")

    def day(n):
        return str(datetime.fromtimestamp(n // NS, EASTERN).date())

    periods = calendar.schedule.loc[day(start) : day(end)]
    slots = []
    for _, row in periods.iterrows():
        lower = max(int(row["open"].value), start) + MINUTE
        upper = min(int(row["close"].value), end)
        slots.extend(range(lower, upper + 1, MINUTE))
    # Never turn a recovered historical batch into a burst of possible trades.
    if slots and slots != [end]:
        raise Halt("minute_gap")
    return bool(slots)


def as_text(number):
    value = number.as_decimal()
    require(value.is_finite() and value >= 0, "invalid_bar")
    return format(value, "f")


def encode(bar, plan, asset, label, catalog, seq, stamp):
    end = bar.ts_event
    instrument = plan.instrument_id
    require(
        str(bar.bar_type) == instrument + "-" + SPEC + "-EXTERNAL"
        and end == bar.ts_init
        and end % MINUTE == 0
        and 0 <= stamp - end <= 90 * NS,
        "wrong_bar",
    )
    payload = {
        k: as_text(getattr(bar, k)) for k in ("open", "high", "low", "close", "volume")
    }
    require(bar.low.as_decimal() > 0, "invalid_price")
    payload["open_ts"] = str(end - MINUTE)
    row = dict(
        schema_version="1.0",
        channel="bars.1m",
        source="ibkr",
        product="underlying",
        instrument_id=instrument,
        asset_kind=asset,
        venue=instrument.rsplit(".", 1)[1],
        exchange_ts=str(end),
        receive_ts=str(stamp),
        first_available_ts=str(stamp),
        epoch="1",
        seq=str(seq),
        cursor=f"{catalog}/{plan.content_sha256}/{end}",
        revision="0",
        license=label,
        kind="bar_closed",
        payload=payload,
    )
    raw = json.dumps(row, sort_keys=True, separators=(",", ":")).encode()
    Event.from_json(raw)
    return raw + b"\n"


def baseline(stream, plan, asset, label, catalog, calendar, *, inputs=None):
    if inputs is None:
        inputs = MinuteInputs(plan)
    previous = None
    last = None
    seq = 0
    stream.seek(0)
    while raw := stream.readline(1_048_577):
        require(len(raw) <= 1_048_576 and raw.endswith(b"\n"), "incomplete_feed")
        try:
            target, references = inputs.unpack(raw)
            event = Event.from_json(target)
            inputs.check(event, references)
        except ValueError:
            raise Halt("feed_changed") from None
        event.validate_successor(previous)
        seq += 1
        if event.exchange_ts is None:
            raise Halt("invalid_minute")
        end = event.exchange_ts.integer
        require(
            event.instrument_id == plan.instrument_id
            and minute_catalog(event, plan.content_sha256) == catalog
            and event.seq.integer == seq
            and event.asset_kind == asset
            and event.license == label
            and (last is None or end > last)
            and expected(calendar, last, end),
            "feed_changed",
        )
        previous, last = event, end
    return seq, last


def private_output(root, path):
    parent = path.parent.stat()
    require(
        path.is_absolute()
        and path.resolve() == path
        and not path.is_relative_to(root)
        and parent.st_uid == os.getuid()
        and stat.S_IMODE(parent.st_mode) == 0o700,
        "unsafe_feed_output",
    )
    fd = os.open(
        path,
        os.O_RDWR | os.O_CREAT | os.O_APPEND | os.O_NOFOLLOW | os.O_NONBLOCK,
        0o600,
    )
    try:
        info = os.fstat(fd)
        require(
            stat.S_ISREG(info.st_mode)
            and info.st_nlink == 1
            and info.st_uid == os.getuid()
            and stat.S_IMODE(info.st_mode) == 0o600,
            "unsafe_feed_output",
        )
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        return os.fdopen(fd, "a+b", buffering=0)
    except BaseException:
        os.close(fd)
        raise


def observe(stream, path):
    meta = os.fstat(stream.fileno())
    require(
        os.path.samestat(meta, path.stat(follow_symlinks=False))
        and stat.S_IMODE(meta.st_mode) == 0o600
        and meta.st_nlink == 1
        and path.resolve() == path
        and stat.S_IMODE(path.parent.stat().st_mode) == 0o700,
        "unsafe_feed_output",
    )
    return meta.st_size, meta.st_mtime_ns, meta.st_ctime_ns


def _settled(reader, instrument, end):
    kind = instrument + "-" + SPEC + "-EXTERNAL"
    rows = reader.bars(bar_types=[kind], start=end - 1, end=end)
    require(
        len(rows) == 1
        and rows[0].ts_event == end == rows[0].ts_init
        and str(rows[0].bar_type) == kind,
        "unconfirmed_minute",
    )
    return rows[0]


def _index(instrument, end, config):
    return compiler("paper-index", instrument.rsplit(".", 1)[0], str(end), raw=config)


def _observations(root, inputs, reader, label, catalog, end, config):
    result = {}
    for name, instrument in inputs.required.items():
        if inputs.plan.spec["inputs"][name] == "index":
            row = _index(instrument, end, config)
            if row is None:
                return None
        else:
            last = latest(root, instrument, time.time_ns(), streamed=True)
            if last is None or last < end:
                return None
            require(last == end, "minute_gap")
            bar = _settled(reader, instrument, end)
            row = {
                key: as_text(getattr(bar, key))
                for key in ("open", "high", "low", "close", "volume")
            }
            row.update(
                instrument_id=instrument,
                end_ns=str(end),
                seen_ns=str(time.time_ns()),
                license=label,
                config_sha256=collector_digest(catalog),
            )
        result[name] = row
    return result


def publish(root, plan, asset, grant, path, follow, reader, calendar, *, radar=None):
    label = grant_label(grant)
    catalog = collector_id(root)
    instrument = plan.instrument_id
    inputs = MinuteInputs(plan)
    bound = getattr(plan, "instruments", None) is not None
    indexes = {role for role in inputs.required if plan.spec["inputs"][role] == "index"}
    if indexes:
        require(radar is not None, "paper_reference_unavailable")
    waiting = None
    with private_output(root, path) as stream:
        marker = observe(stream, path)
        seq, last = baseline(
            stream, plan, asset, label, catalog, calendar, inputs=inputs
        )
        while True:
            require(
                grant_label(grant) == label and catalog == collector_id(root),
                "feed_changed",
            )
            require(observe(stream, path) == marker, "feed_changed")
            end = latest(root, instrument, time.time_ns(), streamed=bound)
            if waiting is not None:
                require(
                    end in (None, waiting) and 0 <= time.time_ns() - waiting <= 90 * NS,
                    "paper_reference_unavailable",
                )
            if end is not None and end != last and expected(calendar, last, end):
                config = _read(radar, 65536) if indexes else None
                references = _observations(
                    root, inputs, reader, label, catalog, end, config
                )
                if references is None:
                    if not follow:
                        raise Halt("paper_reference_unavailable")
                    if waiting is None:
                        diagnostics.log("feed", "paper_reference_wait")
                    waiting = end
                    time.sleep(2)
                    continue
                waiting = None
                raw = encode(
                    _settled(reader, instrument, end),
                    plan,
                    asset,
                    label,
                    catalog,
                    seq + 1,
                    time.time_ns(),
                )
                try:
                    inputs.check(Event.from_json(raw), references)
                    raw = inputs.pack(raw, references)
                except ValueError:
                    raise Halt("invalid_paper_reference") from None
                for role, symbol in inputs.required.items():
                    if role in indexes:
                        require(
                            _index(symbol, end, config) == references[role],
                            "paper_reference_unavailable",
                        )
                    else:
                        require(
                            latest(root, symbol, time.time_ns(), streamed=True) == end,
                            "collector_changed",
                        )
                if indexes:
                    require(_read(radar, 65536) == config, "feed_changed")
                require(
                    collector_id(root) == catalog
                    and grant_label(grant) == label
                    and observe(stream, path) == marker,
                    "feed_changed",
                )
                require(
                    latest(root, instrument, time.time_ns(), streamed=bound) == end,
                    "collector_changed",
                )
                require(stream.write(raw) == len(raw), "incomplete_feed")
                os.fsync(stream.fileno())
                marker = observe(stream, path)
                seq, last = seq + 1, end
                diagnostics.published(plan.content_sha256, end)
                print(json.dumps({"result": "published", "frames": seq}), flush=True)
            elif not follow:
                print(
                    json.dumps({"result": "no_new_regular_minute", "frames": seq}),
                    flush=True,
                )
            if not follow:
                return
            time.sleep(2)


def main():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--plan", type=Path, required=True)
    parser.add_argument("--asset", choices=("stock", "etf"), required=True)
    parser.add_argument("--grant", type=Path, required=True)
    parser.add_argument("--radar-file", type=Path)
    parser.add_argument("--replay", type=Path, required=True)
    parser.add_argument("--follow", action="store_true")
    args = parser.parse_args()
    try:
        os.umask(0o077)
        root = Path(os.environ.get("FERTILE_DATA_ROOT", ""))
        require(
            root.is_absolute()
            and root.resolve() == root
            and root.is_dir()
            and os.environ.get("FERTILE_MARKET_SOURCE") == "ib",
            "invalid_data_root",
        )
        raw = document(args.plan)
        if raw.get("kind") in ("PaperStrategy", "PaperBinding"):
            plan = checked_file(args.plan)
            require(plan.spec["asset"] == args.asset, "invalid_plan")
        else:
            plan = SmaCrossoverPlan.from_json(json.dumps(raw))
        reader = import_module(
            "nautilus_trader.persistence.catalog.parquet"
        ).ParquetDataCatalog
        nyse = import_module("fertile_finance.data_layer.research_catalog").nyse
        publish(
            root,
            plan,
            args.asset,
            args.grant,
            args.replay,
            args.follow,
            reader(root / "catalog"),
            nyse(),
            radar=args.radar_file,
        )
        return 0
    except (Halt, LibraryError) as exc:
        diagnostics.log("feed", str(exc))
        print(str(exc), file=sys.stderr)
    except Exception:
        print("paper_feed_unavailable", file=sys.stderr)
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
