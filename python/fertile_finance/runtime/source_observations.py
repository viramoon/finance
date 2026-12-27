"""Read one bounded window of private events without contacting providers."""

import argparse
from collections import Counter
import json
from pathlib import Path
from typing import Any

from ..core.source_events import (
    CAP,
    COUNTERS,
    ERRORS,
    HOUR,
    LIMIT,
    SOURCES,
    private_file,
    valid,
)
from ..data_layer.source_coverage import collection


class Source:
    def __init__(self, source):
        self.source = source
        self.last_success = self.failed_since = self.offline = self.recovery = None
        self.connection = "unknown"
        self.backlog = None
        self.errors = Counter()
        self.latencies = Counter()
        self.totals = Counter()
        self.requests = self.successes = self.disconnections = 0
        self.seen = False

    def add(self, event, start):
        outcome, at = event["outcome"], event["at_ms"]
        current = at >= start
        if outcome == "disconnect":
            if self.offline is None:
                self.offline = at
                if current:
                    self.disconnections += 1
            self.connection = "disconnected"
            if self.failed_since is None:
                self.failed_since = at
        elif outcome in {"success", "connect"}:
            if current and self.offline is not None:
                self.recovery = at - self.offline
            self.connection = "connected"
            self.last_success = at
            self.failed_since = self.offline = None
        elif outcome in ERRORS:
            if self.failed_since is None:
                self.failed_since = at
            if outcome in {"network", "timeout"}:
                self.connection = "unknown" if self.offline is None else "disconnected"
        if not current:
            return
        self.seen = True
        self.backlog = event.get("backlog", self.backlog)
        for key in COUNTERS.intersection(event):
            self.totals[key] += event[key]
        if outcome == "success" or outcome in ERRORS:
            self.requests += 1
            if outcome == "success":
                self.successes += 1
            else:
                self.errors[outcome] += 1
            if "latency_ms" in event:
                self.latencies[event["latency_ms"]] += 1
            if "retry" in event:
                self.totals["retry"] += int(event["retry"])

    def percentile(self, percent):
        goal = (self.latencies.total() * percent + 99) // 100
        for ms, count in sorted(self.latencies.items()):
            goal -= count
            if goal <= 0:
                return ms
        return None

    def summary(self):
        requests = self.requests or None
        totals = {k: v for k, v in self.totals.items() if v <= LIMIT}
        return {
            "source": self.source,
            "requests": requests,
            "successes": self.successes if requests else None,
            "failures": self.requests - self.successes if requests else None,
            "success_ppm": self.successes * 1_000_000 // requests if requests else None,
            "latency_count": self.latencies.total() if requests else None,
            "p50_ms": self.percentile(50),
            "p95_ms": self.percentile(95),
            "retries": totals.get("retry"),
            "errors": dict(self.errors),
            "disconnects": self.disconnections if self.seen else None,
            "recovery_ms": self.recovery,
            "last_success_ms": self.last_success,
            "continuous_failure_since_ms": self.failed_since,
            "connection": self.connection if self.seen else "unknown",
            "backlog": self.backlog,
            **{name: totals.get(name) for name in sorted(COUNTERS)},
        }


def summarize(
    root: Path,
    start_ms: int,
    end_ms: int,
    *,
    data_root: Path | None = None,
    **paths: Any,
) -> dict:
    if not (0 <= start_ms < end_ms <= LIMIT and end_ms - start_ms <= 24 * HOUR):
        raise ValueError("use a non-empty UTC interval of at most 24 hours")
    sources = {key: Source(key) for key in SOURCES}
    invalid = missing = 0
    # Carry state across the preceding UTC hour, but never count requests twice.
    first = start_ms // HOUR
    for hour in range(max(0, first - 1), (end_ms - 1) // HOUR + 1):
        try:
            with private_file(root, hour, write=False) as stream:
                raw = stream.read(CAP + 1)
        except (OSError, ValueError, RuntimeError):
            if hour >= first:
                missing += 1
            continue
        if not raw or len(raw) > CAP:
            if hour >= first:
                missing += 1
            continue
        if len(raw) >= CAP - 512:
            invalid += 1  # At capacity, subsequent appends may have been lost.
        events = []
        for line in raw.splitlines(keepends=True):
            try:
                if len(line) > 1024 or not line.endswith(b"\n"):
                    raise ValueError
                event = json.loads(line)
                if not valid(event) or event["at_ms"] // HOUR != hour:
                    raise ValueError
                if event["at_ms"] < end_ms:
                    events.append(event)
            except (TypeError, ValueError, RecursionError):
                invalid += 1
        for event in sorted(events, key=lambda item: item["at_ms"]):
            sources[event["source"]].add(event, start_ms)
    coverage, failures = (
        collection(data_root, start_ms, end_ms, **paths) if data_root else ([], 0)
    )
    for item in coverage:
        name = {"ib": "ibkr_history", "options": "thetadata"}.get(item["product"])
        if name and sources[name].backlog is None:
            sources[name].backlog = item["pending"]
    return {
        "schema": "finance.sources.v1",
        "start_ms": start_ms,
        "end_ms": end_ms,
        "invalid_records": invalid + failures,
        "missing_hours": missing,
        "sources": [s.summary() for s in sources.values()],
        "collection": coverage,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", required=True, type=Path)
    parser.add_argument("--start-ms", required=True, type=int)
    parser.add_argument("--end-ms", required=True, type=int)
    for name in (
        "data-root",
        "history-cache-root",
        "snapshot-state-dir",
        "research-dev-root",
        "macro-index-path",
    ):
        parser.add_argument("--" + name, type=Path)
    print(
        json.dumps(
            summarize(**vars(parser.parse_args())),
            sort_keys=True,
            separators=(",", ":"),
        )
    )


if __name__ == "__main__":
    main()
