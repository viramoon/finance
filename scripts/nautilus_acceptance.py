"""Measure isolated source builds and fail on any material difference."""

import argparse
from datetime import UTC, datetime
from importlib import metadata
import json
import os
from pathlib import Path
import re
import resource
import statistics
import subprocess
import sys
from tempfile import TemporaryDirectory
import time

sys.path.insert(0, str(Path(__file__).resolve().parent))
from nautilus_inputs import (
    ROOT,
    SOURCE_PATH,
    SOURCE_URL,
    command,
    fingerprint,
    require,
    sha256,
)
from nautilus_wheel import validate_trace

SCRIPTS = ROOT / "scripts"
START = 1_638_370_800_000_000_000


def expected(result):
    # Independent cash ledger. Two buys (4 + 6) at 100, buy 5 at 50,
    # sell 10 at 101. Each of four fills costs 1 USD. BETA stays open at 49.
    a, b = "ALPHA.XNAS", "BETA.XNAS"
    known = {
        "signals": [
            [3, "ALPHA", "BUY", 10],
            [5, "BETA", "BUY", 5],
            [7, "ALPHA", "SELL", 10],
        ],
        "fills": [
            [START + i * 10**9, symbol, side, qty, price, "1.00"]
            for i, symbol, side, qty, price in (
                (3, a, "BUY", "4", "100.00"),
                (4, a, "BUY", "6", "100.00"),
                (5, b, "BUY", "5", "50.00"),
                (7, a, "SELL", "10", "101.00"),
            )
        ],
        "options": [
            [START + 6 * 10**9, "1.99", "2.00"],
            [START + 9 * 10**9, "2.19", "2.20"],
        ],
        "cash": "99756.00",
        "equity": "100001.00",
        "equity_curve": [
            [0, "100000.00"],
            [5, "99988.00"],
            [6, "99982.00"],
            [8, "100001.00"],
            [9, "100001.00"],
        ],
        "balance_curve": [
            [0, "100000.00", "0", "0"],
            [5, "98998.00", "10", "0"],
            [6, "98747.00", "10", "5"],
            [8, "99756.00", "0", "5"],
            [9, "99756.00", "0", "5"],
        ],
        "fees": "4.00",
        "max_drawdown_usd": "18.00",
        "positions": {
            a: {"quantity": "0", "realized": "7.00", "unrealized": "0.00"},
            b: {"quantity": "5", "realized": "-1.00", "unrealized": "-5.00"},
        },
        "precision": ["0.0000000000000001", "9000.1234567890123456"],
    }
    for k, v in known.items():
        require(
            result[k] == v,
            f"independent expectation failed for {k}: {result[k]!r} != {v!r}",
        )
    report = result["report"]
    require(
        [
            report[k]
            for k in ("iterations", "total_orders", "total_positions", "total_events")
        ]
        == [10, 4, 2, 14]
        and report["backtest_start"] == START
        and report["backtest_end"] == START + 9 * 10**9
        and result["seed"] == 137,
        "engine report counts differ",
    )
    events = result["events"]
    timeline = []
    for index, asset, tail in (
        (
            0,
            a,
            [
                (1, "PendingUpdate"),
                (1, "Updated"),
                (2, "PendingCancel"),
                (2, "Canceled"),
            ],
        ),
        (3, a, [(3, "Filled"), (4, "Filled")]),
        (5, b, [(5, "Filled")]),
        (7, a, [(7, "Filled")]),
    ):
        for second, kind in [
            (index, "Initialized"),
            (index, "Submitted"),
            (index, "Accepted"),
            *tail,
        ]:
            timeline.append((START + second * 10**9, asset, "Order" + kind))
    require(
        [(e["ts_event"], e["instrument"], e["kind"]) for e in events] == timeline
        and events[4]["price"] == "91.00"
        and len(result["history"]) == 4
        and all(
            [(h["ts_event"], h["type"]) for h in history]
            == [(e["ts_event"], e["kind"]) for e in events if e["order"] == key]
            for key, history in result["history"].items()
        ),
        "lifecycle order differs",
    )
    fills = [e for e in events if e["kind"] == "OrderFilled"]
    require(
        [e["fill"] for e in fills] == known["fills"]
        and fills[0]["order"] == fills[1]["order"]
        and len({e["trade"] for e in fills}) == 4,
        "partial fill identity or trade IDs differ",
    )


def percentiles(samples):
    ordered = sorted(samples)
    return {f"p{p}": ordered[(len(ordered) * p + 99) // 100 - 1] for p in (50, 95, 99)}


def rss_kib():
    return (
        int(Path("/proc/self/statm").read_text().split()[1])
        * os.sysconf("SC_PAGE_SIZE")
        // 1024
    )


def sample(count, rounds):
    from nautilus_replay import load_trial, replay

    elapsed = []
    times = []
    cpu = []
    compute = []
    dispatch = []
    load_trial(min(count, 1000))
    reference = replay()
    expected(reference)
    for _ in range(rounds):
        start = time.perf_counter_ns()
        result = replay()
        times.append(time.perf_counter_ns() - start)
        require(reference == result, "nondeterministic trading replay")
        duration, used, callback, gaps = load_trial(count)
        elapsed.append(duration)
        cpu.append(used)
        compute.extend(callback)
        dispatch.extend(gaps)
    return reference, {
        "quotes_per_round": count,
        "rounds": rounds,
        "engine_ns": elapsed,
        "cpu_ns": cpu,
        "business_replay_ns": times,
        "median_quotes_per_second": round(count * 10**9 / statistics.median(elapsed)),
        "cpu_percent_one_core": round(sum(cpu) * 100 / sum(elapsed), 2),
        "signal_ns": percentiles(compute),
        "callback_interval_ns": percentiles(dispatch),
        "peak_rss_kib": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
        "rss_kib": rss_kib(),
    }


def fixture():
    return {
        name: sha256(SCRIPTS / name)
        for name in ("nautilus_acceptance.py", "nautilus_replay.py")
    }


def restart(reference):
    with TemporaryDirectory() as folder:
        root = Path(folder)
        script = str(SCRIPTS / "nautilus_replay.py")
        for action in ("record", "restore"):
            subprocess.run(
                [
                    sys.executable,
                    "-I",
                    "-B",
                    script,
                    action,
                    root / "journal",
                    root / action,
                ],
                check=True,
                timeout=90,
            )
        require(
            json.loads((root / "record").read_bytes()) == reference,
            "a fresh process produced different business data",
        )
        restored = json.loads((root / "restore").read_bytes())
        require(
            restored == {k: reference[k] for k in ("cash", "positions")},
            "restart failed to reconstruct positions or cash",
        )
        return restored


def check_source_receipt(recipe):
    # The comparison job has the parent checkout but no submodule worktree.
    require(
        recipe.get("source_url") == SOURCE_URL
        and recipe.get("sha256", {}).get(".gitmodules") == sha256(ROOT / ".gitmodules")
        and recipe["source"] == command("git", "rev-parse", "HEAD:" + SOURCE_PATH)
        and recipe["patch_revision"] == 0,
        "unexpected Nautilus source receipt",
    )


def check_proof(path):
    proof = json.loads(path.read_bytes())
    recipe = proof["inputs"]
    check_source_receipt(recipe)
    require(
        fingerprint(recipe) == proof["build_id"]
        and recipe["high_precision"] is True
        and recipe["mode"] in ("release", "ci-pr"),
        "invalid build identity",
    )
    validate_trace(proof["compiler"], recipe["mode"])
    subprocess.run(
        [sys.executable, "-I", "-B", str(SCRIPTS / "verify-source.py"), str(path)],
        check=True,
    )
    return proof


def native_security(proof):
    """Report what was linked. Do not load ELF objects from the build tree."""
    base = Path(str(metadata.distribution("nautilus_trader").locate_file("")))
    summary = {"count": 0, "relro": 0, "bind_now": 0, "non_exec_stack": 0}
    needed = set()
    for name in sorted(proof["extensions"]):
        listing = subprocess.check_output(
            ["readelf", "-lWd", base / name],
            env={**os.environ, "LC_ALL": "C"},
            text=True,
        )
        require(
            "(RPATH)" not in listing and "(RUNPATH)" not in listing,
            f"unexpected native search path: {name}",
        )
        (stack,) = [line for line in listing.splitlines() if "GNU_STACK" in line]
        require(stack.split()[-2] == "RW", f"unsafe stack: {name}")
        summary["count"] += 1
        summary["non_exec_stack"] += 1
        summary["relro"] += int("GNU_RELRO" in listing)
        summary["bind_now"] += int("BIND_NOW" in listing)
        needed.update(re.findall(r"\(NEEDED\).*?\[([^\]]+)\]", listing))
    validate_security(summary, proof)
    return summary | {"needed": sorted(needed)}


def validate_security(summary, proof):
    require(
        0 < len(proof["extensions"]) == summary["count"] == summary["non_exec_stack"],
        "native linkage coverage or stack permissions changed",
    )
    if proof["inputs"]["mode"] == "release":
        require(
            summary["relro"] == summary["count"] and summary["bind_now"] >= 1,
            "missing RELRO or immediate binding in release",
        )


def write(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(value, sort_keys=True, indent=2, allow_nan=False) + "\n")
    tmp.replace(path)


def run(args):
    proof = check_proof(args.manifest)
    native = native_security(proof)
    starts = []
    for _ in range(args.rounds):
        start = time.perf_counter_ns()
        subprocess.run(
            [
                sys.executable,
                "-I",
                "-B",
                "-c",
                "from nautilus_trader.backtest.engine import BacktestEngine",
            ],
            check=True,
        )
        starts.append(time.perf_counter_ns() - start)
    result, metrics = sample(args.quotes, args.rounds)
    result["restart"] = restart(result)
    metrics["startup_ns"] = starts
    doc = {
        "checked_at": datetime.now(UTC).isoformat(),
        "finance": command("git", "rev-parse", "HEAD"),
        "fertile": os.getenv("FERTILE_COMMIT"),
        "fixture": fixture(),
        "wheel_manifest_sha256": sha256(args.manifest),
        "build": proof,
        "elf": native,
        "result": result,
        "metrics": metrics,
    }
    write(args.output, doc)
    print(json.dumps(metrics, sort_keys=True))
    if args.soak_seconds:
        observe(args, doc)


def observe(args, doc):
    from nautilus_replay import load_trial, replay

    start = time.monotonic()
    completed = 0
    path = args.output.with_suffix(".samples")
    with path.open("x", buffering=1) as stream:
        while True:
            result = replay()
            result["restart"] = restart(result)
            require(result == doc["result"], "trading replay drift during observation")
            elapsed, cpu, callback, gaps = load_trial(args.quotes)
            completed += 1
            seconds = time.monotonic() - start
            row = {
                "utc": datetime.now(UTC).isoformat(),
                "seconds": round(seconds, 3),
                "cycle": completed,
                "result": fingerprint(result),
                "rss_kib": rss_kib(),
                "cpu_ns": cpu,
                "engine_ns": elapsed,
                "peak_rss_kib": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
                "signal_ns": percentiles(callback),
                "callback_interval_ns": percentiles(gaps),
            }
            stream.write(json.dumps(row) + "\n")
            if seconds >= args.soak_seconds:
                break
            time.sleep(min(args.interval, args.soak_seconds - seconds))
    doc["observation"] = {
        "cycles": completed,
        "seconds": round(seconds, 3),
        "samples_sha256": sha256(path),
        "completed_24h": seconds >= 86400,
    }
    write(args.output, doc)


def compare(left, right):
    for doc, mode in [(left, "ci-pr"), (right, "release")]:
        proof = doc["build"]
        recipe = proof["inputs"]
        check_source_receipt(recipe)
        require(
            recipe["mode"] == mode
            and recipe["high_precision"] is True
            and fingerprint(recipe) == proof["build_id"],
            "unexpected build identity",
        )
        validate_trace(proof["compiler"], mode)
        validate_security(doc["elf"], proof)
        expected(doc["result"])
        require(
            doc["result"]["restart"]
            == {k: doc["result"][k] for k in ("positions", "cash")},
            "restart evidence differs",
        )
        require(doc["fixture"] == fixture(), "acceptance scripts changed")
    require(
        left["build"]["sha256"] != right["build"]["sha256"],
        "identical wheels in both modes",
    )
    for k in ("finance", "fertile", "fixture"):
        require(left[k] == right[k], f"source mismatch: {k}")

    def shared(doc):
        return {
            k: v
            for k, v in doc["build"]["inputs"].items()
            if k not in ("settings", "profile", "mode")
        }

    require(shared(left) == shared(right), "different platform, toolchain or locks")
    for k in ("rounds", "quotes_per_round"):
        require(left["metrics"][k] == right["metrics"][k], f"different workload: {k}")
    if left["result"] != right["result"]:
        keys = left["result"].keys() | right["result"].keys()
        raise ValueError(
            "business mismatch: "
            + ", ".join(
                sorted(
                    k for k in keys if left["result"].get(k) != right["result"].get(k)
                )
            )
        )
    return {
        "finance": right["finance"],
        "fertile": right["fertile"],
        "fixture": right["fixture"],
        "result_sha256": fingerprint(right["result"]),
        "exact_match": True,
        "golden_match": True,
        "modes": {
            d["build"]["inputs"]["mode"]: {
                "manifest_sha256": d["wheel_manifest_sha256"],
                "build_id": d["build"]["build_id"],
                "sha256": d["build"]["sha256"],
                "size": d["build"]["size"],
                "elf": d["elf"],
                "metrics": d["metrics"],
            }
            for d in (left, right)
        },
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="action", required=True)
    measure = commands.add_parser("run")
    measure.add_argument("--manifest", type=Path, required=True)
    measure.add_argument("--rounds", type=int, default=7)
    measure.add_argument("--quotes", type=int, default=20000)
    measure.add_argument("--soak-seconds", type=int, default=0)
    measure.add_argument("--interval", type=int, default=30)
    diff = commands.add_parser("compare")
    diff.add_argument("ci_pr", type=Path)
    diff.add_argument("release", type=Path)
    for child in (measure, diff):
        child.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if args.action == "run":
        require(
            args.quotes >= 2
            and args.rounds >= 1
            and args.interval > 0
            and args.soak_seconds >= 0,
            "invalid sample size or duration",
        )
        run(args)
    else:
        summary = compare(
            json.loads(args.ci_pr.read_bytes()), json.loads(args.release.read_bytes())
        )
        write(args.output, summary)
        print("PASS exact business result", summary["result_sha256"])


if __name__ == "__main__":
    main()
