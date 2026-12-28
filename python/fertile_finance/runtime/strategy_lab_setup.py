"""Operator-only registration of a reviewed private development panel."""

import argparse
import os
from pathlib import Path
import re
from secrets import token_hex

from ..domain.strategy_lab import evaluate, validate_rows
from ..domain.volume_anchor_panel import build_panel
from .strategy_lab import (
    MAX_PANEL,
    check,
    digest,
    encode,
    load,
    locked,
    projection,
    select,
    store,
)


def register(root, panel, *, allow_signals=False, instrument=None):
    """Pin reviewed bytes, factor versions and eligible strategies in one atomic selection."""
    check(
        set(panel)
        == {
            "id",
            "schema",
            "version",
            "partition",
            "annual_periods",
            "rows",
            "factor_versions",
            "provenance",
        }
    )
    check(
        panel["schema"] == "strategy-panel.v1" and panel["partition"] == "development"
    )
    check(
        re.fullmatch("[a-z0-9][a-z0-9_-]{0,63}", panel["id"])
        and re.fullmatch("[a-zA-Z0-9][a-zA-Z0-9_.-]{0,39}", panel["version"])
    )
    check(isinstance(panel["provenance"], str) and panel["provenance"].strip())
    check(len(encode(panel)) <= MAX_PANEL and type(allow_signals) is bool)
    check(
        instrument is None
        or re.fullmatch(
            r"(?:BTCUSDT|[A-Z][A-Z0-9-]{0,15}\.(?:XNYS|XNAS|ARCX|ARCA|NASDAQ|NYSE))",
            instrument,
        )
    )
    with locked(root):
        book = projection(root)
        versions = {f["id"]: f["version"] for f in book["factors"]}
        supplied = panel["factor_versions"]
        check(
            supplied
            and all(versions.get(k) == v and k in versions for k, v in supplied.items())
        )
        check(all(row["factors"].keys() == supplied.keys() for row in panel["rows"]))
        validate_rows(select(panel["rows"], {"factor_ids": sorted(supplied)}))
        allowed = []
        for strategy in book["strategies"]:
            if set(strategy["factor_ids"]) <= supplied.keys():
                evaluate(
                    select(panel["rows"], strategy),
                    strategy["config"],
                    annual_periods=panel["annual_periods"],
                )
                allowed.append([strategy["id"], strategy["version"]])
        check(allowed)
        key = digest(panel)
        store(root, f"panels/{key}.json", panel)
        store(
            root,
            "binding.json",
            {
                "catalog": digest(book),
                "panel": key,
                "allowed": allowed,
                "local_signals": allow_signals,
                "generation": token_hex(16),
                **({"instrument": instrument} if instrument else {}),
            },
            replace=True,
        )
        return key


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("input", type=Path)
    parser.add_argument("--reviewed-development", action="store_true", required=True)
    parser.add_argument("--local-signals", action="store_true")
    parser.add_argument(
        "--instrument", help="Operator-reviewed underlying of this daily panel"
    )
    parser.add_argument(
        "--volume-anchor",
        action="store_true",
        help="Convert a daily OHLCV panel to the four supported v1 features",
    )
    args = parser.parse_args()
    os.umask(0o077)
    root = Path(os.environ["FERTILE_LAB_ROOT"])
    panel = load(args.input, MAX_PANEL)
    if args.volume_anchor:
        check("factor_versions" not in panel and panel["partition"] == "development")
        panel["rows"] = build_panel(panel["rows"])
        panel["factor_versions"] = dict.fromkeys(panel["rows"][0]["factors"], "1")
    print(
        register(
            root, panel, allow_signals=args.local_signals, instrument=args.instrument
        )
    )


if __name__ == "__main__":
    main()
