"""Standalone historical procurement CLI. No implicit access from any read path."""

import argparse
from pathlib import Path
import sys
from time import time_ns

from ..core.research_plan import encode
from ..data_layer.databento_history import Historical
from ..data_layer.paid_coverage import plan
from ..data_layer.paid_history import (
    Inputs,
    download,
    initialize,
    quote,
    reconcile,
    status,
)


def _run(args, provider: Historical):
    match args.command:
        case "init":
            return initialize(args.ledger)
        case "plan":
            return plan(args.coverage, time_ns())
        case "status":
            return status(args.ledger)
        case "reconcile":
            return reconcile(args.ledger, args.receipt)
    inputs = Inputs(args.ledger, args.coverage, args.grant, args.credential)
    if args.command == "quote":
        return quote(inputs, args.gap_id, provider=provider)
    if args.command == "download":
        return download(inputs, args.quote_id, args.approval, provider=provider)
    raise ValueError("unknown historical operation")


def main(argv=None, *, provider: Historical | None = None) -> int:
    parser = argparse.ArgumentParser(prog="finance-paid-history")
    commands = parser.add_subparsers(dest="command", required=True)
    for name in ("init", "plan", "status", "quote", "download", "reconcile"):
        cmd = commands.add_parser(name, allow_abbrev=False)
        if name != "plan":
            cmd.add_argument("--ledger", type=Path, required=True)
        if name in ("plan", "quote", "download"):
            cmd.add_argument("--coverage", type=Path, required=True)
        if name in ("quote", "download"):
            cmd.add_argument("--grant", type=Path, required=True)
            cmd.add_argument("--credential", type=Path, required=True)
        if name == "quote":
            cmd.add_argument("--gap-id", required=True)
        if name == "download":
            cmd.add_argument("--quote-id", required=True)
            cmd.add_argument("--approval", type=Path, required=True)
        if name == "reconcile":
            cmd.add_argument("--receipt", type=Path, required=True)
    args = parser.parse_args(argv)
    try:
        result = _run(args, provider if provider is not None else Historical())
    except Exception:
        # Never echo HTTP, configuration, local path, account or credential data.
        print(
            "Historical operation stopped. Check local evidence and ledger status before proceeding.",
            file=sys.stderr,
        )
        return 2
    print(encode(result).decode("ascii"))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
