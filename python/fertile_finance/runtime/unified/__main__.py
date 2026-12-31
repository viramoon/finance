"""Bounded metadata commands. Local analysis uses the Python API, never eval."""

import argparse
import os
from pathlib import Path
import sys

from .workspace import Workspace
from ..lab_files import encode


def main():
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    commands = parser.add_subparsers(dest="action", required=True)
    commands.add_parser("datasets")
    commands.add_parser("studies")
    commands.add_parser("recoverable")
    for command in ("pending", "study"):
        c = commands.add_parser(command)
        c.add_argument("id")
    commands.add_parser("neural-status").add_argument("key")
    sim = commands.add_parser("simulate-neural")
    sim.add_argument("key")
    sim.add_argument("--confirm-local-simulation", action="store_true", required=True)
    for op in ("export-round", "export-curve"):
        out = commands.add_parser(op)
        out.add_argument("id")
        out.add_argument("number", type=int)
        if op == "export-curve":
            out.add_argument("trial", type=int)
    for op in ("receive-round", "receive-curve", "bind", "extend", "replay-candidate"):
        commands.add_parser(op).add_argument("--approved-sha256", required=True)
    cli = parser.parse_args()
    if cli.action == "replay-candidate":
        from .. import account_strategies

        try:
            value = account_strategies.replay_candidate(
                Workspace(cli.root), cli.approved_sha256
            )
        except Exception as exc:
            sys.stderr.buffer.write(account_strategies.operator_error(cli.action, exc))
            return 2
        sys.stdout.buffer.write(encode(value))
        return 0
    if cli.action == "neural-status":
        try:
            value = Workspace(cli.root).neural_status(cli.key)
        except (OSError, ValueError):
            sys.stderr.buffer.write(
                encode(
                    dict(
                        state="unavailable",
                        next_step="请核对私有工作区和登记时的 plan.key。托管队列请另查 track。",
                    )
                )
            )
            return 2
        sys.stdout.buffer.write(encode(value))
        return 0
    ws = Workspace(cli.root)
    if cli.action == "export-round":
        value = ws.export_round(cli.id, cli.number)
    elif cli.action == "export-curve":
        value = ws.export_curve(cli.id, cli.number, cli.trial)
    elif cli.action == "receive-curve":
        value = ws.receive_curve(cli.approved_sha256)
    elif cli.action in ("bind", "extend"):
        value = ws.apply_binding(cli.action, cli.approved_sha256)
    elif cli.action == "receive-round":
        value = ws.receive_round(cli.approved_sha256)
    elif cli.action == "simulate-neural":
        from .neural import simulate

        value = simulate(
            ws, cli.key, confirm_local_simulation=cli.confirm_local_simulation
        )
    elif cli.action == "datasets":
        value = ws.datasets()
    elif cli.action == "recoverable":
        value = ws.recoverable()
    elif cli.action == "studies":
        value = ws.studies()
    else:
        study = ws.study(cli.id)
        value = study.pending() if cli.action == "pending" else study.snapshot()
    sys.stdout.buffer.write(encode(value))


if __name__ == "__main__":
    sys.exit(main())
