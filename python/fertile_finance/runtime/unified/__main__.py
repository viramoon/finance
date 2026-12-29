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
    sim = commands.add_parser("simulate-neural")
    sim.add_argument("key")
    sim.add_argument("--confirm-local-simulation", action="store_true", required=True)
    for op in ("export-round", "export-curve"):
        out = commands.add_parser(op)
        out.add_argument("id")
        out.add_argument("number", type=int)
        if op == "export-curve":
            out.add_argument("trial", type=int)
    for op in ("receive-round", "receive-curve", "bind", "extend"):
        commands.add_parser(op).add_argument("--approved-sha256", required=True)
    cli = parser.parse_args()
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
    main()
