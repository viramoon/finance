"""Bounded private pipe to the host-installed IB SDK. No database or broker writes."""

from dataclasses import asdict
from decimal import localcontext
import logging
import os
from pathlib import Path
import subprocess
import sys

if __name__ == "__main__" and not __package__:
    # Isolated Python (-I) ignores PYTHONPATH and the script directory.
    sys.path.insert(0, str(Path(__file__).resolve().parents[3]))

from fertile_finance.domain.accounting import Invalid, ensure, token
from fertile_finance.runtime.accounts import ibkr, inputs
from fertile_finance.runtime.accounts.errors import category


def run(python, plan, *, check=False):
    # Resolve the SDK on each request so a later installation needs no restart.
    ensure(Path(python).is_absolute() and Path(python).is_file(), "sdk_version")
    account, _ = ibkr.identity(plan)
    request = dict(plan=asdict(plan), account=account, check=check)
    try:
        proc = subprocess.run(
            [python, "-I", "-B", str(Path(__file__).resolve())],
            input=inputs.encode(request).encode(),
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            timeout=20,
            env={
                key: os.environ[key]
                for key in (
                    "PATH",
                    "LD_LIBRARY_PATH",
                    "FERTILE_ROOT",
                    "FERTILE_DATA_ROOT",
                )
                if key in os.environ
            },
        )
    except subprocess.TimeoutExpired:
        raise Invalid("gateway_timeout") from None
    ensure(proc.returncode in (0, 2) and proc.stdout, "sdk_version")
    data = inputs.unpack(proc.stdout)
    if "failure" in data:
        raise Invalid(data["failure"])
    ensure(proc.returncode == 0, "sdk_version")
    if check:
        ensure(data == {"checked": True}, "sdk_version")
        return
    ensure(data["subject"] == token("ibkr", account), "account_mismatch")
    return inputs.Snapshot(
        data["subject"],
        inputs.from_balance(data["balance"]),
        [inputs.from_fill(x) for x in data["fills"]],
        [inputs.from_movement(x) for x in data["moves"]],
        set(data["warnings"]),
        cash_coverage=[tuple(pair) for pair in data["cash_coverage"]],
    )


def main(argv):
    logging.disable(logging.CRITICAL)
    try:
        ensure(
            argv in ([], ["--onboard"], ["--equity-contracts"]), "invalid_configuration"
        )
        limit = 4096 if argv else inputs.MAX_FILE
        raw = sys.stdin.buffer.read(limit + 1)
        ensure(0 < len(raw) <= limit, "invalid_size")
        request = inputs.unpack(raw)
        if argv == ["--equity-contracts"]:
            ensure(
                set(request) == {"mode", "account", "symbols"}, "invalid_configuration"
            )
            result = ibkr.equity_contracts(
                request["mode"], request["account"], request["symbols"]
            )
        elif argv:
            ensure(set(request) == {"mode", "account"}, "invalid_configuration")
            result = asdict(ibkr.onboarding(request["mode"], request["account"]))
        else:
            plan = inputs.Account(**request["plan"])
            if request["check"]:
                ibkr._native()
                result = {"checked": True}
            else:
                with localcontext() as ctx:
                    ctx.prec = 80
                    batch = ibkr.read(plan, None, account=request["account"])
                result = asdict(batch)
                result["warnings"] = sorted(batch.warnings)
        output = inputs.encode(result)
    except Exception as exc:
        sys.stdout.write(inputs.encode({"failure": category(exc)}))
        return 2
    sys.stdout.write(output)
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
