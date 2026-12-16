"""Run a finite research plan without importing the trading stack."""

import argparse
from dataclasses import asdict
import json
from pathlib import Path
import signal
import sys
from tempfile import TemporaryDirectory
import time

from .core.research_plan import DEVICES
from .runtime.research.journal import Journal, bind, controller_id
from .runtime.research.machine import Colab, Machine, release
from .runtime.research.notebook import abandon, accept, generate
from .runtime.research.publish import Study, authorize, load_plan, prepare
from .runtime.research.storage import Drive, Local


def parser() -> argparse.ArgumentParser:
    cli = argparse.ArgumentParser(description=__doc__)
    actions = cli.add_subparsers(dest="action", required=True)
    for action in (
        "controller",
        "prepare",
        "publish",
        "inspect",
        "run",
        "status",
        "verify",
        "notebook",
        "accept",
        "abandon",
        "release",
    ):
        cmd = actions.add_parser(action)
        cmd.add_argument(
            "--root",
            type=Path,
            required=True,
            help="Private absolute controller directory",
        )
        if action == "controller":
            continue
        if action == "release":
            cmd.add_argument(
                "--confirm-inactive",
                action="store_true",
                help="Independently confirmed no late allocation after ambiguous startup",
            )
            continue
        cmd.add_argument(
            "--grant", type=Path, help="Owner-only approval for real snapshots"
        )
        if action == "prepare":
            cmd.add_argument("--parquet", type=Path)
            cmd.add_argument(
                "--price-basis",
                default="synthetic",
                choices=("synthetic", "unadjusted", "point_in_time_adjusted"),
            )
            cmd.add_argument("--train", type=int, default=60)
            cmd.add_argument("--validation", type=int, default=30)
            cmd.add_argument("--seed", type=int, default=42)
            cmd.add_argument("--lookbacks", nargs="+", type=int, default=[2, 5, 10])
            cmd.add_argument("--cost-bps", default="5")
            cmd.add_argument("--device", choices=DEVICES, default="CPU")
            cmd.add_argument("--torch-version")
            cmd.add_argument("--retries", type=int, default=2)
            cmd.add_argument("--attempt-seconds", type=int, default=600)
            cmd.add_argument(
                "--expires-at",
                type=int,
                default=int(time.time()) + 86400,
                help="UTC Unix seconds",
            )
            continue
        cmd.add_argument(
            "--plan", required=True, help="Trusted SHA-256, never a path or latest"
        )
        cmd.add_argument(
            "--drive-config",
            type=Path,
            required=action == "publish",
            help="Owner-only rclone configuration",
        )
        if action == "run":
            cmd.add_argument(
                "--allow-colab",
                action="store_true",
                help="Explicitly authorize runtime allocation",
            )
            cmd.add_argument("--colab-account", help="Expected dedicated CLI identity")
            cmd.add_argument(
                "--validation-only",
                action="store_true",
                help="Freeze the winner and release without evaluating holdout",
            )
        if action in ("accept", "abandon"):
            cmd.add_argument(
                "--confirm-stopped",
                action="store_true",
                required=True,
                help="Confirm manual runtime has been disconnected and deleted",
            )
        if action == "abandon":
            cmd.add_argument("--attempt", type=int, required=True)
        if action == "accept":
            cmd.add_argument("--result", type=Path, required=True)
    return cli


def execute(args, local: Local):
    action = args.action
    if action == "release":
        release(local, confirm_inactive=args.confirm_inactive)
        return {"pending_release": False}
    if action == "controller":
        return controller_id(local, create=True)
    if local.get("active.json") is not None:
        raise RuntimeError("Pending Colab release; run release with the same --root")
    if action == "prepare":
        study = prepare(
            parquet=args.parquet,
            grant=args.grant,
            price_basis=args.price_basis,
            train=args.train,
            validation=args.validation,
            seed=args.seed,
            lookbacks=tuple(args.lookbacks),
            cost_bps=args.cost_bps,
            device=args.device,
            torch_version=args.torch_version,
            retries=args.retries,
            attempt_seconds=args.attempt_seconds,
            expires_at=args.expires_at,
        )
        study.publish(local)
        return study.plan.key

    remote = args.drive_config
    inputs = Drive(local, remote, "research-in") if remote else local
    outputs = (
        Drive(local, remote, "research-out")
        if remote and action != "publish"
        else local
    )
    plan = load_plan(local if action == "publish" else inputs, args.plan)
    if plan.source != "synthetic" and action in ("notebook", "abandon", "accept"):
        raise PermissionError("Manual actions require a synthetic plan")
    colab = action == "run" and args.allow_colab
    if action == "run" and colab != bool(args.colab_account):
        raise ValueError("Colab requires both --allow-colab and --colab-account")

    identity = (
        controller_id(local)
        if action != "publish" and plan.source != "synthetic"
        else None
    )

    def check():
        authorize(
            plan,
            args.grant,
            inputs=inputs,
            outputs=None if action == "publish" else outputs,
            account=args.colab_account if colab else None,
            controller=identity,
            final_evaluation=(action == "run" and not args.validation_only)
            or action == "verify",
        )

    check()
    for folder in (inputs, outputs):
        if isinstance(folder, Drive):
            folder.check = check
            folder.expires_at = plan.expires_at
    outcome = _dispatch(args, local, inputs, outputs, plan, check, colab)
    check()
    if plan.source != "synthetic":
        if action == "inspect":
            return {
                "checked": plan.key,
                "device": plan.device,
                "max_reserved_seconds": outcome["max_reserved_seconds"],
            }
        if "validation" in outcome:
            return {
                "complete": "out_of_sample" in outcome,
                "plan": plan.key,
                "attempts": outcome["attempts"],
            }
    return outcome


def _dispatch(args, local, inputs, outputs, plan, check, colab):
    action = args.action
    if action == "publish":
        Study.fetch(local, plan).publish(inputs)
        return {"published": plan.key}
    if action == "status":
        journal = Journal(plan, bind(local, outputs, plan, readonly=True), check)
        if journal.replay():
            return journal.summary()
        return {
            "plan": plan.key,
            "complete": False,
            "notebook_pending": journal.pending_manual(),
            "completed": len(journal.records),
            "attempts": journal.attempts,
            "remaining": plan.max_attempts - journal.attempts,
        }

    study = Study.fetch(inputs, plan)
    if action == "inspect":
        return {
            **asdict(plan),
            "plan": plan.key,
            "worker_bytes": len(study.runner),
            "input_bytes": len(study.study) + len(study.holdout),
            "max_reserved_seconds": plan.max_attempts * plan.attempt_seconds,
        }
    if action == "verify":
        journal = Journal(plan, bind(local, outputs, plan, readonly=True), check)
        if not journal.replay(study):
            raise ValueError("Plan has no verified final receipt")
        return {"cpu_verified": plan.key, "trials": len(journal.records)}

    journal = Journal(plan, bind(local, outputs, plan), check)
    if action == "abandon":
        return abandon(journal, args.attempt)
    if action == "notebook":
        return generate(local, journal, study)
    if action == "accept":
        return accept(journal, study, args.result)
    with TemporaryDirectory(dir=local.root) as scratch:
        machine = (
            Colab(Path(scratch), study, local, args.colab_account, check)
            if colab
            else Machine(Path(scratch), study)
        )
        return journal.run(machine, validation_only=args.validation_only)


def _terminate(*_):
    raise KeyboardInterrupt


def main():
    args = parser().parse_args()
    signal.signal(signal.SIGTERM, _terminate)
    try:
        local = Local(args.root)
        with local.locked():
            result = execute(args, local)
        print(result if isinstance(result, str) else json.dumps(result, sort_keys=True))
    except KeyboardInterrupt:
        sys.exit("Interrupted. Check pending release before retrying.")
    except BlockingIOError:
        sys.exit("Controller already in use")
    except (RuntimeError, TimeoutError) as error:
        if getattr(args, "parquet", None) or getattr(args, "grant", None):
            sys.exit(
                "Private research failed. Check release, approval, runtime and remaining budget."
            )
        sys.exit(f"Research failed: {error}")
    except (PermissionError, ValueError):
        sys.exit("Research input, authorization, destination or integrity check failed")
    except Exception as error:
        # Avoid raw inputs, command arguments and credential paths in logs.
        sys.exit(
            f"Research failed ({type(error).__name__}); check inputs and private controller configuration"
        )


if __name__ == "__main__":
    main()
