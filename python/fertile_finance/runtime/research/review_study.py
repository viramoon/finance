"""Local display reviewer. Never dispatch a plan or create an authority grant."""

import argparse
from pathlib import Path
import time

from ...core.research_plan import check_digest, encode
from .study_reviews import (
    DISPOSITIONS,
    approved_result,
    publish_plan_reviews,
    publish_sdk_result,
    revoke_matrix_result,
    revoke_plan_reviews,
)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--research-root", type=Path, required=True)
    parser.add_argument(
        "--plan", type=check_digest, required=True, help="Bare canonical plan digest"
    )
    parser.add_argument(
        "--result",
        type=check_digest,
        required=True,
        help="Bare verified matrix result digest",
    )
    commands = parser.add_subparsers(dest="operation", required=True)
    approve = commands.add_parser("approve-sdk-display")
    approve.add_argument("--workspace", type=Path, required=True)
    approve.add_argument(
        "--verdict",
        required=True,
        choices=("simulation", "inconclusive", "rejected", "candidate_verified"),
    )
    review = commands.add_parser("record-review")
    review.add_argument(
        "--decision",
        nargs=2,
        metavar=("EMITTED_URI", "STATUS"),
        action="append",
        required=True,
        help="A complete independent review with one or more explicit decisions",
    )
    commands.add_parser("withdraw-review")
    commands.add_parser("withdraw-display")
    args = parser.parse_args(argv)
    root = args.research_root
    if (
        not root.is_absolute()
        or ".." in root.parts
        or any(p.is_symlink() for p in (root, *root.parents))
    ):
        parser.error("Expected an absolute local research directory")
    now = time.time_ns() // 1_000_000_000
    try:
        if args.operation == "approve-sdk-display":
            request, result = publish_sdk_result(
                root,
                args.workspace,
                args.plan,
                expected_result_digest=args.result,
                approved_at=now,
                verdict=args.verdict,
            )
        else:
            request, result = approved_result(root, args.plan, args.result)
            if args.operation == "record-review":
                refs = {ref.canonical_uri: ref for ref in result.emitted_refs}
                reviewed = {}
                for uri, status in args.decision:
                    if (
                        uri not in refs
                        or status not in DISPOSITIONS
                        or refs[uri] in reviewed
                    ):
                        raise ValueError("Unknown or duplicate review")
                    reviewed[refs[uri]] = status
                publish_plan_reviews(
                    root, request, result, dispositions=reviewed, reviewed_at=now
                )
            elif args.operation == "withdraw-review":
                revoke_plan_reviews(root, request, result, reviewed_at=now)
            else:
                revoke_matrix_result(root, request, result, reviewed_at=now)
    except (OSError, ValueError, TypeError, KeyError):
        parser.error("No matching verified and displayable study or invalid decision")
    print(
        encode(
            dict(
                operation=args.operation,
                plan_digest=request.key,
                report_sha256=args.result,
                recorded_at=now,
            )
        ).decode("ascii")
    )


if __name__ == "__main__":
    main()
