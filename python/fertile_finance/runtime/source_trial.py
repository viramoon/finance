"""Read one sealed trial from the local cache and write one private report."""

from pathlib import Path
import sys

from ..core.macro_event import nanos
from ..core.research_plan import digest, encode
from ..data_layer.history_storage import private
from ..data_layer.macro_archive import MacroArchive
from ..data_layer.source_trial import report
from .macro import output, _Parser


def main(argv=None):
    cli = _Parser(prog="finance-source-trial", description=__doc__, allow_abbrev=False)
    cli.add_argument("--config", type=Path, required=True)
    cli.add_argument("--series", required=True)
    cli.add_argument("--review", type=Path, required=True)
    cli.add_argument("--output", type=Path, required=True)
    args = cli.parse_args(argv)
    try:
        archive = MacroArchive(args.config)
        storage = archive.settings["storage"]
        roots = [
            archive.cache,
            *(Path(storage[k]) for k in ("primary", "backup") if k in storage),
        ]
        if any(args.output.resolve().is_relative_to(root) for root in roots):
            raise ValueError("use a separate private report directory")
        result = report(archive, args.series, private(args.review))
        encoded = encode(result) + b"\n"

        def authorize():
            archive.source(args.series)
            archive.authorize(nanos(result["expires_ns"]))
            if digest(private(args.review)) != result["review_sha256"]:
                raise ValueError("changed review")

        with output(args.output, authorize=authorize) as stream:
            stream.write(encoded)
    except Exception:
        print(
            "Source trial stopped. Verify the review, permissions and local checkpoint.",
            file=sys.stderr,
        )
        return 2
    print(encode({"status": "evaluated", "report_sha256": digest(encoded)}).decode())
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
