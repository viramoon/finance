"""Export only the public name grammar to downstream clients. No grants or intent."""

import argparse
from hashlib import sha256
import json
from pathlib import Path

SOURCE = (
    Path(__file__).resolve().parent.parent
    / "python/fertile_finance/core/market_policy.json"
)


def export():
    data = SOURCE.read_bytes()
    policy = json.loads(data)
    return {
        "schema": "market-names.v1",
        "policy_sha256": sha256(data).hexdigest(),
        "dated": sorted(policy["futures"]),
        "indices": sorted(policy["indexes"]),
        "legacy_indices": sorted(policy["legacy_indexes"]),
        "series": policy["aliases"],
        "morning": policy["morning"],
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("target", type=Path, nargs="+")
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()
    content = json.dumps(export(), indent=2, sort_keys=True) + "\n"
    for path in args.target:
        if args.check:
            if path.read_text() != content:
                raise SystemExit(f"stale reference grammar: {path}")
        else:
            path.write_text(content)
