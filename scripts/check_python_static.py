"""Fail on formatter or type errors outside the established Python baseline."""

import argparse
from collections import Counter
from hashlib import sha256
import json
from pathlib import Path
import subprocess
import sys


ROOT = Path(__file__).resolve().parents[1]
BASELINE = ROOT / "scripts/python-static-baseline.json"


def run_checker(*command):
    result = subprocess.run(command, cwd=ROOT, capture_output=True, text=True)
    if result.returncode not in (0, 1) or result.stderr:
        raise RuntimeError(
            f"{' '.join(command)} failed:\n{result.stdout}{result.stderr}"
        )
    return result


def format_findings():
    result = run_checker(
        "ruff", "format", "--check", "--quiet", "--no-cache", "--color", "never"
    )
    paths = {}
    for line in result.stdout.splitlines():
        prefix = "Would reformat: "
        if not line.startswith(prefix):
            raise ValueError(f"Unexpected Ruff output: {line}")
        path = (ROOT / line.removeprefix(prefix)).resolve()
        name = path.relative_to(ROOT).as_posix()
        paths[name] = sha256(path.read_bytes()).hexdigest()
    if bool(paths) != bool(result.returncode):
        raise ValueError("Ruff output does not match its exit status")
    return paths


def type_findings(interpreter):
    result = run_checker("pyright", "--outputjson", "--pythonpath", interpreter)
    report = json.loads(result.stdout)
    if bool(report["summary"]["errorCount"]) != bool(result.returncode):
        raise ValueError("Pyright output does not match its exit status")

    source_lines = {}
    findings = []
    for item in report["generalDiagnostics"]:
        path = Path(item["file"])
        name = path.relative_to(ROOT).as_posix()
        if path not in source_lines:
            source_lines[path] = path.read_text(encoding="utf-8").splitlines()
        span = item["range"]
        start = span["start"]["line"]
        end = span["end"]["line"]
        rule = item.get("rule", item["severity"])
        fingerprint = json.dumps(
            [
                item["severity"],
                rule,
                item["message"],
                source_lines[path][start : end + 1],
            ],
            ensure_ascii=False,
        )
        digest = sha256(fingerprint.encode()).hexdigest()[:24]
        detail = f"{name}:{start + 1}: {rule}: {item['message']}"
        findings.append((name, digest, detail))
    return report["summary"]["filesAnalyzed"], findings


def main():
    arg_parser = argparse.ArgumentParser(description=__doc__)
    arg_parser.add_argument("check", choices=("format", "types"))
    arg_parser.add_argument("--pythonpath", default=sys.executable)
    arg_parser.add_argument("--prune-baseline", action="store_true")
    args = arg_parser.parse_args()

    baseline = json.loads(BASELINE.read_text(encoding="utf-8"))
    if args.check == "format":
        findings = format_findings()
        new = [
            name
            for name, digest in findings.items()
            if baseline["format"].get(name) != digest
        ]
        print(
            f"Ruff format: {len(findings) - len(new)} unchanged baseline files, {len(new)} files need formatting"
        )
        for name in new:
            print(f"Would reformat: {name}", file=sys.stderr)
        if args.prune_baseline and not new:
            baseline["format"] = dict(sorted(findings.items()))
            BASELINE.write_text(json.dumps(baseline, indent=2) + "\n", encoding="utf-8")
        return bool(new)

    files, findings = type_findings(args.pythonpath)
    remaining = Counter(
        (name, digest)
        for name, entries in baseline["types"].items()
        for digest in entries
    )
    new = []
    found = {}
    for name, digest, detail in findings:
        key = (name, digest)
        if remaining[key]:
            remaining[key] -= 1
            found.setdefault(name, []).append(digest)
        else:
            new.append(detail)
    print(
        f"Pyright: {files} files, {len(findings) - len(new)} baseline findings, {len(new)} new findings"
    )
    for detail in new:
        print(detail, file=sys.stderr)
    if args.prune_baseline and not new:
        baseline["types"] = {
            name: sorted(digests) for name, digests in sorted(found.items())
        }
        BASELINE.write_text(json.dumps(baseline, indent=2) + "\n", encoding="utf-8")
    return bool(new)


if __name__ == "__main__":
    raise SystemExit(main())
