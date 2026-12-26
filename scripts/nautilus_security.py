"""Inventory advisories with pinned audit clients, independently of vendor ignore lists."""

import argparse
from datetime import UTC, datetime
import json
from pathlib import Path
import re
import subprocess
import tomllib

from nautilus_inputs import ROOT, SOURCE, command, require, sha256


def audit(program, path):
    result = subprocess.run(
        program, cwd=ROOT, capture_output=True, check=False, timeout=360
    )
    # A positive audit and a scanner failure are different outcomes. Do not
    # ignore an exit status unless the structured output confirms a finding.
    report = json.loads(result.stdout)
    if isinstance(report["vulnerabilities"], dict):
        # With the pinned JSON client even a missing index can yield valid
        # JSON and the ordinary exit code. Never publish partial coverage.
        require(
            not result.stderr.strip(),
            "incomplete cargo-audit scan, check registry index and advisory database",
        )
        found = len(report["vulnerabilities"]["list"])
        require(
            found == report["vulnerabilities"]["count"]
            and bool(found) is report["vulnerabilities"]["found"],
            "inconsistent Rust audit",
        )
    else:
        fields = ("vulnerabilities", "adverse_statuses")
        require(
            all(report["summary"][key] == len(report[key]) for key in fields)
            and report["summary"]["audited_packages"] > 0,
            "inconsistent Python audit",
        )
        found = sum(len(report[key]) for key in fields)
    require(result.returncode == int(bool(found)), "incomplete or inconsistent audit")
    path.write_bytes(result.stdout)
    return report


def finance_ibapi_source(manifest: Path) -> str:
    """The Finance workspace uses a patched SDK. Nautilus has its own lock."""
    data = tomllib.loads(manifest.read_text(encoding="utf-8"))
    pin = data["workspace"]["dependencies"]["ibapi"]
    url = "https://github.com/viramoon/rust-ibapi.git"
    rev = pin.get("rev", "")
    require(
        pin == {"git": url, "rev": rev, "version": "=3.2.0"}
        and re.fullmatch(r"[0-9a-f]{40}", rev) is not None,
        "unexpected Finance ibapi source or revision",
    )
    return f"git+{url}?rev={rev}#{rev}"


def registry_check(lock, report, *, ibapi_source=None):
    packages = tomllib.loads(lock.read_text(encoding="utf-8"))["package"]
    require(
        len(packages) == report["lockfile"]["dependency-count"]
        and report["database"]["advisory-count"] > 0
        and not report["settings"]["ignore"],
        "incomplete Rust lock coverage",
    )
    registry = set()
    sdk = []
    for package in packages:
        if ibapi_source is not None and package["name"] == "ibapi":
            require(
                package["version"] == "3.2.0" and package.get("source") == ibapi_source,
                "Finance ibapi does not match the reviewed Git pin",
            )
            sdk.append({"name": "ibapi", "version": "3.2.0", "source": ibapi_source})
            continue
        if "source" not in package:
            continue
        require(
            package["source"]
            == "registry+https://github.com/rust-lang/crates.io-index",
            "new source requires separate audit coverage",
        )
        registry.add((package["name"], package["version"]))
    if ibapi_source is not None:
        require(len(sdk) == 1, "expected exactly one Finance ibapi package")
    yanked = [
        (row["package"]["name"], row["package"]["version"])
        for row in report["warnings"].get("yanked", [])
    ]
    require(
        bool(registry) and len(set(yanked)) == len(yanked) and set(yanked) <= registry,
        "invalid registry or yanked versions",
    )
    return {
        "registry_packages": len(registry),
        **({"git_packages": sdk} if sdk else {}),
        "yanked": [
            {"name": name, "version": version} for name, version in sorted(yanked)
        ],
    }


def review(rust, tree, python):
    selected = {tuple(line.split()[:2]) for line in tree.splitlines()}
    require(bool(selected), "empty dependency tree")
    items = []
    for row in rust["vulnerabilities"]["list"]:
        name, version = row["package"]["name"], row["package"]["version"]
        items.append(
            {
                "id": row["advisory"]["id"],
                "package": name,
                "version": version,
                "in_build_tree": (name, "v" + version) in selected,
                "fixes": row["versions"]["patched"],
            }
        )
    return {
        "locked": rust["lockfile"]["dependency-count"],
        "in_build_tree": sum(r["in_build_tree"] for r in items),
        "advisories": items,
        "warnings": {k: len(rows) for k, rows in rust["warnings"].items()},
        "python": [
            {"id": row["id"], "aliases": row["aliases"], **row["dependency"]}
            for row in python["vulnerabilities"]
        ],
        "status": "review_required"
        if items
        or any(rust["warnings"].values())
        or python["vulnerabilities"]
        or python["adverse_statuses"]
        else "no_known_vulnerabilities",
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--database", type=Path, required=True)
    parser.add_argument("--cargo-audit", type=Path, required=True)
    args = parser.parse_args()
    out = args.output.resolve()
    out.mkdir(exist_ok=True, parents=True)
    db = args.database.resolve()
    cargo = [
        str(args.cargo_audit.resolve()),
        "audit",
        "--no-fetch",
        "--db",
        str(db),
        "--color",
        "never",
        "--json",
        "--file",
    ]
    nt = audit([*cargo, str(SOURCE / "Cargo.lock")], out / "nautilus-rustsec.json")
    finance = audit([*cargo, "Cargo.lock"], out / "finance-rustsec.json")
    py = audit(
        ["uv", "audit", "--frozen", "--output-format", "json"], out / "uv-audit.json"
    )
    tree = command(
        "cargo",
        "tree",
        "--locked",
        "--manifest-path",
        str(SOURCE / "Cargo.toml"),
        "-e",
        "normal,build",
        "--prefix",
        "none",
        "-p",
        "nautilus-backtest",
        "-p",
        "nautilus-common",
        "-p",
        "nautilus-core",
        "-p",
        "nautilus-model",
        "-p",
        "nautilus-persistence",
        "-p",
        "nautilus-pyo3",
        "--no-default-features",
        "--features",
        "arrow,cython-compat,extension-module,ffi,high-precision,postgres,python,tracing-bridge",
    )
    (out / "compiled-tree.txt").write_text(tree + "\n")
    summary = review(nt, tree, py)
    summary.update(
        checked_at=datetime.now(UTC).isoformat(),
        database=command("git", "-C", str(db), "rev-parse", "HEAD"),
        cargo_audit=command(str(args.cargo_audit.resolve()), "audit", "--version"),
        uv=command("uv", "--version"),
        finance_vulnerabilities=finance["vulnerabilities"]["count"],
        finance_warnings={k: len(rows) for k, rows in finance["warnings"].items()},
        registry={
            "nautilus": registry_check(SOURCE / "Cargo.lock", nt),
            "finance": registry_check(
                ROOT / "Cargo.lock",
                finance,
                ibapi_source=finance_ibapi_source(ROOT / "Cargo.toml"),
            ),
        },
        locks={
            str(p.relative_to(ROOT)): sha256(p)
            for p in (SOURCE / "Cargo.lock", ROOT / "uv.lock", ROOT / "Cargo.lock")
        },
    )
    if summary["finance_vulnerabilities"] or any(summary["finance_warnings"].values()):
        summary["status"] = "review_required"
    (out / "security.json").write_text(
        json.dumps(summary, indent=2, sort_keys=True) + "\n"
    )
    lines = [
        "# 依赖安全评估",
        "",
        f"核查时间 {summary['checked_at']}。RustSec 数据库提交 `{summary['database']}`。",
        f"本次状态为 `{summary['status']}`。有公告时须逐条判断适用条件、阻断路径与处置责任，禁止据此自动批准发布。",
        "",
        f"上游 Cargo.lock 共 {summary['locked']} 项，命中 {len(summary['advisories'])} 条漏洞公告，"
        f"其中 {summary['in_build_tree']} 条对应当前 Linux Wheel 普通或构建依赖树。依赖树不证明运行时可达。",
        f"其他警告为 {summary['warnings']}。Finance Rust 工作区命中 {summary['finance_vulnerabilities']} 条漏洞公告。",
        "",
        "| RustSec | 包及锁定版本 | 构建树 | 已修复范围 |",
        "|---|---|---|---|",
    ]
    for item in summary["advisories"]:
        lines.append(
            f"| {item['id']} | {item['package']} {item['version']} | "
            f"{'是' if item['in_build_tree'] else '否'} | {', '.join(item['fixes']) or '待确认'} |"
        )
    lines.extend(["", "## 注册表撤回检查", ""])
    for project, check in summary["registry"].items():
        lines.append(
            f"- {project} 锁有 {check['registry_packages']} 个 crates.io 包版本，"
            f"撤回 {len(check['yanked'])} 个。"
        )
        for package in check.get("git_packages", []):
            lines.append(
                f"  - Git 源码 `{package['name']} {package['version']}` 锁定为 "
                f"`{package['source']}`，单独核对来源与提交，不计入 crates.io 撤回统计。"
            )
        for row in check["yanked"]:
            lines.append(f"  - {row['name']} {row['version']}")
    lines.append(f"- Finance Rust 警告为 {summary['finance_warnings']}。")
    lines.extend(["", "## Python 运行依赖", ""])
    for row in summary["python"]:
        lines.append(
            f"- {row['name']} {row['version']} 的 {row['id']}，关联 {', '.join(row['aliases'])}"
        )
    lines.append(
        "相同 CVE 的别名按一项风险处置。未执行券商操作，未读取账户或真实数据。"
    )
    (out / "security.md").write_text("\n".join(lines) + "\n")
    print("\n".join(lines[:7]))


if __name__ == "__main__":
    main()
