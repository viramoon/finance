"""Read public release metadata and Git objects without checking out or running candidates."""

import argparse
from datetime import UTC, datetime
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
from tempfile import TemporaryDirectory
import tomllib
from urllib.request import Request, urlopen

from nautilus_inputs import ROOT, SOURCE, require

REPO = "nautechsystems/nautilus_trader"
URL = f"https://github.com/{REPO}"
STABLE = re.compile(r"v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)")
PREVIEW = re.compile(r"v[0-9]+\.[0-9]+\.[0-9]+(?:-?(?:rc|alpha|beta)\.?[0-9]+)")


def git(repo: Path, *args: str) -> str:
    return subprocess.check_output(
        ["git", "-C", str(repo), *args], text=True, timeout=240
    ).strip()


def releases(path: str):
    headers = {
        "Accept": "application/vnd.github+json",
        "User-Agent": "fertile-upstream-review",
    }
    if os.getenv("GH_TOKEN"):
        headers["Authorization"] = f"Bearer {os.environ['GH_TOKEN']}"
    with urlopen(
        Request(f"https://api.github.com/repos/{REPO}/releases{path}", headers=headers),
        timeout=30,
    ) as response:
        return json.load(response)


def select(latest, recent):
    require(
        not latest["draft"]
        and not latest["prerelease"]
        and STABLE.fullmatch(latest["tag_name"]) is not None,
        "invalid latest stable release",
    )
    preview = next(
        (
            r
            for r in recent
            if not r["draft"] and r["prerelease"] and PREVIEW.fullmatch(r["tag_name"])
        ),
        None,
    )
    return latest, preview


def resolve(tags: set[str]) -> dict:
    require(
        all(STABLE.fullmatch(t) or PREVIEW.fullmatch(t) for t in tags),
        "unsupported tag",
    )
    refs = {}
    for line in git(
        ROOT,
        "ls-remote",
        "--tags",
        URL + ".git",
        *(f"refs/tags/{tag}{suffix}" for tag in tags for suffix in ("", "^{}")),
    ).splitlines():
        commit, ref = line.split()
        require(re.fullmatch("[0-9a-f]{40}", commit) is not None, "invalid ref")
        refs[ref.removeprefix("refs/tags/")] = commit
    return {tag: refs.get(tag + "^{}", refs[tag]) for tag in tags}


def snapshot(repo: Path, commit: str) -> dict:
    names = set(git(repo, "ls-tree", "-r", "--name-only", commit).splitlines())

    def read(name):
        return subprocess.check_output(["git", "-C", repo, "show", f"{commit}:{name}"])

    def load(name):
        return tomllib.loads(read(name).decode()) if name in names else {}

    base = "" if "pyproject.toml" in names else "python/"
    py = load(base + "pyproject.toml")
    project = py.get("project", {})
    license_value = project.get("license")
    if isinstance(license_value, dict):
        license_value = license_value.get("text")
    cargo = load("Cargo.toml")
    files = (
        "Cargo.lock",
        "Cargo.toml",
        ".cargo/config.toml",
        "rust-toolchain.toml",
        "build.py",
        "LICENSE",
        base + "pyproject.toml",
        base + "uv.lock",
    )
    return {
        "commit": commit,
        "name": project.get("name"),
        "version": project.get("version"),
        "python": project.get("requires-python"),
        "license": license_value,
        "python_root": base or ".",
        "build": py.get("build-system"),
        "dependencies": project.get("dependencies"),
        "rust": load("rust-toolchain.toml").get("toolchain", {}).get("channel"),
        "profiles": {
            k: cargo.get("profile", {}).get(k)
            for k in ("release", "ci-pr-wheel", "dev")
        },
        "sha256": {
            name: hashlib.sha256(read(name)).hexdigest()
            for name in files
            if name in names
        },
    }


def changes(repo: Path, pinned: dict, candidate: dict) -> dict:
    changed = [
        key for key in pinned if key != "sha256" and pinned[key] != candidate[key]
    ]
    a, b = pinned["sha256"], candidate["sha256"]
    files = sorted(k for k in a.keys() | b.keys() if a.get(k) != b.get(k))
    diff = git(
        repo,
        "diff",
        "--no-renames",
        "--name-only",
        pinned["commit"],
        candidate["commit"],
    )
    return {
        "fields": changed,
        "build_files": files,
        "changed_paths": len(diff.splitlines()),
    }


def report() -> dict:
    config = dict(
        line.split("=", 1)
        for line in (ROOT / "toolchain.env").read_text().splitlines()
        if line and not line.startswith("#")
    )
    tag, commit = config["NAUTILUS_TAG"], config["NAUTILUS_COMMIT"]
    require(
        git(
            ROOT,
            "config",
            "-f",
            ".gitmodules",
            "--get",
            "submodule.vendor/nautilus_trader.url",
        )
        == URL + ".git",
        "unexpected upstream URL",
    )
    require(
        git(ROOT, "rev-parse", "HEAD:vendor/nautilus_trader")
        == commit
        == git(SOURCE, "rev-parse", "HEAD"),
        "gitlink does not match pin",
    )
    latest, preview = select(releases("/latest"), releases("?per_page=30"))
    targets = {"stable": latest}
    if preview:
        targets["preview"] = preview
    commits = resolve({tag, *(r["tag_name"] for r in targets.values())})
    require(commits[tag] == commit, "locked tag was moved upstream")
    with TemporaryDirectory() as temp:
        # Use locally available objects read-only. Missing releases go to an
        # ephemeral bare repo. Never touch vendor refs, the index or worktree.
        repo = Path(temp)
        git(repo, "init", "--bare", "--quiet")
        objects = git(
            SOURCE, "rev-parse", "--path-format=absolute", "--git-path", "objects"
        )
        (repo / "objects/info/alternates").write_text(objects + "\n")
        for sha in sorted(set(commits.values())):
            if subprocess.run(
                ["git", "-C", repo, "cat-file", "-e", f"{sha}^{{commit}}"],
                stderr=subprocess.DEVNULL,
            ).returncode:
                git(
                    repo,
                    "fetch",
                    "--quiet",
                    "--no-tags",
                    "--depth=1",
                    URL + ".git",
                    sha,
                )
        pinned = snapshot(repo, commit)
        require("v" + str(pinned["version"]) == tag, "package/tag mismatch")
        result = {
            "checked_at": datetime.now(UTC).isoformat(),
            "auto_upgrade": False,
            "pinned": {"tag": tag, **pinned},
            "patches": json.loads((ROOT / "patches/nautilus.json").read_bytes()),
        }
        for kind, release in targets.items():
            name = release["tag_name"]
            target = snapshot(repo, commits[name])
            result[kind] = {
                "tag": name,
                "published_at": release["published_at"],
                "url": f"{URL}/releases/tag/{name}",
                "compare": f"{URL}/compare/{commit}...{target['commit']}",
                "diff": changes(repo, pinned, target),
                **target,
            }
        return result


def markdown(value: dict) -> str:
    pin = value["pinned"]
    current = pin["commit"] == value["stable"]["commit"]
    lines = [
        "# NautilusTrader 上游评估",
        "",
        f"核查时间 {value['checked_at']}。本报告仅供评审，不写入版本或依赖。",
        "",
        "当前锁定提交与上游最新非预发布版相同。"
        if current
        else "**发现不同的稳定版，请单独评估升级。当前锁定保持不变。**",
        "",
        f"锁定 `{pin['tag']}`，`{pin['commit']}`，补丁修订 {value['patches']['revision']}。",
    ]
    for key, title in (
        ("stable", "GitHub Latest（非预发布）"),
        ("preview", "预发布观察（禁止提升）"),
    ):
        if key not in value:
            continue
        item = value[key]
        diff = item["diff"]
        backend = (item["build"] or {}).get("build-backend")
        lines.extend(
            [
                "",
                "## " + title,
                "",
                f"[{item['tag']}]({item['url']})，`{item['commit']}`。",
                f"Python `{item['python']}`，Rust `{item['rust']}`，构建后端 `{backend}`，许可 `{item['license']}`。",
                f"[对比]({item['compare']}) 共有 {diff['changed_paths']} 个路径变化（不折叠重命名）。",
                "元数据变动包括 " + (", ".join(diff["fields"]) or "无") + "。",
                "构建文件变动包括 " + (", ".join(diff["build_files"]) or "无") + "。",
            ]
        )
    lines.extend(
        [
            "",
            "## 评审要求",
            "",
            "1. 检查发布说明、公告、依赖锁与许可。核对受影响模块及补丁的移除条件。",
            "2. 在隔离分支重新生成派生文件，验证 Python API、目录读写、协议、恢复与历史重放。",
            "3. 比较两种高精度源码构建、固定预期、资源与长稳。逐仓 CI 通过后才可提升相同摘要的产物。",
            "4. 保留旧指针、工具链、签名制品与恢复点。任何不兼容先恢复隔离快照并对账。",
            "",
        ]
    )
    return "\n".join(lines)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    result = report()
    args.output.mkdir(parents=True, exist_ok=True)
    (args.output / "upstream.json").write_text(
        json.dumps(result, indent=2, ensure_ascii=False) + "\n"
    )
    text = markdown(result)
    (args.output / "upstream.md").write_text(text)
    print(text)


if __name__ == "__main__":
    main()
