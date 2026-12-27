"""Validate PR metadata and the scope of documentation-only initialization."""

import os
from pathlib import PurePosixPath
import re
import subprocess


def check_pr(head_ref: str, body: str, base: str) -> None:
    if not head_ref:
        raise ValueError("缺少 PR 来源分支")
    if not re.search(r"\bCloses\s+#[1-9][0-9]*\b", body, re.IGNORECASE):
        raise ValueError("PR 描述缺少 Closes #<号>")
    if "测试结果" not in body:
        raise ValueError("PR 描述缺少测试结果")
    if not re.fullmatch(r"issue-[1-9][0-9]*-init", head_ref):
        return

    if not re.fullmatch(r"[0-9a-f]{40}", base):
        raise ValueError("缺少完整的 PR 基准提交")
    parent = subprocess.check_output(["git", "rev-parse", "HEAD^1"], text=True).strip()
    if parent != base:
        raise ValueError("PR 基准与检出提交不符")

    # Treat renames as delete + add so both paths must be permitted.
    raw = subprocess.check_output(
        [
            "git",
            "diff-tree",
            "--no-commit-id",
            "--raw",
            "-z",
            "-r",
            "--no-renames",
            "--ignore-submodules=none",
            base,
            "HEAD",
            "--",
        ]
    )
    fields = raw.split(b"\0")[:-1]
    for meta, name in zip(fields[::2], fields[1::2], strict=True):
        old, new = meta[1:].split()[:2]
        path = PurePosixPath(name.decode())
        if path.suffix not in {".md", ".yaml", ".yml"} or not {old, new} <= {
            b"000000",
            b"100644",
        }:
            raise ValueError(f"初始化范围外文件: {path}")


if __name__ == "__main__":
    check_pr(os.environ["HEAD_REF"], os.environ["PR_BODY"], os.environ["BASE_SHA"])
