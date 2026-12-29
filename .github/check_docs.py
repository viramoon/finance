import os
import re
import subprocess
from pathlib import Path
from urllib.parse import unquote, urlsplit

import yaml

from scripts.check_docs_pr import check_pr

if os.environ["GITHUB_EVENT_NAME"] == "pull_request":
    check_pr(os.environ["HEAD_REF"], os.environ["PR_BODY"], os.environ["BASE_SHA"])
root = Path.cwd()
required = [
    ".agents/skills/README.md",
    ".github/ISSUE_TEMPLATE/config.yml",
    ".github/ISSUE_TEMPLATE/feature.md",
    ".github/ISSUE_TEMPLATE/production-bug.md",
    ".github/pull_request_template.md",
    ".github/tests/test_docs_pr.py",
    ".github/workflows/ci.yml",
    ".github/workflows/full.yml",
    ".github/ci.py",
    ".github/check_docs.py",
    "AGENTS.md",
    "README.md",
    "RUNBOOK.md",
    "adapters/README.md",
    "adapters/mm_api/README.md",
    "catalog/README.md",
    "config/README.md",
    "docs/README.md",
    "docs/adr/ADR-0001-tech-stack.md",
    "docs/adr/ADR-0002-nautilus-dependency.md",
    "docs/adr/TEMPLATE.md",
    "docs/api.md",
    "docs/architecture.md",
    "docs/connectivity.md",
    "docs/integrations/ib.md",
    "docs/nautilus.md",
    "nodes/README.md",
    "python/README.md",
    "scripts/check_docs_pr.py",
    "service.yaml",
    "strategies/README.md",
]
for name in required:
    path = root / name
    assert path.is_file() and path.read_text(encoding="utf-8").strip(), (
        f"缺少或为空: {name}"
    )

tracked = subprocess.check_output(["git", "ls-files", "-z"], text=True).split("\0")
staged = subprocess.check_output(["git", "ls-files", "--stage", "-z"], text=True).split(
    "\0"
)
gitlinks = {row.split("\t", 1)[1] for row in staged if row.startswith("160000 ")}
for name in filter(None, tracked):
    if name in gitlinks:
        continue
    path = root / name
    if path.suffix in {".yaml", ".yml"}:
        yaml.safe_load(path.read_text(encoding="utf-8"))
    if path.suffix == ".md":
        content = path.read_text(encoding="utf-8")
        assert content.strip(), f"空文档: {name}"
        metadata = None
        if content.startswith("---\n"):
            metadata = yaml.safe_load(content.split("---", 2)[1])
        if path.name == "SKILL.md":
            assert content.startswith("---\n") and "\n---\n" in content, (
                f"缺少 Skill 元数据: {name}"
            )
            assert isinstance(metadata, dict) and all(
                isinstance(metadata.get(key), str) and metadata[key].strip()
                for key in ("name", "description")
            ), f"Skill 元数据不完整: {name}"
        for target in re.findall(r"\[[^\]]*\]\(([^)]+)\)", content):
            target = target.strip().strip("<>")
            if urlsplit(target).scheme or target.startswith("#"):
                continue
            relative = unquote(target.split("#", 1)[0])
            if relative:
                destination = (path.parent / relative).resolve()
                assert destination.is_relative_to(root.resolve()), (
                    f"链接越界: {name}: {target}"
                )
                assert destination.exists(), f"链接不存在: {name}: {target}"

print(f"通过：{len(required)} 个必需文件，文档非空、相对链接、YAML 和适用的 PR 规则")
