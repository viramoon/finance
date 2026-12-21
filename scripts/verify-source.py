"""Check the live Cython and Rust modules, the local wheel and its installed bytes."""

import hashlib
from importlib import metadata
import json
from pathlib import Path
import sys
import tomllib
from urllib.parse import unquote, urlsplit

from nautilus_trader.core import nautilus_pyo3
import nautilus_trader.model.objects as objects


def require(valid: bool, message: str) -> None:
    if not valid:
        raise RuntimeError(message)


def verify(proof_path: Path | None) -> None:
    distribution = metadata.distribution("nautilus_trader")
    upstream = (
        Path(__file__).resolve().parents[1] / "vendor/nautilus_trader/pyproject.toml"
    )
    version = tomllib.loads(upstream.read_text())["project"]["version"]
    require(
        distribution.version == version == nautilus_pyo3.NAUTILUS_VERSION,
        "unexpected Nautilus version",
    )
    direct = json.loads(distribution.read_text("direct_url.json") or "{}")
    uri = urlsplit(direct["url"])
    require(
        uri.scheme == "file" and not uri.netloc and uri.path.endswith(".whl"),
        "expected a local source wheel",
    )
    prefix = Path(sys.prefix).resolve()
    for module in (nautilus_pyo3, objects):
        path = Path(str(module.__file__)).resolve()
        require(
            path.suffix == ".so" and path.is_relative_to(prefix),
            "external native module",
        )
        print(f"NATIVE_EXTENSION={path}")
    require(
        bool(nautilus_pyo3.HIGH_PRECISION)
        and objects.HIGH_PRECISION
        and objects.FIXED_PRECISION == nautilus_pyo3.FIXED_PRECISION == 16
        and objects.FIXED_PRECISION_BYTES == nautilus_pyo3.PRECISION_BYTES == 16,
        "both PyO3 and Cython must use 128-bit high precision",
    )
    if proof_path is not None:
        proof = json.loads(proof_path.read_bytes())
        require(
            proof["inputs"]["high_precision"] is True
            and proof["inputs"]["version"] == version
            and Path(unquote(uri.path)).name == proof["wheel"],
            "wrong installed wheel",
        )
        recorded = direct.get("archive_info", {}).get("hashes", {}).get("sha256")
        require(
            not recorded or recorded == proof["sha256"], "direct_url digest mismatch"
        )
        base = Path(str(distribution.locate_file(""))).resolve()
        native = {
            str(p.relative_to(base)): p
            for p in (base / "nautilus_trader").rglob("*.so")
        }
        require(
            bool(native) and native.keys() == proof["extensions"].keys(),
            "missing or stale extensions",
        )
        for name, path in native.items():
            require(
                not path.is_symlink() and path.resolve().is_relative_to(prefix),
                "unsafe native module",
            )
            with path.open("rb") as stream:
                require(
                    hashlib.file_digest(stream, "sha256").hexdigest()
                    == proof["extensions"][name],
                    f"installed extension digest mismatch: {name}",
                )
        print(f"VERIFIED_EXTENSIONS={len(native)}")
    print(f"SOURCE_WHEEL={direct['url']}")
    print(f"NAUTILUS_VERSION={version}")
    print("HIGH_PRECISION=true")


if __name__ == "__main__":
    verify(Path(sys.argv[1]) if len(sys.argv) > 1 else None)
