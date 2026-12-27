"""Inputs which may affect upstream wheel bytes. Keep separate from acceptance policy."""

import hashlib
import json
import os
import platform
from pathlib import Path
import subprocess
import sysconfig
import tomllib

ROOT = Path(__file__).resolve().parents[1]
SOURCE_PATH = "vendor/nautilus_trader"
SOURCE = ROOT / SOURCE_PATH
SOURCE_URL = "https://github.com/viramoon/nautilus_trader.git"
LOCKS = (
    ".gitmodules",
    "toolchain.env",
    "uv.lock",
    "pyproject.toml",
    "rust-toolchain.toml",
    "scripts/build.sh",
    "scripts/native-build.sh",
    "scripts/nautilus_inputs.py",
    "vendor/nautilus_trader/Cargo.lock",
    "vendor/nautilus_trader/Cargo.toml",
    "vendor/nautilus_trader/rust-toolchain.toml",
    "vendor/nautilus_trader/uv.lock",
    "vendor/nautilus_trader/pyproject.toml",
    "vendor/nautilus_trader/build.py",
    "vendor/nautilus_trader/.cargo/config.toml",
    "patches/nautilus.json",
)


def sha256(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def fingerprint(value: dict) -> str:
    return hashlib.sha256(
        json.dumps(value, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()


def require(valid: bool, message: str) -> None:
    if not valid:
        raise ValueError(message)


def command(*args: str) -> str:
    return subprocess.check_output(args, text=True, cwd=ROOT).strip()


def check_source(commit: str) -> dict:
    # Release builds can reuse a checkout with no origin. Check the declared
    # public source and the actual Git objects, independent of local remotes.
    for key, value in (("path", SOURCE_PATH), ("url", SOURCE_URL)):
        field = f"submodule.{SOURCE_PATH}.{key}"
        values = subprocess.check_output(
            ["git", "config", "-f", ".gitmodules", "-z", "--get-all", field],
            cwd=ROOT,
            text=True,
        )
        require(values == value + "\0", f"unexpected Nautilus submodule {key}")
    require(
        command("git", "rev-parse", "HEAD:" + SOURCE_PATH)
        == commit
        == command("git", "-C", str(SOURCE), "rev-parse", "HEAD"),
        "gitlink or source checkout does not match pin",
    )
    patches = json.loads((ROOT / "patches/nautilus.json").read_text())
    # A new series needs a reviewed build recipe, public source and tests.
    require(
        patches == {"base": commit, "revision": 0, "patches": []},
        "unreviewed patch series or upstream pin",
    )
    return patches


def check_env(env) -> None:
    require(env["BUILD_MODE"] in ("release", "ci-pr"), "unexpected profile")
    require(env["HIGH_PRECISION"] == "true", "HIGH_PRECISION must be true")
    require(env["PARALLEL_BUILD"] == "false", "unexpected parallel settings")
    forbidden = {
        "CC",
        "CXX",
        "CPPFLAGS",
        "CFLAGS",
        "CXXFLAGS",
        "LDFLAGS",
        "LDSHARED",
        "RUSTFLAGS",
        "RUSTC",
        "RUSTC_WRAPPER",
        "RUSTC_WORKSPACE_WRAPPER",
        "CARGO_ENCODED_RUSTFLAGS",
        "CARGO_BUILD_TARGET",
        "PROFILE_MODE",
        "ANNOTATION_MODE",
        "DRY_RUN",
        "PYO3_ONLY",
        "COPY_TO_SOURCE",
        "SKIP_RUST_DYLIB_COPY",
        "FORCE_STRIP",
        "PYTHONHOME",
        "PYO3_CONFIG_FILE",
        "CARGO_BUILD_RUSTFLAGS",
        "CARGO_BUILD_RUSTC",
        "CARGO_BUILD_RUSTC_WRAPPER",
        "CARGO_BUILD_RUSTC_WORKSPACE_WRAPPER",
        "CARGO_BUILD_DEP_INFO_BASEDIR",
    }
    for key in env:
        if key in forbidden or key.startswith(
            ("CARGO_PROFILE_", "CARGO_TARGET_X86_64_", "PYO3_CROSS")
        ):
            require(not env[key], f"unexpected build override: {key}")
    require(
        platform.system() == "Linux" and platform.machine() == "x86_64",
        "only Linux x86_64 wheels have a validated recipe",
    )


def inputs() -> dict:
    check_env(os.environ)
    commit = os.environ["NAUTILUS_COMMIT"]
    patches = check_source(commit)
    mode = os.environ["BUILD_MODE"]
    version = tomllib.loads((SOURCE / "pyproject.toml").read_text())["project"][
        "version"
    ]
    profiles = tomllib.loads((SOURCE / "Cargo.toml").read_text())["profile"]
    profile = "release" if mode == "release" else "ci-pr-wheel"
    settings = {
        **profiles.get(profiles[profile].get("inherits"), {}),
        **profiles[profile],
    }
    system = platform.freedesktop_os_release()
    return {
        "schema": 1,
        "source": commit,
        "source_url": SOURCE_URL,
        "version": version,
        "patch_revision": patches["revision"],
        "mode": mode,
        "high_precision": True,
        "parallel_build": False,
        "profile": profile,
        "settings": settings,
        "target": {
            "os": platform.system(),
            "arch": platform.machine(),
            "distribution": system["ID"],
            "release": system["VERSION_ID"],
            "libc": os.confstr("CS_GNU_LIBC_VERSION"),
            "python": platform.python_version(),
            "abi": sysconfig.get_config_var("SOABI"),
        },
        "toolchain": {
            "rust": command("rustc", "-Vv"),
            "cargo": command("cargo", "-V"),
            "uv": command("uv", "--version").split()[1],
            "clang": command("clang", "--version").splitlines()[0],
            "lld": command("ld.lld", "--version").splitlines()[0],
            "ld": command("ld", "--version").splitlines()[0],
            "native_packages": command(
                "dpkg-query", "-W", "libc6", "libc6-dev", "libssl-dev", "zlib1g-dev"
            ).splitlines(),
            "python_flags": {
                k: sysconfig.get_config_var(k)
                for k in ("CFLAGS", "CCSHARED", "LDFLAGS", "EXT_SUFFIX")
            },
        },
        "sha256": {key: sha256(ROOT / key) for key in LOCKS},
    }
