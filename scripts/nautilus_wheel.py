"""Seal or verify a wheel against local build inputs and explicit external trust."""

from datetime import UTC, datetime
from email.parser import BytesParser
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import re
import sys
from zipfile import ZipFile

sys.path.insert(0, str(Path(__file__).resolve().parent))
from nautilus_inputs import fingerprint, inputs, require, sha256


def native_hashes(wheel: Path) -> dict[str, str]:
    hashes = {}
    with ZipFile(wheel) as archive:
        names = archive.namelist()
        require(len(set(names)) == len(names), "duplicate wheel member")
        for name in names:
            path = PurePosixPath(name)
            require(
                not path.is_absolute() and ".." not in path.parts, "unsafe wheel name"
            )
            if name.endswith(".so"):
                with archive.open(name) as stream:
                    digest = hashlib.sha256()
                    while block := stream.read(1024 * 1024):
                        digest.update(block)
                    hashes[name] = digest.hexdigest()
    for module in ("core/nautilus_pyo3", "model/objects", "backtest/engine"):
        require(
            any(k.startswith("nautilus_trader/" + module + ".") for k in hashes),
            f"missing extension {module}",
        )
    return hashes


def read_trace(trace: Path) -> dict:
    rust = (trace / "rustc.txt").read_text().splitlines()
    clang = (trace / "clang.txt").read_text().splitlines()
    link = (trace / "link.txt").read_text().splitlines()
    # Exclude absolute paths, timestamps and linker inputs. These are the
    # options actually seen by rustc for PyO3 and clang for model/objects.c.
    return {
        "cargo": (trace / "cargo.txt").read_text().strip(),
        "crate_types": [
            arg for flag, arg in zip(rust, rust[1:]) if flag == "--crate-type"
        ],
        "rustc": [
            arg
            for flag, arg in zip(rust, rust[1:])
            if flag == "-C"
            and not arg.startswith(("extra-filename=", "metadata=", "incremental="))
        ],
        "features": sorted(arg for arg in rust if arg.startswith('feature="')),
        "clang": [
            arg for arg in clang if arg.startswith(("-O", "-f", "-W", "-pipe", "-g"))
        ],
        "link": [arg for arg in link if arg.startswith(("-Wl,", "-shared"))],
    }


def validate_trace(actual: dict, mode: str) -> None:
    cargo = actual["cargo"].split()
    rust = actual["rustc"]
    options = dict(value.split("=", 1) for value in rust if "=" in value)
    release = mode == "release"
    require(
        cargo[:3] == ["cargo", "build", "--lib"]
        and "--locked" in cargo
        and "--no-default-features" in cargo
        and "high-precision" in cargo[cargo.index("--features") + 1].split(",")
        and 'feature="high-precision"' in actual["features"],
        "missing locked high-precision PyO3 build",
    )
    require(options.get("codegen-units") == "1", "unexpected codegen units")
    require(actual["crate_types"] == ["rlib", "cdylib"], "unexpected PyO3 outputs")
    # Rust 1.97.1 omits -C lto for the mixed rlib/cdylib build even though
    # the declared release profile contains lto="fat". Require the trace
    # we measured. A future effective LTO change needs fresh acceptance.
    require(
        not any(v.startswith(("lto", "linker-plugin-lto")) for v in rust),
        "unexpected effective LTO setting for mixed crate types",
    )
    compiler = actual["clang"]
    require(bool(compiler) and "-shared" in actual["link"], "missing Cython trace")
    if release:
        require(
            "--release" in cargo
            and "--profile" not in cargo
            and options.get("opt-level") == "3"
            and options.get("panic") == "abort"
            and options.get("strip") == "symbols"
            and "link-arg=-s" in rust
            and not any("norelro" in arg for arg in rust + actual["link"]),
            "unexpected release Rust profile",
        )
        require(
            [arg for arg in compiler if arg.startswith("-O")][-1:] == ["-O2"]
            and {"-pipe", "-ffunction-sections", "-fdata-sections"} <= set(compiler)
            and {"-Wl,--gc-sections", "-Wl,--as-needed", "-Wl,-z,noexecstack"}
            <= set(actual["link"]),
            "unexpected Cython release profile",
        )
    else:
        require(
            "--release" not in cargo
            and cargo[cargo.index("--profile") + 1] == "ci-pr-wheel"
            and options.get("opt-level", "0") == "0"
            and options.get("panic", "unwind") == "unwind"
            and options.get("strip") == "debuginfo"
            and options.get("debug-assertions") == "off"
            and "link-arg=-fuse-ld=lld" in rust
            and "link-arg=-Wl,-z,norelro" in rust,
            "unexpected CI profile",
        )


def record(directory: Path, trace: Path, key: str, recipe: dict) -> None:
    (wheel,) = directory.glob("*.whl")
    # With --no-build-isolation build.py also drops an editable import hint
    # into the build environment. Never keep a mutable source search path.
    venv = Path(os.environ["UV_PROJECT_ENVIRONMENT"])
    hint = venv / "lib/python3.12/site-packages/nautilus-trader-local.pth"
    if os.path.lexists(hint):
        require(
            not hint.is_symlink()
            and hint.read_text() == f"{directory.parent.resolve()}/source\n",
            "unexpected editable Nautilus path",
        )
        hint.unlink()
    commit = recipe["source"]
    digest = sha256(wheel)
    actual = read_trace(trace)
    validate_trace(actual, recipe["mode"])
    proof = {
        "build_id": key,
        "inputs": recipe,
        "compiler": actual,
        "built_at": datetime.now(UTC).isoformat(),
        "github_run_id": os.environ.get("GITHUB_RUN_ID"),
        "github_repository": os.environ.get("GITHUB_REPOSITORY"),
        "github_sha": os.environ.get("GITHUB_SHA"),
        "wheel": wheel.name,
        "size": wheel.stat().st_size,
        "sha256": digest,
        "extensions": native_hashes(wheel),
    }
    (directory / "source-commit").write_text(f"{commit}\n")
    (directory / "SHA256SUMS").write_text(f"{digest}  {wheel.name}\n")
    (directory / "build.json").write_text(
        json.dumps(proof, indent=2, sort_keys=True) + "\n"
    )


def check_tag(wheel: Path, recipe: dict) -> None:
    # poetry-core selects the first supported packaging tag on this glibc
    # builder. Check the archive metadata as well as the outer filename.
    target = recipe["target"]
    libc = re.fullmatch(r"glibc (2)\.(\d+)", target["libc"])
    require(
        libc is not None
        and target["arch"] == "x86_64"
        and target["abi"] == "cpython-312-x86_64-linux-gnu",
        "unsupported ABI",
    )
    if libc is None:
        raise ValueError("missing glibc")
    tag = f"cp312-cp312-manylinux_{libc[1]}_{libc[2]}_x86_64"
    name = f"nautilus_trader-{recipe['version']}"
    require(wheel.name == f"{name}-{tag}.whl", "wrong wheel version, ABI or target")
    parse = BytesParser().parsebytes
    with ZipFile(wheel) as archive:
        labels = parse(archive.read(f"{name}.dist-info/WHEEL"))
        info = parse(archive.read(f"{name}.dist-info/METADATA"), headersonly=True)
        require(
            labels.get_all("Tag") == [tag]
            and labels["Root-Is-Purelib"] == "false"
            and info["Name"] == "nautilus_trader"
            and info["Version"] == recipe["version"],
            "wheel metadata mismatch",
        )


def verify(directory: Path, key: str, recipe: dict, trusted: str | None) -> Path:
    manifest = directory / "build.json"
    require(
        not directory.is_symlink()
        and all(p.is_file() and not p.is_symlink() for p in directory.iterdir()),
        "wheel directory contains an unsafe member",
    )
    if trusted is not None:
        require(sha256(manifest) == trusted, "external manifest digest mismatch")
    proof = json.loads(manifest.read_bytes())
    require(
        proof["build_id"] == key == fingerprint(proof["inputs"])
        and recipe == proof["inputs"],
        "wheel build inputs changed",
    )
    validate_trace(proof["compiler"], recipe["mode"])
    (wheel,) = directory.glob("*.whl")
    require(
        wheel.name == proof["wheel"]
        and wheel.stat().st_size == proof["size"]
        and sha256(wheel) == proof["sha256"],
        "wheel digest mismatch",
    )
    check_tag(wheel, recipe)
    require(
        (directory / "source-commit").read_text() == recipe["source"] + "\n"
        and (directory / "SHA256SUMS").read_text()
        == f"{proof['sha256']}  {wheel.name}\n",
        "wheel sidecar mismatch",
    )
    return wheel


def main() -> None:
    command, *args = sys.argv[1:]
    recipe = inputs()
    key = fingerprint(recipe)
    if command == "key":
        print(key)
        return
    require(key == args[-1], "build inputs changed during compilation")
    directory = Path(args[0])
    if command == "record":
        record(directory, Path(args[1]), key, recipe)
    elif command == "verify":
        print(
            verify(directory, key, recipe, os.getenv("FINANCE_WHEEL_MANIFEST_SHA256"))
        )
    else:
        raise ValueError("expected key, record or verify")


if __name__ == "__main__":
    main()
