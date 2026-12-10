from argparse import ArgumentParser
from pathlib import Path
from shutil import copy2, copyfile, copytree, ignore_patterns


EXAMPLE = Path("vendor/nautilus_trader/examples/backtest/example_01_load_bars_from_custom_csv")


def prepare_sample_fixture(source_root: Path, fixture_root: Path) -> Path:
    source = source_root / EXAMPLE
    target = fixture_root / EXAMPLE
    target.mkdir(parents=True, exist_ok=True)
    for name in ("run_example.py", "strategy.py"):
        copyfile(source / name, target / name)
    csv = target / "6EH4.XCME_1min_bars.csv"
    csv.write_text(
        "timestamp_utc;open;high;low;close;volume;pricetype\n"
        + "".join(
            f"2024-01-01 23:{minute:02}:00;1.1;1.2;1.0;1.1;10;Last\n"
            for minute in range(1, 10)
        ),
        encoding="utf-8",
    )
    return csv


def prepare_ci_sample_repo(source_root: Path, fixture_root: Path) -> None:
    for name in ("python", "config", "sql"):
        copytree(source_root / name, fixture_root / name, ignore=ignore_patterns("__pycache__", "*.pyc"))
    scripts = fixture_root / "scripts"
    scripts.mkdir()
    for name in ("smoke.sh", "verify-source.py", "backtest-sample.sh", "test-job-recovery.py", "finance-backtest-worker"):
        copy2(source_root / "scripts" / name, scripts / name)
    prepare_sample_fixture(source_root, fixture_root)
    metadata = "vendor/nautilus_trader/pyproject.toml"
    copyfile(source_root / metadata, fixture_root / metadata)


if __name__ == "__main__":
    parser = ArgumentParser(description="Prepare an isolated CI repo with synthetic sample bars")
    parser.add_argument("fixture_root", type=Path)
    options = parser.parse_args()
    prepare_ci_sample_repo(Path(__file__).resolve().parents[1], options.fixture_root)
