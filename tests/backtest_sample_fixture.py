from pathlib import Path
from shutil import copyfile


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
