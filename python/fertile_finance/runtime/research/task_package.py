"""Small content-addressed packages. Production only inspects their envelope."""

from dataclasses import dataclass
from datetime import date
from hashlib import sha256
from io import BytesIO
from pathlib import PurePosixPath
import re
import stat
from zipfile import ZIP_DEFLATED, ZIP_STORED, BadZipFile, ZipFile
from zlib import error as ZlibError

from ...core.historical_types import future_spec
from ...core.read_projection import display_text
from ...data_layer.history_partitions import document, futures_days, sessions
from ...data_layer.option_history.store import root_name
from ...data_layer.research_bars import Need
from ...data_layer.task_demands import market_symbol, reference

EQUITY_DATASETS = {"1m": "EQUS.MINI", "1d": "EQUS.SUMMARY"}
MAX_MANIFEST = 64 * 1024
MAX_PAYLOAD = 8 * 1024 * 1024
MAX_UNPACKED = 32 * 1024 * 1024
HARDWARE = ("CPU", "T4", "L4", "A100", "H100")
REQUIRED = {
    "schema",
    "task_id",
    "payload_sha256",
    "symbols",
    "start_date",
    "end_date",
    "frequency",
    "colab",
    "expires_at",
}
OPTIONAL = {
    "priority",
    "allow_partial_symbols",
    "asset_type",
    "option_roots",
    "equity_dataset",
}
HEX = re.compile("[0-9a-f]{64}")


def digest(data: bytes):
    return sha256(data).hexdigest()


def integer(n, lo, hi):
    if type(n) is not int or not lo <= n <= hi:
        raise ValueError("out of range")
    return n


def _path(name):
    if (
        not isinstance(name, str)
        or not name
        or len(name.encode()) > 240
        or any(x in ("", ".", "..") for x in name.split("/"))
        or any(c in "\\:" or ord(c) < 32 or ord(c) == 127 for c in name)
        or PurePosixPath(name).is_absolute()
    ):
        raise ValueError("unsafe payload path")
    return name


def _roots(items, minimum=0, *, underlying=False):
    if not isinstance(items, list) or not minimum <= len(items) <= 500:
        raise ValueError("invalid symbol list")
    result = tuple(market_symbol(s) if underlying else root_name(s) for s in items)
    if len(set(result)) != len(result):
        raise ValueError("duplicate symbol")
    return result


@dataclass(frozen=True)
class Task:
    sha: str
    manifest: dict
    symbols: tuple[str, ...]
    options: tuple[str, ...]
    days: tuple[date, ...]
    future_days: tuple[date, ...] = ()

    @property
    def task_id(self):
        return self.manifest["task_id"]

    @property
    def priority(self):
        return self.manifest.get("priority", 100)

    @property
    def partial(self):
        return self.manifest.get("allow_partial_symbols", False)

    @property
    def expires(self):
        return self.manifest["expires_at"]

    @property
    def colab(self):
        return self.manifest["colab"]

    @property
    def dataset(self):
        return self.manifest.get(
            "equity_dataset", EQUITY_DATASETS[self.manifest["frequency"]]
        ).lower()

    def needs(self, *, legacy=True):
        for provider, roots in (("ibkr", self.symbols), ("thetadata", self.options)):
            for symbol in roots:
                days = (
                    self.future_days
                    if provider == "ibkr" and future_spec(symbol)
                    else self.days
                )
                for day in days:
                    source = provider
                    if (
                        provider == "ibkr"
                        and not reference(symbol)
                        and (not legacy or "equity_dataset" in self.manifest)
                    ):
                        source = "databento"
                    yield Need(
                        source, symbol, day, self.manifest["frequency"], self.dataset
                    )

    def summary(self):
        return dict(
            schema="colab-task.v1",
            task_id=self.task_id,
            manifest_sha256=self.sha,
            symbol_count=len(self.symbols),
            option_count=len(self.options),
            start_date=self.manifest["start_date"],
            end_date=self.manifest["end_date"],
            frequency=self.manifest["frequency"],
            allow_partial_symbols=self.partial,
            hardware=self.colab["hardware"],
            timeout_seconds=self.colab["timeout_seconds"],
            expires_at=self.expires,
        )


def parse(raw: bytes, expected: str) -> Task:
    if len(raw) > MAX_MANIFEST or digest(raw) != expected:
        raise ValueError("unexpected manifest bytes")
    m = document(raw)
    if (
        not REQUIRED <= m.keys() <= REQUIRED | OPTIONAL
        or m["schema"] != "colab-task.v1"
    ):
        raise ValueError("unknown task schema")
    name = display_text(m["task_id"], 64)
    if (
        not isinstance(name, str)
        or not re.fullmatch("[A-Za-z0-9][A-Za-z0-9_-]{0,63}", name)
        or re.fullmatch("D?U[0-9]+", name, re.I)
        or not isinstance(m["payload_sha256"], str)
        or not HEX.fullmatch(m["payload_sha256"])
    ):
        raise ValueError("invalid task identity")
    symbols = _roots(
        m["symbols"], 1, underlying=m.get("asset_type", "underlying") == "underlying"
    )
    options = _roots(m.get("option_roots", []))
    asset = m.get("asset_type", "underlying")
    if asset == "option" and "option_roots" not in m:
        symbols, options = (), symbols
    elif asset != "underlying":
        raise ValueError("ambiguous data source")
    for field in ("start_date", "end_date"):
        if not isinstance(m[field], str) or not re.fullmatch(
            "[0-9]{4}-[0-9]{2}-[0-9]{2}", m[field]
        ):
            raise ValueError("invalid date")
    start, end = map(date.fromisoformat, (m["start_date"], m["end_date"]))
    if (
        not date(2007, 1, 1) <= start <= end <= date(2100, 12, 31)
        or m["frequency"] not in ("1m", "1d")
        or type(m.get("allow_partial_symbols", False)) is not bool
    ):
        raise ValueError("invalid window")
    dataset = EQUITY_DATASETS[m["frequency"]]
    if m.get("equity_dataset", dataset) != dataset:
        raise ValueError("unsupported equity dataset")
    integer(m["expires_at"], 1, 2**40)
    integer(m.get("priority", 100), 0, 1000)
    cfg = m["colab"]
    if (
        not isinstance(cfg, dict)
        or set(cfg) != {"hardware", "entrypoint", "timeout_seconds"}
        or cfg["hardware"] not in HARDWARE
        or not _path(cfg["entrypoint"]).endswith((".py", ".ipynb"))
    ):
        raise ValueError("invalid Colab settings")
    integer(cfg["timeout_seconds"], 60, 86400)
    futures = sum(future_spec(symbol) is not None for symbol in symbols)
    regular = len(symbols) + len(options) - futures
    days = (
        tuple(s.day for s in sessions(start, end, allow_empty=True)) if regular else ()
    )
    overnight = futures_days(start, end) if futures else ()
    if not 1 <= len(days) * regular + len(overnight) * futures <= 100000:
        raise ValueError("invalid number of sessions")
    return Task(expected, m, symbols, options, days, overnight)


def validate_payload(task: Task, raw: bytes):
    if (
        not 0 < len(raw) <= MAX_PAYLOAD
        or digest(raw) != task.manifest["payload_sha256"]
    ):
        raise ValueError("wrong payload")
    try:
        with ZipFile(BytesIO(raw)) as z:
            seen = set()
            files = set()
            total = 0
            if len(z.infolist()) > 1024:
                raise ValueError("too many payload files")
            for item in z.infolist():
                folder = item.is_dir()
                name = _path(item.filename[:-1] if folder else item.filename)
                mode = stat.S_IFMT(item.external_attr >> 16)
                total += item.file_size
                if (
                    item.orig_filename != item.filename
                    or name in seen
                    or mode not in (0, stat.S_IFDIR if folder else stat.S_IFREG)
                    or total > MAX_UNPACKED
                    or item.flag_bits & 1
                    or item.compress_type not in (ZIP_STORED, ZIP_DEFLATED)
                    or (folder and item.file_size != 0)
                ):
                    raise ValueError("unsafe archive entry")
                seen.add(name)
                if not folder:
                    files.add(name)
                # Check local headers, CRC, overlaps and expansion. Never
                # extract, import, evaluate or run the payload on this host.
                with z.open(item) as src:
                    if len(src.read(item.file_size + 1)) != item.file_size:
                        raise ValueError("invalid archive length")
            if task.colab["entrypoint"] not in files or any(
                str(parent) in files
                for item in seen
                for parent in PurePosixPath(item).parents
            ):
                raise ValueError("invalid entrypoint")
    except (BadZipFile, NotImplementedError, EOFError, ZlibError, OverflowError):
        raise ValueError("unreadable archive") from None
