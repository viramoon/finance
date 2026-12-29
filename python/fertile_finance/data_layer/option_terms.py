"""Point-in-time Theta identity and terms. Observations never confer rights or terms."""

from collections.abc import Iterable
from contextlib import closing
from dataclasses import dataclass
from datetime import date
from pathlib import Path
import sqlite3

from ..core.contract_spec import ContractSpec, Unverified, at_zone, require, time_ns
from ..core.option_contract import OptionContract
from ..core.market_policy import POLICY
from .contract_catalog import ContractCatalog


@dataclass(frozen=True)
class Terms:
    multiplier: int | None = None
    version: str | None = None
    reason: str | None = "unknown_multiplier"
    last: str | None = None
    underlying_id: str | None = None
    contract_id: str | None = None


def verified(spec: ContractSpec, name: str, at: int) -> Terms:
    n = spec.option_point(name, at)
    return Terms(
        int(n),
        spec.version,
        None,
        str(at_zone(spec.market_end, spec.zone).date()),
        spec.underlying_id,
        spec.contract_id,
    )


class OptionTerms:
    """Snapshot the immutable revisions of each name once per bounded projection."""

    def __init__(self, path: str | Path | None):
        self.path = Path(path) if path else None
        self.cache: dict[str, tuple[ContractSpec, ...]] = {}

    def revisions(self, name: str):
        if name in self.cache:
            return self.cache[name]
        path = self.path
        if (
            not path
            or not path.is_file()
            or path.resolve() != path.absolute()
            or path.stat().st_mode & 0o077
        ):
            return ()
        with closing(
            sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)
        ) as db:
            db.execute("PRAGMA trusted_schema=OFF")
            rows = db.execute(
                """SELECT version,body FROM contract_specs WHERE asset='option' AND source='thetadata'
            AND identity IN (SELECT identity FROM contract_names JOIN contract_specs USING(version) WHERE name=?)
            ORDER BY effective DESC,revision DESC LIMIT 1025""",
                (name,),
            ).fetchall()
        require(len(rows) <= 1024, "too_many_revisions")
        specs = tuple(ContractCatalog._checked(row) for row in rows)
        if len(self.cache) >= 4096:
            self.cache.clear()
        self.cache[name] = specs
        return specs

    def at(self, name: str, at: int) -> Terms:
        try:
            time_ns(at)
            current: dict[str, ContractSpec] = {}
            for spec in self.revisions(name):
                if spec.valid_from <= at and spec.available_ns <= at:
                    current.setdefault(spec.contract_id, spec)
            active = [
                s for s in current.values() if s.name == name and at < s.valid_until
            ]
            require(active, "unknown_multiplier")
            require(len(active) == 1, "ambiguous_contract")
            return verified(active[0], name, at)
        except Unverified as err:
            return Terms(reason=str(err))
        except (sqlite3.Error, OSError, ValueError, TypeError, KeyError, OverflowError):
            return Terms(reason="catalog_invalid")

    def window(self, name: str, start: int, end: int) -> Terms:
        first = self.at(name, start)
        if not first.multiplier or end <= start:
            return Terms()
        # No quote window may span an intraday correction, even a temporary one.
        for spec in self.revisions(name):
            for instant in (spec.valid_from, spec.available_ns, spec.market_end):
                if start < instant < end and first != self.at(name, instant):
                    return Terms(reason="terms_changed")
        return first


def observe(db, day: str, root: str, key, product: str, received_ns: int):
    expiry, strike, right = key
    contract = OptionContract(root, date.fromisoformat(expiry), strike, right)
    require(day <= expiry, "expired_contract")
    db.execute(
        """INSERT INTO observed_series VALUES(?,?,?,?,?,?,?)
        ON CONFLICT(day,product,name) DO UPDATE SET seen_ns=min(seen_ns,excluded.seen_ns)""",
        (
            day,
            product,
            contract.contract_id,
            root,
            expiry,
            contract.underlying,
            time_ns(received_ns),
        ),
    )


def select_focus(
    underlyings: Iterable[str], listed: Iterable[str], permitted: Iterable[str]
):
    """Priority only. Neither an intraday print nor this subset defines the market."""
    roots = {root for u in underlyings for root in POLICY["focus_series"].get(u, [u])}
    return tuple(sorted(roots.intersection(listed, permitted)))


def import_definitions(
    catalog: ContractCatalog, records: Iterable[dict], *, grant: str, cutoff: int
):
    """Import approved source definitions only, including any applicable OCC adjustment."""
    from ..core.contract_spec import canonical

    specs = []
    for item in records:
        require(
            grant
            and item["authorization"] == grant
            and item["source"] in ("OCC", "exchange"),
            "unlicensed_definition",
        )
        spec = ContractSpec.decode(canonical(item["spec"]))
        require(
            spec.asset == "option"
            and spec.available_ns <= time_ns(cutoff)
            and spec.evidence == item["notice"],
            "unverified_definition",
        )
        require(
            spec.name == OptionContract.from_osi(item["osi"]).contract_id,
            "wrong_listing",
        )
        require(
            spec.series == "standard" or item["source"] == "OCC", "missing_adjustment"
        )
        specs.append(spec)
    return catalog.append(specs)
