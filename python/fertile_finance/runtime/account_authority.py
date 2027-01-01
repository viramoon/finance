"""Short-lived supervisor hand-off to the existing sub-account coordinator."""

from contextlib import contextmanager
from hashlib import sha256
import os
import re
import select
import stat
import time

from ..domain.accounting import token
from ..domain.subaccount_ledger import validate_account_alias
from . import pretrade_quotes
from .execution_checks import require
from .lab_files import decode, digest
from .strategy_lab_execution import _ledger
from .strategy_library import _read
from .subaccount_risk import (
    LiveExecutionGrant,
    MAX_LIVE_AUTH_ISSUANCE_SKEW_NS,
    MAX_LIVE_AUTH_TTL_NS,
)

HEX = re.compile(r"[0-9a-f]{64}")


def identity(db, channel, alias):
    """Same projection as DualChannelSubAccountSupervisor._target, on one snapshot."""
    parent = db.execute(
        """SELECT e.currency,e.verified_capital,e.risk_profile_digest,c.preflight_digest
        FROM entity_accounts e JOIN entity_connection_status c USING(account_id)
        WHERE e.account_id=? AND e.environment=? AND e.reconciliation_clean=1
        AND e.external_quarantined=0 AND c.read_only_market_gateway=1
        AND e.risk_profile_digest IS NOT NULL
        AND (e.environment!='live' OR c.preflight_passed=1)
        AND NOT EXISTS (SELECT 1 FROM stop_new_orders_fences f WHERE f.active=1
           AND (f.scope='global' OR (f.scope='entity' AND f.account_id=e.account_id)))""",
        (alias, channel),
    ).fetchone()
    children = [
        tuple(row)
        for row in db.execute(
            """SELECT s.sub_account_id,s.allocated_capital,s.risk_profile_digest,
            b.strategy_id,b.strategy_version,b.strategy_digest,b.binding_revision,b.switch_state
            FROM virtual_sub_accounts s LEFT JOIN subaccount_strategy_bindings b
            USING(account_id,sub_account_id) WHERE s.account_id=? ORDER BY s.sub_account_id""",
            (alias,),
        )
    ]
    require(
        parent
        and parent[0] == "USD"
        and any(
            row[2] and row[3] and row[4] and row[5] and row[7] == "steady"
            for row in children
        ),
        "preflight_required",
    )
    return tuple(parent), children


def _approval(fd):
    require(stat.S_ISFIFO(os.fstat(fd).st_mode), "authorization_required")
    require(select.select([fd], [], [], 5)[0], "authorization_required")
    raw = os.read(fd, 4097)
    require(
        0 < len(raw) <= 4096 and raw.endswith(b"\n") and raw.count(b"\n") == 1,
        "authorization_required",
    )
    return decode(raw)


def supervisor_alive(fd):
    require(
        stat.S_ISFIFO(os.fstat(fd).st_mode) and not select.select([fd], [], [], 0)[0],
        "authorization_required",
    )


def _file_id(path):
    info = path.lstat()
    return info.st_dev, info.st_ino, info.st_ctime_ns


class Authority:
    """No auto-renewal, restart adoption from disk, or broker credentials on the CLI."""

    def __init__(self, coordinator, lab, data, channel, fd):
        req = _approval(fd)
        self.fd = fd
        self.engine = coordinator.risk_engine
        self.channel = channel
        self.alias = validate_account_alias(req["account_id"])
        self.account = req["account"]
        self.route = data / "private-subaccounts" / f"routes-{channel}.json"
        self.route_sha = req["route_sha256"]
        self.target_sha = req["target_sha256"]
        self.issued = req["issued_ns"]
        now = time.time_ns()
        require(
            set(req)
            == {
                "schema",
                "channel",
                "account_id",
                "account",
                "issued_ns",
                "target_sha256",
                "route_sha256",
                "live_grant",
            }
            and req["schema"] == "account-worker.v1"
            and channel in ("paper", "live")
            and req["channel"] == channel
            and HEX.fullmatch(self.target_sha)
            and HEX.fullmatch(self.route_sha)
            and type(self.issued) is int
            and 0 <= now - self.issued <= MAX_LIVE_AUTH_ISSUANCE_SKEW_NS
            and re.fullmatch(
                r"U[0-9]+" if channel == "live" else r"DU[A-Za-z0-9]+", self.account
            ),
            "authorization_required",
        )
        self.live = None
        grant = req["live_grant"]
        if channel == "live":
            with self.engine._immediate_tx() as db:
                row = db.execute(
                    """SELECT operator,parent_profile_digest,issued_ns,armed_ns,
                              expires_ns,persistent,account_subject
                       FROM entity_live_grants WHERE account_id=? AND revoked=0""",
                    (self.alias,),
                ).fetchone()
            require(
                row is not None and isinstance(grant, dict), "authorization_required"
            )
            row_subject = row["account_subject"]
            if row_subject is not None:
                require(row_subject == token("ibkr", self.account), "binding_changed")
            if bool(row["persistent"]):
                require(
                    set(grant)
                    <= {"accountId", "reference", "issuedNs", "persistent", "expiresNs"}
                    and grant.get("persistent") is True
                    and grant.get("accountId") == self.alias
                    and grant.get("reference") == row["operator"]
                    and grant.get("issuedNs") == str(row["issued_ns"])
                    and grant.get("expiresNs") is None
                    and row["issued_ns"] <= row["armed_ns"] <= now
                    and row["issued_ns"] <= self.issued,
                    "authorization_required",
                )
                self.live = LiveExecutionGrant(
                    self.alias,
                    row["operator"],
                    row["parent_profile_digest"],
                    row["issued_ns"],
                    row["armed_ns"],
                    None,
                    None,
                    persistent=True,
                    account_subject=row_subject,
                )
            else:
                require(
                    grant
                    == dict(
                        accountId=self.alias,
                        reference=row["operator"],
                        issuedNs=str(row["issued_ns"]),
                        expiresNs=str(row["expires_ns"]),
                    )
                    and self.issued
                    == row["issued_ns"]
                    <= row["armed_ns"]
                    <= now
                    < row["expires_ns"]
                    and row["expires_ns"] - row["issued_ns"] <= MAX_LIVE_AUTH_TTL_NS,
                    "authorization_required",
                )
                self.live = LiveExecutionGrant(
                    self.alias,
                    row["operator"],
                    row["parent_profile_digest"],
                    row["issued_ns"],
                    row["armed_ns"],
                    row["expires_ns"],
                    time.monotonic_ns() + row["expires_ns"] - now,
                    persistent=False,
                    account_subject=row_subject,
                )
        else:
            require(grant is None, "authorization_required")
        self.route_id = _file_id(self.route)
        cfg = decode(self._routes())
        self.contracts = cfg["contracts"]
        require(
            set(cfg) == {"schema", "channel", "account_id", "contracts", "quote_sha256"}
            and cfg["schema"] == "account-routes.v1"
            and cfg["channel"] == channel
            and cfg["account_id"] == self.alias
            and isinstance(self.contracts, dict)
            and 1 <= len(self.contracts) <= 512
            and all(
                pretrade_quotes.Equity.supports(s)
                and type(c) is int
                and 0 < c < 2**31 - 1
                for s, c in self.contracts.items()
            )
            and len(set(self.contracts.values())) == len(self.contracts),
            "route_unavailable",
        )
        grant_file = lab / "execution-grant.json"
        self.feed_id = _file_id(grant_file)
        self.feed = pretrade_quotes.Equity.open(grant_file)
        require(self.feed.digest == cfg["quote_sha256"], "quote_not_authorized")
        self.check()
        if self.live is not None:
            self.engine._live_grants[self.alias] = self.live

    def _routes(self):
        raw = _read(self.route, 65536)
        require(
            sha256(raw).hexdigest() == self.route_sha
            and _file_id(self.route) == self.route_id,
            "route_unavailable",
        )
        return raw

    def guard(self):
        """Fast final check, including host death, under the SDK callback lock."""
        now = time.time_ns()
        supervisor_alive(self.fd)
        require(self.issued <= now, "authorization_required")
        if self.live is not None:
            if self.live.persistent:
                require(self.live.armed_ns <= now, "authorization_required")
            else:
                require(
                    self.live.expires_ns is not None
                    and self.live.monotonic_deadline_ns is not None
                    and self.live.armed_ns <= now < self.live.expires_ns
                    and time.monotonic_ns() < self.live.monotonic_deadline_ns,
                    "expired",
                )

    def check(self):
        self.guard()
        self._routes()
        require(
            pretrade_quotes.Equity.open(self.feed.grant) == self.feed
            and _file_id(self.feed.grant) == self.feed_id,
            "quote_not_authorized",
        )
        with self.engine._immediate_tx() as db:
            parent, children = identity(db, self.channel, self.alias)
            bound = db.execute(
                "SELECT subject FROM ibkr_entity_bindings WHERE account_id=?",
                (self.alias,),
            ).fetchone()
            require(
                not bound or bound[0] == token("ibkr", self.account), "binding_changed"
            )
            require(digest([parent, children]) == self.target_sha, "binding_changed")
            live = self.live
            if live is not None:
                row = db.execute(
                    """SELECT operator,parent_profile_digest,issued_ns,armed_ns,
                              expires_ns,persistent,account_subject
                    FROM entity_live_grants WHERE account_id=? AND revoked=0""",
                    (self.alias,),
                ).fetchone()
                expected_expires = 0 if live.persistent else live.expires_ns
                require(
                    row
                    and (
                        row["operator"],
                        row["parent_profile_digest"],
                        row["issued_ns"],
                        row["armed_ns"],
                        row["expires_ns"],
                        bool(row["persistent"]),
                    )
                    == (
                        live.operator,
                        parent[2],
                        live.issued_ns,
                        live.armed_ns,
                        expected_expires,
                        live.persistent,
                    ),
                    "authorization_required",
                )
                row_subject = row["account_subject"]
                if row_subject is not None:
                    require(
                        bound is not None
                        and bound[0] == row_subject
                        and row_subject == token("ibkr", self.account),
                        "binding_changed",
                    )
                elif live.persistent and bound is not None:
                    require(False, "binding_changed")
        self.guard()

    @contextmanager
    def exclusive(self, data):
        """Use the exact single-account CLI lock, including during an idle follow."""
        directory = data / "finance-state/decisions"
        require(directory.resolve() == directory, "unsafe_path")
        directory.mkdir(mode=0o700, parents=True, exist_ok=True)
        name = self.channel + "-" + sha256(self.account.encode()).hexdigest()[:24]
        with _ledger(directory / (name + ".sqlite3")) as db:
            require(
                not db.execute(
                    "SELECT 1 FROM executions WHERE status='pending' LIMIT 1"
                ).fetchone(),
                "reconcile_required",
            )
            self.check()
            yield
