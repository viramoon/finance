"""Independent, append-only cleaning receipts for immutable research inputs.

The caller supplies a dedicated private SQLite connection and a trusted,
per-operation grant check. No access to ingestion ledgers or trading roles.
"""

from collections.abc import Callable
from dataclasses import asdict, dataclass
from datetime import date
import re
import sqlite3

from ..core.object_ref import check_object_id, check_pinned_version
from ..core.research_plan import check_digest, check_int, decode, digest, encode

SCHEMA = "validity_flags.v1"
STATES = ("valid", "invalid", "pending_review", "unevaluated")


@dataclass(frozen=True)
class Partition:
    source: str
    symbol: str
    day: str
    frequency: str
    raw_sha256: str
    contract: str | None = None

    def __post_init__(self):
        if not isinstance(self.source, str) or not re.fullmatch(
            r"[a-z][a-z0-9._-]{0,62}", self.source
        ):
            raise ValueError("invalid partition source")
        if not isinstance(self.symbol, str) or not re.fullmatch(
            r"[A-Z][A-Z0-9.\-]{0,23}", self.symbol
        ):
            raise ValueError("invalid partition root")
        if (
            not isinstance(self.day, str)
            or date.fromisoformat(self.day).isoformat() != self.day
        ):
            raise ValueError("expected an ISO session date")
        if self.frequency not in ("1m", "1d", "tick"):
            raise ValueError("unsupported frequency")
        check_digest(self.raw_sha256)
        if self.contract is not None and (
            not isinstance(self.contract, str)
            or not re.fullmatch(r"[A-Z0-9][A-Z0-9.:\-]{0,95}", self.contract)
        ):
            raise ValueError("invalid contract identity")


@dataclass(frozen=True)
class Receipt:
    partition: Partition
    rule: str
    rule_version: str
    writer: str
    state: str
    revision: int
    prior_sha256: str | None
    artifact_sha256: str | None
    revoked: bool = False

    def __post_init__(self):
        if not isinstance(self.partition, Partition):
            raise ValueError("missing partition binding")
        check_object_id(self.rule)
        if not isinstance(self.rule_version, str):
            raise ValueError("expected a pinned rule version string")
        check_pinned_version(self.rule_version)
        check_object_id(self.writer)
        check_int(self.revision, low=1, high=2**31 - 1)
        if self.prior_sha256 is not None:
            check_digest(self.prior_sha256)
        if (self.revision == 1) != (self.prior_sha256 is None):
            raise ValueError("revision must name its predecessor")
        if type(self.revoked) is not bool or self.state not in STATES:
            raise ValueError("unknown validity state")
        if self.revoked:
            if (
                self.revision == 1
                or self.state != "unevaluated"
                or self.artifact_sha256 is not None
            ):
                raise ValueError("revocation must withdraw an existing evaluation")
        elif self.state == "unevaluated":
            raise ValueError("unevaluated is reserved for absence or revocation")
        if self.artifact_sha256 is not None:
            check_digest(self.artifact_sha256)
        if (self.state == "valid") != (self.artifact_sha256 is not None):
            raise ValueError("only a valid evaluation may release a bound artifact")

    def canonical(self) -> bytes:
        return encode({"schema": SCHEMA, **asdict(self)})

    @classmethod
    def parse(cls, raw: bytes) -> "Receipt":
        if type(raw) is not bytes or not 1 <= len(raw) <= 8192:
            raise ValueError("invalid receipt size")
        value = decode(raw)
        if not isinstance(value, dict) or value.pop("schema", None) != SCHEMA:
            raise ValueError("unsupported cleaning receipt")
        try:
            value["partition"] = Partition(**value["partition"])
            receipt = cls(**value)
        except (KeyError, TypeError) as exc:
            raise ValueError("invalid receipt fields") from exc
        if receipt.canonical() != raw:
            raise ValueError("expected a complete canonical receipt")
        return receipt


Grant = Callable[[str, str, Partition], bool]


class ValidityLedger:
    """A trusted local receiver, never an evaluator or a source of entitlement."""

    def __init__(self, connection: sqlite3.Connection, authorize: Grant):
        self.db = connection
        self.authorize = authorize
        self.db.execute("""CREATE TABLE IF NOT EXISTS validity_receipts (
            partition_digest TEXT NOT NULL, rule TEXT NOT NULL, revision INTEGER NOT NULL,
            receipt_digest TEXT NOT NULL UNIQUE, body BLOB NOT NULL,
            PRIMARY KEY(partition_digest, rule, revision)
        )""")

    def _require(self, actor: str, action: str, partition: Partition):
        check_object_id(actor)
        if self.authorize(actor, action, partition) is not True:
            raise PermissionError("missing current partition grant")

    def _latest(self, partition: Partition, rule: str) -> Receipt | None:
        check_object_id(rule)
        row = self.db.execute(
            """SELECT revision, receipt_digest, body FROM validity_receipts
                  WHERE partition_digest=? AND rule=? ORDER BY revision DESC LIMIT 1""",
            (digest(encode(asdict(partition))), rule),
        ).fetchone()
        if row is None:
            return None
        revision, expected, raw = row
        receipt = Receipt.parse(raw)
        if (receipt.partition, receipt.rule, receipt.revision, digest(raw)) != (
            partition,
            rule,
            revision,
            expected,
        ):
            raise ValueError("invalid receipt binding")
        return receipt

    def record(self, actor: str, raw: bytes) -> str:
        receipt = Receipt.parse(raw)
        if actor != receipt.writer:
            raise PermissionError("receipt writer differs from authenticated actor")
        action = "revoke" if receipt.revoked else "write"
        self._require(actor, action, receipt.partition)
        sha = digest(raw)
        if self.db.in_transaction:
            raise ValueError("use a dedicated validity connection")
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            if self.db.execute(
                "SELECT 1 FROM validity_receipts WHERE receipt_digest=? AND body=?",
                (sha, raw),
            ).fetchone():
                return sha
            head = self._latest(receipt.partition, receipt.rule)
            revision = 1 if head is None else head.revision + 1
            previous = None if head is None else digest(head.canonical())
            if (receipt.revision, receipt.prior_sha256) != (revision, previous):
                raise ValueError("conflicting receipt or stale predecessor")
            if receipt.revoked and (
                head is None
                or head.revoked
                or head.rule_version != receipt.rule_version
            ):
                raise ValueError("revocation must identify the active rule version")
            self.db.execute(
                "INSERT INTO validity_receipts VALUES (?,?,?,?,?)",
                (
                    digest(encode(asdict(receipt.partition))),
                    receipt.rule,
                    revision,
                    sha,
                    raw,
                ),
            )
        return sha

    def flags(
        self, actor: str, partition: Partition, rule: str, rule_version: str
    ) -> dict:
        self._require(actor, "read", partition)
        check_pinned_version(rule_version)
        receipt = self._latest(partition, rule)
        if receipt is None or receipt.rule_version != rule_version:
            return {"schema": SCHEMA, "state": "unevaluated", "receipt_sha256": None}
        return {
            **decode(receipt.canonical()),
            "receipt_sha256": digest(receipt.canonical()),
        }

    def verify_reuse(
        self,
        actor: str,
        partition: Partition,
        rule: str,
        rule_version: str,
        *,
        receipt_sha256: str,
        artifact: bytes,
    ) -> None:
        flags = self.flags(actor, partition, rule, rule_version)
        if (
            flags["state"] != "valid"
            or flags["receipt_sha256"] != check_digest(receipt_sha256)
            or flags["artifact_sha256"] != digest(artifact)
        ):
            raise ValueError("cleaned artifact not approved for this input and rule")
