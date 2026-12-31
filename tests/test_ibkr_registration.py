"""Enrollment affects neither an existing allocation nor permission to trade."""

from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from fertile_finance.runtime.execution import Halt, require_standalone
from fertile_finance.runtime.subaccount_coordinator import (
    CoordinatorError,
    SubAccountCoordinator,
    default_subaccounts_db_path,
)


class Registration(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory())).resolve()
        self.coord = SubAccountCoordinator(default_subaccounts_db_path(self.root))
        self.addCleanup(self.coord.close)
        self.db = self.coord.risk_engine._conn

    def register(self, amount, **changes):
        args = dict(
            environment="live",
            subject="a" * 32,
            currency="USD",
            evidence_digest="e" * 64,
            verified_capital=amount,
        )
        return self.coord.onboard_ibkr(**{**args, **changes})

    def test_two_identities_reconnect_and_old_cli_fence(self):
        alias, ready = self.register("107.019")
        self.assertTrue(ready)
        with self.assertRaises(Halt):
            require_standalone(self.root, "live")
        require_standalone(self.root, "paper")
        paper, _ = self.register("50", environment="paper", subject="b" * 32)
        self.assertNotEqual(alias, paper)
        self.coord.register_sub_account(alias, "one", allocated_capital="23.011")
        self.assertEqual(self.register("21000"), (alias, True))
        self.assertEqual(self.register(None), (alias, True))
        row = self.db.execute(
            """SELECT verified_capital,unallocated_cash,execution_enabled,preflight_passed
               FROM entity_accounts JOIN entity_connection_status USING(account_id)
               WHERE account_id=?""",
            (alias,),
        ).fetchone()
        self.assertEqual(tuple(row), ("107.019", "84.008", 0, 0))
        self.assertFalse(self.db.execute("SELECT 1 FROM entity_live_grants").fetchone())
        for changes in ({"currency": "EUR"}, {"environment": "paper"}):
            with self.assertRaises(CoordinatorError):
                self.register(None, **changes)

    def test_incomplete_evidence_can_only_seed_an_untouched_placeholder_once(self):
        alias, ready = self.register(None)
        self.assertFalse(ready)
        row = self.db.execute(
            "SELECT verified_capital,reconciliation_clean FROM entity_accounts"
        ).fetchone()
        self.assertEqual(tuple(row), ("0", 0))
        self.assertEqual(self.register(Decimal("120.05")), (alias, True))
        self.assertEqual(self.register("300"), (alias, True))
        row = self.db.execute(
            "SELECT verified_capital,reconciliation_clean FROM entity_accounts"
        ).fetchone()
        self.assertEqual(tuple(row), ("120.05", 1))

    def test_fenced_or_edited_account_is_never_automatically_replaced(self):
        alias, _ = self.register(None)
        self.db.execute(
            "UPDATE entity_accounts SET external_quarantined=1 WHERE account_id=?",
            (alias,),
        )
        self.assertEqual(self.register("12"), (alias, False))
        self.assertEqual(
            self.db.execute("SELECT verified_capital FROM entity_accounts").fetchone()[
                0
            ],
            "0",
        )
