"""Synthetic, offline checks for the private execution boundary."""

from dataclasses import replace
from importlib import import_module
from importlib.util import find_spec
import json
import os
from pathlib import Path
import secrets
from tempfile import TemporaryDirectory
import traceback
import unittest
from unittest.mock import patch

from fertile_finance.core.web3_types import (
    AccountSlotId,
    Web3Environment,
    Web3RiskError,
    Web3VenueProduct,
)
from fertile_finance.data_layer import web3_credentials as credentials
from fertile_finance.data_layer.web3_credentials import (
    Web3SlotCredentials,
    load_web3_credentials,
    verify_binance_api_restrictions,
)


def _binance() -> dict:
    return {
        "slot_id": "left",
        "venue_product": "binance_usdm",
        "environment": "testnet",
        "api_key": secrets.token_hex(32),
        "api_secret": secrets.token_hex(32),
    }


def _address() -> str:
    return "0x" + secrets.token_hex(20)


def _hyperliquid() -> dict:
    return {
        "slot_id": "right",
        "venue_product": "hyperliquid_perp",
        "environment": "testnet",
        "account_address": _address(),
        "agent_private_key": "0x" + secrets.token_hex(32),
    }


class PrivateFileTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory())).resolve()
        self.data = self.root / "archive"
        self.enterContext(patch.dict(os.environ, FERTILE_DATA_ROOT=str(self.data)))
        self.path = self.root / "slot.json"
        self.path.touch(mode=0o600)
        self.values = _binance()
        self.path.write_text(json.dumps(self.values))

    def assert_insecure(self, path):
        with self.assertRaisesRegex(Web3RiskError, "^insecure_credential_file$"):
            load_web3_credentials(path)

    def test_exact_mode_owner_and_alias(self):
        for mode in (0o600, 0o400):
            self.path.chmod(mode)
            slot = load_web3_credentials(str(self.path))
            self.assertIsInstance(slot.slot_id, AccountSlotId)
            self.assertEqual(slot.slot_id, self.values["slot_id"])
            self.assertIs(slot.venue_product, Web3VenueProduct.BINANCE_USDM)
            self.assertIs(slot.environment, Web3Environment.TESTNET)
            for name in ("api_key", "api_secret"):
                self.assertNotIn(self.values[name], repr(slot))
        with patch.object(os, "getuid", return_value=os.getuid() + 1):
            self.assert_insecure(self.path)
        for mode in (0o644, 0o640, 0o604, 0o700, 0o4600, 0o200, 0):
            self.path.chmod(mode)
            self.assert_insecure(self.path)

    def test_links_and_nonregular_files(self):
        self.assert_insecure(self.path.name)
        self.assert_insecure(self.root)
        self.assert_insecure(self.root / "missing")
        link = self.root / "link"
        link.symlink_to(self.path)
        self.assert_insecure(link)
        parent = self.root / "directory"
        parent.symlink_to(self.root, target_is_directory=True)
        self.assert_insecure(parent / self.path.name)
        fifo = self.root / "pipe"
        os.mkfifo(fifo, 0o600)
        self.assert_insecure(fifo)
        other = self.root / "other"
        other.hardlink_to(self.path)
        self.assert_insecure(other)
        self.assert_insecure(self.path)

    def test_data_and_git_roots(self):
        self.data.mkdir()
        self.assert_insecure(self.data / ".." / self.path.name)
        moved = self.path.rename(self.data / self.path.name)
        self.assert_insecure(moved)
        alias = self.root / "alias"
        alias.symlink_to(self.data, target_is_directory=True)
        with patch.dict(os.environ, FERTILE_DATA_ROOT=str(alias)):
            self.assert_insecure(moved)
        moved.rename(self.path)
        marker = self.root / ".git"
        marker.mkdir()
        (marker / "HEAD").touch()
        self.assert_insecure(self.path)

    def test_bad_json_unknown_or_duplicate_key_never_echo_inputs(self):
        raw = json.dumps(self.values)
        for invalid in (
            raw[:-1],
            raw[:-1] + ', "api_key": "duplicate"}',
            json.dumps({**self.values, self.values["api_secret"]: "unknown"}),
            json.dumps({**self.values, "api_key": self.values["api_key"] + "\n"}),
            json.dumps({**self.values, "environment": self.values["api_secret"]}),
        ):
            self.path.write_text(invalid)
            with self.assertRaises(Web3RiskError) as caught:
                load_web3_credentials(self.path)
            rendered = "".join(traceback.format_exception(caught.exception))
            self.assertIsNone(caught.exception.__context__)
            for name in ("api_key", "api_secret"):
                self.assertNotIn(self.values[name], rendered)

    @unittest.skipUnless(find_spec("yaml"), "optional YAML decoder")
    def test_yaml_unquoted_hex_and_duplicate_keys(self):
        fields = _hyperliquid()
        path = self.path.rename(self.path.with_suffix(".yaml"))
        raw = "".join(f"{key}: {value}\n" for key, value in fields.items())
        path.write_text(raw + "include_builder_attribution: false\n")
        with patch.object(
            credentials, "_agent_address", return_value=_address()
        ) as derive:
            slot = load_web3_credentials(path)
            derive.assert_called_once_with(fields["agent_private_key"])
            self.assertFalse(slot.include_builder_attribution)
            for suffix in ("slot_id: other", "slot_id: [bad]", "["):
                path.write_text(raw + suffix)
                with self.assertRaisesRegex(
                    Web3RiskError, "^invalid_credentials$"
                ) as caught:
                    load_web3_credentials(path)
                self.assertIsNone(caught.exception.__context__)

    @unittest.skipUnless(find_spec("eth_account"), "optional Agent Wallet verifier")
    def test_derived_main_wallet_rejected_and_agent_accepted(self):
        account = import_module("eth_account").Account
        main, agent = account.create(), account.create()
        fields = _hyperliquid()
        fields.update(
            account_address=main.address.lower(), agent_private_key=main.key.hex()
        )
        self.path.write_text(json.dumps(fields))
        with self.assertRaisesRegex(
            Web3RiskError, "^hyperliquid_agent_wallet_required$"
        ):
            load_web3_credentials(self.path)
        fields["agent_private_key"] = "0x" + bytes(agent.key).hex()
        self.path.write_text(json.dumps(fields))
        slot = load_web3_credentials(self.path)
        self.assertFalse(slot.include_builder_attribution)
        for key in ("account_address", "agent_private_key"):
            self.assertNotIn(fields[key], repr(slot))
        for invalid in (bytes(32), bytes([255]) * 32):
            with self.assertRaisesRegex(
                Web3RiskError, "^hyperliquid_agent_wallet_required$"
            ):
                replace(slot, agent_private_key=invalid.hex())


class MinimumPrivilegeTests(unittest.TestCase):
    def test_direct_construction_enforces_agent_and_builder_rules(self):
        fields = _hyperliquid()
        with patch.object(credentials, "_agent_address", return_value=_address()):
            slot = Web3SlotCredentials(**fields)
            self.assertIs(slot.include_builder_attribution, False)
            with self.assertRaisesRegex(
                Web3RiskError, "^builder_attribution_forbidden$"
            ):
                replace(slot, include_builder_attribution=True)
            for update in (
                {"account_address": None},
                {"account_address": fields["account_address"][:-1]},
                {"account_address": fields["account_address"][:-1] + "z"},
                {"agent_private_key": None},
                {"agent_private_key": fields["agent_private_key"][:-1]},
                {"api_key": secrets.token_hex(32)},
            ):
                with self.assertRaisesRegex(
                    Web3RiskError, "^hyperliquid_agent_wallet_required$"
                ):
                    Web3SlotCredentials(**{**fields, **update})
        with patch.object(
            credentials, "_agent_address", return_value=fields["account_address"]
        ):
            with self.assertRaisesRegex(
                Web3RiskError, "^hyperliquid_agent_wallet_required$"
            ):
                Web3SlotCredentials(**fields)

    def test_missing_or_failed_verifier_fails_closed(self):
        fields = _hyperliquid()
        for error, code in (
            (ImportError(), "agent_wallet_verifier_unavailable"),
            (
                ValueError(fields["agent_private_key"]),
                "hyperliquid_agent_wallet_required",
            ),
        ):
            with patch.object(credentials, "import_module", side_effect=error):
                with self.assertRaisesRegex(Web3RiskError, f"^{code}$") as caught:
                    Web3SlotCredentials(**fields)
                self.assertIsNone(caught.exception.__context__)

    def test_binance_format_and_slot_binding(self):
        fields = _binance()
        for update in (
            {"api_key": None},
            {"api_secret": secrets.token_hex(4)},
            {"api_secret": fields["api_secret"] + " "},
            {"agent_private_key": secrets.token_hex(32)},
            {"slot_id": "not-allowed"},
            {"environment": "unknown"},
        ):
            with self.assertRaises(Web3RiskError):
                Web3SlotCredentials(**{**fields, **update})

    def test_withdrawal_and_transfer_are_never_permitted(self):
        for trading in (False, True):
            for caps in (
                {},
                {"enableWithdrawals": True},
                {"enableWithdrawals": 0},
                {"enableWithdrawals": "false"},
                {"enableWithdrawals": False, "permitsUniversalTransfer": True},
                {"enableWithdrawals": False, "permitsUniversalTransfer": 0},
                {"enableWithdrawals": False, "enableInternalTransfer": True},
            ):
                with self.assertRaisesRegex(
                    Web3RiskError, "^withdrawal_permission_forbidden$"
                ):
                    verify_binance_api_restrictions(caps, require_trading=trading)

    def test_probe_matches_exact_product_and_boolean(self):
        base = {
            "enableWithdrawals": False,
            "enableReading": True,
            "permitsUniversalTransfer": False,
        }
        verify_binance_api_restrictions(base, require_trading=False)
        for product, required, other in (
            ("binance_spot", "enableSpotAndMarginTrading", "enableFutures"),
            ("binance_usdm", "enableFutures", "enableSpotAndMarginTrading"),
        ):
            fields = _binance()
            fields["venue_product"] = product
            verify = Web3SlotCredentials(**fields).verify_binance_restrictions
            verify({**base, required: True, other: False}, require_trading=True)
            for bad in ({}, {other: True}, {required: 1}, {required: "true"}):
                with self.assertRaisesRegex(
                    Web3RiskError, "^trading_permission_required$"
                ):
                    verify({**base, **bad}, require_trading=True)
            for extra in (other, "enableMargin", "permitsUnknownTransfer"):
                with self.assertRaisesRegex(
                    Web3RiskError, "^unexpected_binance_permission$"
                ):
                    verify({**base, required: True, extra: True}, require_trading=True)
