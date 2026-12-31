"""Public error categories shared by the account collector and isolated SDK."""

import sqlite3

from ...domain.accounting import Invalid

CODES = frozenset(
    """
account_mismatch ambiguous_sequence conflicting_record credentials currency_mismatch decision_mismatch
duplicate_account duplicate_key future_snapshot gateway_error gateway_offline
gateway_timeout history_backfill history_limit instrument_changed invalid_alias invalid_configuration
invalid_currency invalid_data invalid_label invalid_number invalid_opening invalid_size
invalid_time missing_multiplier opening_only permissions price_revision_pending provider_response rate_limit
read_only_required regressed_snapshot response_limit sdk_version snapshot_changed
source_changed unsafe_file unsafe_ledger unsafe_root unsupported_instrument
unsupported_margin unsupported_operation
""".split()
)


def category(error):
    if isinstance(error, Invalid) and str(error) in CODES:
        return str(error)
    if isinstance(error, (sqlite3.Error, BlockingIOError)):
        return "storage"
    if isinstance(error, (FileNotFoundError, PermissionError)):
        return "private_file"
    if isinstance(error, OSError):
        return "unreachable"
    if isinstance(error, ImportError):
        return "sdk_version"
    return "invalid_data"
