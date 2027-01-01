//! Loopback read and control endpoints for Paper/Live entity accounts, virtual
//! sub-accounts, two-tier risk profiles, safe strategy switching, and 3-tier
//! `stop_new_orders` fences.
//!
//! All monetary amounts, share quantities, ratios, fees, PnL, and risk bounds
//! use exact `MoneyText` or integer types — zero `f32`/`f64` across SQLite & JSON.

mod attribution;
use attribution::AttributionQuery;
pub(super) mod returns;
use super::{Enabled, guard, types::MoneyText, validate};
use crate::{ApiError, AppState, ErrorBody, error, read_store};
use axum::{
    Extension, Json, Router,
    extract::{
        DefaultBodyLimit, Path as AxumPath, Query, State, rejection::JsonRejection,
        rejection::QueryRejection,
    },
    http::{HeaderMap, StatusCode},
    routing::{get, post},
};
use chrono::Utc;
use num_bigint_dig::{BigInt, Sign};
use num_traits::Zero;
use regex::Regex;
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use rustix::fs::{AtFlags, FileType, statat};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    os::unix::fs::PermissionsExt,
    path::Path,
    sync::LazyLock,
};
use utoipa::{IntoParams, ToSchema};

const SUB_DIR: &str = "private-subaccounts";
const SUB_FILE: &str = "private-subaccounts/subaccounts.sqlite3";
const MAX_CONTROL_BODY: usize = 65_536;
const SCALE_DECIMALS: usize = 32;
const MAX_LIVE_TTL_NS: i64 = 8 * 3600 * 1_000_000_000;
const MAX_LIVE_SKEW_NS: i64 = 30 * 1_000_000_000;
const DEFAULT_BROKER_SNAPSHOT_MAX_AGE_MS: i64 = 360_000;
const EXTERNAL_BUCKET_ID: &str = "__external_unassigned__";

const FULL_SCHEMA_SQL: &str = r#"
PRAGMA journal_mode=WAL;
PRAGMA synchronous=FULL;
PRAGMA foreign_keys=ON;

CREATE TABLE IF NOT EXISTS risk_profiles (
    risk_profile_id TEXT NOT NULL,
    version INTEGER NOT NULL,
    digest TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    created_ns INTEGER NOT NULL,
    PRIMARY KEY (risk_profile_id, version)
);

CREATE TABLE IF NOT EXISTS entity_accounts (
    account_id TEXT PRIMARY KEY,
    environment TEXT NOT NULL,
    currency TEXT NOT NULL,
    verified_capital TEXT NOT NULL,
    unallocated_cash TEXT NOT NULL,
    execution_enabled INTEGER NOT NULL DEFAULT 0,
    risk_profile_id TEXT,
    risk_profile_version INTEGER,
    risk_profile_digest TEXT,
    equity_peak TEXT NOT NULL,
    day_key TEXT NOT NULL,
    day_start_equity TEXT NOT NULL,
    reconciliation_clean INTEGER NOT NULL DEFAULT 1,
    reconciliation_reason TEXT,
    external_quarantined INTEGER NOT NULL DEFAULT 0,
    updated_ns INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS virtual_sub_accounts (
    account_id TEXT NOT NULL,
    sub_account_id TEXT NOT NULL,
    strategy_version_ref TEXT,
    risk_profile_id TEXT,
    risk_profile_version INTEGER,
    risk_profile_digest TEXT,
    allocated_capital TEXT NOT NULL,
    available_cash TEXT NOT NULL,
    reserved_cash TEXT NOT NULL,
    realized_pnl TEXT NOT NULL,
    gross_realized_pnl TEXT NOT NULL,
    fees_paid TEXT NOT NULL,
    execution_enabled INTEGER NOT NULL DEFAULT 0,
    equity_peak TEXT NOT NULL,
    day_key TEXT NOT NULL,
    day_start_equity TEXT NOT NULL,
    updated_ns INTEGER NOT NULL,
    PRIMARY KEY (account_id, sub_account_id),
    FOREIGN KEY (account_id) REFERENCES entity_accounts(account_id)
);

CREATE TABLE IF NOT EXISTS external_unassigned_ledger (
    account_id TEXT PRIMARY KEY,
    cash TEXT NOT NULL,
    realized_pnl TEXT NOT NULL,
    gross_realized_pnl TEXT NOT NULL,
    fees_paid TEXT NOT NULL,
    net_adjustments TEXT NOT NULL,
    events_json TEXT NOT NULL,
    updated_ns INTEGER NOT NULL,
    FOREIGN KEY (account_id) REFERENCES entity_accounts(account_id)
);

CREATE TABLE IF NOT EXISTS sub_account_lots (
    lot_id INTEGER PRIMARY KEY AUTOINCREMENT,
    account_id TEXT NOT NULL,
    bucket_id TEXT NOT NULL,
    fill_id TEXT NOT NULL,
    at_ms INTEGER NOT NULL,
    instrument_symbol TEXT NOT NULL,
    asset TEXT NOT NULL,
    currency TEXT NOT NULL,
    multiplier TEXT NOT NULL,
    remaining_qty TEXT NOT NULL,
    entry_price TEXT NOT NULL,
    entry_fee_remaining TEXT NOT NULL,
    FOREIGN KEY (account_id) REFERENCES entity_accounts(account_id)
);

CREATE TABLE IF NOT EXISTS instrument_marks (
    account_id TEXT NOT NULL,
    instrument_symbol TEXT NOT NULL,
    mark_price TEXT NOT NULL,
    observed_ns INTEGER NOT NULL,
    PRIMARY KEY (account_id, instrument_symbol),
    FOREIGN KEY (account_id) REFERENCES entity_accounts(account_id)
);

CREATE TABLE IF NOT EXISTS order_reservations (
    tracking_id TEXT PRIMARY KEY,
    account_id TEXT NOT NULL,
    sub_account_id TEXT NOT NULL,
    instrument_symbol TEXT NOT NULL,
    side TEXT NOT NULL,
    quantity INTEGER NOT NULL,
    filled_quantity INTEGER NOT NULL DEFAULT 0,
    limit_price TEXT NOT NULL,
    multiplier TEXT NOT NULL,
    reserved_notional TEXT NOT NULL,
    reserved_cash TEXT NOT NULL,
    status TEXT NOT NULL,
    day_key TEXT NOT NULL,
    signal_ns INTEGER NOT NULL,
    quote_ns INTEGER NOT NULL,
    parent_profile_digest TEXT NOT NULL,
    child_profile_digest TEXT NOT NULL,
    created_ns INTEGER NOT NULL,
    updated_ns INTEGER NOT NULL,
    FOREIGN KEY (account_id, sub_account_id)
        REFERENCES virtual_sub_accounts(account_id, sub_account_id)
);

CREATE INDEX IF NOT EXISTS idx_reservations_account_status
    ON order_reservations(account_id, status);
CREATE INDEX IF NOT EXISTS idx_reservations_account_day
    ON order_reservations(account_id, day_key);

CREATE TABLE IF NOT EXISTS stop_new_orders_fences (
    scope TEXT NOT NULL,
    account_id TEXT NOT NULL,
    sub_account_id TEXT NOT NULL,
    active INTEGER NOT NULL,
    allow_close_only INTEGER NOT NULL DEFAULT 0,
    operator TEXT NOT NULL,
    reason TEXT NOT NULL,
    triggered_at_ns INTEGER NOT NULL,
    cleared_at_ns INTEGER,
    cleared_by TEXT,
    PRIMARY KEY (scope, account_id, sub_account_id)
);

CREATE TABLE IF NOT EXISTS fence_history (
    history_id INTEGER PRIMARY KEY AUTOINCREMENT,
    action TEXT NOT NULL,
    scope TEXT NOT NULL,
    account_id TEXT NOT NULL,
    sub_account_id TEXT NOT NULL,
    allow_close_only INTEGER NOT NULL,
    operator TEXT NOT NULL,
    reason TEXT NOT NULL,
    event_ns INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS risk_audit_log (
    audit_id INTEGER PRIMARY KEY AUTOINCREMENT,
    tracking_id TEXT NOT NULL,
    evaluated_at_ns INTEGER NOT NULL,
    account_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    sub_account_id TEXT NOT NULL,
    instrument_symbol TEXT NOT NULL,
    side TEXT NOT NULL,
    quantity INTEGER NOT NULL,
    limit_price TEXT NOT NULL,
    order_notional TEXT NOT NULL,
    decision TEXT NOT NULL,
    reason TEXT NOT NULL,
    parent_profile_id TEXT,
    parent_profile_version INTEGER,
    parent_profile_digest TEXT,
    child_profile_id TEXT,
    child_profile_version INTEGER,
    child_profile_digest TEXT,
    inputs_json TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS entity_connection_status (
    account_id TEXT PRIMARY KEY,
    venue TEXT NOT NULL,
    connection_state TEXT NOT NULL DEFAULT 'disconnected',
    read_only_market_gateway INTEGER NOT NULL DEFAULT 1,
    preflight_passed INTEGER NOT NULL DEFAULT 0,
    preflight_digest TEXT,
    preflight_at_ns INTEGER,
    last_heartbeat_ns INTEGER,
    updated_ns INTEGER NOT NULL,
    FOREIGN KEY (account_id) REFERENCES entity_accounts(account_id)
);

CREATE TABLE IF NOT EXISTS entity_broker_snapshots (
    account_id TEXT PRIMARY KEY,
    account_type TEXT,
    base_currency TEXT,
    net_liquidation TEXT,
    cash_balance TEXT,
    settled_cash TEXT,
    available_funds TEXT,
    excess_liquidity TEXT,
    unrealized_pnl TEXT,
    position_count INTEGER,
    open_order_count INTEGER,
    as_of_ms INTEGER,
    max_age_ms INTEGER NOT NULL DEFAULT 360000,
    funding_verified INTEGER NOT NULL DEFAULT 0,
    funding_unverified_reason TEXT,
    broker_reconciled INTEGER NOT NULL DEFAULT 0,
    updated_ns INTEGER NOT NULL,
    FOREIGN KEY (account_id) REFERENCES entity_accounts(account_id)
);

CREATE TABLE IF NOT EXISTS entity_live_grants (
    account_id TEXT PRIMARY KEY,
    operator TEXT NOT NULL,
    parent_profile_digest TEXT NOT NULL,
    issued_ns INTEGER NOT NULL,
    armed_ns INTEGER NOT NULL,
    expires_ns INTEGER NOT NULL,
    persistent INTEGER NOT NULL DEFAULT 0,
    account_subject TEXT,
    revoked INTEGER NOT NULL DEFAULT 0,
    updated_ns INTEGER NOT NULL,
    FOREIGN KEY (account_id) REFERENCES entity_accounts(account_id)
);

CREATE TABLE IF NOT EXISTS entity_live_grant_history (
    history_id INTEGER PRIMARY KEY AUTOINCREMENT,
    action TEXT NOT NULL,
    account_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    operator TEXT NOT NULL,
    parent_profile_digest TEXT,
    account_subject TEXT,
    persistent INTEGER NOT NULL DEFAULT 0,
    issued_ns INTEGER,
    expires_ns INTEGER,
    reason TEXT NOT NULL,
    event_ns INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS subaccount_strategy_bindings (
    account_id TEXT NOT NULL,
    sub_account_id TEXT NOT NULL,
    binding_revision INTEGER NOT NULL DEFAULT 1,
    strategy_id TEXT,
    strategy_version TEXT,
    strategy_digest TEXT,
    execution_mode TEXT NOT NULL DEFAULT 'disabled',
    switch_state TEXT NOT NULL DEFAULT 'steady',
    pending_strategy_id TEXT,
    pending_strategy_version TEXT,
    pending_strategy_digest TEXT,
    legacy_strategy_ref TEXT,
    legacy_positions_json TEXT NOT NULL DEFAULT '{}',
    last_consumed_signal_ns INTEGER NOT NULL DEFAULT 0,
    last_signal_json TEXT,
    block_reason TEXT,
    updated_ns INTEGER NOT NULL,
    PRIMARY KEY (account_id, sub_account_id),
    FOREIGN KEY (account_id, sub_account_id)
        REFERENCES virtual_sub_accounts(account_id, sub_account_id)
);

CREATE TABLE IF NOT EXISTS strategy_catalog_sync (
    strategy_id TEXT NOT NULL,
    strategy_version TEXT NOT NULL,
    strategy_digest TEXT NOT NULL,
    synced_ns INTEGER NOT NULL,
    PRIMARY KEY (strategy_id, strategy_version)
);

CREATE TABLE IF NOT EXISTS coordinated_parent_orders (
    parent_tracking_id TEXT PRIMARY KEY,
    account_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    cycle_id TEXT NOT NULL,
    instrument_symbol TEXT NOT NULL,
    side TEXT NOT NULL,
    total_quantity INTEGER NOT NULL,
    filled_quantity INTEGER NOT NULL DEFAULT 0,
    limit_price TEXT NOT NULL,
    multiplier TEXT NOT NULL,
    status TEXT NOT NULL,
    broker_order_id TEXT,
    children_json TEXT NOT NULL,
    total_broker_fee TEXT NOT NULL DEFAULT '0',
    fee_remainder_log_json TEXT NOT NULL DEFAULT '[]',
    created_ns INTEGER NOT NULL,
    updated_ns INTEGER NOT NULL,
    FOREIGN KEY (account_id) REFERENCES entity_accounts(account_id)
);

CREATE INDEX IF NOT EXISTS idx_parent_orders_account_status
    ON coordinated_parent_orders(account_id, status);

CREATE TABLE IF NOT EXISTS coordinated_fill_receipts (
    account_id TEXT NOT NULL,
    broker_fill_id TEXT NOT NULL,
    parent_tracking_id TEXT,
    instrument_symbol TEXT NOT NULL,
    side TEXT NOT NULL,
    filled_quantity INTEGER NOT NULL,
    fill_price TEXT NOT NULL,
    broker_fee TEXT,
    fee_quantum TEXT,
    at_ms INTEGER NOT NULL,
    attribution_source TEXT NOT NULL,
    apportionment_json TEXT NOT NULL,
    recorded_ns INTEGER NOT NULL,
    PRIMARY KEY (account_id, broker_fill_id),
    FOREIGN KEY (account_id) REFERENCES entity_accounts(account_id)
);

CREATE TABLE IF NOT EXISTS symbol_quarantine_fences (
    account_id TEXT NOT NULL,
    instrument_symbol TEXT NOT NULL,
    active INTEGER NOT NULL DEFAULT 1,
    reason TEXT NOT NULL,
    detected_at_ns INTEGER NOT NULL,
    cleared_at_ns INTEGER,
    cleared_by TEXT,
    PRIMARY KEY (account_id, instrument_symbol),
    FOREIGN KEY (account_id) REFERENCES entity_accounts(account_id)
);

CREATE TABLE IF NOT EXISTS coordinator_cycle_decisions (
    decision_id INTEGER PRIMARY KEY AUTOINCREMENT,
    cycle_id TEXT NOT NULL,
    account_id TEXT NOT NULL,
    sub_account_id TEXT NOT NULL,
    instrument_symbol TEXT NOT NULL,
    signal_ts_ns INTEGER NOT NULL,
    target_shares INTEGER NOT NULL,
    held_shares INTEGER NOT NULL,
    delta_shares INTEGER NOT NULL,
    reference_price TEXT,
    outcome TEXT NOT NULL,
    reason TEXT NOT NULL,
    parent_tracking_id TEXT,
    child_tracking_id TEXT,
    created_ns INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS attribution_snapshots (
    record_id INTEGER PRIMARY KEY AUTOINCREMENT,
    account_id TEXT NOT NULL,
    sub_account_id TEXT,
    venue_bucket TEXT NOT NULL,
    strategy_version_ref TEXT,
    instrument_symbol TEXT NOT NULL,
    event_ref TEXT NOT NULL,
    at_ns INTEGER NOT NULL,
    target_shares INTEGER,
    filled_shares INTEGER NOT NULL DEFAULT 0,
    fill_price TEXT,
    fee TEXT,
    fee_known INTEGER NOT NULL DEFAULT 1,
    quote_known INTEGER NOT NULL DEFAULT 1,
    realized_pnl TEXT,
    note TEXT,
    UNIQUE(account_id, venue_bucket, event_ref)
);
"#;

// --- Exact 32-decimal-place BigInt Fixed-Point Arithmetic (Zero Float) ---

#[derive(Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
struct ScaledDec(BigInt);

fn scale_factor() -> &'static BigInt {
    static FACTOR: LazyLock<BigInt> =
        LazyLock::new(|| BigInt::parse_bytes(b"100000000000000000000000000000000", 10).unwrap());
    &FACTOR
}

impl ScaledDec {
    fn zero() -> Self {
        Self(BigInt::zero())
    }

    fn one() -> Self {
        Self(scale_factor().clone())
    }

    fn bps_divisor() -> Self {
        Self(scale_factor() * BigInt::from(10_000_i64))
    }

    fn from_i64(v: i64) -> Self {
        Self(BigInt::from(v) * scale_factor())
    }

    fn parse(raw: &str) -> Result<Self, &'static str> {
        static AMOUNT_RE: LazyLock<Regex> =
            LazyLock::new(|| Regex::new(r"^-?(0|[1-9][0-9]{0,47})(\.[0-9]{1,32})?$").unwrap());
        if !AMOUNT_RE.is_match(raw) {
            return Err("invalid exact decimal");
        }
        let (neg, body) = match raw.strip_prefix('-') {
            Some(rest) => (true, rest),
            None => (false, raw),
        };
        let (int_part, frac_part) = body.split_once('.').unwrap_or((body, ""));
        let mut digits = String::with_capacity(int_part.len() + SCALE_DECIMALS);
        digits.push_str(int_part);
        digits.push_str(frac_part);
        for _ in 0..(SCALE_DECIMALS - frac_part.len()) {
            digits.push('0');
        }
        let parsed = BigInt::parse_bytes(digits.as_bytes(), 10).ok_or("invalid decimal digits")?;
        if parsed.is_zero() {
            Ok(Self::zero())
        } else if neg {
            Ok(Self(-parsed))
        } else {
            Ok(Self(parsed))
        }
    }

    fn from_money(m: &MoneyText) -> Result<Self, &'static str> {
        Self::parse(m.as_str())
    }

    fn is_zero(&self) -> bool {
        self.0.is_zero()
    }

    fn is_negative(&self) -> bool {
        self.0.sign() == Sign::Minus
    }

    fn is_positive(&self) -> bool {
        self.0.sign() == Sign::Plus
    }

    fn abs(&self) -> Self {
        if self.is_negative() {
            Self(-&self.0)
        } else {
            self.clone()
        }
    }

    fn add(&self, other: &Self) -> Self {
        Self(&self.0 + &other.0)
    }

    fn sub(&self, other: &Self) -> Self {
        Self(&self.0 - &other.0)
    }

    fn quote_amount(&self, price: &Self, multiplier: &Self) -> Self {
        // Keep the entire signed product until the fixed-scale reporting boundary.
        Self((&self.0 * &price.0 * &multiplier.0) / (scale_factor() * scale_factor()))
    }

    fn mul_nonneg_floor(&self, other: &Self) -> Self {
        Self((&self.0 * &other.0) / scale_factor())
    }

    fn ratio_alloc_floor(&self, ratio: &Self, quantum: &Self) -> Result<Self, &'static str> {
        if self.is_negative() || ratio.is_negative() || !quantum.is_positive() {
            return Err("invalid ratio allocation operands");
        }
        let raw_scaled = (&self.0 * &ratio.0) / scale_factor();
        let units = &raw_scaled / &quantum.0;
        Ok(Self(units * &quantum.0))
    }

    fn drawdown_bps_floor(&self, peak: &Self) -> Option<Self> {
        if !peak.is_positive() {
            return None;
        }
        if self >= peak {
            return Some(Self::zero());
        }
        let diff = peak.sub(self);
        let scaled_bps = (&diff.0 * BigInt::from(10_000_i64) * scale_factor()) / &peak.0;
        Some(Self(scaled_bps))
    }

    fn to_canonical_string(&self) -> String {
        if self.0.is_zero() {
            return "0".to_owned();
        }
        let neg = self.is_negative();
        let mag = if neg { -&self.0 } else { self.0.clone() };
        let s = mag.to_str_radix(10);
        let (int_str, frac_str) = if s.len() <= SCALE_DECIMALS {
            let mut padded = "0".repeat(SCALE_DECIMALS - s.len());
            padded.push_str(&s);
            ("0".to_owned(), padded)
        } else {
            let split_at = s.len() - SCALE_DECIMALS;
            (s[..split_at].to_owned(), s[split_at..].to_owned())
        };
        let trimmed_frac = frac_str.trim_end_matches('0');
        let prefix = if neg { "-" } else { "" };
        if trimmed_frac.is_empty() {
            format!("{prefix}{int_str}")
        } else {
            format!("{prefix}{int_str}.{trimmed_frac}")
        }
    }

    fn to_money_text(&self) -> Result<MoneyText, ApiError> {
        MoneyText::try_from(self.to_canonical_string()).map_err(|_| unavailable())
    }
}

fn parse_db_money(raw: &str) -> Result<MoneyText, ApiError> {
    ScaledDec::parse(raw)
        .map_err(|_| unavailable())?
        .to_money_text()
}

// --- Validators & Errors ---

fn unavailable() -> ApiError {
    error(
        StatusCode::SERVICE_UNAVAILABLE,
        "subaccounts_unavailable",
        "Subaccount store unavailable",
    )
}

fn disabled_err() -> ApiError {
    error(
        StatusCode::SERVICE_UNAVAILABLE,
        "subaccounts_disabled",
        "Private accounts API is disabled",
    )
}

fn bad_request(code: &str, msg: &str) -> ApiError {
    error(StatusCode::BAD_REQUEST, code, msg)
}

fn conflict(code: &str, msg: &str) -> ApiError {
    error(StatusCode::CONFLICT, code, msg)
}

fn not_found(code: &str, msg: &str) -> ApiError {
    error(StatusCode::NOT_FOUND, code, msg)
}

fn forbidden(code: &str, msg: &str) -> ApiError {
    error(StatusCode::FORBIDDEN, code, msg)
}

fn valid_hex64(s: &str) -> bool {
    s.len() == 64
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn valid_ref_token(s: &str) -> bool {
    static REF_RE: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"^[A-Za-z0-9][A-Za-z0-9_./:@-]{0,78}$").unwrap());
    REF_RE.is_match(s) && validate::label(s)
}

fn valid_profile_id(s: &str) -> bool {
    static PROF_RE: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"^[a-z][a-z0-9_.-]{0,63}$").unwrap());
    PROF_RE.is_match(s) && valid_ref_token(s)
}

fn valid_strategy_id(s: &str) -> bool {
    static STRAT_RE: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"^[a-z][a-z0-9_.-]{0,78}$").unwrap());
    STRAT_RE.is_match(s) && valid_ref_token(s)
}

fn valid_strategy_version(s: &str) -> bool {
    static VER_RE: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,31}$").unwrap());
    VER_RE.is_match(s) && valid_ref_token(s)
}

fn valid_currency(s: &str) -> bool {
    (2..=15).contains(&s.len())
        && s.as_bytes()[0].is_ascii_uppercase()
        && s.bytes()
            .all(|v| v.is_ascii_uppercase() || v.is_ascii_digit())
}

fn valid_environment(s: &str) -> bool {
    matches!(s, "simulate" | "paper" | "live")
}

fn utc_day_key(now_ns: i64) -> String {
    let secs = now_ns.div_euclid(1_000_000_000);
    chrono::DateTime::from_timestamp(secs, 0)
        .unwrap_or_else(Utc::now)
        .date_naive()
        .to_string()
}

fn now_ns() -> i64 {
    Utc::now()
        .timestamp_nanos_opt()
        .unwrap_or_else(|| Utc::now().timestamp_millis() * 1_000_000)
}

fn open_subaccount_db(root: &Path, create: bool) -> Result<Option<Connection>, ApiError> {
    if !root.is_absolute() {
        return Err(unavailable());
    }
    let Some(dir) = read_store::private_directory(root, Path::new(SUB_DIR), create)
        .map_err(|_| unavailable())?
    else {
        return Ok(None);
    };
    for suffix in ["", "-wal", "-shm", "-journal"] {
        match statat(
            &dir,
            format!("subaccounts.sqlite3{suffix}"),
            AtFlags::SYMLINK_NOFOLLOW,
        ) {
            Ok(st)
                if st.st_uid == rustix::process::geteuid().as_raw()
                    && st.st_mode & 0o077 == 0
                    && st.st_nlink == 1
                    && FileType::from_raw_mode(st.st_mode) == FileType::RegularFile => {}
            Err(rustix::io::Errno::NOENT) if suffix.is_empty() && !create => return Ok(None),
            Err(rustix::io::Errno::NOENT) => {}
            _ => return Err(unavailable()),
        }
    }
    if create {
        let canonical_root = fs::canonicalize(root).map_err(|_| unavailable())?;
        let db_file = canonical_root.join(SUB_FILE);
        let existed = db_file.exists();
        let conn = read_store::open_queue(root, Path::new(SUB_FILE)).map_err(|_| unavailable())?;
        if !existed {
            fs::set_permissions(&db_file, fs::Permissions::from_mode(0o600))
                .map_err(|_| unavailable())?;
        }
        conn.execute_batch(FULL_SCHEMA_SQL)
            .map_err(|_| unavailable())?;
        ensure_live_grant_columns(&conn)?;
        for suffix in ["-wal", "-shm"] {
            let sidecar = canonical_root.join(format!("{SUB_FILE}{suffix}"));
            if sidecar.exists() {
                let _ = fs::set_permissions(&sidecar, fs::Permissions::from_mode(0o600));
            }
        }
        Ok(Some(conn))
    } else {
        let Some(conn) = read_store::open(root, Path::new(SUB_FILE)).map_err(|_| unavailable())?
        else {
            return Ok(None);
        };
        conn.execute_batch("PRAGMA query_only=ON; PRAGMA trusted_schema=OFF;")
            .map_err(|_| unavailable())?;
        Ok(Some(conn))
    }
}

fn has_column(db: &Connection, table: &str, column: &str) -> Result<bool, ApiError> {
    if !matches!(table, "entity_live_grants" | "order_reservations") {
        return Err(unavailable());
    }
    let sql = format!("PRAGMA table_info({table})");
    let mut stmt = db.prepare(&sql).map_err(|_| unavailable())?;
    let mut rows = stmt.query([]).map_err(|_| unavailable())?;
    while let Some(row) = rows.next().map_err(|_| unavailable())? {
        let name: String = row.get(1).map_err(|_| unavailable())?;
        if name == column {
            return Ok(true);
        }
    }
    Ok(false)
}

fn ensure_live_grant_columns(conn: &Connection) -> Result<(), ApiError> {
    if !read_store::has_table(conn, "entity_live_grants").map_err(|_| unavailable())? {
        return Ok(());
    }
    if !has_column(conn, "entity_live_grants", "persistent")? {
        conn.execute(
            "ALTER TABLE entity_live_grants ADD COLUMN persistent INTEGER NOT NULL DEFAULT 0",
            [],
        )
        .map_err(|_| unavailable())?;
    }
    if !has_column(conn, "entity_live_grants", "account_subject")? {
        conn.execute(
            "ALTER TABLE entity_live_grants ADD COLUMN account_subject TEXT",
            [],
        )
        .map_err(|_| unavailable())?;
    }
    Ok(())
}

fn bound_account_subject(db: &Connection, account_id: &str) -> Result<Option<String>, ApiError> {
    if !read_store::has_table(db, "ibkr_entity_bindings").map_err(|_| unavailable())? {
        return Ok(None);
    }
    db.query_row(
        "SELECT subject FROM ibkr_entity_bindings WHERE account_id = ?1",
        [account_id],
        |r| r.get(0),
    )
    .optional()
    .map_err(|_| unavailable())
}

#[allow(clippy::too_many_arguments)]
fn record_live_grant_audit(
    db: &Connection,
    action: &str,
    account_id: &str,
    environment: &str,
    operator: &str,
    parent_profile_digest: Option<&str>,
    account_subject: Option<&str>,
    persistent: bool,
    issued_ns: Option<i64>,
    expires_ns: Option<i64>,
    reason: &str,
    event_ns: i64,
) -> Result<(), ApiError> {
    if !read_store::has_table(db, "entity_live_grant_history").map_err(|_| unavailable())? {
        return Ok(());
    }
    db.execute(
        "INSERT INTO entity_live_grant_history (
            action, account_id, environment, operator,
            parent_profile_digest, account_subject, persistent,
            issued_ns, expires_ns, reason, event_ns
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
        params![
            action,
            account_id,
            environment,
            operator,
            parent_profile_digest,
            account_subject,
            i64::from(persistent),
            issued_ns,
            expires_ns,
            reason,
            event_ns,
        ],
    )
    .map_err(|_| unavailable())?;
    Ok(())
}

// --- Public OpenAPI Wire Types (Zero Float) ---

#[derive(Default, Deserialize, IntoParams)]
#[serde(deny_unknown_fields)]
#[into_params(parameter_in = Query)]
pub(crate) struct SubAccountOverviewQuery {
    /// Optional neutral entity account alias (never a raw brokerage account number).
    pub(crate) account: Option<String>,
    /// Optional environment filter: simulate, paper, or live.
    pub(crate) environment: Option<String>,
}

#[derive(Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct SubAccountOverview {
    pub state: String,
    pub generated_ms: i64,
    pub global_fence: Option<StopFenceView>,
    pub entities: Vec<EntityAccountView>,
}

#[derive(Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct EntityConnectionView {
    pub venue: String,
    pub state: String,
    pub read_only_market_gateway: bool,
    pub preflight_passed: bool,
    pub preflight_digest: Option<String>,
    pub last_heartbeat_ns: Option<i64>,
}

#[derive(Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct RiskProfileSpec {
    pub risk_profile_id: String,
    pub version: u32,
    pub max_order_notional: MoneyText,
    pub max_gross_exposure: MoneyText,
    pub max_daily_buy_notional: MoneyText,
    pub max_daily_orders: u32,
    pub max_daily_loss: MoneyText,
    pub max_drawdown_bps: MoneyText,
    pub max_quote_age_ns: i64,
    pub max_signal_age_ns: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_symbol_notional: Option<MoneyText>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_symbol_weight: Option<MoneyText>,
    #[serde(default)]
    pub emergency_disabled: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub digest: Option<String>,
}

#[derive(Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct BoundRiskProfileView {
    pub risk_profile_id: String,
    pub version: u32,
    pub digest: String,
    pub max_order_notional: MoneyText,
    pub max_gross_exposure: MoneyText,
    pub max_daily_buy_notional: MoneyText,
    pub max_daily_orders: u32,
    pub max_daily_loss: MoneyText,
    pub max_drawdown_bps: MoneyText,
    pub max_quote_age_ns: i64,
    pub max_signal_age_ns: i64,
    pub max_symbol_notional: Option<MoneyText>,
    pub max_symbol_weight: Option<MoneyText>,
    pub emergency_disabled: bool,
}

#[derive(Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct RiskUtilizationView {
    pub daily_orders_used: u32,
    pub max_daily_orders: Option<u32>,
    pub daily_buy_notional_used: MoneyText,
    pub max_daily_buy_notional: Option<MoneyText>,
    pub gross_exposure: MoneyText,
    pub max_gross_exposure: Option<MoneyText>,
    pub current_drawdown_bps: Option<MoneyText>,
    pub max_drawdown_bps: Option<MoneyText>,
}

#[derive(Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct StopFenceView {
    pub scope: String,
    pub account_id: String,
    pub sub_account_id: String,
    pub active: bool,
    pub allow_close_only: bool,
    pub operator: String,
    pub reason: String,
    pub triggered_at_ns: i64,
}

#[derive(Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct SubAccountSignalView {
    pub cycle_id: String,
    pub symbol: String,
    pub signal_ts_ns: i64,
    pub target_shares: i64,
    pub active_held_shares: i64,
    pub delta_shares: i64,
    pub reference_price: Option<MoneyText>,
}

#[derive(Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct SubAccountHoldingView {
    pub symbol: String,
    pub asset: String,
    pub currency: String,
    pub quantity: MoneyText,
    /// Native whole-contract units or shares. No margin inference from entry cost.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quantity_unit: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub multiplier: Option<MoneyText>,
    /// Signed local quote value. For options this is premium, not underlying exposure.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mark_amount: Option<MoneyText>,
    pub cost_basis: MoneyText,
    pub mark_price: Option<MoneyText>,
    pub market_value: Option<MoneyText>,
    pub unrealized_pnl: Option<MoneyText>,
}

#[derive(Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct VirtualSubAccountView {
    pub sub_account_id: String,
    pub allocated_capital: MoneyText,
    pub available_cash: MoneyText,
    pub reserved_cash: MoneyText,
    pub cost_basis: MoneyText,
    pub equity: Option<MoneyText>,
    pub equity_peak: MoneyText,
    pub realized_pnl: MoneyText,
    pub unrealized_pnl: Option<MoneyText>,
    pub fees_paid: MoneyText,
    pub execution_mode: String,
    pub execution_enabled: bool,
    pub switch_state: String,
    pub binding_revision: u32,
    pub strategy_version_ref: Option<String>,
    pub strategy_digest: Option<String>,
    pub pending_strategy_ref: Option<String>,
    pub pending_strategy_digest: Option<String>,
    pub legacy_strategy_ref: Option<String>,
    pub legacy_positions: BTreeMap<String, MoneyText>,
    pub risk_profile: Option<BoundRiskProfileView>,
    pub risk_utilization: RiskUtilizationView,
    pub latest_signal: Option<SubAccountSignalView>,
    pub block_reasons: Vec<String>,
    pub positions: Vec<SubAccountHoldingView>,
}

#[derive(Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct EntityBrokerValuationView {
    /// "fresh", "stale", or "missing". Distinguishes missing/expired snapshots from true "0".
    pub freshness: String,
    /// True when snapshot is non-missing and includes account_type, base_currency, net_liquidation,
    /// cash_balance, available_funds, and excess_liquidity.
    pub complete: bool,
    pub missing_fields: Vec<String>,
    pub account_type: Option<String>,
    pub base_currency: Option<String>,
    pub as_of_ms: Option<i64>,
    pub max_age_ms: i64,
    /// Broker NetLiquidation in base_currency (preserves positive, "0", and negative equity).
    pub net_liquidation: Option<MoneyText>,
    /// Broker TotalCashValue in base_currency (preserves negative Margin cash).
    pub cash_balance: Option<MoneyText>,
    pub settled_cash: Option<MoneyText>,
    pub available_funds: Option<MoneyText>,
    pub excess_liquidity: Option<MoneyText>,
    pub unrealized_pnl: Option<MoneyText>,
    pub position_count: Option<u64>,
    pub open_order_count: Option<u64>,
}

#[derive(Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct EntityFundingVerificationView {
    /// "verified" or "unverified"
    pub status: String,
    pub verified: bool,
    /// Machine-readable reason when initial funding is unverified (e.g. "account_type_not_cash").
    pub reason: Option<String>,
    /// Operator-facing ASCII summary distinguishing Cash capital eligibility from broker valuation.
    pub message: String,
}

#[derive(Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct EntityReconciliationView {
    pub clean: bool,
    pub invariant_holds: bool,
    /// Internal capital-tree conservation status: "balanced", "zero_capital_placeholder", or "imbalanced".
    pub internal_tree_status: String,
    /// True only when verified internal ledger capital/positions are reconciled with a fresh broker snapshot.
    pub broker_reconciled: bool,
    /// Broker reconciliation status: "reconciled", "unverified_funding", "pending_broker_snapshot",
    /// "stale_broker_snapshot", "discrepancy", or "quarantined".
    pub broker_status: String,
    pub reason: Option<String>,
    pub external_quarantined: bool,
    pub quarantined_symbols: Vec<String>,
    pub external_unassigned_cash: MoneyText,
    pub external_unassigned_cost_basis: MoneyText,
    pub external_unassigned_positions: BTreeMap<String, MoneyText>,
}

#[derive(Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct EntityAccountView {
    pub account_id: String,
    pub environment: String,
    pub currency: String,
    pub portfolio_mode: String,
    pub connection: EntityConnectionView,
    pub broker_valuation: EntityBrokerValuationView,
    pub initial_funding: EntityFundingVerificationView,
    pub verified_capital: MoneyText,
    pub allocated_capital: MoneyText,
    pub unallocated_cash: MoneyText,
    pub entity_cash: MoneyText,
    pub reserved_cash: MoneyText,
    pub cost_basis: MoneyText,
    pub equity: Option<MoneyText>,
    pub equity_peak: MoneyText,
    pub realized_pnl: MoneyText,
    pub unrealized_pnl: Option<MoneyText>,
    pub fees_paid: MoneyText,
    pub execution_mode: String,
    pub execution_enabled: bool,
    pub live_authorized: bool,
    #[serde(default)]
    pub live_grant_persistent: bool,
    /// "none", "temporary", or "persistent"
    #[serde(default = "default_live_grant_mode")]
    pub live_grant_mode: String,
    pub live_grant_expires_ns: Option<i64>,
    pub block_reasons: Vec<String>,
    pub risk_profile: Option<BoundRiskProfileView>,
    pub risk_utilization: RiskUtilizationView,
    pub reconciliation: EntityReconciliationView,
    pub active_fences: Vec<StopFenceView>,
    pub sub_accounts: Vec<VirtualSubAccountView>,
}

fn default_live_grant_mode() -> String {
    "none".to_owned()
}

#[derive(Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct CoordinatedChildLegView {
    pub sub_account_id: String,
    pub child_tracking_id: String,
    pub requested_quantity: i64,
    pub filled_quantity: i64,
    pub apportioned_fee: MoneyText,
    pub priority: i64,
    pub strategy_version_ref: Option<String>,
}

#[derive(Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct CoordinatedOrderView {
    pub parent_tracking_id: String,
    pub cycle_id: String,
    pub symbol: String,
    pub side: String,
    pub total_quantity: i64,
    pub filled_quantity: i64,
    pub limit_price: MoneyText,
    pub status: String,
    pub broker_order_id: Option<String>,
    pub total_broker_fee: MoneyText,
    pub children: Vec<CoordinatedChildLegView>,
    pub created_ns: i64,
    pub updated_ns: i64,
}

#[derive(Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct OpenReservationView {
    pub tracking_id: String,
    pub account_id: String,
    pub sub_account_id: String,
    pub symbol: String,
    pub side: String,
    pub quantity: i64,
    pub filled_quantity: i64,
    pub limit_price: MoneyText,
    pub reserved_cash: MoneyText,
    pub status: String,
}

#[derive(Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct FillChildAllocationView {
    pub sub_account_id: String,
    pub child_tracking_id: String,
    pub filled_shares: i64,
    pub apportioned_fee: MoneyText,
    pub received_fee_remainder_units: i64,
}

#[derive(Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct ApportionedFillView {
    pub broker_fill_id: String,
    pub parent_tracking_id: Option<String>,
    pub symbol: String,
    pub side: String,
    pub filled_quantity: i64,
    pub fill_price: MoneyText,
    pub broker_fee: Option<MoneyText>,
    pub fee_status: String,
    pub fee_quantum: Option<MoneyText>,
    pub at_ms: i64,
    pub attribution_source: String,
    pub allocations: Vec<FillChildAllocationView>,
}

#[derive(Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct RiskBlockHistoryEntry {
    pub source: String,
    pub tracking_id: Option<String>,
    pub sub_account_id: String,
    pub symbol: String,
    pub side: String,
    pub quantity: i64,
    pub decision: String,
    pub reason: String,
    pub at_ns: i64,
}

#[derive(Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct AttributionBucketView {
    pub venue_bucket: String,
    pub counts_toward_realized_pnl: bool,
    pub completeness_status: String,
    pub unknown_reasons: Vec<String>,
    pub event_count: u64,
    pub filled_event_count: u64,
    pub total_filled_shares_abs: u64,
    /// Exact decimal string when complete, or None whencompleteness_status is "unknown" / hypothetical.
    pub known_fees: Option<MoneyText>,
    /// Exact decimal string when complete, or None when unknown or signal_hypothetical.
    pub net_realized_pnl: Option<MoneyText>,
    pub unrealized_pnl: Option<MoneyText>,
}

#[derive(Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct AttributionBreakdownView {
    pub signal_hypothetical: AttributionBucketView,
    pub backtest: AttributionBucketView,
    pub simulation: AttributionBucketView,
    pub paper: AttributionBucketView,
    pub live: AttributionBucketView,
}

#[derive(Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct DailyAttribution {
    pub date: chrono::NaiveDate,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sub_account_id: Option<String>,
    pub attribution: AttributionBreakdownView,
}

#[derive(Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct EntityAccountDetail {
    pub entity: EntityAccountView,
    pub open_orders: Vec<CoordinatedOrderView>,
    pub active_reservations: Vec<OpenReservationView>,
    pub recent_fills: Vec<ApportionedFillView>,
    pub risk_block_history: Vec<RiskBlockHistoryEntry>,
    pub attribution: AttributionBreakdownView,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub daily_attribution_series: Vec<DailyAttribution>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub daily_attribution_next_cursor: Option<String>,
}

// --- Control Request / Response DTOs ---

#[derive(Deserialize, Serialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct UpsertEntityAccountRequest {
    pub account_id: String,
    pub environment: String,
    pub currency: String,
    pub verified_capital: MoneyText,
    #[serde(default)]
    pub venue: Option<String>,
    #[serde(default = "default_true")]
    pub read_only_market_gateway: bool,
    #[serde(default)]
    pub preflight_passed: Option<bool>,
    #[serde(default)]
    pub preflight_digest: Option<String>,
    #[serde(default)]
    pub initial_funding_verified: Option<bool>,
    #[serde(default, alias = "initial_funding_unverified_reason")]
    pub initial_funding_reason: Option<String>,
    #[serde(default)]
    pub broker_reconciled: Option<bool>,
    #[serde(default)]
    pub broker_valuation: Option<RecordBrokerValuationRequest>,
}

#[derive(Deserialize, Serialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct RecordBrokerValuationRequest {
    #[serde(default)]
    pub account_type: Option<String>,
    #[serde(default)]
    pub base_currency: Option<String>,
    #[serde(default)]
    pub net_liquidation: Option<MoneyText>,
    #[serde(default)]
    pub cash_balance: Option<MoneyText>,
    #[serde(default)]
    pub settled_cash: Option<MoneyText>,
    #[serde(default)]
    pub available_funds: Option<MoneyText>,
    #[serde(default)]
    pub excess_liquidity: Option<MoneyText>,
    #[serde(default)]
    pub unrealized_pnl: Option<MoneyText>,
    #[serde(default)]
    pub position_count: Option<u64>,
    #[serde(default)]
    pub open_order_count: Option<u64>,
    pub as_of_ms: i64,
    #[serde(default)]
    pub max_age_ms: Option<i64>,
    #[serde(default, alias = "initial_funding_unverified_reason")]
    pub initial_funding_reason: Option<String>,
    #[serde(default)]
    pub broker_reconciled: Option<bool>,
}

fn default_true() -> bool {
    true
}

#[derive(Deserialize, Serialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct SubAccountAllocationRequest {
    /// "fixed" or "ratios"
    pub mode: String,
    pub allocations: BTreeMap<String, MoneyText>,
    #[serde(default)]
    pub quantum: Option<MoneyText>,
    #[serde(default)]
    pub merge: bool,
}

#[derive(Deserialize, Serialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct StrategyBindingSpec {
    pub strategy_id: String,
    pub strategy_version: String,
    pub strategy_digest: String,
}

#[derive(Deserialize, Serialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct SubAccountBindingRequest {
    /// "entity" or "sub_account"
    pub target: String,
    #[serde(default)]
    pub sub_account_id: Option<String>,
    #[serde(default)]
    pub dry_run: bool,
    #[serde(default)]
    pub risk_profile: Option<RiskProfileSpec>,
    #[serde(default)]
    pub strategy: Option<StrategyBindingSpec>,
}

#[derive(Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct SubAccountBindingResponse {
    pub valid: bool,
    pub applied: bool,
    pub target: String,
    pub account_id: String,
    pub sub_account_id: Option<String>,
    pub risk_profile_digest: Option<String>,
    pub strategy_version_ref: Option<String>,
    pub dominance_violations: Vec<String>,
    pub state_breaches: Vec<String>,
}

#[derive(Deserialize, Serialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct LiveGrantSpec {
    pub operator: String,
    pub issued_ns: i64,
    /// Required (1..=8h) when `persistent` is false; optional/ignored when `persistent` is true.
    #[serde(default)]
    pub ttl_ns: Option<i64>,
    /// When true, persists Live trade authorization without a fixed expiry until explicitly revoked.
    #[serde(default)]
    pub persistent: bool,
}

#[derive(Deserialize, Serialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct SetExecutionModeRequest {
    /// Optional sub_account_id; omit to set entity-level mode.
    #[serde(default)]
    pub sub_account_id: Option<String>,
    /// "disabled", "signal_only", or "execution_enabled"
    pub mode: String,
    /// Required together when enabling a child. Read all three from the same snapshot.
    #[serde(default)]
    pub strategy_version_ref: Option<String>,
    #[serde(default)]
    pub strategy_digest: Option<String>,
    #[serde(default)]
    pub binding_revision: Option<u32>,
    #[serde(default)]
    pub live_grant: Option<LiveGrantSpec>,
}

#[derive(Deserialize, Serialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct StrategySwitchRequest {
    pub sub_account_id: String,
    /// "begin", "complete", or "abort"
    pub action: String,
    pub operator: String,
    /// Current revision required for begin, complete and abort.
    #[serde(default)]
    pub binding_revision: Option<u32>,
    /// Required for all actions. Complete and abort must repeat the pending target.
    #[serde(default)]
    pub new_strategy: Option<StrategyBindingSpec>,
    /// Required for "complete": "retain_legacy" or "transfer_to_new_binding"
    #[serde(default)]
    pub handoff_mode: Option<String>,
}

#[derive(Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct StrategySwitchView {
    pub account_id: String,
    pub sub_account_id: String,
    pub switch_state: String,
    pub execution_mode: String,
    pub execution_enabled: bool,
    pub binding_revision: u32,
    pub active_strategy_ref: Option<String>,
    pub pending_strategy_ref: Option<String>,
    pub pending_strategy_digest: Option<String>,
    pub legacy_strategy_ref: Option<String>,
    pub legacy_positions: BTreeMap<String, MoneyText>,
    pub in_flight_orders: Vec<OpenReservationView>,
    pub residual_positions: BTreeMap<String, MoneyText>,
    pub daily_orders_used: u32,
    pub daily_buy_notional_used: MoneyText,
    pub day_start_equity: MoneyText,
    pub equity_peak: MoneyText,
    pub handoff_options: Vec<String>,
}

#[derive(Deserialize, Serialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct StopNewOrdersRequest {
    /// "sub_account", "entity", or "global"
    pub scope: String,
    /// "trigger" (default) or "clear"
    #[serde(default = "default_trigger")]
    pub action: String,
    #[serde(default)]
    pub account_id: Option<String>,
    #[serde(default)]
    pub sub_account_id: Option<String>,
    pub operator: String,
    pub reason: String,
    #[serde(default)]
    pub allow_close_only: bool,
}

fn default_trigger() -> String {
    "trigger".to_owned()
}

#[derive(Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct StopNewOrdersResponse {
    pub fence: StopFenceView,
    pub in_flight_open_orders: Vec<OpenReservationView>,
    pub remaining_positions: BTreeMap<String, BTreeMap<String, MoneyText>>,
}

// --- RiskProfile Validation & Exact SHA-256 Digest (Bit-Identical to Python) ---

#[derive(Clone, Debug)]
struct ParsedRiskProfile {
    risk_profile_id: String,
    version: u32,
    max_order_notional: ScaledDec,
    max_gross_exposure: ScaledDec,
    max_daily_buy_notional: ScaledDec,
    max_daily_orders: u32,
    max_daily_loss: ScaledDec,
    max_drawdown_bps: ScaledDec,
    max_quote_age_ns: i64,
    max_signal_age_ns: i64,
    max_symbol_notional: Option<ScaledDec>,
    max_symbol_weight: Option<ScaledDec>,
    emergency_disabled: bool,
    digest: String,
    payload_json: String,
}

impl ParsedRiskProfile {
    fn from_spec(spec: &RiskProfileSpec) -> Result<Self, ApiError> {
        if !valid_profile_id(&spec.risk_profile_id) {
            return Err(bad_request(
                "invalid_risk_profile_id",
                "Invalid risk_profile_id",
            ));
        }
        if !(1..=1_000_000).contains(&spec.version) {
            return Err(bad_request("invalid_version", "version out of range"));
        }
        if spec.max_daily_orders > 1_000_000 {
            return Err(bad_request(
                "invalid_max_daily_orders",
                "max_daily_orders out of range",
            ));
        }
        if !(1..=86_400_000_000_000).contains(&spec.max_quote_age_ns) {
            return Err(bad_request(
                "invalid_max_quote_age_ns",
                "max_quote_age_ns out of range",
            ));
        }
        if !(1..=96 * 3600 * 1_000_000_000).contains(&spec.max_signal_age_ns) {
            return Err(bad_request(
                "invalid_max_signal_age_ns",
                "max_signal_age_ns out of range",
            ));
        }
        let max_order = ScaledDec::from_money(&spec.max_order_notional)
            .map_err(|m| bad_request("invalid_decimal", m))?;
        let max_gross = ScaledDec::from_money(&spec.max_gross_exposure)
            .map_err(|m| bad_request("invalid_decimal", m))?;
        let max_daily_buy = ScaledDec::from_money(&spec.max_daily_buy_notional)
            .map_err(|m| bad_request("invalid_decimal", m))?;
        let max_daily_loss = ScaledDec::from_money(&spec.max_daily_loss)
            .map_err(|m| bad_request("invalid_decimal", m))?;
        let max_dd = ScaledDec::from_money(&spec.max_drawdown_bps)
            .map_err(|m| bad_request("invalid_decimal", m))?;
        if !max_order.is_positive() || !max_gross.is_positive() || !max_dd.is_positive() {
            return Err(bad_request(
                "non_positive_limit",
                "order, gross, and drawdown limits must be > 0",
            ));
        }
        if max_daily_buy.is_negative() || max_daily_loss.is_negative() {
            return Err(bad_request(
                "negative_limit",
                "daily buy and daily loss limits must be >= 0",
            ));
        }
        if max_dd > ScaledDec::bps_divisor() {
            return Err(bad_request(
                "invalid_max_drawdown_bps",
                "max_drawdown_bps must be <= 10000",
            ));
        }
        let max_sym_notional = match &spec.max_symbol_notional {
            Some(m) => {
                let d =
                    ScaledDec::from_money(m).map_err(|msg| bad_request("invalid_decimal", msg))?;
                if !d.is_positive() {
                    return Err(bad_request(
                        "non_positive_limit",
                        "max_symbol_notional must be > 0",
                    ));
                }
                Some(d)
            }
            None => None,
        };
        let max_sym_weight = match &spec.max_symbol_weight {
            Some(m) => {
                let d =
                    ScaledDec::from_money(m).map_err(|msg| bad_request("invalid_decimal", msg))?;
                if !d.is_positive() || d > ScaledDec::one() {
                    return Err(bad_request(
                        "invalid_max_symbol_weight",
                        "max_symbol_weight must be in (0, 1]",
                    ));
                }
                Some(d)
            }
            None => None,
        };
        if max_sym_notional.is_none() && max_sym_weight.is_none() {
            return Err(bad_request(
                "missing_symbol_limit",
                "at least one of max_symbol_notional or max_symbol_weight is required",
            ));
        }

        let canonical_body = serde_json::json!({
            "emergency_disabled": spec.emergency_disabled,
            "max_daily_buy_notional": max_daily_buy.to_canonical_string(),
            "max_daily_loss": max_daily_loss.to_canonical_string(),
            "max_daily_orders": spec.max_daily_orders,
            "max_drawdown_bps": max_dd.to_canonical_string(),
            "max_gross_exposure": max_gross.to_canonical_string(),
            "max_order_notional": max_order.to_canonical_string(),
            "max_quote_age_ns": spec.max_quote_age_ns,
            "max_signal_age_ns": spec.max_signal_age_ns,
            "max_symbol_notional": max_sym_notional.as_ref().map(ScaledDec::to_canonical_string),
            "max_symbol_weight": max_sym_weight.as_ref().map(ScaledDec::to_canonical_string),
            "risk_profile_id": spec.risk_profile_id,
            "version": spec.version,
        });
        let canonical_bytes = serde_json::to_vec(&canonical_body).map_err(|_| unavailable())?;
        let computed = format!("{:x}", Sha256::digest(&canonical_bytes));
        if let Some(provided) = &spec.digest
            && (!valid_hex64(provided) || provided != &computed)
        {
            return Err(bad_request(
                "profile_digest_mismatch",
                "Provided risk profile digest does not match canonical SHA-256",
            ));
        }
        let mut full_obj = canonical_body;
        full_obj["digest"] = serde_json::Value::String(computed.clone());
        let payload_json = serde_json::to_string(&full_obj).map_err(|_| unavailable())?;

        Ok(Self {
            risk_profile_id: spec.risk_profile_id.clone(),
            version: spec.version,
            max_order_notional: max_order,
            max_gross_exposure: max_gross,
            max_daily_buy_notional: max_daily_buy,
            max_daily_orders: spec.max_daily_orders,
            max_daily_loss,
            max_drawdown_bps: max_dd,
            max_quote_age_ns: spec.max_quote_age_ns,
            max_signal_age_ns: spec.max_signal_age_ns,
            max_symbol_notional: max_sym_notional,
            max_symbol_weight: max_sym_weight,
            emergency_disabled: spec.emergency_disabled,
            digest: computed,
            payload_json,
        })
    }

    fn from_stored_json(payload: &str) -> Result<Self, ApiError> {
        let spec: RiskProfileSpec = serde_json::from_str(payload).map_err(|_| unavailable())?;
        Self::from_spec(&spec)
    }

    fn effective_symbol_cap(&self, base_capital: &ScaledDec) -> ScaledDec {
        let mut cap = self.max_gross_exposure.clone();
        if let Some(n) = &self.max_symbol_notional
            && n < &cap
        {
            cap = n.clone();
        }
        if let Some(w) = &self.max_symbol_weight {
            let weighted = w.mul_nonneg_floor(base_capital);
            if weighted < cap {
                cap = weighted;
            }
        }
        cap
    }

    fn to_view(&self) -> Result<BoundRiskProfileView, ApiError> {
        Ok(BoundRiskProfileView {
            risk_profile_id: self.risk_profile_id.clone(),
            version: self.version,
            digest: self.digest.clone(),
            max_order_notional: self.max_order_notional.to_money_text()?,
            max_gross_exposure: self.max_gross_exposure.to_money_text()?,
            max_daily_buy_notional: self.max_daily_buy_notional.to_money_text()?,
            max_daily_orders: self.max_daily_orders,
            max_daily_loss: self.max_daily_loss.to_money_text()?,
            max_drawdown_bps: self.max_drawdown_bps.to_money_text()?,
            max_quote_age_ns: self.max_quote_age_ns,
            max_signal_age_ns: self.max_signal_age_ns,
            max_symbol_notional: self
                .max_symbol_notional
                .as_ref()
                .map(ScaledDec::to_money_text)
                .transpose()?,
            max_symbol_weight: self
                .max_symbol_weight
                .as_ref()
                .map(ScaledDec::to_money_text)
                .transpose()?,
            emergency_disabled: self.emergency_disabled,
        })
    }
}

fn validate_parent_against_capital(
    parent: &ParsedRiskProfile,
    verified_capital: &ScaledDec,
) -> Vec<String> {
    let mut out = Vec::new();
    if &parent.max_order_notional > verified_capital {
        out.push("parent_max_order_notional_exceeds_verified_capital".to_owned());
    }
    if &parent.max_gross_exposure > verified_capital {
        out.push("parent_max_gross_exposure_exceeds_verified_capital".to_owned());
    }
    if parent
        .max_symbol_notional
        .as_ref()
        .is_some_and(|s| s > verified_capital)
    {
        out.push("parent_max_symbol_notional_exceeds_verified_capital".to_owned());
    }
    if &parent.max_daily_loss > verified_capital {
        out.push("parent_max_daily_loss_exceeds_verified_capital".to_owned());
    }
    out
}

fn validate_parent_child_dominance(
    parent: &ParsedRiskProfile,
    child: &ParsedRiskProfile,
    entity_cap: &ScaledDec,
    child_cap: &ScaledDec,
) -> Vec<String> {
    let mut v = Vec::new();
    if child.max_order_notional > parent.max_order_notional {
        v.push("child_relaxes_parent_max_order_notional".to_owned());
    }
    if &child.max_order_notional > child_cap {
        v.push("child_max_order_notional_exceeds_allocation".to_owned());
    }
    if child.max_gross_exposure > parent.max_gross_exposure {
        v.push("child_relaxes_parent_max_gross_exposure".to_owned());
    }
    if &child.max_gross_exposure > child_cap {
        v.push("child_max_gross_exposure_exceeds_allocation".to_owned());
    }
    if let (Some(p_sym), Some(c_sym)) = (&parent.max_symbol_notional, &child.max_symbol_notional)
        && c_sym > p_sym
    {
        v.push("child_relaxes_parent_max_symbol_notional".to_owned());
    }
    if child
        .max_symbol_notional
        .as_ref()
        .is_some_and(|c_sym| c_sym > child_cap)
    {
        v.push("child_max_symbol_notional_exceeds_allocation".to_owned());
    }
    if let (Some(p_w), Some(c_w)) = (&parent.max_symbol_weight, &child.max_symbol_weight)
        && c_w > p_w
    {
        v.push("child_relaxes_parent_max_symbol_weight".to_owned());
    }
    let p_eff = parent.effective_symbol_cap(entity_cap);
    let c_eff = child.effective_symbol_cap(child_cap);
    if c_eff > p_eff {
        v.push("child_relaxes_parent_effective_symbol_cap".to_owned());
    }
    if &c_eff > child_cap {
        v.push("child_effective_symbol_cap_exceeds_allocation".to_owned());
    }
    if child.max_daily_buy_notional > parent.max_daily_buy_notional {
        v.push("child_relaxes_parent_max_daily_buy_notional".to_owned());
    }
    if &child.max_daily_buy_notional > child_cap {
        v.push("child_max_daily_buy_notional_exceeds_allocation".to_owned());
    }
    if child.max_daily_orders > parent.max_daily_orders {
        v.push("child_relaxes_parent_max_daily_orders".to_owned());
    }
    if child.max_daily_loss > parent.max_daily_loss {
        v.push("child_relaxes_parent_max_daily_loss".to_owned());
    }
    if &child.max_daily_loss > child_cap {
        v.push("child_max_daily_loss_exceeds_allocation".to_owned());
    }
    if child.max_drawdown_bps > parent.max_drawdown_bps {
        v.push("child_relaxes_parent_max_drawdown_bps".to_owned());
    }
    if child.max_quote_age_ns > parent.max_quote_age_ns {
        v.push("child_relaxes_parent_max_quote_age_ns".to_owned());
    }
    if child.max_signal_age_ns > parent.max_signal_age_ns {
        v.push("child_relaxes_parent_max_signal_age_ns".to_owned());
    }
    if parent.emergency_disabled && !child.emergency_disabled {
        v.push("child_relaxes_parent_emergency_disabled".to_owned());
    }
    v
}

// --- SQLite Projection & Query Helpers ---

fn load_profile_opt(
    db: &Connection,
    profile_id: Option<&str>,
    version: Option<i64>,
) -> Result<Option<ParsedRiskProfile>, ApiError> {
    let (Some(pid), Some(ver)) = (profile_id, version) else {
        return Ok(None);
    };
    let payload: Option<String> = db
        .query_row(
            "SELECT payload_json FROM risk_profiles WHERE risk_profile_id = ?1 AND version = ?2",
            params![pid, ver],
            |r| r.get(0),
        )
        .optional()
        .map_err(|_| unavailable())?;
    payload
        .as_deref()
        .map(ParsedRiskProfile::from_stored_json)
        .transpose()
}

fn load_daily_usage(
    db: &Connection,
    account_id: &str,
    sub_account_id: Option<&str>,
    day_key: &str,
) -> Result<(u32, ScaledDec), ApiError> {
    if !read_store::has_table(db, "order_reservations").map_err(|_| unavailable())? {
        return Ok((0, ScaledDec::zero()));
    }
    let mut stmt = db
        .prepare(
            "SELECT side, quantity, filled_quantity, limit_price, multiplier, status
               FROM order_reservations
              WHERE account_id = ?1
                AND (?2 IS NULL OR sub_account_id = ?2)
                AND day_key = ?3
                AND (filled_quantity > 0 OR status NOT IN ('not_sent', 'rejected'))",
        )
        .map_err(|_| unavailable())?;
    let mut rows = stmt
        .query(params![account_id, sub_account_id, day_key])
        .map_err(|_| unavailable())?;
    let mut orders = 0_u32;
    let mut buy_notional = ScaledDec::zero();
    while let Some(r) = rows.next().map_err(|_| unavailable())? {
        orders = orders.saturating_add(1);
        let side: String = r.get(0).map_err(|_| unavailable())?;
        if side != "buy" {
            continue;
        }
        let qty: i64 = r.get(1).map_err(|_| unavailable())?;
        let filled: i64 = r.get(2).map_err(|_| unavailable())?;
        let px_raw: String = r.get(3).map_err(|_| unavailable())?;
        let mult_raw: String = r.get(4).map_err(|_| unavailable())?;
        let status: String = r.get(5).map_err(|_| unavailable())?;
        let px = ScaledDec::parse(&px_raw).map_err(|_| unavailable())?;
        let mult = ScaledDec::parse(&mult_raw).map_err(|_| unavailable())?;
        let eff_qty = if matches!(status.as_str(), "reserved" | "submitted_open") {
            qty
        } else {
            filled
        };
        if eff_qty > 0 {
            let notional = ScaledDec::from_i64(eff_qty)
                .mul_nonneg_floor(&px)
                .mul_nonneg_floor(&mult);
            buy_notional = buy_notional.add(&notional);
        }
    }
    Ok((orders, buy_notional))
}

struct BucketLotsSummary {
    cost_basis: ScaledDec,
    locked_cost: ScaledDec,
    gross_exposure: ScaledDec,
    market_value: Option<ScaledDec>,
    unrealized_pnl: Option<ScaledDec>,
    holdings: Vec<SubAccountHoldingView>,
    qty_by_symbol: BTreeMap<String, ScaledDec>,
}

fn load_bucket_lots(
    db: &Connection,
    account_id: &str,
    bucket_id: &str,
    marks: &BTreeMap<String, ScaledDec>,
) -> Result<BucketLotsSummary, ApiError> {
    if !read_store::has_table(db, "sub_account_lots").map_err(|_| unavailable())? {
        return Ok(BucketLotsSummary {
            cost_basis: ScaledDec::zero(),
            locked_cost: ScaledDec::zero(),
            gross_exposure: ScaledDec::zero(),
            market_value: Some(ScaledDec::zero()),
            unrealized_pnl: Some(ScaledDec::zero()),
            holdings: Vec::new(),
            qty_by_symbol: BTreeMap::new(),
        });
    }
    #[derive(Default)]
    struct SymAcc {
        asset: String,
        currency: String,
        qty: Option<ScaledDec>,
        cost: Option<ScaledDec>,
        locked: Option<ScaledDec>,
        mult: Option<ScaledDec>,
    }
    let mut by_sym: BTreeMap<String, SymAcc> = BTreeMap::new();
    let mut stmt = db
        .prepare(
            "SELECT instrument_symbol, asset, currency, multiplier, remaining_qty, entry_price
               FROM sub_account_lots
              WHERE account_id = ?1 AND bucket_id = ?2
              ORDER BY lot_id ASC",
        )
        .map_err(|_| unavailable())?;
    let mut rows = stmt
        .query(params![account_id, bucket_id])
        .map_err(|_| unavailable())?;
    while let Some(r) = rows.next().map_err(|_| unavailable())? {
        let sym: String = r.get(0).map_err(|_| unavailable())?;
        let asset: String = r.get(1).map_err(|_| unavailable())?;
        let cur: String = r.get(2).map_err(|_| unavailable())?;
        let mult = ScaledDec::parse(&r.get::<_, String>(3).map_err(|_| unavailable())?)
            .map_err(|_| unavailable())?;
        let qty = ScaledDec::parse(&r.get::<_, String>(4).map_err(|_| unavailable())?)
            .map_err(|_| unavailable())?;
        let px = ScaledDec::parse(&r.get::<_, String>(5).map_err(|_| unavailable())?)
            .map_err(|_| unavailable())?;
        let basis = qty.quote_amount(&px, &mult);
        let locked = basis.abs();

        let entry = by_sym.entry(sym).or_default();
        if !mult.is_positive()
            || entry.mult.as_ref().is_some_and(|prior| {
                prior != &mult || entry.asset != asset || entry.currency != cur
            })
        {
            return Err(unavailable());
        }
        entry.asset = asset;
        entry.currency = cur;
        entry.mult = Some(mult);
        entry.qty = Some(
            entry
                .qty
                .as_ref()
                .map_or_else(|| qty.clone(), |q| q.add(&qty)),
        );
        entry.cost = Some(
            entry
                .cost
                .as_ref()
                .map_or_else(|| basis.clone(), |c| c.add(&basis)),
        );
        entry.locked = Some(
            entry
                .locked
                .as_ref()
                .map_or_else(|| locked.clone(), |l| l.add(&locked)),
        );
    }

    let mut total_cost = ScaledDec::zero();
    let mut total_locked = ScaledDec::zero();
    let mut total_gross = ScaledDec::zero();
    let mut total_mv = ScaledDec::zero();
    let mut total_unreal = ScaledDec::zero();
    let mut all_marked = true;
    let mut holdings = Vec::new();
    let mut qty_map = BTreeMap::new();

    for (sym, acc) in by_sym {
        let qty = acc.qty.unwrap_or_else(ScaledDec::zero);
        if qty.is_zero() {
            continue;
        }
        let cost = acc.cost.unwrap_or_else(ScaledDec::zero);
        let locked = acc.locked.unwrap_or_else(ScaledDec::zero);
        let mult = acc.mult.ok_or_else(unavailable)?;
        let quantity_unit = match acc.asset.as_str() {
            "stock" | "etf" => Some("share".to_owned()),
            "future" | "option" | "fop" => Some("contract".to_owned()),
            _ => None,
        };
        total_cost = total_cost.add(&cost);
        total_locked = total_locked.add(&locked);
        qty_map.insert(sym.clone(), qty.clone());

        if let Some(mark) = marks.get(&sym) {
            let mv = qty.quote_amount(mark, &mult);
            let unreal = mv.sub(&cost);
            total_gross = total_gross.add(&mv.abs());
            // A future's signed quote amount is not cash equity. The legacy
            // lot view cannot prove its settlement basis or margin balance.
            let funded = !matches!(acc.asset.as_str(), "future" | "fop");
            if funded {
                total_mv = total_mv.add(&mv);
            } else {
                all_marked = false;
            }
            total_unreal = total_unreal.add(&unreal);
            holdings.push(SubAccountHoldingView {
                symbol: sym,
                asset: acc.asset,
                currency: acc.currency,
                quantity: qty.to_money_text()?,
                quantity_unit,
                multiplier: Some(mult.to_money_text()?),
                mark_amount: Some(mv.to_money_text()?),
                cost_basis: cost.to_money_text()?,
                mark_price: Some(mark.to_money_text()?),
                market_value: funded.then(|| mv.to_money_text()).transpose()?,
                unrealized_pnl: Some(unreal.to_money_text()?),
            });
        } else {
            all_marked = false;
            total_gross = total_gross.add(&locked);
            holdings.push(SubAccountHoldingView {
                symbol: sym,
                asset: acc.asset,
                currency: acc.currency,
                quantity: qty.to_money_text()?,
                quantity_unit,
                multiplier: Some(mult.to_money_text()?),
                mark_amount: None,
                cost_basis: cost.to_money_text()?,
                mark_price: None,
                market_value: None,
                unrealized_pnl: None,
            });
        }
    }

    Ok(BucketLotsSummary {
        cost_basis: total_cost,
        locked_cost: total_locked,
        gross_exposure: total_gross,
        market_value: all_marked.then_some(total_mv),
        unrealized_pnl: all_marked.then_some(total_unreal),
        holdings,
        qty_by_symbol: qty_map,
    })
}

fn load_marks(db: &Connection, account_id: &str) -> Result<BTreeMap<String, ScaledDec>, ApiError> {
    if !read_store::has_table(db, "instrument_marks").map_err(|_| unavailable())? {
        return Ok(BTreeMap::new());
    }
    let mut stmt = db
        .prepare("SELECT instrument_symbol, mark_price FROM instrument_marks WHERE account_id = ?1")
        .map_err(|_| unavailable())?;
    let mut rows = stmt.query([account_id]).map_err(|_| unavailable())?;
    let mut map = BTreeMap::new();
    while let Some(r) = rows.next().map_err(|_| unavailable())? {
        let sym: String = r.get(0).map_err(|_| unavailable())?;
        let px = ScaledDec::parse(&r.get::<_, String>(1).map_err(|_| unavailable())?)
            .map_err(|_| unavailable())?;
        map.insert(sym, px);
    }
    Ok(map)
}

fn load_active_fences(
    db: &Connection,
    account_id: Option<&str>,
    sub_account_id: Option<&str>,
) -> Result<Vec<StopFenceView>, ApiError> {
    if !read_store::has_table(db, "stop_new_orders_fences").map_err(|_| unavailable())? {
        return Ok(Vec::new());
    }
    let mut stmt = db
        .prepare(
            "SELECT scope, account_id, sub_account_id, active, allow_close_only, operator, reason, triggered_at_ns
               FROM stop_new_orders_fences
              WHERE active = 1
              ORDER BY CASE scope WHEN 'global' THEN 0 WHEN 'entity' THEN 1 ELSE 2 END, account_id, sub_account_id",
        )
        .map_err(|_| unavailable())?;
    let mut rows = stmt.query([]).map_err(|_| unavailable())?;
    let mut out = Vec::new();
    while let Some(r) = rows.next().map_err(|_| unavailable())? {
        let scope: String = r.get(0).map_err(|_| unavailable())?;
        let aid: String = r.get(1).map_err(|_| unavailable())?;
        let sid: String = r.get(2).map_err(|_| unavailable())?;
        let matches = match (account_id, sub_account_id) {
            (None, _) => scope == "global",
            (Some(target_a), None) => {
                scope == "global"
                    || (scope == "entity" && aid == target_a)
                    || (scope == "sub_account" && aid == target_a)
            }
            (Some(target_a), Some(target_s)) => {
                scope == "global"
                    || (scope == "entity" && aid == target_a)
                    || (scope == "sub_account" && aid == target_a && sid == target_s)
            }
        };
        if matches {
            out.push(StopFenceView {
                scope,
                account_id: aid,
                sub_account_id: sid,
                active: r.get::<_, i64>(3).map_err(|_| unavailable())? != 0,
                allow_close_only: r.get::<_, i64>(4).map_err(|_| unavailable())? != 0,
                operator: r.get(5).map_err(|_| unavailable())?,
                reason: r.get(6).map_err(|_| unavailable())?,
                triggered_at_ns: r.get(7).map_err(|_| unavailable())?,
            });
        }
    }
    Ok(out)
}

struct LiveGrantStatus {
    authorized: bool,
    persistent: bool,
    mode: String,
    expires_ns: Option<i64>,
    block_reason: Option<String>,
}

impl LiveGrantStatus {
    fn unauthorized(reason: &str) -> Self {
        Self {
            authorized: false,
            persistent: false,
            mode: "none".to_owned(),
            expires_ns: None,
            block_reason: Some(reason.to_owned()),
        }
    }

    fn non_live() -> Self {
        Self {
            authorized: false,
            persistent: false,
            mode: "none".to_owned(),
            expires_ns: None,
            block_reason: None,
        }
    }
}

fn check_live_grant_status(
    db: &Connection,
    account_id: &str,
    parent_digest: Option<&str>,
    current_ns: i64,
) -> Result<LiveGrantStatus, ApiError> {
    if !read_store::has_table(db, "entity_live_grants").map_err(|_| unavailable())? {
        return Ok(LiveGrantStatus::unauthorized("live_authorization_missing"));
    }
    let has_persistent = has_column(db, "entity_live_grants", "persistent")?;
    let has_subject = has_column(db, "entity_live_grants", "account_subject")?;
    let sql = match (has_persistent, has_subject) {
        (true, true) => {
            "SELECT parent_profile_digest, armed_ns, expires_ns, revoked, persistent, account_subject
               FROM entity_live_grants WHERE account_id = ?1"
        }
        (true, false) => {
            "SELECT parent_profile_digest, armed_ns, expires_ns, revoked, persistent, NULL
               FROM entity_live_grants WHERE account_id = ?1"
        }
        (false, true) => {
            "SELECT parent_profile_digest, armed_ns, expires_ns, revoked, 0, account_subject
               FROM entity_live_grants WHERE account_id = ?1"
        }
        (false, false) => {
            "SELECT parent_profile_digest, armed_ns, expires_ns, revoked, 0, NULL
               FROM entity_live_grants WHERE account_id = ?1"
        }
    };
    let row: Option<(String, i64, i64, i64, i64, Option<String>)> = db
        .query_row(sql, [account_id], |r| {
            Ok((
                r.get(0)?,
                r.get(1)?,
                r.get(2)?,
                r.get(3)?,
                r.get(4)?,
                r.get(5)?,
            ))
        })
        .optional()
        .map_err(|_| unavailable())?;
    let Some((g_dig, armed, expires, revoked, persistent_int, grant_subject)) = row else {
        return Ok(LiveGrantStatus::unauthorized("live_authorization_missing"));
    };
    let persistent = persistent_int != 0;
    if revoked != 0 {
        return Ok(LiveGrantStatus::unauthorized("live_authorization_missing"));
    }
    if parent_digest != Some(g_dig.as_str()) {
        return Ok(LiveGrantStatus::unauthorized(
            "live_authorization_profile_changed",
        ));
    }
    let bound_subject = bound_account_subject(db, account_id)?;
    if grant_subject.is_some() && bound_subject != grant_subject {
        return Ok(LiveGrantStatus::unauthorized(
            "live_authorization_account_changed",
        ));
    }
    if persistent && grant_subject.is_none() && bound_subject.is_some() {
        return Ok(LiveGrantStatus::unauthorized(
            "live_authorization_account_changed",
        ));
    }
    if persistent {
        if current_ns < armed {
            return Ok(LiveGrantStatus::unauthorized("live_authorization_missing"));
        }
        return Ok(LiveGrantStatus {
            authorized: true,
            persistent: true,
            mode: "persistent".to_owned(),
            expires_ns: None,
            block_reason: None,
        });
    }
    if current_ns < armed || current_ns >= expires {
        return Ok(LiveGrantStatus::unauthorized("live_authorization_expired"));
    }
    Ok(LiveGrantStatus {
        authorized: true,
        persistent: false,
        mode: "temporary".to_owned(),
        expires_ns: Some(expires),
        block_reason: None,
    })
}

fn open_buy_exposure(
    db: &Connection,
    account_id: &str,
) -> Result<BTreeMap<String, ScaledDec>, ApiError> {
    let mut pending = BTreeMap::new();
    if read_store::has_table(db, "order_reservations").map_err(|_| unavailable())? {
        let mut stmt = db
            .prepare(
                "SELECT sub_account_id, reserved_notional FROM order_reservations
             WHERE account_id = ?1 AND side = 'buy' AND status IN ('reserved','submitted_open')",
            )
            .map_err(|_| unavailable())?;
        let mut rows = stmt.query([account_id]).map_err(|_| unavailable())?;
        while let Some(row) = rows.next().map_err(|_| unavailable())? {
            let sid: String = row.get(0).map_err(|_| unavailable())?;
            let raw: String = row.get(1).map_err(|_| unavailable())?;
            let amount = ScaledDec::parse(&raw).map_err(|_| unavailable())?;
            let entry = pending.entry(sid).or_insert_with(ScaledDec::zero);
            *entry = entry.add(&amount);
        }
    }
    Ok(pending)
}

fn initial_funding_unverified_message(reason: &str) -> Option<&'static str> {
    Some(match reason {
        "account_type_not_cash" => "Margin account is ineligible for automatic USD cash onboarding",
        "non_usd_base_currency" => {
            "Non-USD base currency is ineligible for automatic USD cash onboarding"
        }
        "read_only_unverified" => "Gateway read-only API attestation is missing or unverified",
        "snapshot_missing" => "Broker account valuation snapshot has not been recorded yet",
        "snapshot_stale" => "Broker account valuation snapshot is stale beyond max age",
        "snapshot_incomplete" => {
            "Broker account snapshot is missing required type currency or balance tags"
        }
        "account_not_ready" => "Broker reported account not ready during initial funding check",
        "foreign_currency_balance_present" => {
            "Foreign currency balance prevents automatic USD cash onboarding"
        }
        "existing_positions_present" => {
            "Pre-existing broker positions prevent automatic cash capital seeding"
        }
        "open_orders_present" => {
            "Open broker orders prevent automatic initial cash capital seeding"
        }
        "margin_requirement_present" => {
            "Non-zero initial margin requirement prevents cash capital seeding"
        }
        "zero_cash_balance" => "Broker reported zero cash balance so allocatable capital remains 0",
        "negative_cash_balance" => {
            "Broker reported negative cash balance so allocatable capital remains 0"
        }
        "cash_balances_unsettled_or_divergent" => {
            "Net liquidation cash available funds and settled cash do not match"
        }
        "unverified_placeholder" => "Initial allocatable cash capital has not been verified yet",
        _ => return None,
    })
}

struct ResolvedBrokerState {
    broker_valuation: EntityBrokerValuationView,
    initial_funding: EntityFundingVerificationView,
    internal_tree_status: String,
    broker_reconciled: bool,
    broker_status: String,
}

#[allow(clippy::too_many_arguments)]
fn resolve_entity_broker_state(
    db: &Connection,
    root: Option<&Path>,
    account_id: &str,
    environment: &str,
    entity_currency: &str,
    verified_cap: &ScaledDec,
    entity_cash: &ScaledDec,
    invariant_holds: bool,
    rec_clean: bool,
    rec_reason: Option<&str>,
    ext_quarantined: bool,
    quarantined_symbols: &[String],
    internal_open_symbols: u64,
    has_active_reservations: bool,
    current_ns: i64,
) -> Result<ResolvedBrokerState, ApiError> {
    #[derive(Default)]
    struct StoredSnapshotRow {
        account_type: Option<String>,
        base_currency: Option<String>,
        net_liquidation: Option<MoneyText>,
        cash_balance: Option<MoneyText>,
        settled_cash: Option<MoneyText>,
        available_funds: Option<MoneyText>,
        excess_liquidity: Option<MoneyText>,
        unrealized_pnl: Option<MoneyText>,
        position_count: Option<u64>,
        open_order_count: Option<u64>,
        as_of_ms: Option<i64>,
        max_age_ms: Option<i64>,
        funding_verified: bool,
        funding_unverified_reason: Option<String>,
        broker_reconciled: bool,
    }

    let parse_opt_money = |opt: Option<String>| -> Result<Option<MoneyText>, ApiError> {
        opt.as_deref().map(parse_db_money).transpose()
    };
    let parse_opt_count = |opt: Option<i64>| -> Result<Option<u64>, ApiError> {
        opt.map(|v| u64::try_from(v).map_err(|_| unavailable()))
            .transpose()
    };

    let stored =
        if read_store::has_table(db, "entity_broker_snapshots").map_err(|_| unavailable())? {
            db.query_row(
                "SELECT account_type, base_currency, net_liquidation, cash_balance,
                    settled_cash, available_funds, excess_liquidity, unrealized_pnl,
                    position_count, open_order_count, as_of_ms, max_age_ms,
                    funding_verified, funding_unverified_reason, broker_reconciled
               FROM entity_broker_snapshots WHERE account_id = ?1",
                [account_id],
                |r| {
                    Ok((
                        r.get::<_, Option<String>>(0)?,
                        r.get::<_, Option<String>>(1)?,
                        r.get::<_, Option<String>>(2)?,
                        r.get::<_, Option<String>>(3)?,
                        r.get::<_, Option<String>>(4)?,
                        r.get::<_, Option<String>>(5)?,
                        r.get::<_, Option<String>>(6)?,
                        r.get::<_, Option<String>>(7)?,
                        r.get::<_, Option<i64>>(8)?,
                        r.get::<_, Option<i64>>(9)?,
                        r.get::<_, Option<i64>>(10)?,
                        r.get::<_, Option<i64>>(11)?,
                        r.get::<_, i64>(12)? != 0,
                        r.get::<_, Option<String>>(13)?,
                        r.get::<_, i64>(14)? != 0,
                    ))
                },
            )
            .optional()
            .map_err(|_| unavailable())?
            .map(|row| -> Result<StoredSnapshotRow, ApiError> {
                let account_type = match row.0.as_deref() {
                    Some("cash") => Some("cash".to_owned()),
                    Some("margin") => Some("margin".to_owned()),
                    Some("unknown") | None => None,
                    _ => return Err(unavailable()),
                };
                if let Some(ccy) = row.1.as_deref()
                    && !valid_currency(ccy)
                {
                    return Err(unavailable());
                }
                if let Some(reason) = row.13.as_deref()
                    && initial_funding_unverified_message(reason).is_none()
                {
                    return Err(unavailable());
                }
                Ok(StoredSnapshotRow {
                    account_type,
                    base_currency: row.1,
                    net_liquidation: parse_opt_money(row.2)?,
                    cash_balance: parse_opt_money(row.3)?,
                    settled_cash: parse_opt_money(row.4)?,
                    available_funds: parse_opt_money(row.5)?,
                    excess_liquidity: parse_opt_money(row.6)?,
                    unrealized_pnl: parse_opt_money(row.7)?,
                    position_count: parse_opt_count(row.8)?,
                    open_order_count: parse_opt_count(row.9)?,
                    as_of_ms: row.10,
                    max_age_ms: row.11,
                    funding_verified: row.12,
                    funding_unverified_reason: row.13,
                    broker_reconciled: row.14,
                })
            })
            .transpose()?
            .unwrap_or_default()
        } else {
            StoredSnapshotRow::default()
        };

    let now_ms = current_ns.div_euclid(1_000_000);
    let polled =
        root.and_then(|r| super::load_ibkr_account_snapshot(r, account_id, environment, now_ms));

    let mut account_type = stored.account_type;
    let mut base_currency = stored.base_currency;
    let mut net_liquidation = stored.net_liquidation;
    let mut cash_balance = stored.cash_balance;
    let mut settled_cash = stored.settled_cash;
    let mut available_funds = stored.available_funds;
    let mut excess_liquidity = stored.excess_liquidity;
    let mut unrealized_pnl = stored.unrealized_pnl;
    let mut position_count = stored.position_count;
    let mut open_order_count = stored.open_order_count;
    let mut as_of_ms = stored.as_of_ms;
    let mut max_age_ms = stored
        .max_age_ms
        .filter(|v| (1_000..=86_400_000).contains(v))
        .unwrap_or(DEFAULT_BROKER_SNAPSHOT_MAX_AGE_MS);
    let mut force_stale = false;
    let mut wiped_failure: Option<String> = None;

    if let Some(p) = polled {
        if let Some(p_stamp) = p.as_of_ms {
            if as_of_ms.is_none_or(|s| p_stamp > s) {
                account_type = p.account_type.or(account_type);
                base_currency = Some(p.base_currency);
                net_liquidation = p.net_liquidation;
                cash_balance = p.cash_balance;
                settled_cash = p.settled_cash;
                available_funds = p.available_funds;
                excess_liquidity = p.excess_liquidity;
                unrealized_pnl = p.unrealized_pnl;
                position_count = p.position_count;
                open_order_count = None;
                as_of_ms = Some(p_stamp);
                max_age_ms = p.max_age_ms;
                force_stale = p.stale;
            } else if as_of_ms == Some(p_stamp) {
                account_type = account_type.or(p.account_type);
                base_currency = base_currency.or(Some(p.base_currency));
                net_liquidation = net_liquidation.or(p.net_liquidation);
                cash_balance = cash_balance.or(p.cash_balance);
                settled_cash = settled_cash.or(p.settled_cash);
                available_funds = available_funds.or(p.available_funds);
                excess_liquidity = excess_liquidity.or(p.excess_liquidity);
                unrealized_pnl = unrealized_pnl.or(p.unrealized_pnl);
                position_count = position_count.or(p.position_count);
                force_stale = p.stale;
            }
        } else if p.wiped_by_failure.is_some() && as_of_ms.is_none_or(|s| p.refreshed_ms > s) {
            wiped_failure = p.wiped_by_failure;
            account_type = p.account_type;
            base_currency = Some(p.base_currency);
            net_liquidation = None;
            cash_balance = None;
            settled_cash = None;
            available_funds = None;
            excess_liquidity = None;
            unrealized_pnl = None;
            position_count = None;
            open_order_count = None;
            as_of_ms = None;
            max_age_ms = p.max_age_ms;
        }
    }

    let freshness = match as_of_ms {
        None => "missing".to_owned(),
        Some(stamp)
            if force_stale
                || stamp > now_ms + 10_000
                || now_ms.saturating_sub(stamp) > max_age_ms =>
        {
            "stale".to_owned()
        }
        Some(_) => "fresh".to_owned(),
    };

    let mut missing_fields = Vec::new();
    if !matches!(account_type.as_deref(), Some("cash" | "margin")) {
        missing_fields.push("account_type".to_owned());
    }
    if base_currency.is_none() {
        missing_fields.push("base_currency".to_owned());
    }
    if net_liquidation.is_none() {
        missing_fields.push("net_liquidation".to_owned());
    }
    if cash_balance.is_none() {
        missing_fields.push("cash_balance".to_owned());
    }
    if available_funds.is_none() {
        missing_fields.push("available_funds".to_owned());
    }
    if excess_liquidity.is_none() {
        missing_fields.push("excess_liquidity".to_owned());
    }
    let complete = as_of_ms.is_some() && missing_fields.is_empty();

    let cash_dec_opt = cash_balance
        .as_ref()
        .map(ScaledDec::from_money)
        .transpose()
        .map_err(|_| unavailable())?;

    let initial_funding_verified = rec_reason != Some("initial_funding_unverified")
        && (verified_cap.is_positive() || stored.funding_verified);

    let initial_funding = if initial_funding_verified {
        let message = if entity_currency == "USD" {
            "Verified USD cash initial capital".to_owned()
        } else {
            format!("Verified {entity_currency} initial capital")
        };
        EntityFundingVerificationView {
            status: "verified".to_owned(),
            verified: true,
            reason: None,
            message,
        }
    } else {
        let reason_code: &str = if wiped_failure.as_deref() == Some("read_only_required") {
            "read_only_unverified"
        } else if let Some(stored_r) = stored.funding_unverified_reason.as_deref()
            && !matches!(stored_r, "unverified_placeholder" | "snapshot_missing")
        {
            stored_r
        } else if account_type.as_deref() == Some("margin") {
            "account_type_not_cash"
        } else if base_currency.as_deref().is_some_and(|c| c != "USD") {
            "non_usd_base_currency"
        } else if freshness == "missing" {
            "snapshot_missing"
        } else if !complete {
            "snapshot_incomplete"
        } else if freshness == "stale" {
            "snapshot_stale"
        } else if cash_dec_opt.as_ref().is_some_and(ScaledDec::is_negative) {
            "negative_cash_balance"
        } else if cash_dec_opt.as_ref().is_some_and(ScaledDec::is_zero) {
            "zero_cash_balance"
        } else {
            stored
                .funding_unverified_reason
                .as_deref()
                .unwrap_or("unverified_placeholder")
        };
        let msg = initial_funding_unverified_message(reason_code).ok_or_else(unavailable)?;
        EntityFundingVerificationView {
            status: "unverified".to_owned(),
            verified: false,
            reason: Some(reason_code.to_owned()),
            message: msg.to_owned(),
        }
    };

    let internal_tree_status = if !invariant_holds {
        "imbalanced".to_owned()
    } else if !initial_funding_verified {
        "zero_capital_placeholder".to_owned()
    } else {
        "balanced".to_owned()
    };

    let (broker_reconciled, broker_status) = if ext_quarantined || !quarantined_symbols.is_empty() {
        (false, "quarantined".to_owned())
    } else if !initial_funding_verified {
        (false, "unverified_funding".to_owned())
    } else if !rec_clean || !invariant_holds {
        (false, "discrepancy".to_owned())
    } else if freshness == "missing" {
        if stored.broker_reconciled && wiped_failure.is_none() {
            (true, "reconciled".to_owned())
        } else {
            (false, "pending_broker_snapshot".to_owned())
        }
    } else if freshness == "stale" {
        (false, "stale_broker_snapshot".to_owned())
    } else {
        let cash_mismatch =
            !has_active_reservations && cash_dec_opt.as_ref().is_some_and(|bc| bc != entity_cash);
        let pos_mismatch = !has_active_reservations
            && position_count.is_some_and(|pc| pc != internal_open_symbols);
        if cash_mismatch || pos_mismatch {
            (false, "discrepancy".to_owned())
        } else if !complete && !stored.broker_reconciled {
            (false, "pending_broker_snapshot".to_owned())
        } else {
            (true, "reconciled".to_owned())
        }
    };

    let broker_valuation = EntityBrokerValuationView {
        freshness,
        complete,
        missing_fields,
        account_type,
        base_currency,
        as_of_ms,
        max_age_ms,
        net_liquidation,
        cash_balance,
        settled_cash,
        available_funds,
        excess_liquidity,
        unrealized_pnl,
        position_count,
        open_order_count,
    };

    Ok(ResolvedBrokerState {
        broker_valuation,
        initial_funding,
        internal_tree_status,
        broker_reconciled,
        broker_status,
    })
}

fn load_entity_view(
    db: &Connection,
    root: Option<&Path>,
    account_id: &str,
    current_ns: i64,
) -> Result<EntityAccountView, ApiError> {
    let ent_row = db
        .query_row(
            "SELECT environment, currency, verified_capital, unallocated_cash,
                    execution_enabled, risk_profile_id, risk_profile_version, risk_profile_digest,
                    equity_peak, reconciliation_clean, reconciliation_reason, external_quarantined
               FROM entity_accounts WHERE account_id = ?1",
            [account_id],
            |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, String>(3)?,
                    r.get::<_, i64>(4)? != 0,
                    r.get::<_, Option<String>>(5)?,
                    r.get::<_, Option<i64>>(6)?,
                    r.get::<_, Option<String>>(7)?,
                    r.get::<_, String>(8)?,
                    r.get::<_, i64>(9)? != 0,
                    r.get::<_, Option<String>>(10)?,
                    r.get::<_, i64>(11)? != 0,
                ))
            },
        )
        .optional()
        .map_err(|_| unavailable())?
        .ok_or_else(|| not_found("unknown_entity_account", "Entity account not found"))?;

    let (
        environment,
        currency,
        verified_cap_s,
        unalloc_s,
        entity_exec_enabled,
        ent_prof_id,
        ent_prof_ver,
        ent_prof_dig,
        ent_peak_s,
        rec_clean,
        rec_reason,
        ext_quarantined,
    ) = ent_row;

    let verified_cap = ScaledDec::parse(&verified_cap_s).map_err(|_| unavailable())?;
    let unalloc_cash = ScaledDec::parse(&unalloc_s).map_err(|_| unavailable())?;
    let ent_peak = ScaledDec::parse(&ent_peak_s).map_err(|_| unavailable())?;
    let parent_prof = load_profile_opt(db, ent_prof_id.as_deref(), ent_prof_ver)?;
    let marks = load_marks(db, account_id)?;
    let day_key = utc_day_key(current_ns);

    let connection = if read_store::has_table(db, "entity_connection_status").map_err(|_| unavailable())? {
        db.query_row(
            "SELECT venue, connection_state, read_only_market_gateway, preflight_passed, preflight_digest, last_heartbeat_ns
               FROM entity_connection_status WHERE account_id = ?1",
            [account_id],
            |r| {
                Ok(EntityConnectionView {
                    venue: r.get(0)?,
                    state: r.get(1)?,
                    read_only_market_gateway: r.get::<_, i64>(2)? != 0,
                    preflight_passed: r.get::<_, i64>(3)? != 0,
                    preflight_digest: r.get(4)?,
                    last_heartbeat_ns: r.get(5)?,
                })
            },
        )
        .optional()
        .map_err(|_| unavailable())?
    } else {
        None
    }
    .unwrap_or_else(|| EntityConnectionView {
        venue: format!("ibkr_{environment}"),
        state: "disconnected".to_owned(),
        read_only_market_gateway: true,
        preflight_passed: false,
        preflight_digest: None,
        last_heartbeat_ns: None,
    });

    let live_status = if environment == "live" {
        check_live_grant_status(db, account_id, ent_prof_dig.as_deref(), current_ns)?
    } else {
        LiveGrantStatus::non_live()
    };

    let quarantined_symbols: Vec<String> =
        if read_store::has_table(db, "symbol_quarantine_fences").map_err(|_| unavailable())? {
            let mut qstmt = db
                .prepare(
                    "SELECT instrument_symbol FROM symbol_quarantine_fences
                      WHERE account_id = ?1 AND active = 1
                      ORDER BY instrument_symbol ASC",
                )
                .map_err(|_| unavailable())?;
            qstmt
                .query_map([account_id], |r| r.get(0))
                .map_err(|_| unavailable())?
                .collect::<rusqlite::Result<_>>()
                .map_err(|_| unavailable())?
        } else {
            Vec::new()
        };

    let ext_cash_s: String = db
        .query_row(
            "SELECT cash FROM external_unassigned_ledger WHERE account_id = ?1",
            [account_id],
            |r| r.get(0),
        )
        .optional()
        .map_err(|_| unavailable())?
        .unwrap_or_else(|| "0".to_owned());
    let ext_cash = ScaledDec::parse(&ext_cash_s).map_err(|_| unavailable())?;
    let (ext_realized_s, ext_fees_s): (String, String) = db
        .query_row(
            "SELECT realized_pnl, fees_paid FROM external_unassigned_ledger WHERE account_id = ?1",
            [account_id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()
        .map_err(|_| unavailable())?
        .unwrap_or_else(|| ("0".to_owned(), "0".to_owned()));
    let ext_realized = ScaledDec::parse(&ext_realized_s).map_err(|_| unavailable())?;
    let ext_fees = ScaledDec::parse(&ext_fees_s).map_err(|_| unavailable())?;
    let ext_lots = load_bucket_lots(db, account_id, EXTERNAL_BUCKET_ID, &marks)?;
    let mut ext_pos_money = BTreeMap::new();
    let mut open_symbol_set: BTreeSet<String> = BTreeSet::new();
    for (sym, q) in &ext_lots.qty_by_symbol {
        if !q.is_zero() {
            open_symbol_set.insert(sym.clone());
        }
        ext_pos_money.insert(sym.clone(), q.to_money_text()?);
    }

    let active_fences = load_active_fences(db, Some(account_id), None)?;
    let has_bindings_table =
        read_store::has_table(db, "subaccount_strategy_bindings").map_err(|_| unavailable())?;

    let mut sub_stmt = db
        .prepare(
            "SELECT sub_account_id, strategy_version_ref, risk_profile_id, risk_profile_version,
                    allocated_capital, available_cash, reserved_cash, realized_pnl, fees_paid,
                    execution_enabled, equity_peak
               FROM virtual_sub_accounts
              WHERE account_id = ?1
              ORDER BY sub_account_id ASC",
        )
        .map_err(|_| unavailable())?;
    let mut sub_rows = sub_stmt.query([account_id]).map_err(|_| unavailable())?;

    let mut sub_views = Vec::new();
    let mut sum_alloc = ScaledDec::zero();
    let mut sum_sub_cash = ScaledDec::zero();
    let mut sum_reserved = ScaledDec::zero();
    let mut sum_cost_basis = ext_lots.cost_basis.clone();
    let mut sum_gross_exp = ext_lots.gross_exposure.clone();
    let mut pending_buys = open_buy_exposure(db, account_id)?;
    let mut sum_realized = ext_realized;
    let mut sum_fees = ext_fees;
    let mut all_marked = ext_lots.market_value.is_some();
    let mut sum_mv = ext_lots.market_value.unwrap_or_else(ScaledDec::zero);
    let mut sum_unreal = ext_lots.unrealized_pnl.unwrap_or_else(ScaledDec::zero);

    while let Some(sr) = sub_rows.next().map_err(|_| unavailable())? {
        let sid: String = sr.get(0).map_err(|_| unavailable())?;
        let strat_ref_col: Option<String> = sr.get(1).map_err(|_| unavailable())?;
        let c_prof_id: Option<String> = sr.get(2).map_err(|_| unavailable())?;
        let c_prof_ver: Option<i64> = sr.get(3).map_err(|_| unavailable())?;
        let alloc = ScaledDec::parse(&sr.get::<_, String>(4).map_err(|_| unavailable())?)
            .map_err(|_| unavailable())?;
        let avail = ScaledDec::parse(&sr.get::<_, String>(5).map_err(|_| unavailable())?)
            .map_err(|_| unavailable())?;
        let res_cash = ScaledDec::parse(&sr.get::<_, String>(6).map_err(|_| unavailable())?)
            .map_err(|_| unavailable())?;
        let realized = ScaledDec::parse(&sr.get::<_, String>(7).map_err(|_| unavailable())?)
            .map_err(|_| unavailable())?;
        let fees = ScaledDec::parse(&sr.get::<_, String>(8).map_err(|_| unavailable())?)
            .map_err(|_| unavailable())?;
        let sub_exec_enabled = sr.get::<_, i64>(9).map_err(|_| unavailable())? != 0;
        let sub_peak = ScaledDec::parse(&sr.get::<_, String>(10).map_err(|_| unavailable())?)
            .map_err(|_| unavailable())?;

        let child_prof = load_profile_opt(db, c_prof_id.as_deref(), c_prof_ver)?;
        let lots = load_bucket_lots(db, account_id, &sid, &marks)?;
        for (sym, q) in &lots.qty_by_symbol {
            if !q.is_zero() {
                open_symbol_set.insert(sym.clone());
            }
        }
        let (sub_daily_orders, sub_daily_buy) =
            load_daily_usage(db, account_id, Some(&sid), &day_key)?;

        sum_alloc = sum_alloc.add(&alloc);
        sum_sub_cash = sum_sub_cash.add(&avail).add(&res_cash);
        sum_reserved = sum_reserved.add(&res_cash);
        sum_cost_basis = sum_cost_basis.add(&lots.cost_basis);
        let gross = lots
            .gross_exposure
            .add(&pending_buys.remove(&sid).unwrap_or_else(ScaledDec::zero));
        sum_gross_exp = sum_gross_exp.add(&gross);
        sum_realized = sum_realized.add(&realized);
        sum_fees = sum_fees.add(&fees);

        let sub_equity = if let Some(mv) = &lots.market_value {
            sum_mv = sum_mv.add(mv);
            sum_unreal = sum_unreal.add(lots.unrealized_pnl.as_ref().unwrap());
            Some(avail.add(&res_cash).add(mv))
        } else {
            all_marked = false;
            None
        };

        let mut binding_rev = 1_u32;
        let mut exec_mode = if sub_exec_enabled {
            "execution_enabled".to_owned()
        } else if strat_ref_col.is_some() {
            "signal_only".to_owned()
        } else {
            "disabled".to_owned()
        };
        let mut switch_state = "steady".to_owned();
        let mut strat_ref = strat_ref_col;
        let mut strat_dig = None;
        let mut pending_ref = None;
        let mut pending_digest = None;
        let mut legacy_ref = None;
        let mut legacy_pos = BTreeMap::new();
        let mut latest_sig = None;
        let mut db_block_reason: Option<String> = None;

        if has_bindings_table
            && let Some(brow) = db
                .query_row(
                    "SELECT binding_revision, strategy_id, strategy_version, strategy_digest,
                            execution_mode, switch_state, pending_strategy_id, pending_strategy_version,
                            legacy_strategy_ref, legacy_positions_json, last_signal_json, block_reason,
                            pending_strategy_digest
                       FROM subaccount_strategy_bindings
                      WHERE account_id = ?1 AND sub_account_id = ?2",
                    params![account_id, sid],
                    |r| {
                        Ok((
                            r.get::<_, u32>(0)?,
                            r.get::<_, Option<String>>(1)?,
                            r.get::<_, Option<String>>(2)?,
                            r.get::<_, Option<String>>(3)?,
                            r.get::<_, String>(4)?,
                            r.get::<_, String>(5)?,
                            r.get::<_, Option<String>>(6)?,
                            r.get::<_, Option<String>>(7)?,
                            r.get::<_, Option<String>>(8)?,
                            r.get::<_, String>(9)?,
                            r.get::<_, Option<String>>(10)?,
                            r.get::<_, Option<String>>(11)?,
                            r.get::<_, Option<String>>(12)?,
                        ))
                    },
                )
                .optional()
                .map_err(|_| unavailable())?
        {
            binding_rev = brow.0;
            if let (Some(s_id), Some(s_ver)) = (brow.1, brow.2) {
                strat_ref = Some(format!("{s_id}@v{s_ver}"));
            }
            strat_dig = brow.3;
            exec_mode = brow.4;
            switch_state = brow.5;
            if let (Some(p_id), Some(p_ver)) = (brow.6, brow.7) {
                pending_ref = Some(format!("{p_id}@v{p_ver}"));
                pending_digest = brow.12;
            }
            legacy_ref = brow.8;
            let parsed_leg: BTreeMap<String, String> =
                serde_json::from_str(&brow.9).unwrap_or_default();
            for (k, v) in parsed_leg {
                legacy_pos.insert(k, parse_db_money(&v)?);
            }
            if let Some(sig_raw) = brow.10
                && let Ok(sig_val) = serde_json::from_str::<serde_json::Value>(&sig_raw)
            {
                let ref_px = sig_val["reference_price"]
                    .as_str()
                    .map(parse_db_money)
                    .transpose()?;
                if let (Some(cid), Some(sym), Some(ts_ns), Some(tgt), Some(held), Some(d)) = (
                    sig_val["cycle_id"].as_str(),
                    sig_val["symbol"].as_str(),
                    sig_val["signal_ts_ns"].as_i64(),
                    sig_val["target_shares"].as_i64(),
                    sig_val["active_held_shares"].as_i64(),
                    sig_val["delta_shares"].as_i64(),
                ) {
                    latest_sig = Some(SubAccountSignalView {
                        cycle_id: cid.to_owned(),
                        symbol: sym.to_owned(),
                        signal_ts_ns: ts_ns,
                        target_shares: tgt,
                        active_held_shares: held,
                        delta_shares: d,
                        reference_price: ref_px,
                    });
                }
            }
            db_block_reason = brow.11;
        }

        let sub_fences = load_active_fences(db, Some(account_id), Some(&sid))?;
        let mut sub_blocks = Vec::new();
        for f in &sub_fences {
            sub_blocks.push(format!("stop_new_orders_{}", f.scope));
        }
        if !sub_exec_enabled {
            sub_blocks.push("sub_account_execution_disabled".to_owned());
        }
        if switch_state != "steady" {
            sub_blocks.push("strategy_switch_in_progress".to_owned());
        }
        if child_prof.is_none() {
            sub_blocks.push("missing_child_risk_profile".to_owned());
        }
        if let Some(br) = db_block_reason
            && !sub_blocks.contains(&br)
        {
            sub_blocks.push(br);
        }

        let sub_dd = sub_equity
            .as_ref()
            .and_then(|eq| eq.drawdown_bps_floor(&sub_peak))
            .map(|d| d.to_money_text())
            .transpose()?;

        sub_views.push(VirtualSubAccountView {
            sub_account_id: sid,
            allocated_capital: alloc.to_money_text()?,
            available_cash: avail.to_money_text()?,
            reserved_cash: res_cash.to_money_text()?,
            cost_basis: lots.cost_basis.to_money_text()?,
            equity: sub_equity
                .as_ref()
                .map(ScaledDec::to_money_text)
                .transpose()?,
            equity_peak: sub_peak.to_money_text()?,
            realized_pnl: realized.to_money_text()?,
            unrealized_pnl: lots
                .unrealized_pnl
                .as_ref()
                .map(ScaledDec::to_money_text)
                .transpose()?,
            fees_paid: fees.to_money_text()?,
            execution_mode: exec_mode,
            execution_enabled: sub_exec_enabled,
            switch_state,
            binding_revision: binding_rev,
            strategy_version_ref: strat_ref,
            strategy_digest: strat_dig,
            pending_strategy_ref: pending_ref,
            pending_strategy_digest: pending_digest,
            legacy_strategy_ref: legacy_ref,
            legacy_positions: legacy_pos,
            risk_profile: child_prof
                .as_ref()
                .map(ParsedRiskProfile::to_view)
                .transpose()?,
            risk_utilization: RiskUtilizationView {
                daily_orders_used: sub_daily_orders,
                max_daily_orders: child_prof.as_ref().map(|p| p.max_daily_orders),
                daily_buy_notional_used: sub_daily_buy.to_money_text()?,
                max_daily_buy_notional: child_prof
                    .as_ref()
                    .map(|p| p.max_daily_buy_notional.to_money_text())
                    .transpose()?,
                gross_exposure: gross.to_money_text()?,
                max_gross_exposure: child_prof
                    .as_ref()
                    .map(|p| p.max_gross_exposure.to_money_text())
                    .transpose()?,
                current_drawdown_bps: sub_dd,
                max_drawdown_bps: child_prof
                    .as_ref()
                    .map(|p| p.max_drawdown_bps.to_money_text())
                    .transpose()?,
            },
            latest_signal: latest_sig,
            block_reasons: sub_blocks,
            positions: lots.holdings,
        });
    }

    let entity_cash = sum_sub_cash.add(&unalloc_cash).add(&ext_cash);
    let invariant_holds = sum_alloc.add(&unalloc_cash) == verified_cap;
    let entity_equity = all_marked.then(|| entity_cash.add(&sum_mv));
    let entity_unreal = all_marked.then_some(sum_unreal);
    let (ent_daily_orders, ent_daily_buy) = load_daily_usage(db, account_id, None, &day_key)?;
    let ent_dd = entity_equity
        .as_ref()
        .and_then(|eq| eq.drawdown_bps_floor(&ent_peak))
        .map(|d| d.to_money_text())
        .transpose()?;
    let has_active_reservations = !load_open_reservations(db, Some(account_id), None)?.is_empty();

    let resolved_broker = resolve_entity_broker_state(
        db,
        root,
        account_id,
        &environment,
        &currency,
        &verified_cap,
        &entity_cash,
        invariant_holds,
        rec_clean,
        rec_reason.as_deref(),
        ext_quarantined,
        &quarantined_symbols,
        open_symbol_set.len() as u64,
        has_active_reservations,
        current_ns,
    )?;

    let has_uncertain_orders =
        if read_store::has_table(db, "coordinated_parent_orders").map_err(|_| unavailable())? {
            db.query_row(
                "SELECT 1 FROM coordinated_parent_orders
                  WHERE account_id = ?1 AND status = 'uncertain_disconnected' LIMIT 1",
                [account_id],
                |_| Ok(true),
            )
            .optional()
            .map_err(|_| unavailable())?
            .unwrap_or(false)
        } else {
            false
        };

    let mut ent_blocks = Vec::new();
    for f in &active_fences {
        if f.scope == "global" || f.scope == "entity" {
            ent_blocks.push(format!("stop_new_orders_{}", f.scope));
        }
    }
    if !entity_exec_enabled {
        ent_blocks.push("entity_execution_disabled".to_owned());
    }
    if environment == "live" && !live_status.authorized {
        ent_blocks.push(
            live_status
                .block_reason
                .unwrap_or_else(|| "live_authorization_missing".to_owned()),
        );
    }
    if has_uncertain_orders {
        ent_blocks.push("reconcile_open_orders_required".to_owned());
    }
    if !rec_clean {
        if rec_reason.as_deref() == Some("initial_funding_unverified") {
            ent_blocks.push("initial_funding_unverified".to_owned());
        } else {
            ent_blocks.push("entity_reconciliation_conflict".to_owned());
        }
    }
    if ext_quarantined {
        ent_blocks.push("external_unassigned_quarantine".to_owned());
    }
    if parent_prof.is_none() {
        ent_blocks.push("missing_parent_risk_profile".to_owned());
    }

    let portfolio_mode = if sub_views.is_empty() {
        "whole_account".to_owned()
    } else {
        "virtual_subaccounts".to_owned()
    };
    let entity_exec_mode = if entity_exec_enabled {
        "execution_enabled".to_owned()
    } else if sub_views.iter().any(|s| s.strategy_version_ref.is_some()) {
        "signal_only".to_owned()
    } else {
        "disabled".to_owned()
    };

    Ok(EntityAccountView {
        account_id: account_id.to_owned(),
        environment,
        currency,
        portfolio_mode,
        connection,
        broker_valuation: resolved_broker.broker_valuation,
        initial_funding: resolved_broker.initial_funding,
        verified_capital: verified_cap.to_money_text()?,
        allocated_capital: sum_alloc.to_money_text()?,
        unallocated_cash: unalloc_cash.to_money_text()?,
        entity_cash: entity_cash.to_money_text()?,
        reserved_cash: sum_reserved.to_money_text()?,
        cost_basis: sum_cost_basis.to_money_text()?,
        equity: entity_equity
            .as_ref()
            .map(ScaledDec::to_money_text)
            .transpose()?,
        equity_peak: ent_peak.to_money_text()?,
        realized_pnl: sum_realized.to_money_text()?,
        unrealized_pnl: entity_unreal
            .as_ref()
            .map(ScaledDec::to_money_text)
            .transpose()?,
        fees_paid: sum_fees.to_money_text()?,
        execution_mode: entity_exec_mode,
        execution_enabled: entity_exec_enabled,
        live_authorized: live_status.authorized,
        live_grant_persistent: live_status.persistent,
        live_grant_mode: live_status.mode,
        live_grant_expires_ns: live_status.expires_ns,
        block_reasons: ent_blocks,
        risk_profile: parent_prof
            .as_ref()
            .map(ParsedRiskProfile::to_view)
            .transpose()?,
        risk_utilization: RiskUtilizationView {
            daily_orders_used: ent_daily_orders,
            max_daily_orders: parent_prof.as_ref().map(|p| p.max_daily_orders),
            daily_buy_notional_used: ent_daily_buy.to_money_text()?,
            max_daily_buy_notional: parent_prof
                .as_ref()
                .map(|p| p.max_daily_buy_notional.to_money_text())
                .transpose()?,
            gross_exposure: sum_gross_exp.to_money_text()?,
            max_gross_exposure: parent_prof
                .as_ref()
                .map(|p| p.max_gross_exposure.to_money_text())
                .transpose()?,
            current_drawdown_bps: ent_dd,
            max_drawdown_bps: parent_prof
                .as_ref()
                .map(|p| p.max_drawdown_bps.to_money_text())
                .transpose()?,
        },
        reconciliation: EntityReconciliationView {
            clean: rec_clean && invariant_holds && quarantined_symbols.is_empty(),
            invariant_holds,
            internal_tree_status: resolved_broker.internal_tree_status,
            broker_reconciled: resolved_broker.broker_reconciled,
            broker_status: resolved_broker.broker_status,
            reason: rec_reason,
            external_quarantined: ext_quarantined,
            quarantined_symbols,
            external_unassigned_cash: ext_cash.to_money_text()?,
            external_unassigned_cost_basis: ext_lots.cost_basis.to_money_text()?,
            external_unassigned_positions: ext_pos_money,
        },
        active_fences,
        sub_accounts: sub_views,
    })
}

fn load_open_reservations(
    db: &Connection,
    account_id: Option<&str>,
    sub_account_id: Option<&str>,
) -> Result<Vec<OpenReservationView>, ApiError> {
    if !read_store::has_table(db, "order_reservations").map_err(|_| unavailable())? {
        return Ok(Vec::new());
    }
    let mut stmt = db
        .prepare(
            "SELECT tracking_id, account_id, sub_account_id, instrument_symbol, side,
                    quantity, filled_quantity, limit_price, reserved_cash, status
               FROM order_reservations
              WHERE status IN ('reserved', 'submitted_open')
                AND (?1 IS NULL OR account_id = ?1)
                AND (?2 IS NULL OR sub_account_id = ?2)
              ORDER BY created_ns ASC, tracking_id ASC",
        )
        .map_err(|_| unavailable())?;
    let mut rows = stmt
        .query(params![account_id, sub_account_id])
        .map_err(|_| unavailable())?;
    let mut out = Vec::new();
    while let Some(r) = rows.next().map_err(|_| unavailable())? {
        out.push(OpenReservationView {
            tracking_id: r.get(0).map_err(|_| unavailable())?,
            account_id: r.get(1).map_err(|_| unavailable())?,
            sub_account_id: r.get(2).map_err(|_| unavailable())?,
            symbol: r.get(3).map_err(|_| unavailable())?,
            side: r.get(4).map_err(|_| unavailable())?,
            quantity: r.get(5).map_err(|_| unavailable())?,
            filled_quantity: r.get(6).map_err(|_| unavailable())?,
            limit_price: parse_db_money(&r.get::<_, String>(7).map_err(|_| unavailable())?)?,
            reserved_cash: parse_db_money(&r.get::<_, String>(8).map_err(|_| unavailable())?)?,
            status: r.get(9).map_err(|_| unavailable())?,
        });
    }
    Ok(out)
}

fn load_entity_detail_sync(
    root: &Path,
    enabled: bool,
    account_id: &str,
    current_ns: i64,
    page: attribution::Page,
) -> Result<EntityAccountDetail, ApiError> {
    if !validate::alias(account_id) {
        return Err(bad_request("invalid_account_id", "Invalid account alias"));
    }
    if !enabled {
        return Err(not_found(
            "subaccounts_unavailable",
            "Private accounts API is disabled",
        ));
    }
    let db = open_subaccount_db(root, false)?
        .ok_or_else(|| not_found("unknown_entity_account", "No subaccount database"))?;
    // Parent legs and reservations must come from the same database snapshot.
    let db = db.unchecked_transaction().map_err(|_| unavailable())?;
    let entity = load_entity_view(&db, Some(root), account_id, current_ns)?;
    let active_reservations = load_open_reservations(&db, Some(account_id), None)?;

    let mut open_orders = Vec::new();
    if read_store::has_table(&db, "coordinated_parent_orders").map_err(|_| unavailable())? {
        let mut stmt = db
            .prepare(
                "SELECT parent_tracking_id, cycle_id, instrument_symbol, side, total_quantity,
                        filled_quantity, limit_price, status, broker_order_id, total_broker_fee,
                        children_json, created_ns, updated_ns
                   FROM coordinated_parent_orders
                  WHERE account_id = ?1
                    AND status IN ('reserved', 'submitted_open', 'partially_filled', 'uncertain_disconnected')
                  ORDER BY created_ns DESC, parent_tracking_id DESC",
            )
            .map_err(|_| unavailable())?;
        let mut rows = stmt.query([account_id]).map_err(|_| unavailable())?;
        while let Some(r) = rows.next().map_err(|_| unavailable())? {
            let c_json: String = r.get(10).map_err(|_| unavailable())?;
            let c_val: serde_json::Value =
                serde_json::from_str(&c_json).map_err(|_| unavailable())?;
            let mut legs = Vec::new();
            if let Some(arr) = c_val["children"].as_array() {
                for item in arr {
                    legs.push(CoordinatedChildLegView {
                        sub_account_id: item["sub_account_id"]
                            .as_str()
                            .ok_or_else(unavailable)?
                            .to_owned(),
                        child_tracking_id: item["child_tracking_id"]
                            .as_str()
                            .ok_or_else(unavailable)?
                            .to_owned(),
                        requested_quantity: item["requested_quantity"]
                            .as_i64()
                            .ok_or_else(unavailable)?,
                        filled_quantity: item["filled_quantity"]
                            .as_i64()
                            .ok_or_else(unavailable)?,
                        apportioned_fee: parse_db_money(
                            item["apportioned_fee"].as_str().ok_or_else(unavailable)?,
                        )?,
                        priority: item["priority"].as_i64().unwrap_or(0),
                        strategy_version_ref: item["strategy_version_ref"]
                            .as_str()
                            .map(ToOwned::to_owned),
                    });
                }
            }
            open_orders.push(CoordinatedOrderView {
                parent_tracking_id: r.get(0).map_err(|_| unavailable())?,
                cycle_id: r.get(1).map_err(|_| unavailable())?,
                symbol: r.get(2).map_err(|_| unavailable())?,
                side: r.get(3).map_err(|_| unavailable())?,
                total_quantity: r.get(4).map_err(|_| unavailable())?,
                filled_quantity: r.get(5).map_err(|_| unavailable())?,
                limit_price: parse_db_money(&r.get::<_, String>(6).map_err(|_| unavailable())?)?,
                status: r.get(7).map_err(|_| unavailable())?,
                broker_order_id: r.get(8).map_err(|_| unavailable())?,
                total_broker_fee: parse_db_money(
                    &r.get::<_, String>(9).map_err(|_| unavailable())?,
                )?,
                children: legs,
                created_ns: r.get(11).map_err(|_| unavailable())?,
                updated_ns: r.get(12).map_err(|_| unavailable())?,
            });
        }
    }

    let mut recent_fills = Vec::new();
    if read_store::has_table(&db, "coordinated_fill_receipts").map_err(|_| unavailable())? {
        let mut stmt = db
            .prepare(
                "SELECT broker_fill_id, parent_tracking_id, instrument_symbol, side,
                        filled_quantity, fill_price, broker_fee, fee_quantum, at_ms,
                        attribution_source, apportionment_json
                   FROM coordinated_fill_receipts
                  WHERE account_id = ?1
                  ORDER BY at_ms DESC, broker_fill_id DESC
                  LIMIT 100",
            )
            .map_err(|_| unavailable())?;
        let mut rows = stmt.query([account_id]).map_err(|_| unavailable())?;
        while let Some(r) = rows.next().map_err(|_| unavailable())? {
            let fee_opt: Option<String> = r.get(6).map_err(|_| unavailable())?;
            let q_opt: Option<String> = r.get(7).map_err(|_| unavailable())?;
            let app_raw: String = r.get(10).map_err(|_| unavailable())?;
            let app_val: serde_json::Value =
                serde_json::from_str(&app_raw).map_err(|_| unavailable())?;
            let mut allocs = Vec::new();
            if let Some(arr) = app_val["allocations"].as_array() {
                for a in arr {
                    allocs.push(FillChildAllocationView {
                        sub_account_id: a["sub_account_id"]
                            .as_str()
                            .ok_or_else(unavailable)?
                            .to_owned(),
                        child_tracking_id: a["child_tracking_id"]
                            .as_str()
                            .ok_or_else(unavailable)?
                            .to_owned(),
                        filled_shares: a["filled_shares"].as_i64().ok_or_else(unavailable)?,
                        apportioned_fee: parse_db_money(
                            a["apportioned_fee"].as_str().ok_or_else(unavailable)?,
                        )?,
                        received_fee_remainder_units: a["received_fee_remainder_units"]
                            .as_i64()
                            .unwrap_or(0),
                    });
                }
            }
            let fee_status = if fee_opt.is_some() {
                "known".to_owned()
            } else {
                "unknown".to_owned()
            };
            recent_fills.push(ApportionedFillView {
                broker_fill_id: r.get(0).map_err(|_| unavailable())?,
                parent_tracking_id: r.get(1).map_err(|_| unavailable())?,
                symbol: r.get(2).map_err(|_| unavailable())?,
                side: r.get(3).map_err(|_| unavailable())?,
                filled_quantity: r.get(4).map_err(|_| unavailable())?,
                fill_price: parse_db_money(&r.get::<_, String>(5).map_err(|_| unavailable())?)?,
                broker_fee: fee_opt.as_deref().map(parse_db_money).transpose()?,
                fee_status,
                fee_quantum: q_opt.as_deref().map(parse_db_money).transpose()?,
                at_ms: r.get(8).map_err(|_| unavailable())?,
                attribution_source: r.get(9).map_err(|_| unavailable())?,
                allocations: allocs,
            });
        }
    }

    let mut risk_block_history = Vec::new();
    if read_store::has_table(&db, "risk_audit_log").map_err(|_| unavailable())? {
        let mut stmt = db
            .prepare(
                "SELECT tracking_id, sub_account_id, instrument_symbol, side, quantity,
                        decision, reason, evaluated_at_ns
                   FROM risk_audit_log
                  WHERE account_id = ?1
                  ORDER BY audit_id DESC
                  LIMIT 100",
            )
            .map_err(|_| unavailable())?;
        let mut rows = stmt.query([account_id]).map_err(|_| unavailable())?;
        while let Some(r) = rows.next().map_err(|_| unavailable())? {
            risk_block_history.push(RiskBlockHistoryEntry {
                source: "risk_engine".to_owned(),
                tracking_id: Some(r.get(0).map_err(|_| unavailable())?),
                sub_account_id: r.get(1).map_err(|_| unavailable())?,
                symbol: r.get(2).map_err(|_| unavailable())?,
                side: r.get(3).map_err(|_| unavailable())?,
                quantity: r.get(4).map_err(|_| unavailable())?,
                decision: r.get(5).map_err(|_| unavailable())?,
                reason: r.get(6).map_err(|_| unavailable())?,
                at_ns: r.get(7).map_err(|_| unavailable())?,
            });
        }
    }
    if read_store::has_table(&db, "coordinator_cycle_decisions").map_err(|_| unavailable())? {
        let mut stmt = db
            .prepare(
                "SELECT child_tracking_id, sub_account_id, instrument_symbol, delta_shares,
                        outcome, reason, created_ns
                   FROM coordinator_cycle_decisions
                  WHERE account_id = ?1 AND outcome IN ('deferred', 'blocked')
                  ORDER BY decision_id DESC
                  LIMIT 100",
            )
            .map_err(|_| unavailable())?;
        let mut rows = stmt.query([account_id]).map_err(|_| unavailable())?;
        while let Some(r) = rows.next().map_err(|_| unavailable())? {
            let delta: i64 = r.get(3).map_err(|_| unavailable())?;
            risk_block_history.push(RiskBlockHistoryEntry {
                source: "coordinator".to_owned(),
                tracking_id: r.get(0).map_err(|_| unavailable())?,
                sub_account_id: r.get(1).map_err(|_| unavailable())?,
                symbol: r.get(2).map_err(|_| unavailable())?,
                side: if delta >= 0 {
                    "buy".to_owned()
                } else {
                    "sell".to_owned()
                },
                quantity: delta.abs(),
                decision: r.get(4).map_err(|_| unavailable())?,
                reason: r.get(5).map_err(|_| unavailable())?,
                at_ns: r.get(6).map_err(|_| unavailable())?,
            });
        }
    }

    let (attribution, daily_attribution_series, daily_attribution_next_cursor) =
        attribution::load(&db, &entity, current_ns, page)?;

    Ok(EntityAccountDetail {
        entity,
        open_orders,
        active_reservations,
        recent_fills,
        risk_block_history,
        attribution,
        daily_attribution_series,
        daily_attribution_next_cursor,
    })
}

fn load_overview_sync(
    root: &Path,
    enabled: bool,
    q: SubAccountOverviewQuery,
    current_ns: i64,
) -> Result<SubAccountOverview, ApiError> {
    if q.account.as_deref().is_some_and(|a| !validate::alias(a)) {
        return Err(bad_request(
            "invalid_account_query",
            "Invalid account alias",
        ));
    }
    if q.environment
        .as_deref()
        .is_some_and(|e| !valid_environment(e))
    {
        return Err(bad_request(
            "invalid_environment_query",
            "Invalid environment filter",
        ));
    }
    let gen_ms = current_ns.div_euclid(1_000_000);
    if !enabled {
        return Ok(SubAccountOverview {
            state: "disabled".to_owned(),
            generated_ms: gen_ms,
            global_fence: None,
            entities: Vec::new(),
        });
    }
    let Some(db) = open_subaccount_db(root, false)? else {
        return Ok(SubAccountOverview {
            state: "unconfigured".to_owned(),
            generated_ms: gen_ms,
            global_fence: None,
            entities: Vec::new(),
        });
    };
    let db = db.unchecked_transaction().map_err(|_| unavailable())?;
    if !read_store::has_table(&db, "entity_accounts").map_err(|_| unavailable())? {
        return Ok(SubAccountOverview {
            state: "unconfigured".to_owned(),
            generated_ms: gen_ms,
            global_fence: None,
            entities: Vec::new(),
        });
    }

    let global_fence = load_active_fences(&db, None, None)?.into_iter().next();
    let mut stmt = db
        .prepare(
            "SELECT account_id FROM entity_accounts
              WHERE (?1 IS NULL OR account_id = ?1)
                AND (?2 IS NULL OR environment = ?2)
              ORDER BY account_id ASC",
        )
        .map_err(|_| unavailable())?;
    let ids: Vec<String> = stmt
        .query_map(params![q.account, q.environment], |r| r.get(0))
        .map_err(|_| unavailable())?
        .collect::<rusqlite::Result<_>>()
        .map_err(|_| unavailable())?;

    let mut entities = Vec::with_capacity(ids.len());
    for id in ids {
        entities.push(load_entity_view(&db, Some(root), &id, current_ns)?);
    }
    let state = if entities.is_empty() {
        "unconfigured".to_owned()
    } else {
        "available".to_owned()
    };
    Ok(SubAccountOverview {
        state,
        generated_ms: gen_ms,
        global_fence,
        entities,
    })
}

// --- Write / Control Handlers (Synchronous SQLite Immediate Transactions) ---

fn upsert_entity_sync(
    root: &Path,
    req: UpsertEntityAccountRequest,
    ts: i64,
) -> Result<EntityAccountView, ApiError> {
    if !validate::alias(&req.account_id) {
        return Err(bad_request(
            "invalid_account_id",
            "Invalid neutral account alias",
        ));
    }
    if !valid_environment(&req.environment) {
        return Err(bad_request(
            "invalid_environment",
            "environment must be simulate, paper, or live",
        ));
    }
    if !valid_currency(&req.currency) {
        return Err(bad_request("invalid_currency", "Invalid currency code"));
    }
    if req.environment == "live" && !req.read_only_market_gateway {
        return Err(bad_request(
            "read_only_market_gateway_required",
            "Live entity requires ReadOnlyApi=yes market gateway",
        ));
    }
    let cap = ScaledDec::from_money(&req.verified_capital)
        .map_err(|m| bad_request("invalid_decimal", m))?;
    if cap.is_negative() {
        return Err(bad_request(
            "negative_not_allowed",
            "verified_capital must be >= 0",
        ));
    }
    if let Some(reason) = req.initial_funding_reason.as_deref()
        && initial_funding_unverified_message(reason).is_none()
    {
        return Err(bad_request(
            "invalid_unverified_reason",
            "Unknown initial_funding_reason code",
        ));
    }
    let explicit_unverified =
        req.initial_funding_verified == Some(false) || req.initial_funding_reason.is_some();
    if cap.is_positive() && explicit_unverified {
        return Err(bad_request(
            "contradictory_initial_funding",
            "Positive verified_capital cannot be marked initial_funding_verified=false",
        ));
    }
    if cap.is_zero() && req.initial_funding_verified == Some(true) {
        return Err(bad_request(
            "contradictory_initial_funding",
            "Zero verified_capital cannot be marked initial_funding_verified=true",
        ));
    }
    if !cap.is_positive() && req.broker_reconciled == Some(true) {
        return Err(bad_request(
            "contradictory_broker_reconciliation",
            "Unverified zero-capital entity cannot be marked broker_reconciled=true",
        ));
    }
    let venue = req
        .venue
        .unwrap_or_else(|| format!("ibkr_{}", req.environment));
    if !valid_ref_token(&venue) {
        return Err(bad_request("invalid_venue", "Invalid venue identifier"));
    }
    if let Some(dig) = &req.preflight_digest
        && !valid_hex64(dig)
    {
        return Err(bad_request(
            "invalid_preflight_digest",
            "Expected 64-char sha256 hex",
        ));
    }

    let mut db = open_subaccount_db(root, true)?.ok_or_else(unavailable)?;
    let tx = db
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(|_| unavailable())?;
    let existing: Option<(String, String, Option<String>)> = tx
        .query_row(
            "SELECT environment, currency, reconciliation_reason
               FROM entity_accounts WHERE account_id = ?1",
            [&req.account_id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()
        .map_err(|_| unavailable())?;

    let cap_str = cap.to_canonical_string();
    let day_key = utc_day_key(ts);
    if let Some((old_env, old_cur, old_rec_reason)) = existing {
        if old_env != req.environment || old_cur != req.currency {
            return Err(conflict(
                "entity_identity_immutable",
                "Cannot change environment or currency of existing entity account",
            ));
        }
        let mut stmt = tx
            .prepare("SELECT allocated_capital FROM virtual_sub_accounts WHERE account_id = ?1")
            .map_err(|_| unavailable())?;
        let allocs: Vec<String> = stmt
            .query_map([&req.account_id], |r| r.get(0))
            .map_err(|_| unavailable())?
            .collect::<rusqlite::Result<_>>()
            .map_err(|_| unavailable())?;
        let mut sum_alloc = ScaledDec::zero();
        for a in allocs {
            sum_alloc = sum_alloc.add(&ScaledDec::parse(&a).map_err(|_| unavailable())?);
        }
        if cap < sum_alloc {
            return Err(conflict(
                "over_allocation",
                "New verified_capital is below total allocated virtual sub-account capital",
            ));
        }
        let snapshot = load_entity_view(&tx, Some(root), &req.account_id, ts)?;
        if snapshot.initial_funding.verified && explicit_unverified {
            return Err(conflict(
                "initial_funding_already_verified",
                "Verified entity account cannot be reverted to unverified initial funding",
            ));
        }
        let (profile_id, version, day_start): (Option<String>, Option<i64>, String) = tx
            .query_row(
                "SELECT risk_profile_id,risk_profile_version,day_start_equity FROM entity_accounts WHERE account_id=?1",
                [&req.account_id],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .map_err(|_| unavailable())?;
        if let Some(parent) = load_profile_opt(&tx, profile_id.as_deref(), version)? {
            let mut violations = validate_parent_against_capital(&parent, &cap);
            for child in &snapshot.sub_accounts {
                if let Some(bound) = &child.risk_profile
                    && let Some(profile) = load_profile_opt(
                        &tx,
                        Some(&bound.risk_profile_id),
                        Some(bound.version.into()),
                    )?
                {
                    let allocation = ScaledDec::from_money(&child.allocated_capital)
                        .map_err(|_| unavailable())?;
                    violations.extend(validate_parent_child_dominance(
                        &parent,
                        &profile,
                        &cap,
                        &allocation,
                    ));
                }
            }
            if !violations.is_empty() {
                return Err(conflict(
                    "parent_child_dominance_violation",
                    &violations.join(","),
                ));
            }
        }
        let delta =
            cap.sub(&ScaledDec::from_money(&snapshot.verified_capital).map_err(|_| unavailable())?);
        let peak = ScaledDec::from_money(&snapshot.equity_peak)
            .map_err(|_| unavailable())?
            .add(&delta);
        let start = ScaledDec::parse(&day_start)
            .map_err(|_| unavailable())?
            .add(&delta);
        let new_unalloc = cap.sub(&sum_alloc);
        let clear_unverified = cap.is_positive()
            && old_rec_reason.as_deref() == Some("initial_funding_unverified")
            && !snapshot.reconciliation.external_quarantined;
        if clear_unverified {
            tx.execute(
                "UPDATE entity_accounts
                    SET verified_capital = ?1, unallocated_cash = ?2, updated_ns = ?3,
                        equity_peak = ?5, day_start_equity = ?6,
                        reconciliation_clean = 1, reconciliation_reason = NULL
                  WHERE account_id = ?4",
                params![
                    cap_str,
                    new_unalloc.to_canonical_string(),
                    ts,
                    req.account_id,
                    peak.to_canonical_string(),
                    start.to_canonical_string()
                ],
            )
            .map_err(|_| unavailable())?;
        } else {
            tx.execute(
                "UPDATE entity_accounts
                    SET verified_capital = ?1, unallocated_cash = ?2, updated_ns = ?3,
                        equity_peak = ?5, day_start_equity = ?6
                  WHERE account_id = ?4",
                params![
                    cap_str,
                    new_unalloc.to_canonical_string(),
                    ts,
                    req.account_id,
                    peak.to_canonical_string(),
                    start.to_canonical_string()
                ],
            )
            .map_err(|_| unavailable())?;
        }
        if cap.is_positive() {
            let rec_param = req.broker_reconciled.map(i64::from);
            tx.execute(
                "INSERT INTO entity_broker_snapshots (
                    account_id, funding_verified, funding_unverified_reason, broker_reconciled, updated_ns
                 ) VALUES (?1, 1, NULL, COALESCE(?2, 0), ?3)
                 ON CONFLICT(account_id) DO UPDATE SET
                    funding_verified = 1,
                    funding_unverified_reason = NULL,
                    broker_reconciled = COALESCE(?2, entity_broker_snapshots.broker_reconciled),
                    updated_ns = excluded.updated_ns",
                params![req.account_id, rec_param, ts],
            )
            .map_err(|_| unavailable())?;
        } else if explicit_unverified {
            tx.execute(
                "UPDATE entity_accounts
                    SET reconciliation_clean = 0,
                        reconciliation_reason = 'initial_funding_unverified',
                        updated_ns = ?1
                  WHERE account_id = ?2",
                params![ts, req.account_id],
            )
            .map_err(|_| unavailable())?;
            tx.execute(
                "INSERT INTO entity_broker_snapshots (
                    account_id, funding_verified, funding_unverified_reason, broker_reconciled, updated_ns
                 ) VALUES (?1, 0, ?2, 0, ?3)
                 ON CONFLICT(account_id) DO UPDATE SET
                    funding_verified = 0,
                    funding_unverified_reason = COALESCE(excluded.funding_unverified_reason, entity_broker_snapshots.funding_unverified_reason),
                    broker_reconciled = 0,
                    updated_ns = excluded.updated_ns",
                params![req.account_id, req.initial_funding_reason, ts],
            )
            .map_err(|_| unavailable())?;
        }
    } else {
        // Every new entity account strictly defaults to execution_enabled = 0 ("disabled")!
        let (init_rec_clean, init_rec_reason): (i64, Option<&str>) = if explicit_unverified {
            (0, Some("initial_funding_unverified"))
        } else {
            (1, None)
        };
        tx.execute(
            "INSERT INTO entity_accounts (
                account_id, environment, currency, verified_capital, unallocated_cash,
                execution_enabled, risk_profile_id, risk_profile_version, risk_profile_digest,
                equity_peak, day_key, day_start_equity, reconciliation_clean,
                reconciliation_reason, external_quarantined, updated_ns
             ) VALUES (?1, ?2, ?3, ?4, ?4, 0, NULL, NULL, NULL, ?4, ?5, ?4, ?6, ?7, 0, ?8)",
            params![
                req.account_id,
                req.environment,
                req.currency,
                cap_str,
                day_key,
                init_rec_clean,
                init_rec_reason,
                ts
            ],
        )
        .map_err(|_| unavailable())?;
        tx.execute(
            "INSERT INTO external_unassigned_ledger (
                account_id, cash, realized_pnl, gross_realized_pnl, fees_paid,
                net_adjustments, events_json, updated_ns
             ) VALUES (?1, '0', '0', '0', '0', '0', '{\"events\":[]}', ?2)",
            params![req.account_id, ts],
        )
        .map_err(|_| unavailable())?;
        if explicit_unverified || cap.is_positive() {
            let funded = i64::from(cap.is_positive());
            let reconciled = i64::from(cap.is_positive() && req.broker_reconciled.unwrap_or(false));
            tx.execute(
                "INSERT INTO entity_broker_snapshots (
                    account_id, funding_verified, funding_unverified_reason, broker_reconciled, updated_ns
                 ) VALUES (?1, ?2, ?3, ?4, ?5)",
                params![
                    req.account_id,
                    funded,
                    if cap.is_positive() {
                        None
                    } else {
                        req.initial_funding_reason.as_deref()
                    },
                    reconciled,
                    ts
                ],
            )
            .map_err(|_| unavailable())?;
        }
    }

    if let Some(mut val_req) = req.broker_valuation {
        if val_req.initial_funding_reason.is_none() && !cap.is_positive() {
            val_req.initial_funding_reason = req.initial_funding_reason.clone();
        }
        if val_req.broker_reconciled.is_none() {
            val_req.broker_reconciled = req.broker_reconciled;
        }
        apply_broker_valuation_tx(&tx, &req.account_id, val_req, ts)?;
    }

    let pf_ok = req.preflight_passed.unwrap_or(false);
    let conn_state = if pf_ok {
        "connected_read_only"
    } else {
        "disconnected"
    };
    tx.execute(
        "INSERT INTO entity_connection_status (
            account_id, venue, connection_state, read_only_market_gateway,
            preflight_passed, preflight_digest, preflight_at_ns, last_heartbeat_ns, updated_ns
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?7, ?7)
         ON CONFLICT(account_id) DO UPDATE SET
            venue = excluded.venue,
            connection_state = excluded.connection_state,
            read_only_market_gateway = excluded.read_only_market_gateway,
            preflight_passed = COALESCE(?8, entity_connection_status.preflight_passed),
            preflight_digest = COALESCE(excluded.preflight_digest, entity_connection_status.preflight_digest),
            preflight_at_ns = CASE WHEN ?8 IS NOT NULL THEN excluded.preflight_at_ns ELSE entity_connection_status.preflight_at_ns END,
            updated_ns = excluded.updated_ns",
        params![
            req.account_id,
            venue,
            conn_state,
            i64::from(req.read_only_market_gateway),
            i64::from(pf_ok),
            req.preflight_digest,
            ts,
            req.preflight_passed.map(i64::from),
        ],
    )
    .map_err(|_| unavailable())?;

    let view = load_entity_view(&tx, Some(root), &req.account_id, ts)?;
    tx.commit().map_err(|_| unavailable())?;
    Ok(view)
}

fn apply_broker_valuation_tx(
    tx: &rusqlite::Transaction<'_>,
    account_id: &str,
    req: RecordBrokerValuationRequest,
    ts: i64,
) -> Result<(), ApiError> {
    let norm_account_type = match req.account_type.as_deref() {
        None | Some("unknown") => None,
        Some("cash") => Some("cash"),
        Some("margin") => Some("margin"),
        Some(_) => {
            return Err(bad_request(
                "invalid_account_type",
                "account_type must be cash, margin, or unknown",
            ));
        }
    };
    if let Some(ccy) = req.base_currency.as_deref()
        && !valid_currency(ccy)
    {
        return Err(bad_request(
            "invalid_currency",
            "Invalid base_currency code",
        ));
    }
    let now_ms = ts.div_euclid(1_000_000);
    if !(1..super::MAX_AT).contains(&req.as_of_ms) || req.as_of_ms > now_ms + 10_000 {
        return Err(bad_request(
            "invalid_as_of_ms",
            "as_of_ms must be a valid non-future UTC epoch millisecond timestamp",
        ));
    }
    let max_age_ms = req.max_age_ms.unwrap_or(DEFAULT_BROKER_SNAPSHOT_MAX_AGE_MS);
    if !(1_000..=86_400_000).contains(&max_age_ms) {
        return Err(bad_request(
            "invalid_max_age_ms",
            "max_age_ms must be between 1000 and 86400000",
        ));
    }
    let pos_cnt = match req.position_count {
        None => None,
        Some(n) if n <= 1_000_000 => Some(i64::try_from(n).unwrap()),
        Some(_) => {
            return Err(bad_request(
                "invalid_position_count",
                "position_count exceeds 1000000",
            ));
        }
    };
    let ord_cnt = match req.open_order_count {
        None => None,
        Some(n) if n <= 1_000_000 => Some(i64::try_from(n).unwrap()),
        Some(_) => {
            return Err(bad_request(
                "invalid_open_order_count",
                "open_order_count exceeds 1000000",
            ));
        }
    };
    if let Some(reason) = req.initial_funding_reason.as_deref()
        && initial_funding_unverified_message(reason).is_none()
    {
        return Err(bad_request(
            "invalid_unverified_reason",
            "Unknown initial_funding_reason code",
        ));
    }

    let canon_opt = |opt: &Option<MoneyText>| -> Result<Option<String>, ApiError> {
        opt.as_ref()
            .map(|m| {
                ScaledDec::from_money(m)
                    .map(|d| d.to_canonical_string())
                    .map_err(|msg| bad_request("invalid_decimal", msg))
            })
            .transpose()
    };
    let nlv_s = canon_opt(&req.net_liquidation)?;
    let cash_s = canon_opt(&req.cash_balance)?;
    let settled_s = canon_opt(&req.settled_cash)?;
    let avail_s = canon_opt(&req.available_funds)?;
    let excess_s = canon_opt(&req.excess_liquidity)?;
    let unreal_s = canon_opt(&req.unrealized_pnl)?;

    let (verified_cap_s, rec_reason): (String, Option<String>) = tx
        .query_row(
            "SELECT verified_capital, reconciliation_reason
               FROM entity_accounts WHERE account_id = ?1",
            [account_id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()
        .map_err(|_| unavailable())?
        .ok_or_else(|| not_found("unknown_entity_account", "Entity account not found"))?;
    let verified_cap = ScaledDec::parse(&verified_cap_s).map_err(|_| unavailable())?;

    let existing_snap: Option<(Option<i64>, bool, Option<String>, bool)> = tx
        .query_row(
            "SELECT as_of_ms, funding_verified, funding_unverified_reason, broker_reconciled
               FROM entity_broker_snapshots WHERE account_id = ?1",
            [account_id],
            |r| {
                Ok((
                    r.get(0)?,
                    r.get::<_, i64>(1)? != 0,
                    r.get(2)?,
                    r.get::<_, i64>(3)? != 0,
                ))
            },
        )
        .optional()
        .map_err(|_| unavailable())?;

    if let Some((Some(prev_ms), _, _, _)) = &existing_snap
        && *prev_ms > req.as_of_ms
    {
        return Err(conflict(
            "regressed_broker_snapshot",
            "Broker valuation snapshot timestamp is older than current stored snapshot",
        ));
    }

    let snap_verified = existing_snap.as_ref().is_some_and(|s| s.1);
    let already_verified = rec_reason.as_deref() != Some("initial_funding_unverified")
        && (verified_cap.is_positive() || snap_verified);
    if already_verified && req.initial_funding_reason.is_some() {
        return Err(conflict(
            "initial_funding_already_verified",
            "Verified initial funding cannot be overwritten by a read-only valuation refresh",
        ));
    }
    if !already_verified && req.broker_reconciled == Some(true) {
        return Err(conflict(
            "initial_funding_unverified",
            "Unverified entity account cannot be marked broker_reconciled=true",
        ));
    }

    let eff_reason = if already_verified {
        None
    } else {
        req.initial_funding_reason
            .or_else(|| existing_snap.as_ref().and_then(|s| s.2.clone()))
    };
    let eff_reconciled = if already_verified {
        req.broker_reconciled
            .unwrap_or_else(|| existing_snap.as_ref().is_some_and(|s| s.3))
    } else {
        false
    };

    if !already_verified && eff_reason.is_some() && rec_reason.is_none() {
        tx.execute(
            "UPDATE entity_accounts
                SET reconciliation_clean = 0,
                    reconciliation_reason = 'initial_funding_unverified',
                    updated_ns = ?1
              WHERE account_id = ?2",
            params![ts, account_id],
        )
        .map_err(|_| unavailable())?;
    }

    tx.execute(
        "INSERT INTO entity_broker_snapshots (
            account_id, account_type, base_currency,
            net_liquidation, cash_balance, settled_cash,
            available_funds, excess_liquidity, unrealized_pnl,
            position_count, open_order_count, as_of_ms, max_age_ms,
            funding_verified, funding_unverified_reason, broker_reconciled, updated_ns
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17)
         ON CONFLICT(account_id) DO UPDATE SET
            account_type = excluded.account_type,
            base_currency = excluded.base_currency,
            net_liquidation = excluded.net_liquidation,
            cash_balance = excluded.cash_balance,
            settled_cash = excluded.settled_cash,
            available_funds = excluded.available_funds,
            excess_liquidity = excluded.excess_liquidity,
            unrealized_pnl = excluded.unrealized_pnl,
            position_count = excluded.position_count,
            open_order_count = excluded.open_order_count,
            as_of_ms = excluded.as_of_ms,
            max_age_ms = excluded.max_age_ms,
            funding_verified = excluded.funding_verified,
            funding_unverified_reason = excluded.funding_unverified_reason,
            broker_reconciled = excluded.broker_reconciled,
            updated_ns = excluded.updated_ns",
        params![
            account_id,
            norm_account_type,
            req.base_currency,
            nlv_s,
            cash_s,
            settled_s,
            avail_s,
            excess_s,
            unreal_s,
            pos_cnt,
            ord_cnt,
            req.as_of_ms,
            max_age_ms,
            i64::from(already_verified),
            eff_reason,
            i64::from(eff_reconciled),
            ts,
        ],
    )
    .map_err(|_| unavailable())?;
    Ok(())
}

fn record_broker_valuation_sync(
    root: &Path,
    account_id: &str,
    req: RecordBrokerValuationRequest,
    ts: i64,
) -> Result<EntityAccountView, ApiError> {
    if !validate::alias(account_id) {
        return Err(bad_request(
            "invalid_account_id",
            "Invalid neutral account alias",
        ));
    }
    let mut db = open_subaccount_db(root, true)?.ok_or_else(unavailable)?;
    let tx = db
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(|_| unavailable())?;
    apply_broker_valuation_tx(&tx, account_id, req, ts)?;
    let view = load_entity_view(&tx, Some(root), account_id, ts)?;
    tx.commit().map_err(|_| unavailable())?;
    Ok(view)
}

fn allocate_subaccounts_sync(
    root: &Path,
    account_id: &str,
    req: SubAccountAllocationRequest,
    ts: i64,
) -> Result<EntityAccountView, ApiError> {
    if !validate::alias(account_id) {
        return Err(bad_request("invalid_account_id", "Invalid account alias"));
    }
    if !matches!(req.mode.as_str(), "fixed" | "ratios") {
        return Err(bad_request(
            "invalid_allocation_mode",
            "mode must be 'fixed' or 'ratios'",
        ));
    }
    let quantum = match &req.quantum {
        Some(q) => {
            let d = ScaledDec::from_money(q).map_err(|m| bad_request("invalid_decimal", m))?;
            if !d.is_positive() {
                return Err(bad_request("invalid_quantum", "quantum must be > 0"));
            }
            d
        }
        None => ScaledDec::parse("0.01").unwrap(),
    };

    let mut parsed_inputs = BTreeMap::new();
    for (sid, raw_m) in &req.allocations {
        if !validate::alias(sid) {
            return Err(bad_request(
                "invalid_sub_account_id",
                "Invalid virtual sub-account alias",
            ));
        }
        let d = ScaledDec::from_money(raw_m).map_err(|m| bad_request("invalid_decimal", m))?;
        if d.is_negative() {
            return Err(bad_request(
                "negative_not_allowed",
                "Allocation cannot be negative",
            ));
        }
        parsed_inputs.insert(sid.clone(), d);
    }

    let mut db = open_subaccount_db(root, true)?.ok_or_else(unavailable)?;
    let tx = db
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(|_| unavailable())?;

    let (verified_cap_s, ent_prof_id, ent_prof_ver): (String, Option<String>, Option<i64>) = tx
        .query_row(
            "SELECT verified_capital, risk_profile_id, risk_profile_version
               FROM entity_accounts WHERE account_id = ?1",
            [account_id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()
        .map_err(|_| unavailable())?
        .ok_or_else(|| not_found("unknown_entity_account", "Entity account not found"))?;
    let verified_cap = ScaledDec::parse(&verified_cap_s).map_err(|_| unavailable())?;
    let parent_prof = load_profile_opt(&tx, ent_prof_id.as_deref(), ent_prof_ver)?;
    let marks = load_marks(&tx, account_id)?;

    let mut target_fixed = BTreeMap::new();
    if req.mode == "ratios" {
        let mut ratio_sum = ScaledDec::zero();
        for (sid, r) in &parsed_inputs {
            if r > &ScaledDec::one() {
                return Err(conflict("over_allocation", "Sub-account ratio exceeds 1"));
            }
            ratio_sum = ratio_sum.add(r);
            let fixed = verified_cap
                .ratio_alloc_floor(r, &quantum)
                .map_err(|m| bad_request("invalid_ratio", m))?;
            target_fixed.insert(sid.clone(), fixed);
        }
        if ratio_sum > ScaledDec::one() {
            return Err(conflict("over_allocation", "Sum of ratios exceeds 1"));
        }
    } else {
        target_fixed = parsed_inputs;
    }

    #[derive(Clone)]
    struct ExistingSub {
        alloc: ScaledDec,
        avail: ScaledDec,
        res: ScaledDec,
        peak: ScaledDec,
        day_start: ScaledDec,
        prof_id: Option<String>,
        prof_ver: Option<i64>,
    }
    let mut existing_subs: BTreeMap<String, ExistingSub> = BTreeMap::new();
    {
        let mut stmt = tx
            .prepare(
                "SELECT sub_account_id, allocated_capital, available_cash, reserved_cash,
                        equity_peak, day_start_equity, risk_profile_id, risk_profile_version
                   FROM virtual_sub_accounts WHERE account_id = ?1",
            )
            .map_err(|_| unavailable())?;
        let mut rows = stmt.query([account_id]).map_err(|_| unavailable())?;
        while let Some(r) = rows.next().map_err(|_| unavailable())? {
            existing_subs.insert(
                r.get(0).map_err(|_| unavailable())?,
                ExistingSub {
                    alloc: ScaledDec::parse(&r.get::<_, String>(1).map_err(|_| unavailable())?)
                        .map_err(|_| unavailable())?,
                    avail: ScaledDec::parse(&r.get::<_, String>(2).map_err(|_| unavailable())?)
                        .map_err(|_| unavailable())?,
                    res: ScaledDec::parse(&r.get::<_, String>(3).map_err(|_| unavailable())?)
                        .map_err(|_| unavailable())?,
                    peak: ScaledDec::parse(&r.get::<_, String>(4).map_err(|_| unavailable())?)
                        .map_err(|_| unavailable())?,
                    day_start: ScaledDec::parse(&r.get::<_, String>(5).map_err(|_| unavailable())?)
                        .map_err(|_| unavailable())?,
                    prof_id: r.get(6).map_err(|_| unavailable())?,
                    prof_ver: r.get(7).map_err(|_| unavailable())?,
                },
            );
        }
    }

    let mut final_allocs: BTreeMap<String, ScaledDec> = existing_subs
        .iter()
        .map(|(k, v)| (k.clone(), v.alloc.clone()))
        .collect();
    if !req.merge {
        for (sid, ex) in &existing_subs {
            if !target_fixed.contains_key(sid) {
                let lots = load_bucket_lots(&tx, account_id, sid, &marks)?;
                let committed = ex.res.add(&lots.locked_cost);
                if committed.is_positive() {
                    return Err(conflict(
                        "allocation_below_committed",
                        "Cannot zero omitted sub-account holding committed capital",
                    ));
                }
                final_allocs.insert(sid.clone(), ScaledDec::zero());
            }
        }
    }
    for (sid, new_a) in target_fixed {
        final_allocs.insert(sid, new_a);
    }

    let mut total_proposed = ScaledDec::zero();
    for a in final_allocs.values() {
        total_proposed = total_proposed.add(a);
    }
    if total_proposed > verified_cap {
        return Err(conflict(
            "over_allocation",
            "Sum of virtual sub-account allocations exceeds verified_capital",
        ));
    }

    let day_key = utc_day_key(ts);
    for (sid, new_alloc) in &final_allocs {
        if let Some(ex) = existing_subs.get(sid) {
            // Match the domain ledger. Reinvested gains can leave an unchanged
            // allocation below lot cost. Only a withdrawal draws down backing.
            if new_alloc < &ex.alloc {
                let lots = load_bucket_lots(&tx, account_id, sid, &marks)?;
                let committed = ex.res.add(&lots.locked_cost);
                if new_alloc < &committed {
                    return Err(conflict(
                        "allocation_below_committed",
                        "New allocation is below reserved cash plus locked position cost",
                    ));
                }
                let reduction = ex.alloc.sub(new_alloc);
                if reduction > ex.avail {
                    return Err(conflict(
                        "allocation_below_committed",
                        "Allocation reduction exceeds available_cash",
                    ));
                }
            }
            if let (Some(p_prof), Some(c_prof)) = (
                &parent_prof,
                load_profile_opt(&tx, ex.prof_id.as_deref(), ex.prof_ver)?,
            ) {
                let dom =
                    validate_parent_child_dominance(p_prof, &c_prof, &verified_cap, new_alloc);
                if !dom.is_empty() {
                    return Err(conflict("parent_child_dominance_violation", &dom.join(",")));
                }
            }

            let delta = new_alloc.sub(&ex.alloc);
            let new_avail = ex.avail.add(&delta);
            let adj_peak = ex.peak.add(&delta);
            let new_peak = if adj_peak.is_negative() {
                ScaledDec::zero()
            } else {
                adj_peak
            };
            let adj_day = ex.day_start.add(&delta);
            let new_day = if adj_day.is_negative() {
                ScaledDec::zero()
            } else {
                adj_day
            };
            tx.execute(
                "UPDATE virtual_sub_accounts
                    SET allocated_capital = ?1,
                        available_cash = ?2,
                        equity_peak = ?3,
                        day_start_equity = ?4,
                        updated_ns = ?5
                  WHERE account_id = ?6 AND sub_account_id = ?7",
                params![
                    new_alloc.to_canonical_string(),
                    new_avail.to_canonical_string(),
                    new_peak.to_canonical_string(),
                    new_day.to_canonical_string(),
                    ts,
                    account_id,
                    sid
                ],
            )
            .map_err(|_| unavailable())?;
        } else {
            let alloc_s = new_alloc.to_canonical_string();
            tx.execute(
                "INSERT INTO virtual_sub_accounts (
                    account_id, sub_account_id, strategy_version_ref,
                    risk_profile_id, risk_profile_version, risk_profile_digest,
                    allocated_capital, available_cash, reserved_cash,
                    realized_pnl, gross_realized_pnl, fees_paid,
                    execution_enabled, equity_peak, day_key, day_start_equity, updated_ns
                 ) VALUES (?1, ?2, NULL, NULL, NULL, NULL, ?3, ?3, '0', '0', '0', '0', 0, ?3, ?4, ?3, ?5)",
                params![account_id, sid, alloc_s, day_key, ts],
            )
            .map_err(|_| unavailable())?;
            tx.execute(
                "INSERT OR IGNORE INTO subaccount_strategy_bindings (
                    account_id, sub_account_id, binding_revision,
                    execution_mode, switch_state, legacy_positions_json,
                    last_consumed_signal_ns, updated_ns
                 ) VALUES (?1, ?2, 1, 'disabled', 'steady', '{}', 0, ?3)",
                params![account_id, sid, ts],
            )
            .map_err(|_| unavailable())?;
        }
    }

    let new_unalloc = verified_cap.sub(&total_proposed);
    tx.execute(
        "UPDATE entity_accounts SET unallocated_cash = ?1, updated_ns = ?2 WHERE account_id = ?3",
        params![new_unalloc.to_canonical_string(), ts, account_id],
    )
    .map_err(|_| unavailable())?;

    let view = load_entity_view(&tx, Some(root), account_id, ts)?;
    tx.commit().map_err(|_| unavailable())?;
    Ok(view)
}

fn bind_profile_or_strategy_sync(
    root: &Path,
    account_id: &str,
    req: SubAccountBindingRequest,
    ts: i64,
) -> Result<SubAccountBindingResponse, ApiError> {
    if !validate::alias(account_id) {
        return Err(bad_request("invalid_account_id", "Invalid account alias"));
    }
    if !matches!(req.target.as_str(), "entity" | "sub_account") {
        return Err(bad_request(
            "invalid_binding_target",
            "target must be 'entity' or 'sub_account'",
        ));
    }
    if req.risk_profile.is_none() && req.strategy.is_none() {
        return Err(bad_request(
            "empty_binding_request",
            "Specify risk_profile and/or strategy",
        ));
    }
    if req.target == "entity" && (req.sub_account_id.is_some() || req.strategy.is_some()) {
        return Err(bad_request(
            "invalid_entity_binding",
            "entity target only accepts risk_profile without sub_account_id or strategy",
        ));
    }
    let sid_opt = match req.target.as_str() {
        "sub_account" => {
            let sid = req
                .sub_account_id
                .as_deref()
                .ok_or_else(|| bad_request("missing_sub_account_id", "sub_account_id required"))?;
            if !validate::alias(sid) {
                return Err(bad_request(
                    "invalid_sub_account_id",
                    "Invalid sub_account_id",
                ));
            }
            Some(sid.to_owned())
        }
        _ => None,
    };

    let parsed_prof = req
        .risk_profile
        .as_ref()
        .map(ParsedRiskProfile::from_spec)
        .transpose()?;
    if let Some(st) = &req.strategy
        && (!valid_strategy_id(&st.strategy_id)
            || !valid_strategy_version(&st.strategy_version)
            || !valid_hex64(&st.strategy_digest))
    {
        return Err(bad_request(
            "invalid_strategy_binding",
            "Invalid strategy_id, strategy_version, or strategy_digest",
        ));
    }

    let mut db = open_subaccount_db(root, true)?.ok_or_else(unavailable)?;
    let tx = db
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(|_| unavailable())?;

    let (verified_cap_s, ent_prof_id, ent_prof_ver): (String, Option<String>, Option<i64>) = tx
        .query_row(
            "SELECT verified_capital, risk_profile_id, risk_profile_version
               FROM entity_accounts WHERE account_id = ?1",
            [account_id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()
        .map_err(|_| unavailable())?
        .ok_or_else(|| not_found("unknown_entity_account", "Entity account not found"))?;
    let verified_cap = ScaledDec::parse(&verified_cap_s).map_err(|_| unavailable())?;

    let mut dom_violations = Vec::new();
    let mut state_breaches = Vec::new();
    if let Some(profile) = &parsed_prof {
        let snapshot = load_entity_view(&tx, Some(root), account_id, ts)?;
        let utilization = if let Some(sid) = &sid_opt {
            &snapshot
                .sub_accounts
                .iter()
                .find(|child| child.sub_account_id == *sid)
                .ok_or_else(|| not_found("unknown_sub_account", "Sub-account not found"))?
                .risk_utilization
        } else {
            &snapshot.risk_utilization
        };
        let gross =
            ScaledDec::from_money(&utilization.gross_exposure).map_err(|_| unavailable())?;
        if gross > profile.max_gross_exposure {
            state_breaches.push("current_gross_exposure_exceeds_profile".to_owned());
        }
        if let Some(dd) = &utilization.current_drawdown_bps
            && ScaledDec::from_money(dd).map_err(|_| unavailable())? >= profile.max_drawdown_bps
        {
            state_breaches.push("current_drawdown_breaches_profile".to_owned());
        }
    }

    if req.target == "entity" {
        let prof = parsed_prof.as_ref().unwrap();
        dom_violations.extend(validate_parent_against_capital(prof, &verified_cap));
        {
            let mut stmt = tx
                .prepare(
                    "SELECT sub_account_id, allocated_capital, risk_profile_id, risk_profile_version
                       FROM virtual_sub_accounts WHERE account_id = ?1 ORDER BY sub_account_id",
                )
                .map_err(|_| unavailable())?;
            let mut rows = stmt.query([account_id]).map_err(|_| unavailable())?;
            while let Some(r) = rows.next().map_err(|_| unavailable())? {
                let c_sid: String = r.get(0).map_err(|_| unavailable())?;
                let c_alloc = ScaledDec::parse(&r.get::<_, String>(1).map_err(|_| unavailable())?)
                    .map_err(|_| unavailable())?;
                let c_pid: Option<String> = r.get(2).map_err(|_| unavailable())?;
                let c_pver: Option<i64> = r.get(3).map_err(|_| unavailable())?;
                if let Some(child_prof) = load_profile_opt(&tx, c_pid.as_deref(), c_pver)? {
                    for v in
                        validate_parent_child_dominance(prof, &child_prof, &verified_cap, &c_alloc)
                    {
                        dom_violations.push(format!("{c_sid}:{v}"));
                    }
                }
            }
        }
        let valid = dom_violations.is_empty() && state_breaches.is_empty();
        if req.dry_run {
            return Ok(SubAccountBindingResponse {
                valid,
                applied: false,
                target: req.target,
                account_id: account_id.to_owned(),
                sub_account_id: None,
                risk_profile_digest: Some(prof.digest.clone()),
                strategy_version_ref: None,
                dominance_violations: dom_violations,
                state_breaches,
            });
        }
        if !state_breaches.is_empty() {
            return Err(conflict(
                "risk_profile_state_breach",
                &state_breaches.join(","),
            ));
        }
        if !valid {
            return Err(conflict(
                "parent_child_dominance_violation",
                &dom_violations.join(","),
            ));
        }
        upsert_risk_profile_row(&tx, prof, ts)?;
        tx.execute(
            "UPDATE entity_accounts
                SET risk_profile_id = ?1, risk_profile_version = ?2, risk_profile_digest = ?3, updated_ns = ?4
              WHERE account_id = ?5",
            params![
                prof.risk_profile_id,
                prof.version,
                prof.digest,
                ts,
                account_id
            ],
        )
        .map_err(|_| unavailable())?;
        // Revoke any Live grant pinned to an older parent risk profile digest!
        let prior_grant: Option<(String, String, i64, i64, i64, Option<String>)> = tx
            .query_row(
                "SELECT operator, parent_profile_digest, issued_ns, expires_ns,
                        persistent, account_subject
                   FROM entity_live_grants
                  WHERE account_id = ?1 AND revoked = 0 AND parent_profile_digest != ?2",
                params![account_id, prof.digest],
                |r| {
                    Ok((
                        r.get(0)?,
                        r.get(1)?,
                        r.get(2)?,
                        r.get(3)?,
                        r.get(4)?,
                        r.get(5)?,
                    ))
                },
            )
            .optional()
            .map_err(|_| unavailable())?;
        tx.execute(
            "UPDATE entity_live_grants SET revoked = 1, updated_ns = ?1
              WHERE account_id = ?2 AND parent_profile_digest != ?3",
            params![ts, account_id, prof.digest],
        )
        .map_err(|_| unavailable())?;
        if let Some((op, old_dig, old_issued, old_exp, old_pers, old_subj)) = prior_grant {
            let is_pers = old_pers != 0;
            record_live_grant_audit(
                &tx,
                "revoke_profile_changed",
                account_id,
                "live",
                &op,
                Some(old_dig.as_str()),
                old_subj.as_deref(),
                is_pers,
                Some(old_issued),
                if is_pers { None } else { Some(old_exp) },
                "parent_profile_digest_changed",
                ts,
            )?;
        }
        tx.execute(
            "UPDATE entity_accounts SET execution_enabled = 0, updated_ns = ?2
              WHERE account_id = ?1 AND environment = 'live'
                AND NOT EXISTS (
                    SELECT 1 FROM entity_live_grants
                     WHERE account_id = ?1 AND revoked = 0 AND parent_profile_digest = ?3
                )",
            params![account_id, ts, prof.digest],
        )
        .map_err(|_| unavailable())?;
        tx.execute(
            "UPDATE virtual_sub_accounts SET execution_enabled = 0, updated_ns = ?2
              WHERE account_id = ?1
                AND account_id IN (SELECT account_id FROM entity_accounts WHERE environment = 'live')
                AND NOT EXISTS (
                    SELECT 1 FROM entity_live_grants
                     WHERE account_id = ?1 AND revoked = 0 AND parent_profile_digest = ?3
                )",
            params![account_id, ts, prof.digest],
        )
        .map_err(|_| unavailable())?;
        tx.commit().map_err(|_| unavailable())?;
        return Ok(SubAccountBindingResponse {
            valid: true,
            applied: true,
            target: req.target,
            account_id: account_id.to_owned(),
            sub_account_id: None,
            risk_profile_digest: Some(prof.digest.clone()),
            strategy_version_ref: None,
            dominance_violations: Vec::new(),
            state_breaches: Vec::new(),
        });
    }

    // Sub-account binding
    let sid = sid_opt.unwrap();
    let sub_alloc_s: String = tx
        .query_row(
            "SELECT allocated_capital FROM virtual_sub_accounts
              WHERE account_id = ?1 AND sub_account_id = ?2",
            params![account_id, sid],
            |r| r.get(0),
        )
        .optional()
        .map_err(|_| unavailable())?
        .ok_or_else(|| not_found("unknown_sub_account", "Virtual sub-account not found"))?;
    let sub_alloc = ScaledDec::parse(&sub_alloc_s).map_err(|_| unavailable())?;

    if let Some(c_prof) = &parsed_prof {
        if let Some(p_prof) = load_profile_opt(&tx, ent_prof_id.as_deref(), ent_prof_ver)? {
            dom_violations.extend(validate_parent_child_dominance(
                &p_prof,
                c_prof,
                &verified_cap,
                &sub_alloc,
            ));
        } else {
            dom_violations.push("missing_parent_risk_profile".to_owned());
        }
    }

    let mut strat_ref_out = None;
    let mut existing_binding = false;
    if let Some(st) = &req.strategy {
        let s_ref = format!("{}@v{}", st.strategy_id, st.strategy_version);
        // Retry of an exact binding is a no-op, even during a handoff. Never
        // treat a partial or pending binding as a fresh allocation to overwrite.
        let identity = tx
            .query_row(
                "SELECT strategy_id IS NULL AND strategy_version IS NULL AND strategy_digest IS NULL
                        AND pending_strategy_id IS NULL AND pending_strategy_version IS NULL
                        AND pending_strategy_digest IS NULL AND switch_state = 'steady',
                        COALESCE(strategy_id = ?3 AND strategy_version = ?4 AND strategy_digest = ?5, 0)
                   FROM subaccount_strategy_bindings
                  WHERE account_id = ?1 AND sub_account_id = ?2",
                params![account_id, sid, st.strategy_id, st.strategy_version, st.strategy_digest],
                |r| Ok((r.get::<_, bool>(0)?, r.get::<_, bool>(1)?)),
            )
            .optional()
            .map_err(|_| unavailable())?;
        existing_binding = identity.is_some_and(|(_, same)| same);
        if identity == Some((false, false)) {
            return Err(conflict(
                "strategy_switch_required",
                "Sub-account already has an active strategy binding; use strategy-switch FSM",
            ));
        }
        strat_ref_out = Some(s_ref);
    }

    let valid = dom_violations.is_empty() && state_breaches.is_empty();
    if req.dry_run {
        return Ok(SubAccountBindingResponse {
            valid,
            applied: false,
            target: req.target,
            account_id: account_id.to_owned(),
            sub_account_id: Some(sid),
            risk_profile_digest: parsed_prof.as_ref().map(|p| p.digest.clone()),
            strategy_version_ref: strat_ref_out,
            dominance_violations: dom_violations,
            state_breaches,
        });
    }
    if !state_breaches.is_empty() {
        return Err(conflict(
            "risk_profile_state_breach",
            &state_breaches.join(","),
        ));
    }
    if !valid {
        return Err(conflict(
            "parent_child_dominance_violation",
            &dom_violations.join(","),
        ));
    }

    if let Some(c_prof) = &parsed_prof {
        upsert_risk_profile_row(&tx, c_prof, ts)?;
        tx.execute(
            "UPDATE virtual_sub_accounts
                SET risk_profile_id = ?1, risk_profile_version = ?2, risk_profile_digest = ?3, updated_ns = ?4
              WHERE account_id = ?5 AND sub_account_id = ?6",
            params![
                c_prof.risk_profile_id,
                c_prof.version,
                c_prof.digest,
                ts,
                account_id,
                sid
            ],
        )
        .map_err(|_| unavailable())?;
    }
    if let Some(st) = &req.strategy
        && !existing_binding
    {
        let s_ref = strat_ref_out.as_deref().unwrap();
        // Initial strategy binding always enters signal_only (execution_enabled = 0)!
        tx.execute(
            "INSERT INTO subaccount_strategy_bindings (
                account_id, sub_account_id, binding_revision,
                strategy_id, strategy_version, strategy_digest,
                execution_mode, switch_state, legacy_positions_json,
                last_consumed_signal_ns, updated_ns
             ) VALUES (?1, ?2, 1, ?3, ?4, ?5, 'signal_only', 'steady', '{}', 0, ?6)
             ON CONFLICT(account_id, sub_account_id) DO UPDATE SET
                strategy_id = excluded.strategy_id,
                strategy_version = excluded.strategy_version,
                strategy_digest = excluded.strategy_digest,
                execution_mode = 'signal_only',
                switch_state = 'steady',
                updated_ns = excluded.updated_ns",
            params![
                account_id,
                sid,
                st.strategy_id,
                st.strategy_version,
                st.strategy_digest,
                ts
            ],
        )
        .map_err(|_| unavailable())?;
        tx.execute(
            "UPDATE virtual_sub_accounts
                SET strategy_version_ref = ?1, execution_enabled = 0, updated_ns = ?2
              WHERE account_id = ?3 AND sub_account_id = ?4",
            params![s_ref, ts, account_id, sid],
        )
        .map_err(|_| unavailable())?;
    }

    tx.commit().map_err(|_| unavailable())?;
    Ok(SubAccountBindingResponse {
        valid: true,
        applied: true,
        target: req.target,
        account_id: account_id.to_owned(),
        sub_account_id: Some(sid),
        risk_profile_digest: parsed_prof.map(|p| p.digest),
        strategy_version_ref: strat_ref_out,
        dominance_violations: Vec::new(),
        state_breaches: Vec::new(),
    })
}

fn upsert_risk_profile_row(
    tx: &Connection,
    prof: &ParsedRiskProfile,
    ts: i64,
) -> Result<(), ApiError> {
    let existing: Option<String> = tx
        .query_row(
            "SELECT digest FROM risk_profiles WHERE risk_profile_id = ?1 AND version = ?2",
            params![prof.risk_profile_id, prof.version],
            |r| r.get(0),
        )
        .optional()
        .map_err(|_| unavailable())?;
    if let Some(old_dig) = existing {
        if old_dig != prof.digest {
            return Err(conflict(
                "immutable_risk_profile_conflict",
                "Risk profile version already registered with a different digest",
            ));
        }
        return Ok(());
    }
    tx.execute(
        "INSERT INTO risk_profiles (risk_profile_id, version, digest, payload_json, created_ns)
         VALUES (?1, ?2, ?3, ?4, ?5)",
        params![
            prof.risk_profile_id,
            prof.version,
            prof.digest,
            prof.payload_json,
            ts
        ],
    )
    .map_err(|_| unavailable())?;
    Ok(())
}

fn set_execution_mode_sync(
    root: &Path,
    account_id: &str,
    req: SetExecutionModeRequest,
    ts: i64,
) -> Result<EntityAccountView, ApiError> {
    if !validate::alias(account_id) {
        return Err(bad_request("invalid_account_id", "Invalid account alias"));
    }
    if !matches!(
        req.mode.as_str(),
        "disabled" | "signal_only" | "execution_enabled"
    ) {
        return Err(bad_request(
            "invalid_execution_mode",
            "mode must be disabled, signal_only, or execution_enabled",
        ));
    }
    if let Some(sid) = &req.sub_account_id
        && !validate::alias(sid)
    {
        return Err(bad_request(
            "invalid_sub_account_id",
            "Invalid sub_account_id",
        ));
    }

    let mut db = open_subaccount_db(root, true)?.ok_or_else(unavailable)?;
    let tx = db
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(|_| unavailable())?;

    let (env, p_dig, rec_clean, rec_reason, ext_q): (
        String,
        Option<String>,
        bool,
        Option<String>,
        bool,
    ) = tx
        .query_row(
            "SELECT environment, risk_profile_digest, reconciliation_clean, reconciliation_reason, external_quarantined
               FROM entity_accounts WHERE account_id = ?1",
            [account_id],
            |r| {
                Ok((
                    r.get(0)?,
                    r.get(1)?,
                    r.get::<_, i64>(2)? != 0,
                    r.get(3)?,
                    r.get::<_, i64>(4)? != 0,
                ))
            },
        )
        .optional()
        .map_err(|_| unavailable())?
        .ok_or_else(|| not_found("unknown_entity_account", "Entity account not found"))?;

    let arm = req.mode == "execution_enabled";
    if arm
        && req.sub_account_id.is_none()
        && (req.strategy_version_ref.is_some()
            || req.strategy_digest.is_some()
            || req.binding_revision.is_some())
    {
        return Err(conflict(
            "confirmation_mismatch",
            "An entity confirmation cannot identify a strategy",
        ));
    }
    if let Some(grant) = &req.live_grant {
        if !arm {
            return Err(bad_request(
                "live_grant_requires_enable",
                "Stopping or observing must not issue a Live grant",
            ));
        }
        if env != "live" {
            return Err(bad_request(
                "live_environment_required",
                "live_grant is only valid for live environment",
            ));
        }
        if !valid_ref_token(&grant.operator) {
            return Err(bad_request("invalid_operator", "Invalid operator"));
        }
        if grant.issued_ns <= 0 {
            return Err(bad_request("invalid_issued_ns", "issued_ns must be > 0"));
        }
        if rec_reason.as_deref() == Some("initial_funding_unverified") {
            return Err(conflict(
                "initial_funding_unverified",
                "Cannot issue Live grant or enable execution before initial USD Cash funding is verified",
            ));
        }
        let parent_digest = p_dig.as_deref().ok_or_else(|| {
            conflict(
                "missing_parent_risk_profile",
                "Bind parent risk profile before Live grant",
            )
        })?;
        let conn_row: Option<(bool, bool)> = tx
            .query_row(
                "SELECT preflight_passed, read_only_market_gateway
                   FROM entity_connection_status WHERE account_id = ?1",
                [account_id],
                |r| Ok((r.get::<_, i64>(0)? != 0, r.get::<_, i64>(1)? != 0)),
            )
            .optional()
            .map_err(|_| unavailable())?;
        let Some((pf_ok, ro_gw)) = conn_row else {
            return Err(forbidden(
                "live_preflight_required",
                "Live preflight check required before arming",
            ));
        };
        if !pf_ok {
            return Err(forbidden(
                "live_preflight_required",
                "Live preflight check has not passed",
            ));
        }
        if !ro_gw {
            return Err(forbidden(
                "read_only_market_gateway_required",
                "Live market gateway must maintain ReadOnlyApi=yes",
            ));
        }

        let current_subject = bound_account_subject(&tx, account_id)?;
        if grant.persistent {
            let existing: Option<(String, String, i64, i64, Option<String>, i64)> = tx
                .query_row(
                    "SELECT operator, parent_profile_digest, issued_ns, persistent,
                            account_subject, revoked
                       FROM entity_live_grants WHERE account_id = ?1",
                    [account_id],
                    |r| {
                        Ok((
                            r.get(0)?,
                            r.get(1)?,
                            r.get(2)?,
                            r.get(3)?,
                            r.get(4)?,
                            r.get(5)?,
                        ))
                    },
                )
                .optional()
                .map_err(|_| unavailable())?;

            let same_active_persistent = matches!(
                existing,
                Some((
                    ref ex_op,
                    ref ex_dig,
                    ex_issued,
                    ex_pers,
                    ref ex_subj,
                    ex_rev
                )) if ex_rev == 0
                    && ex_pers != 0
                    && ex_op == &grant.operator
                    && ex_dig == parent_digest
                    && ex_subj == &current_subject
                    && (grant.issued_ns == ex_issued
                        || (grant.issued_ns <= ts && ts - grant.issued_ns <= MAX_LIVE_SKEW_NS))
            );
            if same_active_persistent {
                let ex_issued = existing.as_ref().map(|e| e.2);
                tx.execute(
                    "UPDATE entity_live_grants SET updated_ns = ?1 WHERE account_id = ?2",
                    params![ts, account_id],
                )
                .map_err(|_| unavailable())?;
                record_live_grant_audit(
                    &tx,
                    "authorize_persistent_idempotent",
                    account_id,
                    "live",
                    &grant.operator,
                    Some(parent_digest),
                    current_subject.as_deref(),
                    true,
                    ex_issued,
                    None,
                    "idempotent_persistent_authorization",
                    ts,
                )?;
            } else {
                if grant.issued_ns > ts || ts - grant.issued_ns > MAX_LIVE_SKEW_NS {
                    return Err(forbidden(
                        "live_authorization_stale_issuance",
                        "Live authorization issuance timestamp is stale or in the future",
                    ));
                }
                tx.execute(
                    "INSERT INTO entity_live_grants (
                        account_id, operator, parent_profile_digest,
                        issued_ns, armed_ns, expires_ns, persistent,
                        account_subject, revoked, updated_ns
                     ) VALUES (?1, ?2, ?3, ?4, ?5, 0, 1, ?6, 0, ?5)
                     ON CONFLICT(account_id) DO UPDATE SET
                        operator = excluded.operator,
                        parent_profile_digest = excluded.parent_profile_digest,
                        issued_ns = excluded.issued_ns,
                        armed_ns = excluded.armed_ns,
                        expires_ns = excluded.expires_ns,
                        persistent = excluded.persistent,
                        account_subject = excluded.account_subject,
                        revoked = 0,
                        updated_ns = excluded.updated_ns",
                    params![
                        account_id,
                        grant.operator,
                        parent_digest,
                        grant.issued_ns,
                        ts,
                        current_subject,
                    ],
                )
                .map_err(|_| unavailable())?;
                record_live_grant_audit(
                    &tx,
                    "authorize_persistent",
                    account_id,
                    "live",
                    &grant.operator,
                    Some(parent_digest),
                    current_subject.as_deref(),
                    true,
                    Some(grant.issued_ns),
                    None,
                    "persistent_authorization_enabled",
                    ts,
                )?;
            }
        } else {
            let Some(ttl_ns) = grant.ttl_ns else {
                return Err(bad_request(
                    "invalid_ttl_ns",
                    "ttl_ns is required for temporary live grant (max 8h)",
                ));
            };
            if !(1..=MAX_LIVE_TTL_NS).contains(&ttl_ns) {
                return Err(bad_request(
                    "invalid_ttl_ns",
                    "ttl_ns out of range (max 8h)",
                ));
            }
            if grant.issued_ns > ts || ts - grant.issued_ns > MAX_LIVE_SKEW_NS {
                return Err(forbidden(
                    "live_authorization_stale_issuance",
                    "Live authorization issuance timestamp is stale or in the future",
                ));
            }
            let expires = grant
                .issued_ns
                .checked_add(ttl_ns)
                .ok_or_else(|| bad_request("invalid_ttl_ns", "ttl_ns overflow"))?;
            if expires <= ts {
                return Err(forbidden(
                    "live_authorization_expired",
                    "Temporary Live authorization is already expired",
                ));
            }
            tx.execute(
                "INSERT INTO entity_live_grants (
                    account_id, operator, parent_profile_digest,
                    issued_ns, armed_ns, expires_ns, persistent,
                    account_subject, revoked, updated_ns
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, 0, ?7, 0, ?5)
                 ON CONFLICT(account_id) DO UPDATE SET
                    operator = excluded.operator,
                    parent_profile_digest = excluded.parent_profile_digest,
                    issued_ns = excluded.issued_ns,
                    armed_ns = excluded.armed_ns,
                    expires_ns = excluded.expires_ns,
                    persistent = excluded.persistent,
                    account_subject = excluded.account_subject,
                    revoked = 0,
                    updated_ns = excluded.updated_ns",
                params![
                    account_id,
                    grant.operator,
                    parent_digest,
                    grant.issued_ns,
                    ts,
                    expires,
                    current_subject,
                ],
            )
            .map_err(|_| unavailable())?;
            record_live_grant_audit(
                &tx,
                "authorize_temporary",
                account_id,
                "live",
                &grant.operator,
                Some(parent_digest),
                current_subject.as_deref(),
                false,
                Some(grant.issued_ns),
                Some(expires),
                "temporary_authorization_enabled",
                ts,
            )?;
        }
    }

    if arm {
        if rec_reason.as_deref() == Some("initial_funding_unverified") {
            return Err(conflict(
                "initial_funding_unverified",
                "Cannot enable execution before initial USD Cash funding is verified",
            ));
        }
        if p_dig.is_none() {
            return Err(conflict(
                "missing_parent_risk_profile",
                "Entity parent risk profile is required before enabling execution",
            ));
        }
        if !rec_clean || ext_q {
            return Err(conflict(
                "reconciliation_or_quarantine_block",
                "Cannot enable execution while reconciliation conflict or external quarantine is active",
            ));
        }
        if env == "live" {
            let live_status = check_live_grant_status(&tx, account_id, p_dig.as_deref(), ts)?;
            if !live_status.authorized {
                let code = live_status
                    .block_reason
                    .as_deref()
                    .unwrap_or("live_authorization_missing");
                return Err(forbidden(
                    code,
                    "Explicit active Live authorization grant (persistent or non-expired temporary) is required",
                ));
            }
        }
    }

    if let Some(sid) = &req.sub_account_id {
        let c_dig: Option<String> = tx
            .query_row(
                "SELECT risk_profile_digest FROM virtual_sub_accounts
                  WHERE account_id = ?1 AND sub_account_id = ?2",
                params![account_id, sid],
                |r| r.get(0),
            )
            .optional()
            .map_err(|_| unavailable())?
            .ok_or_else(|| not_found("unknown_sub_account", "Virtual sub-account not found"))?;
        let b_info: Option<(Option<String>, String, bool)> = tx
            .query_row(
                "SELECT strategy_id, switch_state,
                        COALESCE(binding_revision = ?3 AND binding_revision > 0
                             AND strategy_id || '@v' || strategy_version = ?4
                             AND strategy_digest = ?5
                             AND pending_strategy_id IS NULL AND pending_strategy_version IS NULL
                             AND pending_strategy_digest IS NULL, 0)
                   FROM subaccount_strategy_bindings
                  WHERE account_id = ?1 AND sub_account_id = ?2",
                params![
                    account_id,
                    sid,
                    req.binding_revision,
                    req.strategy_version_ref,
                    req.strategy_digest
                ],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .optional()
            .map_err(|_| unavailable())?;
        if let Some((_, ref sw, _)) = b_info
            && sw != "steady"
        {
            return Err(conflict(
                "strategy_switch_in_progress",
                "Cannot change execution mode while strategy switch is in progress",
            ));
        }
        if matches!(req.mode.as_str(), "signal_only" | "execution_enabled")
            && b_info.as_ref().and_then(|b| b.0.as_ref()).is_none()
        {
            return Err(conflict(
                "missing_strategy_binding",
                "Bind a strategy before setting signal_only or execution_enabled",
            ));
        }
        if arm {
            if !b_info.is_some_and(|(_, _, confirmed)| confirmed)
                || !req.strategy_digest.as_deref().is_some_and(valid_hex64)
            {
                return Err(conflict(
                    "confirmation_mismatch",
                    "Read the current strategy, digest and binding revision before enabling",
                ));
            }
            if c_dig.is_none() {
                return Err(conflict(
                    "missing_child_risk_profile",
                    "Sub-account child risk profile is required before enabling execution",
                ));
            }
            if !load_active_fences(&tx, Some(account_id), Some(sid))?.is_empty() {
                return Err(conflict(
                    "stop_new_orders_active",
                    "Active stop_new_orders fence blocks enabling execution",
                ));
            }
        }
        tx.execute(
            "UPDATE virtual_sub_accounts SET execution_enabled = ?1, updated_ns = ?2
              WHERE account_id = ?3 AND sub_account_id = ?4",
            params![i64::from(arm), ts, account_id, sid],
        )
        .map_err(|_| unavailable())?;
        tx.execute(
            "INSERT INTO subaccount_strategy_bindings (
                account_id, sub_account_id, binding_revision,
                execution_mode, switch_state, legacy_positions_json,
                last_consumed_signal_ns, updated_ns
             ) VALUES (?1, ?2, 1, ?3, 'steady', '{}', 0, ?4)
             ON CONFLICT(account_id, sub_account_id) DO UPDATE SET
                execution_mode = excluded.execution_mode,
                block_reason = NULL,
                updated_ns = excluded.updated_ns",
            params![account_id, sid, req.mode, ts],
        )
        .map_err(|_| unavailable())?;
    } else {
        if arm
            && load_active_fences(&tx, Some(account_id), None)?
                .iter()
                .any(|f| f.scope == "global" || f.scope == "entity")
        {
            return Err(conflict(
                "stop_new_orders_active",
                "Active global or entity stop_new_orders fence blocks enabling execution",
            ));
        }
        tx.execute(
            "UPDATE entity_accounts SET execution_enabled = ?1, updated_ns = ?2 WHERE account_id = ?3",
            params![i64::from(arm), ts, account_id],
        )
        .map_err(|_| unavailable())?;
        if !arm && env == "live" && req.mode == "disabled" {
            struct ExistingLiveGrantRow {
                operator: String,
                parent_profile_digest: String,
                issued_ns: i64,
                expires_ns: i64,
                persistent: bool,
                account_subject: Option<String>,
                revoked: bool,
            }
            let existing: Option<ExistingLiveGrantRow> = tx
                .query_row(
                    "SELECT operator, parent_profile_digest, issued_ns, expires_ns,
                            persistent, account_subject, revoked
                       FROM entity_live_grants WHERE account_id = ?1",
                    [account_id],
                    |r| {
                        Ok(ExistingLiveGrantRow {
                            operator: r.get(0)?,
                            parent_profile_digest: r.get(1)?,
                            issued_ns: r.get(2)?,
                            expires_ns: r.get(3)?,
                            persistent: r.get::<_, i64>(4)? != 0,
                            account_subject: r.get(5)?,
                            revoked: r.get::<_, i64>(6)? != 0,
                        })
                    },
                )
                .optional()
                .map_err(|_| unavailable())?;
            let was_active = existing.as_ref().is_some_and(|e| !e.revoked);
            tx.execute(
                "UPDATE entity_live_grants SET revoked = 1, updated_ns = ?1 WHERE account_id = ?2",
                params![ts, account_id],
            )
            .map_err(|_| unavailable())?;
            tx.execute(
                "UPDATE virtual_sub_accounts SET execution_enabled = 0, updated_ns = ?1 WHERE account_id = ?2",
                params![ts, account_id],
            )
            .map_err(|_| unavailable())?;
            tx.execute(
                "UPDATE subaccount_strategy_bindings
                    SET execution_mode = CASE
                            WHEN strategy_id IS NOT NULL THEN 'signal_only'
                            ELSE 'disabled'
                        END,
                        updated_ns = ?1
                  WHERE account_id = ?2 AND execution_mode = 'execution_enabled'",
                params![ts, account_id],
            )
            .map_err(|_| unavailable())?;
            let current_subject = bound_account_subject(&tx, account_id)?;
            let (op, dig, iss, exp, is_pers, subj) = match existing {
                Some(row) => (
                    row.operator,
                    Some(row.parent_profile_digest),
                    Some(row.issued_ns),
                    if row.persistent {
                        None
                    } else {
                        Some(row.expires_ns)
                    },
                    row.persistent,
                    row.account_subject,
                ),
                None => (
                    "operator".to_owned(),
                    p_dig.clone(),
                    None,
                    None,
                    false,
                    current_subject,
                ),
            };
            record_live_grant_audit(
                &tx,
                if was_active {
                    "revoke"
                } else {
                    "revoke_idempotent"
                },
                account_id,
                "live",
                &op,
                dig.as_deref(),
                subj.as_deref(),
                is_pers,
                iss,
                exp,
                "entity_mode_disabled",
                ts,
            )?;
        }
    }
    if arm {
        // The coordinator rechecks this same floor immediately before sending,
        // even if both switches are back on by the end of broker preflight.
        tx.execute(
            "UPDATE subaccount_strategy_bindings
                SET last_consumed_signal_ns = MAX(last_consumed_signal_ns, ?1)
              WHERE account_id = ?2 AND (?3 IS NULL OR sub_account_id = ?3)",
            params![ts.max(now_ns()), account_id, req.sub_account_id],
        )
        .map_err(|_| unavailable())?;
    }

    let view = load_entity_view(&tx, Some(root), account_id, ts)?;
    tx.commit().map_err(|_| unavailable())?;
    Ok(view)
}

fn strategy_switch_sync(
    root: &Path,
    account_id: &str,
    req: StrategySwitchRequest,
    ts: i64,
) -> Result<StrategySwitchView, ApiError> {
    if !validate::alias(account_id) || !validate::alias(&req.sub_account_id) {
        return Err(bad_request(
            "invalid_identifier",
            "Invalid account or sub_account alias",
        ));
    }
    if !valid_ref_token(&req.operator) {
        return Err(bad_request("invalid_operator", "Invalid operator"));
    }
    if !matches!(req.action.as_str(), "begin" | "complete" | "abort") {
        return Err(bad_request(
            "invalid_switch_action",
            "action must be begin, complete, or abort",
        ));
    }

    let mut db = open_subaccount_db(root, true)?.ok_or_else(unavailable)?;
    let tx = db
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(|_| unavailable())?;

    let (day_start_s, peak_s): (String, String) = tx
        .query_row(
            "SELECT day_start_equity, equity_peak FROM virtual_sub_accounts
              WHERE account_id = ?1 AND sub_account_id = ?2",
            params![account_id, req.sub_account_id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()
        .map_err(|_| unavailable())?
        .ok_or_else(|| not_found("unknown_sub_account", "Virtual sub-account not found"))?;

    let in_flight = load_open_reservations(&tx, Some(account_id), Some(&req.sub_account_id))?;
    let marks = load_marks(&tx, account_id)?;
    let lots = load_bucket_lots(&tx, account_id, &req.sub_account_id, &marks)?;

    // The same IMMEDIATE transaction reads the version, validates the proposed
    // transition and writes it. A browser precheck alone cannot serialize sessions.
    let switch_changed = || {
        conflict(
            "switch_state_changed_read_first",
            "Read the binding revision and exact pending strategy before confirming",
        )
    };
    struct PendingSwitchRow {
        binding_revision: u32,
        strategy_id: Option<String>,
        strategy_version: Option<String>,
        strategy_digest: Option<String>,
        switch_state: String,
        pending_id: Option<String>,
        pending_version: Option<String>,
        pending_digest: Option<String>,
        legacy_ref: Option<String>,
        legacy_positions: String,
        last_consumed_signal_ns: i64,
    }
    let brow: PendingSwitchRow = tx
        .query_row(
            "SELECT binding_revision, strategy_id, strategy_version, switch_state,
                            pending_strategy_id, pending_strategy_version, pending_strategy_digest,
                            legacy_strategy_ref, last_consumed_signal_ns, legacy_positions_json,
                            strategy_digest
                       FROM subaccount_strategy_bindings
                      WHERE account_id = ?1 AND sub_account_id = ?2",
            params![account_id, req.sub_account_id],
            |r| {
                Ok(PendingSwitchRow {
                    binding_revision: r.get(0)?,
                    strategy_id: r.get(1)?,
                    strategy_version: r.get(2)?,
                    switch_state: r.get(3)?,
                    pending_id: r.get(4)?,
                    pending_version: r.get(5)?,
                    pending_digest: r.get(6)?,
                    legacy_ref: r.get(7)?,
                    last_consumed_signal_ns: r.get(8)?,
                    legacy_positions: r.get(9)?,
                    strategy_digest: r.get(10)?,
                })
            },
        )
        .optional()
        .map_err(|_| unavailable())?
        .ok_or_else(switch_changed)?;

    if brow.binding_revision == 0 || req.binding_revision != Some(brow.binding_revision) {
        return Err(switch_changed());
    }
    let next_revision = brow
        .binding_revision
        .checked_add(1)
        .ok_or_else(switch_changed)?;
    let st = req.new_strategy.as_ref().ok_or_else(switch_changed)?;
    if !valid_strategy_id(&st.strategy_id)
        || !valid_strategy_version(&st.strategy_version)
        || !valid_hex64(&st.strategy_digest)
    {
        return Err(bad_request(
            "invalid_new_strategy",
            "Invalid new_strategy identifier, version, or digest",
        ));
    }
    if req.action == "begin" {
        if brow.switch_state != "steady"
            || brow.pending_id.is_some()
            || brow.pending_version.is_some()
            || brow.pending_digest.is_some()
            || brow.strategy_id.is_none()
            || brow.strategy_version.is_none()
            || brow.strategy_digest.is_none()
        {
            return Err(switch_changed());
        }
    } else if !matches!(
        brow.switch_state.as_str(),
        "awaiting_handoff" | "pausing_old_binding"
    ) || brow.pending_id.as_ref() != Some(&st.strategy_id)
        || brow.pending_version.as_ref() != Some(&st.strategy_version)
        || brow.pending_digest.as_ref() != Some(&st.strategy_digest)
    {
        return Err(switch_changed());
    }
    match req.action.as_str() {
        "begin" => {
            let next_state = if in_flight.is_empty() {
                "awaiting_handoff"
            } else {
                "pausing_old_binding"
            };
            tx.execute(
                "UPDATE virtual_sub_accounts SET execution_enabled = 0, updated_ns = ?1
                  WHERE account_id = ?2 AND sub_account_id = ?3",
                params![ts, account_id, req.sub_account_id],
            )
            .map_err(|_| unavailable())?;
            tx.execute(
                "UPDATE subaccount_strategy_bindings
                    SET execution_mode = 'pausing_old_binding',
                        switch_state = ?3,
                        pending_strategy_id = ?4,
                        pending_strategy_version = ?5,
                        pending_strategy_digest = ?6,
                        block_reason = 'strategy_switch_pausing',
                        updated_ns = ?7
                  WHERE account_id = ?1 AND sub_account_id = ?2",
                params![
                    account_id,
                    req.sub_account_id,
                    next_state,
                    st.strategy_id,
                    st.strategy_version,
                    st.strategy_digest,
                    ts
                ],
            )
            .map_err(|_| unavailable())?;
        }
        "complete" => {
            let handoff = req.handoff_mode.as_deref().ok_or_else(|| {
                bad_request(
                    "missing_handoff_mode",
                    "handoff_mode ('retain_legacy' or 'transfer_to_new_binding') is required",
                )
            })?;
            if !matches!(handoff, "retain_legacy" | "transfer_to_new_binding") {
                return Err(bad_request(
                    "invalid_handoff_mode",
                    "handoff_mode must be retain_legacy or transfer_to_new_binding",
                ));
            }
            if !in_flight.is_empty() {
                return Err(conflict(
                    "in_flight_orders_pending",
                    "Cannot complete strategy switch while open in-flight orders remain",
                ));
            }
            let old_ref = match (brow.strategy_id, brow.strategy_version) {
                (Some(i), Some(v)) => Some(format!("{i}@v{v}")),
                _ => None,
            };
            let (leg_ref, leg_json) =
                if handoff == "retain_legacy" && !lots.qty_by_symbol.is_empty() {
                    let mut map = BTreeMap::new();
                    for (sym, q) in &lots.qty_by_symbol {
                        map.insert(sym.clone(), q.to_canonical_string());
                    }
                    let existing: BTreeMap<String, String> =
                        serde_json::from_str(&brow.legacy_positions).map_err(|_| unavailable())?;
                    let owner = if existing.is_empty() {
                        old_ref
                    } else {
                        if map != existing {
                            return Err(conflict(
                                "mixed_legacy_ownership",
                                "Resolve mixed positions before retaining legacy holdings",
                            ));
                        }
                        brow.legacy_ref
                    };
                    (
                        Some(owner.unwrap_or_else(|| "legacy".to_owned())),
                        serde_json::to_string(&map).map_err(|_| unavailable())?,
                    )
                } else {
                    (None, "{}".to_owned())
                };
            let cutoff_ns = brow.last_consumed_signal_ns.max(ts);
            let new_ref = format!("{}@v{}", st.strategy_id, st.strategy_version);

            tx.execute(
                "UPDATE subaccount_strategy_bindings
                    SET binding_revision = ?1,
                        strategy_id = ?2,
                        strategy_version = ?3,
                        strategy_digest = ?4,
                        execution_mode = 'signal_only',
                        switch_state = 'steady',
                        pending_strategy_id = NULL,
                        pending_strategy_version = NULL,
                        pending_strategy_digest = NULL,
                        legacy_strategy_ref = ?5,
                        legacy_positions_json = ?6,
                        last_consumed_signal_ns = ?7,
                        last_signal_json = NULL,
                        block_reason = NULL,
                        updated_ns = ?8
                  WHERE account_id = ?9 AND sub_account_id = ?10",
                params![
                    next_revision,
                    st.strategy_id,
                    st.strategy_version,
                    st.strategy_digest,
                    leg_ref,
                    leg_json,
                    cutoff_ns,
                    ts,
                    account_id,
                    req.sub_account_id
                ],
            )
            .map_err(|_| unavailable())?;
            tx.execute(
                "UPDATE virtual_sub_accounts
                    SET strategy_version_ref = ?1, execution_enabled = 0, updated_ns = ?2
                  WHERE account_id = ?3 AND sub_account_id = ?4",
                params![new_ref, ts, account_id, req.sub_account_id],
            )
            .map_err(|_| unavailable())?;
        }
        "abort" => {
            let restored = if brow.strategy_id.is_some() {
                "signal_only"
            } else {
                "disabled"
            };
            tx.execute(
                "UPDATE virtual_sub_accounts SET execution_enabled = 0, updated_ns = ?1
                  WHERE account_id = ?2 AND sub_account_id = ?3",
                params![ts, account_id, req.sub_account_id],
            )
            .map_err(|_| unavailable())?;
            tx.execute(
                "UPDATE subaccount_strategy_bindings
                    SET execution_mode = ?1,
                        switch_state = 'steady',
                        pending_strategy_id = NULL,
                        pending_strategy_version = NULL,
                        pending_strategy_digest = NULL,
                        binding_revision = ?5,
                        last_consumed_signal_ns = MAX(last_consumed_signal_ns, ?2),
                        last_signal_json = NULL,
                        block_reason = NULL,
                        updated_ns = ?2
                  WHERE account_id = ?3 AND sub_account_id = ?4",
                params![restored, ts, account_id, req.sub_account_id, next_revision],
            )
            .map_err(|_| unavailable())?;
        }
        _ => unreachable!(),
    }

    // Build updated StrategySwitchView preserving intraday usage!
    let brow = tx
        .query_row(
            "SELECT binding_revision, strategy_id, strategy_version, execution_mode, switch_state,
                    pending_strategy_id, pending_strategy_version, pending_strategy_digest,
                    legacy_strategy_ref, legacy_positions_json
               FROM subaccount_strategy_bindings
              WHERE account_id = ?1 AND sub_account_id = ?2",
            params![account_id, req.sub_account_id],
            |r| {
                Ok((
                    r.get::<_, u32>(0)?,
                    r.get::<_, Option<String>>(1)?,
                    r.get::<_, Option<String>>(2)?,
                    r.get::<_, String>(3)?,
                    r.get::<_, String>(4)?,
                    r.get::<_, Option<String>>(5)?,
                    r.get::<_, Option<String>>(6)?,
                    r.get::<_, Option<String>>(7)?,
                    r.get::<_, Option<String>>(8)?,
                    r.get::<_, String>(9)?,
                ))
            },
        )
        .map_err(|_| unavailable())?;
    let exec_enabled: bool = tx
        .query_row(
            "SELECT execution_enabled FROM virtual_sub_accounts
              WHERE account_id = ?1 AND sub_account_id = ?2",
            params![account_id, req.sub_account_id],
            |r| Ok(r.get::<_, i64>(0)? != 0),
        )
        .map_err(|_| unavailable())?;

    let mut legacy_positions = BTreeMap::new();
    let raw_leg: BTreeMap<String, String> = serde_json::from_str(&brow.9).unwrap_or_default();
    for (k, v) in raw_leg {
        legacy_positions.insert(k, parse_db_money(&v)?);
    }
    let mut residual_positions = BTreeMap::new();
    for (k, v) in &lots.qty_by_symbol {
        residual_positions.insert(k.clone(), v.to_money_text()?);
    }
    let (daily_orders, daily_buy) =
        load_daily_usage(&tx, account_id, Some(&req.sub_account_id), &utc_day_key(ts))?;
    tx.commit().map_err(|_| unavailable())?;

    Ok(StrategySwitchView {
        account_id: account_id.to_owned(),
        sub_account_id: req.sub_account_id,
        switch_state: brow.4,
        execution_mode: brow.3,
        execution_enabled: exec_enabled,
        binding_revision: brow.0,
        active_strategy_ref: match (brow.1, brow.2) {
            (Some(i), Some(v)) => Some(format!("{i}@v{v}")),
            _ => None,
        },
        pending_strategy_ref: match (brow.5, brow.6) {
            (Some(i), Some(v)) => Some(format!("{i}@v{v}")),
            _ => None,
        },
        pending_strategy_digest: brow.7,
        legacy_strategy_ref: brow.8,
        legacy_positions,
        in_flight_orders: in_flight,
        residual_positions,
        daily_orders_used: daily_orders,
        daily_buy_notional_used: daily_buy.to_money_text()?,
        day_start_equity: parse_db_money(&day_start_s)?,
        equity_peak: parse_db_money(&peak_s)?,
        handoff_options: vec![
            "retain_legacy".to_owned(),
            "transfer_to_new_binding".to_owned(),
        ],
    })
}

fn stop_new_orders_sync(
    root: &Path,
    req: StopNewOrdersRequest,
    ts: i64,
) -> Result<StopNewOrdersResponse, ApiError> {
    if !matches!(req.scope.as_str(), "sub_account" | "entity" | "global") {
        return Err(bad_request(
            "invalid_fence_scope",
            "scope must be sub_account, entity, or global",
        ));
    }
    if !matches!(req.action.as_str(), "trigger" | "clear") {
        return Err(bad_request(
            "invalid_fence_action",
            "action must be trigger or clear",
        ));
    }
    if !valid_ref_token(&req.operator) || !valid_ref_token(&req.reason) {
        return Err(bad_request(
            "invalid_operator_or_reason",
            "Invalid operator or reason token",
        ));
    }
    let (aid, sid) = match req.scope.as_str() {
        "global" => {
            if req.account_id.is_some() || req.sub_account_id.is_some() {
                return Err(bad_request(
                    "invalid_fence_target",
                    "global scope must not specify account_id or sub_account_id",
                ));
            }
            (String::new(), String::new())
        }
        "entity" => {
            let Some(a) = req.account_id.as_deref() else {
                return Err(bad_request(
                    "invalid_fence_target",
                    "entity scope requires account_id",
                ));
            };
            if !validate::alias(a) || req.sub_account_id.is_some() {
                return Err(bad_request(
                    "invalid_fence_target",
                    "entity scope requires valid account_id and no sub_account_id",
                ));
            }
            (a.to_owned(), String::new())
        }
        "sub_account" => {
            let (Some(a), Some(s)) = (req.account_id.as_deref(), req.sub_account_id.as_deref())
            else {
                return Err(bad_request(
                    "invalid_fence_target",
                    "sub_account scope requires account_id and sub_account_id",
                ));
            };
            if !validate::alias(a) || !validate::alias(s) {
                return Err(bad_request(
                    "invalid_fence_target",
                    "Invalid account_id or sub_account_id",
                ));
            }
            (a.to_owned(), s.to_owned())
        }
        _ => unreachable!(),
    };

    let mut db = open_subaccount_db(root, true)?.ok_or_else(unavailable)?;
    let tx = db
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(|_| unavailable())?;

    if matches!(req.scope.as_str(), "entity" | "sub_account") {
        let exists: bool = tx
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM entity_accounts WHERE account_id = ?1)",
                [&aid],
                |r| r.get(0),
            )
            .map_err(|_| unavailable())?;
        if !exists {
            return Err(not_found(
                "unknown_entity_account",
                "Entity account not found",
            ));
        }
    }
    if req.scope == "sub_account" {
        let exists: bool = tx
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM virtual_sub_accounts WHERE account_id = ?1 AND sub_account_id = ?2)",
                params![aid, sid],
                |r| r.get(0),
            )
            .map_err(|_| unavailable())?;
        if !exists {
            return Err(not_found(
                "unknown_sub_account",
                "Virtual sub-account not found",
            ));
        }
    }

    let is_trigger = req.action == "trigger";
    if is_trigger {
        tx.execute(
            "INSERT INTO stop_new_orders_fences (
                scope, account_id, sub_account_id, active, allow_close_only,
                operator, reason, triggered_at_ns, cleared_at_ns, cleared_by
             ) VALUES (?1, ?2, ?3, 1, ?4, ?5, ?6, ?7, NULL, NULL)
             ON CONFLICT(scope, account_id, sub_account_id) DO UPDATE SET
                active = 1,
                allow_close_only = excluded.allow_close_only,
                operator = excluded.operator,
                reason = excluded.reason,
                triggered_at_ns = excluded.triggered_at_ns,
                cleared_at_ns = NULL,
                cleared_by = NULL",
            params![
                req.scope,
                aid,
                sid,
                i64::from(req.allow_close_only),
                req.operator,
                req.reason,
                ts
            ],
        )
        .map_err(|_| unavailable())?;
    } else {
        tx.execute(
            "INSERT INTO stop_new_orders_fences (
                scope, account_id, sub_account_id, active, allow_close_only,
                operator, reason, triggered_at_ns, cleared_at_ns, cleared_by
             ) VALUES (?1, ?2, ?3, 0, 0, ?4, ?5, ?6, ?6, ?4)
             ON CONFLICT(scope, account_id, sub_account_id) DO UPDATE SET
                active = 0,
                cleared_at_ns = ?6,
                cleared_by = ?4",
            params![req.scope, aid, sid, req.operator, req.reason, ts],
        )
        .map_err(|_| unavailable())?;
    }

    tx.execute(
        "INSERT INTO fence_history (
            action, scope, account_id, sub_account_id, allow_close_only, operator, reason, event_ns
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
        params![
            req.action,
            req.scope,
            aid,
            sid,
            i64::from(req.allow_close_only),
            req.operator,
            req.reason,
            ts
        ],
    )
    .map_err(|_| unavailable())?;

    let in_flight = match req.scope.as_str() {
        "global" => load_open_reservations(&tx, None, None)?,
        "entity" => load_open_reservations(&tx, Some(&aid), None)?,
        _ => load_open_reservations(&tx, Some(&aid), Some(&sid))?,
    };

    let mut remaining_positions: BTreeMap<String, BTreeMap<String, MoneyText>> = BTreeMap::new();
    let targets: Vec<(String, String)> = {
        let mut sub_stmt = tx
            .prepare(
                "SELECT account_id, sub_account_id FROM virtual_sub_accounts
                  WHERE (?1 = '' OR account_id = ?1)
                    AND (?2 = '' OR sub_account_id = ?2)
                  ORDER BY account_id, sub_account_id",
            )
            .map_err(|_| unavailable())?;
        sub_stmt
            .query_map(params![aid, sid], |r| Ok((r.get(0)?, r.get(1)?)))
            .map_err(|_| unavailable())?
            .collect::<rusqlite::Result<_>>()
            .map_err(|_| unavailable())?
    };
    for (t_aid, t_sid) in targets {
        let marks = load_marks(&tx, &t_aid)?;
        let lots = load_bucket_lots(&tx, &t_aid, &t_sid, &marks)?;
        if !lots.qty_by_symbol.is_empty() {
            let mut pos_map = BTreeMap::new();
            for (sym, q) in lots.qty_by_symbol {
                pos_map.insert(sym, q.to_money_text()?);
            }
            remaining_positions.insert(format!("{t_aid}/{t_sid}"), pos_map);
        }
    }

    tx.commit().map_err(|_| unavailable())?;

    Ok(StopNewOrdersResponse {
        fence: StopFenceView {
            scope: req.scope,
            account_id: aid,
            sub_account_id: sid,
            active: is_trigger,
            allow_close_only: is_trigger && req.allow_close_only,
            operator: req.operator,
            reason: req.reason,
            triggered_at_ns: ts,
        },
        in_flight_open_orders: in_flight,
        remaining_positions,
    })
}

// --- Axum + Utoipa HTTP Handlers ---

#[utoipa::path(
    get,
    path = "/api/v1/accounts/subaccounts",
    operation_id = "subaccount_overview",
    params(SubAccountOverviewQuery),
    responses(
        (status = 200, body = SubAccountOverview),
        (status = 400, body = ErrorBody),
        (status = 403, body = ErrorBody),
        (status = 503, body = ErrorBody)
    )
)]
pub(crate) async fn subaccount_overview(
    State(state): State<AppState>,
    Extension(Enabled(enabled)): Extension<Enabled>,
    headers: HeaderMap,
    query: Result<Query<SubAccountOverviewQuery>, QueryRejection>,
) -> Result<Json<SubAccountOverview>, ApiError> {
    guard(&headers)?;
    let Query(q) = query.map_err(|_| bad_request("invalid_query", "Invalid query parameters"))?;
    let ts = now_ns();
    tokio::task::spawn_blocking(move || {
        load_overview_sync(&state.data_root, enabled, q, ts).map(Json)
    })
    .await
    .map_err(|_| unavailable())?
}

#[utoipa::path(
    get,
    path = "/api/v1/accounts/subaccounts/{account_id}",
    operation_id = "subaccount_entity_detail",
    params(("account_id" = String, Path, description = "Neutral entity account alias"), AttributionQuery),
    responses(
        (status = 200, body = EntityAccountDetail),
        (status = 400, body = ErrorBody),
        (status = 403, body = ErrorBody),
        (status = 404, body = ErrorBody),
        (status = 503, body = ErrorBody)
    )
)]
pub(crate) async fn subaccount_entity_detail(
    State(state): State<AppState>,
    Extension(Enabled(enabled)): Extension<Enabled>,
    headers: HeaderMap,
    AxumPath(account_id): AxumPath<String>,
    query: Result<Query<AttributionQuery>, QueryRejection>,
) -> Result<Json<EntityAccountDetail>, ApiError> {
    guard(&headers)?;
    let Query(q) = query.map_err(|_| bad_request("invalid_query", "Invalid query parameters"))?;
    let page = q.page()?;
    let ts = now_ns();
    tokio::task::spawn_blocking(move || {
        load_entity_detail_sync(&state.data_root, enabled, &account_id, ts, page).map(Json)
    })
    .await
    .map_err(|_| unavailable())?
}

#[utoipa::path(
    post,
    path = "/api/v1/accounts/subaccounts/entities",
    operation_id = "subaccount_upsert_entity",
    request_body = UpsertEntityAccountRequest,
    responses(
        (status = 200, body = EntityAccountView),
        (status = 400, body = ErrorBody),
        (status = 403, body = ErrorBody),
        (status = 409, body = ErrorBody),
        (status = 503, body = ErrorBody)
    )
)]
pub(crate) async fn subaccount_upsert_entity(
    State(state): State<AppState>,
    Extension(Enabled(enabled)): Extension<Enabled>,
    headers: HeaderMap,
    payload: Result<Json<UpsertEntityAccountRequest>, JsonRejection>,
) -> Result<Json<EntityAccountView>, ApiError> {
    guard(&headers)?;
    if !enabled {
        return Err(disabled_err());
    }
    let Json(req) = payload.map_err(|_| bad_request("invalid_json", "Invalid request body"))?;
    let ts = now_ns();
    tokio::task::spawn_blocking(move || upsert_entity_sync(&state.data_root, req, ts).map(Json))
        .await
        .map_err(|_| unavailable())?
}

#[utoipa::path(
    post,
    path = "/api/v1/accounts/subaccounts/{account_id}/broker-valuation",
    operation_id = "subaccount_record_broker_valuation",
    params(("account_id" = String, Path, description = "Neutral entity account alias")),
    request_body = RecordBrokerValuationRequest,
    responses(
        (status = 200, body = EntityAccountView),
        (status = 400, body = ErrorBody),
        (status = 403, body = ErrorBody),
        (status = 404, body = ErrorBody),
        (status = 409, body = ErrorBody),
        (status = 503, body = ErrorBody)
    )
)]
pub(crate) async fn subaccount_record_broker_valuation(
    State(state): State<AppState>,
    Extension(Enabled(enabled)): Extension<Enabled>,
    headers: HeaderMap,
    AxumPath(account_id): AxumPath<String>,
    payload: Result<Json<RecordBrokerValuationRequest>, JsonRejection>,
) -> Result<Json<EntityAccountView>, ApiError> {
    guard(&headers)?;
    if !enabled {
        return Err(disabled_err());
    }
    let Json(req) = payload.map_err(|_| bad_request("invalid_json", "Invalid request body"))?;
    let ts = now_ns();
    tokio::task::spawn_blocking(move || {
        record_broker_valuation_sync(&state.data_root, &account_id, req, ts).map(Json)
    })
    .await
    .map_err(|_| unavailable())?
}

#[utoipa::path(
    post,
    path = "/api/v1/accounts/subaccounts/{account_id}/allocations",
    operation_id = "subaccount_allocate",
    params(("account_id" = String, Path, description = "Neutral entity account alias")),
    request_body = SubAccountAllocationRequest,
    responses(
        (status = 200, body = EntityAccountView),
        (status = 400, body = ErrorBody),
        (status = 403, body = ErrorBody),
        (status = 404, body = ErrorBody),
        (status = 409, body = ErrorBody),
        (status = 503, body = ErrorBody)
    )
)]
pub(crate) async fn subaccount_allocate(
    State(state): State<AppState>,
    Extension(Enabled(enabled)): Extension<Enabled>,
    headers: HeaderMap,
    AxumPath(account_id): AxumPath<String>,
    payload: Result<Json<SubAccountAllocationRequest>, JsonRejection>,
) -> Result<Json<EntityAccountView>, ApiError> {
    guard(&headers)?;
    if !enabled {
        return Err(disabled_err());
    }
    let Json(req) = payload.map_err(|_| bad_request("invalid_json", "Invalid request body"))?;
    let ts = now_ns();
    tokio::task::spawn_blocking(move || {
        allocate_subaccounts_sync(&state.data_root, &account_id, req, ts).map(Json)
    })
    .await
    .map_err(|_| unavailable())?
}

#[utoipa::path(
    post,
    path = "/api/v1/accounts/subaccounts/{account_id}/bindings",
    operation_id = "subaccount_bind_profile_or_strategy",
    params(("account_id" = String, Path, description = "Neutral entity account alias")),
    request_body = SubAccountBindingRequest,
    responses(
        (status = 200, body = SubAccountBindingResponse),
        (status = 400, body = ErrorBody),
        (status = 403, body = ErrorBody),
        (status = 404, body = ErrorBody),
        (status = 409, body = ErrorBody),
        (status = 503, body = ErrorBody)
    )
)]
pub(crate) async fn subaccount_bind_profile_or_strategy(
    State(state): State<AppState>,
    Extension(Enabled(enabled)): Extension<Enabled>,
    headers: HeaderMap,
    AxumPath(account_id): AxumPath<String>,
    payload: Result<Json<SubAccountBindingRequest>, JsonRejection>,
) -> Result<Json<SubAccountBindingResponse>, ApiError> {
    guard(&headers)?;
    if !enabled {
        return Err(disabled_err());
    }
    let Json(req) = payload.map_err(|_| bad_request("invalid_json", "Invalid request body"))?;
    let ts = now_ns();
    tokio::task::spawn_blocking(move || {
        bind_profile_or_strategy_sync(&state.data_root, &account_id, req, ts).map(Json)
    })
    .await
    .map_err(|_| unavailable())?
}

#[utoipa::path(
    post,
    path = "/api/v1/execution/subaccounts/{account_id}/mode",
    operation_id = "subaccount_set_execution_mode",
    params(("account_id" = String, Path, description = "Neutral entity account alias")),
    request_body = SetExecutionModeRequest,
    responses(
        (status = 200, body = EntityAccountView),
        (status = 400, body = ErrorBody),
        (status = 403, body = ErrorBody),
        (status = 404, body = ErrorBody),
        (status = 409, body = ErrorBody),
        (status = 503, body = ErrorBody)
    )
)]
pub(crate) async fn subaccount_set_execution_mode(
    State(state): State<AppState>,
    Extension(Enabled(enabled)): Extension<Enabled>,
    headers: HeaderMap,
    AxumPath(account_id): AxumPath<String>,
    payload: Result<Json<SetExecutionModeRequest>, JsonRejection>,
) -> Result<Json<EntityAccountView>, ApiError> {
    guard(&headers)?;
    if !enabled {
        return Err(disabled_err());
    }
    let Json(req) = payload.map_err(|_| bad_request("invalid_json", "Invalid request body"))?;
    let ts = now_ns();
    tokio::task::spawn_blocking(move || {
        set_execution_mode_sync(&state.data_root, &account_id, req, ts).map(Json)
    })
    .await
    .map_err(|_| unavailable())?
}

#[utoipa::path(
    post,
    path = "/api/v1/execution/subaccounts/{account_id}/strategy-switch",
    operation_id = "subaccount_strategy_switch",
    params(("account_id" = String, Path, description = "Neutral entity account alias")),
    request_body = StrategySwitchRequest,
    responses(
        (status = 200, body = StrategySwitchView),
        (status = 400, body = ErrorBody),
        (status = 403, body = ErrorBody),
        (status = 404, body = ErrorBody),
        (status = 409, body = ErrorBody),
        (status = 503, body = ErrorBody)
    )
)]
pub(crate) async fn subaccount_strategy_switch(
    State(state): State<AppState>,
    Extension(Enabled(enabled)): Extension<Enabled>,
    headers: HeaderMap,
    AxumPath(account_id): AxumPath<String>,
    payload: Result<Json<StrategySwitchRequest>, JsonRejection>,
) -> Result<Json<StrategySwitchView>, ApiError> {
    guard(&headers)?;
    if !enabled {
        return Err(disabled_err());
    }
    let Json(req) = payload.map_err(|_| bad_request("invalid_json", "Invalid request body"))?;
    let ts = now_ns();
    tokio::task::spawn_blocking(move || {
        strategy_switch_sync(&state.data_root, &account_id, req, ts).map(Json)
    })
    .await
    .map_err(|_| unavailable())?
}

#[utoipa::path(
    post,
    path = "/api/v1/execution/stop-new-orders",
    operation_id = "execution_stop_new_orders",
    request_body = StopNewOrdersRequest,
    responses(
        (status = 200, body = StopNewOrdersResponse),
        (status = 400, body = ErrorBody),
        (status = 403, body = ErrorBody),
        (status = 404, body = ErrorBody),
        (status = 503, body = ErrorBody)
    )
)]
pub(crate) async fn execution_stop_new_orders(
    State(state): State<AppState>,
    Extension(Enabled(enabled)): Extension<Enabled>,
    headers: HeaderMap,
    payload: Result<Json<StopNewOrdersRequest>, JsonRejection>,
) -> Result<Json<StopNewOrdersResponse>, ApiError> {
    guard(&headers)?;
    if !enabled {
        return Err(disabled_err());
    }
    let Json(req) = payload.map_err(|_| bad_request("invalid_json", "Invalid request body"))?;
    let ts = now_ns();
    tokio::task::spawn_blocking(move || stop_new_orders_sync(&state.data_root, req, ts).map(Json))
        .await
        .map_err(|_| unavailable())?
}

pub(super) fn routes() -> Router<AppState> {
    Router::new()
        .route("/api/v1/accounts/subaccounts", get(subaccount_overview))
        .route(
            "/api/v1/accounts/subaccounts/entities",
            post(subaccount_upsert_entity),
        )
        .route(
            "/api/v1/accounts/subaccounts/{account_id}",
            get(subaccount_entity_detail),
        )
        .route(
            "/api/v1/accounts/subaccounts/{account_id}/broker-valuation",
            post(subaccount_record_broker_valuation),
        )
        .route(
            "/api/v1/accounts/subaccounts/{account_id}/allocations",
            post(subaccount_allocate),
        )
        .route(
            "/api/v1/accounts/subaccounts/{account_id}/bindings",
            post(subaccount_bind_profile_or_strategy),
        )
        .route(
            "/api/v1/execution/subaccounts/{account_id}/mode",
            post(subaccount_set_execution_mode),
        )
        .route(
            "/api/v1/execution/subaccounts/{account_id}/strategy-switch",
            post(subaccount_strategy_switch),
        )
        .route(
            "/api/v1/execution/stop-new-orders",
            post(execution_stop_new_orders),
        )
        .layer(DefaultBodyLimit::max(MAX_CONTROL_BODY))
}

#[cfg(test)]
mod contract_display {
    use super::*;

    #[test]
    fn units_do_not_scale_native_quantity_or_derive_margin() {
        let db = Connection::open_in_memory().unwrap();
        db.execute_batch("CREATE TABLE sub_account_lots(account_id TEXT,bucket_id TEXT,lot_id INTEGER,instrument_symbol TEXT,asset TEXT,currency TEXT,multiplier TEXT,remaining_qty TEXT,entry_price TEXT);
         INSERT INTO sub_account_lots VALUES('parent','child',1,'leg','future','USD','50','1','6000');
         INSERT INTO sub_account_lots VALUES('parent','child',2,'call','option','USD','100','1','5');").unwrap();
        let marks = BTreeMap::from([
            ("leg".to_owned(), ScaledDec::parse("6000.25").unwrap()),
            ("call".to_owned(), ScaledDec::parse("5.25").unwrap()),
        ]);
        let result = load_bucket_lots(&db, "parent", "child", &marks)
            .ok()
            .expect("valid contract lots");
        assert!(result.market_value.is_none());
        let holdings = serde_json::to_value(result.holdings).unwrap();
        assert!(holdings[1]["market_value"].is_null());
        assert_eq!(holdings[0]["mark_amount"], "525");
        assert_eq!(holdings[0]["unrealized_pnl"], "25");
        assert_eq!(holdings[1]["quantity"], "1");
        assert_eq!(holdings[1]["quantity_unit"], "contract");
        assert_eq!(holdings[1]["multiplier"], "50");
        assert_eq!(holdings[1]["mark_amount"], "300012.5");
        assert_eq!(holdings[1]["unrealized_pnl"], "12.5");
        db.execute("INSERT INTO sub_account_lots VALUES('parent','child',3,'leg','future','USD','1','1','6000')",[]).unwrap();
        assert!(load_bucket_lots(&db, "parent", "child", &marks).is_err());
    }
}
