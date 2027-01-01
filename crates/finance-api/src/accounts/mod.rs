//! Opt-in projection of the local account worker. No broker SDK, order route,
//! credential parsing or account selection by raw venue identity in this server.
pub(crate) mod subaccounts;
mod types;
mod validate;

use crate::{ApiError, AppState, ErrorBody, error, read_store};
use axum::{
    Extension, Json, Router,
    extract::{Query, State, rejection::QueryRejection},
    http::{HeaderMap, StatusCode},
    routing::get,
};
use chrono::Utc;
use rusqlite::{Connection, OptionalExtension, params};
use rustix::fs::{AtFlags, FileType, statat};
use serde::Deserialize;
use std::path::Path;
use types::*;
use utoipa::IntoParams;

const DIR: &str = "private-accounts";
const FILE: &str = "private-accounts/ledger.sqlite3";
const MAX_BODY: i64 = 3_000_000;
// The worker targets 480 kB per view and caps every view at MAX_BODY.
const MAX_TOTAL: usize = 24 * MAX_BODY as usize;
pub(super) const MAX_AT: i64 = 4_102_444_800_000;

#[derive(Clone, Copy)]
pub(crate) struct Enabled(bool);

pub(super) struct PolledIbkrSnapshot {
    pub(super) wiped_by_failure: Option<String>,
    pub(super) refreshed_ms: i64,
    pub(super) max_age_ms: i64,
    pub(super) stale: bool,
    pub(super) account_type: Option<String>,
    pub(super) base_currency: String,
    pub(super) as_of_ms: Option<i64>,
    pub(super) net_liquidation: Option<MoneyText>,
    pub(super) cash_balance: Option<MoneyText>,
    pub(super) settled_cash: Option<MoneyText>,
    pub(super) available_funds: Option<MoneyText>,
    pub(super) excess_liquidity: Option<MoneyText>,
    pub(super) unrealized_pnl: Option<MoneyText>,
    pub(super) position_count: Option<u64>,
}

fn unavailable() -> ApiError {
    error(
        StatusCode::SERVICE_UNAVAILABLE,
        "account_store_unavailable",
        "Account snapshot unavailable",
    )
}
fn invalid() -> ApiError {
    error(
        StatusCode::BAD_REQUEST,
        "invalid_account_query",
        "Invalid account filter",
    )
}
fn missing() -> ApiError {
    error(
        StatusCode::NOT_FOUND,
        "account_unavailable",
        "No active account snapshot",
    )
}

fn guard(headers: &HeaderMap) -> Result<(), ApiError> {
    // Web is the only browser boundary and authenticates the administrator.
    if headers.contains_key("origin") || headers.contains_key("sec-fetch-mode") {
        return Err(error(
            StatusCode::FORBIDDEN,
            "account_private",
            "Private service endpoint",
        ));
    }
    Ok(())
}

// The supervisor grants a digest of the configuration metadata to the
// collector and reader. Only the collector has the private file. Reject
// snapshots from an earlier service plan, including during rolling restarts.
fn configuration_matches(db: &Connection, generation: &str) -> Result<(), ApiError> {
    if !generation.is_empty()
        && (generation.len() != 64
            || !generation
                .bytes()
                .all(|v| v.is_ascii_hexdigit() && !v.is_ascii_uppercase()))
    {
        return Err(unavailable());
    }
    let present: bool = db
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM account_configuration WHERE singleton=1 AND generation=?1)",
            [generation],
            |row| row.get(0),
        )
        .map_err(|_| unavailable())?;
    if !present {
        return Err(unavailable());
    }
    Ok(())
}

fn open(root: &Path) -> Result<Option<Connection>, ApiError> {
    let Some(dir) =
        read_store::private_directory(root, Path::new(DIR), false).map_err(|_| unavailable())?
    else {
        return Ok(None);
    };
    for suffix in ["", "-wal", "-shm", "-journal"] {
        match statat(
            &dir,
            format!("ledger.sqlite3{suffix}"),
            AtFlags::SYMLINK_NOFOLLOW,
        ) {
            Ok(st)
                if st.st_uid == rustix::process::geteuid().as_raw()
                    && st.st_mode & 0o077 == 0
                    && st.st_nlink == 1
                    && FileType::from_raw_mode(st.st_mode) == FileType::RegularFile => {}
            Err(rustix::io::Errno::NOENT) if suffix.is_empty() => return Ok(None),
            Err(rustix::io::Errno::NOENT) => {}
            _ => return Err(unavailable()),
        }
    }
    let db = read_store::open(root, Path::new(FILE))
        .map_err(|_| unavailable())?
        .ok_or_else(unavailable)?;
    db.execute_batch("PRAGMA query_only=ON; PRAGMA trusted_schema=OFF; BEGIN DEFERRED;")
        .map_err(|_| unavailable())?;
    for table in ["account_configuration", "account_view", "activity_view"] {
        if !read_store::has_table(&db, table).map_err(|_| unavailable())? {
            return Err(unavailable());
        }
    }
    let expected = std::env::var_os("FINANCE_ACCOUNTS_GENERATION").unwrap_or_default();
    configuration_matches(&db, expected.to_str().ok_or_else(unavailable)?)?;
    Ok(Some(db))
}

#[derive(Default, Deserialize, IntoParams)]
#[serde(deny_unknown_fields)]
#[into_params(parameter_in=Query)]
pub(crate) struct OverviewQuery {
    /// Optional local account alias. Never supply a brokerage account number.
    account: Option<String>,
}

fn summary(
    id: &str,
    refreshed: i64,
    interval: i64,
    payload: &str,
    now: i64,
) -> Result<AccountSummary, ApiError> {
    let mut row: AccountSummary = serde_json::from_str(payload).map_err(|_| unavailable())?;
    if row.id != id
        || !validate::summary(&row)
        || !(30..=3600).contains(&interval)
        || !(0..=now + 10000).contains(&refreshed)
        || row.as_of_ms.is_some_and(|v| v > now + 10000)
    {
        return Err(unavailable());
    }
    if row.state == "ready" {
        let stamp = row.as_of_ms.ok_or_else(unavailable)?;
        let last = if matches!(row.mode.as_str(), "backtest" | "simulation") {
            refreshed
        } else {
            refreshed.min(stamp)
        };
        if now - last > interval * 3000 {
            row.state = "stale".into();
        }
    }
    Ok(row)
}

pub(super) fn load_ibkr_account_snapshot(
    root: &Path,
    account_id: &str,
    mode: &str,
    now_ms: i64,
) -> Option<PolledIbkrSnapshot> {
    let db = open(root).ok()??;
    let (refreshed, interval, payload): (i64, i64, String) = db
        .query_row(
            "SELECT refreshed, interval_sec, CASE WHEN length(CAST(payload AS BLOB))<=?2 THEN payload END
               FROM account_view WHERE id=?1 AND active=1",
            params![account_id, MAX_BODY],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()
        .ok()??;
    let info = summary(account_id, refreshed, interval, &payload, now_ms).ok()?;
    if info.source != "ibkr" || info.mode != mode {
        return None;
    }
    let max_age_ms = interval.saturating_mul(3000);
    let account_type = match info.account_type.as_str() {
        "cash" | "margin" => Some(info.account_type),
        _ => None,
    };
    let Some(stamp) = info.as_of_ms else {
        return Some(PolledIbkrSnapshot {
            wiped_by_failure: info.failure,
            refreshed_ms: refreshed,
            max_age_ms,
            stale: false,
            account_type,
            base_currency: info.currency,
            as_of_ms: None,
            net_liquidation: None,
            cash_balance: None,
            settled_cash: None,
            available_funds: None,
            excess_liquidity: None,
            unrealized_pnl: None,
            position_count: None,
        });
    };
    let last = refreshed.min(stamp);
    let stale = info.state == "stale" || now_ms.saturating_sub(last) > max_age_ms;
    Some(PolledIbkrSnapshot {
        wiped_by_failure: None,
        refreshed_ms: refreshed,
        max_age_ms,
        stale,
        account_type,
        base_currency: info.currency,
        as_of_ms: Some(stamp),
        net_liquidation: info.equity,
        cash_balance: info.cash,
        settled_cash: info.settled_cash,
        available_funds: info.margin_available,
        excess_liquidity: info.excess_liquidity,
        unrealized_pnl: info.unrealized,
        position_count: Some(info.positions.len() as u64),
    })
}

fn load_overview(
    root: &Path,
    enabled: bool,
    query: OverviewQuery,
    now: i64,
) -> Result<AccountOverview, ApiError> {
    let mut result = AccountOverview {
        state: "disconnected".into(),
        generated_ms: now,
        accounts: vec![],
    };
    if !enabled {
        return Ok(result);
    }
    let Some(db) = open(root)? else {
        return Ok(result);
    };
    let mut statement=db.prepare(
        "SELECT id,refreshed,interval_sec,CASE WHEN length(CAST(payload AS BLOB))<=?2 THEN payload END
         FROM account_view WHERE active=1 AND (?1 IS NULL OR id=?1) ORDER BY ordinal LIMIT 25"
    ).map_err(|_|unavailable())?;
    let mut items = statement
        .query(params![query.account, MAX_BODY])
        .map_err(|_| unavailable())?;
    let mut size = 0;
    while let Some(item) = items.next().map_err(|_| unavailable())? {
        let payload: String = item.get(3).map_err(|_| unavailable())?;
        size += payload.len();
        if size > MAX_TOTAL || result.accounts.len() >= 24 {
            return Err(unavailable());
        }
        let id: String = item.get(0).map_err(|_| unavailable())?;
        result.accounts.push(summary(
            &id,
            item.get(1).map_err(|_| unavailable())?,
            item.get(2).map_err(|_| unavailable())?,
            &payload,
            now,
        )?);
    }
    if !result.accounts.is_empty() {
        result.state = "available".into();
    }
    Ok(result)
}

#[derive(Deserialize, IntoParams)]
#[serde(deny_unknown_fields)]
#[into_params(parameter_in=Query)]
pub(crate) struct ActivityQuery {
    /// Local account alias.
    account: String,
    /// trade (matched lots), fill, flow, group or order.
    kind: String,
    symbol: Option<String>,
    strategy: Option<String>,
    group_id: Option<String>,
    /// Inclusive lower UTC bound in milliseconds.
    from_ms: Option<i64>,
    /// Exclusive upper UTC bound in milliseconds.
    until_ms: Option<i64>,
    #[param(minimum = 1, maximum = 100)]
    limit: Option<u16>,
    /// Exclusive cursor for the same filters, ordered by time and event id.
    cursor: Option<String>,
}

impl ActivityQuery {
    fn bounds(&self) -> Result<(i64, String), ApiError> {
        let from = self.from_ms.unwrap_or(0);
        let until = self.until_ms.unwrap_or(MAX_AT);
        if !validate::alias(&self.account)
            || !matches!(
                self.kind.as_str(),
                "trade" | "fill" | "flow" | "group" | "order"
            )
            || ![
                self.symbol.as_deref(),
                self.strategy.as_deref(),
                self.group_id.as_deref(),
            ]
            .into_iter()
            .flatten()
            .all(validate::label)
            || !(1..=100).contains(&self.limit.unwrap_or(50))
            || from < 0
            || from >= until
            || until > MAX_AT
        {
            return Err(invalid());
        }
        let Some(cursor) = self.cursor.as_deref() else {
            return Ok((until, String::new()));
        };
        let (stamp, key) = cursor.split_once('.').ok_or_else(invalid)?;
        let at = stamp.parse::<i64>().map_err(|_| invalid())?;
        if at.to_string() != stamp || !(from..until).contains(&at) || !validate::hash(key) {
            return Err(invalid());
        }
        Ok((at, key.to_owned()))
    }
}

fn load_activity(
    root: &Path,
    enabled: bool,
    q: ActivityQuery,
    now: i64,
) -> Result<AccountActivityPage, ApiError> {
    let (at, key) = q.bounds()?;
    if !enabled {
        return Err(missing());
    }
    let db = open(root)?.ok_or_else(missing)?;
    let (refreshed,interval,payload):(i64,i64,String)=db.query_row(
        "SELECT refreshed,interval_sec,CASE WHEN length(CAST(payload AS BLOB))<=?2 THEN payload END
         FROM account_view WHERE id=?1 AND active=1",params![q.account,MAX_BODY],
         |r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))
    ).optional().map_err(|_|unavailable())?.ok_or_else(missing)?;
    let info = summary(&q.account, refreshed, interval, &payload, now)?;
    let as_of_ms = info.as_of_ms.ok_or_else(missing)?;
    let limit = usize::from(q.limit.unwrap_or(50));
    let mut statement=db.prepare(
        "SELECT event_id,at_ms,symbol,strategy,CASE WHEN length(CAST(payload AS BLOB))<=16384 THEN payload END
         FROM activity_view WHERE id=?1 AND kind=?2 AND at_ms>=?3 AND (at_ms,event_id)<(?4,?5)
          AND (?6 IS NULL OR symbol=?6) AND (?7 IS NULL OR strategy=?7)
          AND (?8 IS NULL OR json_extract(payload,'$.group_id')=?8)
         ORDER BY at_ms DESC,event_id DESC LIMIT ?9"
    ).map_err(|_|unavailable())?;
    let mut rows = statement
        .query(params![
            q.account,
            q.kind,
            q.from_ms.unwrap_or(0),
            at,
            key,
            q.symbol,
            q.strategy,
            q.group_id,
            i64::from(q.limit.unwrap_or(50)) + 1
        ])
        .map_err(|_| unavailable())?;
    let mut items = Vec::with_capacity(limit + 1);
    while let Some(r) = rows.next().map_err(|_| unavailable())? {
        let payload: String = r.get(4).map_err(|_| unavailable())?;
        let item: AccountEvent = serde_json::from_str(&payload).map_err(|_| unavailable())?;
        if item.kind != q.kind
            || item.event_id != r.get::<_, String>(0).map_err(|_| unavailable())?
            || item.at_ms != r.get::<_, i64>(1).map_err(|_| unavailable())?
            || item.symbol != r.get::<_, Option<String>>(2).map_err(|_| unavailable())?
            || item.strategy != r.get::<_, Option<String>>(3).map_err(|_| unavailable())?
            || !validate::event(&item)
            || item.at_ms > now + 10000
        {
            return Err(unavailable());
        }
        items.push(item);
    }
    let next_cursor = if items.len() > limit {
        items.pop();
        items.last().map(|v| format!("{}.{}", v.at_ms, v.event_id))
    } else {
        None
    };
    Ok(AccountActivityPage {
        view_id: info.view_id,
        account: q.account,
        as_of_ms,
        state: info.state,
        items,
        next_cursor,
    })
}

#[utoipa::path(get,path="/api/v1/accounts",operation_id="account_overview",params(OverviewQuery),
    responses((status=200,body=AccountOverview),(status=400,body=ErrorBody),
        (status=403,body=ErrorBody),(status=503,body=ErrorBody)))]
pub(crate) async fn overview(
    State(state): State<AppState>,
    Extension(Enabled(enabled)): Extension<Enabled>,
    headers: HeaderMap,
    query: Result<Query<OverviewQuery>, QueryRejection>,
) -> Result<Json<AccountOverview>, ApiError> {
    guard(&headers)?;
    let Query(q) = query.map_err(|_| invalid())?;
    if q.account.as_deref().is_some_and(|a| !validate::alias(a)) {
        return Err(invalid());
    }
    tokio::task::spawn_blocking(move || {
        load_overview(&state.data_root, enabled, q, Utc::now().timestamp_millis()).map(Json)
    })
    .await
    .map_err(|_| unavailable())?
}

#[utoipa::path(get,path="/api/v1/accounts/activity",operation_id="account_activity",params(ActivityQuery),
    responses((status=200,body=AccountActivityPage),(status=400,body=ErrorBody),
        (status=403,body=ErrorBody),(status=404,body=ErrorBody),(status=503,body=ErrorBody)))]
pub(crate) async fn activity(
    State(state): State<AppState>,
    Extension(Enabled(enabled)): Extension<Enabled>,
    headers: HeaderMap,
    query: Result<Query<ActivityQuery>, QueryRejection>,
) -> Result<Json<AccountActivityPage>, ApiError> {
    guard(&headers)?;
    let Query(q) = query.map_err(|_| invalid())?;
    tokio::task::spawn_blocking(move || {
        load_activity(&state.data_root, enabled, q, Utc::now().timestamp_millis()).map(Json)
    })
    .await
    .map_err(|_| unavailable())?
}

pub(crate) fn routes(enabled: bool) -> Router<AppState> {
    Router::new()
        .route("/api/v1/accounts", get(overview))
        .route("/api/v1/accounts/activity", get(activity))
        .merge(subaccounts::routes())
        .layer(Extension(Enabled(enabled)))
}

#[cfg(test)]
mod tests;
