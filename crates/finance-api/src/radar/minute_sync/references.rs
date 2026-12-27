//! Explicit reference contracts, independent of the retired equity roster.
use super::{Clock, Config, OPEN, windows};
use crate::radar::config::{Broker, FullMarket};
use anyhow::{Context, Result, ensure};
use chrono::NaiveDate;
use finance_ib::market::{future_spec, index_venue};
use rusqlite::{Connection, params};
use std::collections::BTreeMap;

pub(in crate::radar) fn reference_kind(symbol: &str) -> Option<&'static str> {
    if crate::radar::is_reference_index(symbol) {
        Some("index")
    } else {
        expiry(symbol).map(|_| "future")
    }
}

fn expiry(symbol: &str) -> Option<NaiveDate> {
    future_spec(symbol).map(|(_, expiry)| expiry)
}

fn venue<'a>(ib: &'a Broker, symbol: &str) -> &'a str {
    ib.venues
        .get(symbol)
        .map(String::as_str)
        .or_else(|| index_venue(symbol))
        .or_else(|| future_spec(symbol).map(|(exchange, _)| exchange))
        .unwrap_or_default()
}

pub(in crate::radar) fn valid_references(ib: &Broker, market: &FullMarket) -> bool {
    market.references.len() <= 100
        && market.references.iter().all(|(symbol, since)| {
            *since >= NaiveDate::from_ymd_opt(2007, 1, 3).unwrap()
                && reference_kind(symbol).is_some()
                && future_spec(symbol)
                    .is_none_or(|(exchange, end)| *since < end && venue(ib, symbol) == exchange)
        })
}

pub(super) fn matches(
    cfg: &Config,
    symbol: &str,
    primary: &str,
    asset: &str,
    day: NaiveDate,
) -> bool {
    let Some(kind) = reference_kind(symbol) else {
        return !cfg.references_only
            && !symbol.starts_with("VX-")
            && matches!(asset, "stock" | "etf");
    };
    asset == kind
        && cfg.ib.as_ref().is_some_and(|ib| {
            venue(ib, symbol) == primary
                && ib
                    .full_market
                    .as_ref()
                    .and_then(|m| m.references.get(symbol))
                    .is_some_and(|start| {
                        day >= *start && expiry(symbol).is_none_or(|end| day < end)
                    })
        })
}

fn insert(db: &Connection, end: Clock, symbol: &str, primary: &str) -> Result<()> {
    let due = windows::first_due(end);
    let asset = reference_kind(symbol).context("unsupported reference")?;
    db.prepare_cached("INSERT INTO jobs(day,symbol,venue,asset,source,expected,state,due_ms)
        VALUES(?1,?2,?3,?4,'ibkr',?5,'waiting',?6)
        ON CONFLICT(day,symbol) DO UPDATE SET state='waiting',cause=NULL,due_ms=excluded.due_ms
        WHERE cause='unselected' AND asset=excluded.asset AND venue=excluded.venue AND source='ibkr'")?
        .execute(params![end.day.to_string(), symbol, primary, asset, end.close-OPEN, due])?;
    Ok(())
}

pub(super) fn plan(db: &Connection, cfg: &Config, day: NaiveDate) -> Result<()> {
    let ib = cfg.ib.as_ref().context("missing IB")?;
    for (symbol, since) in &ib
        .full_market
        .as_ref()
        .context("missing history")?
        .references
    {
        if day >= *since
            && expiry(symbol).is_none_or(|last| day < last)
            && windows::close(day, symbol, cfg) > OPEN
        {
            insert(
                db,
                windows::end(day, symbol, cfg)?,
                symbol,
                venue(ib, symbol),
            )?;
        }
    }
    Ok(())
}

pub(super) fn checked_scope(db: &Connection, cfg: &Config) -> Result<BTreeMap<String, NaiveDate>> {
    let ib = cfg.ib.as_ref().context("missing IB")?;
    let selected = &ib
        .full_market
        .as_ref()
        .context("missing history")?
        .references;
    let mut stmt = db.prepare("SELECT symbol,since,venue FROM reference_scope")?;
    let mut rows = stmt.query([])?;
    let mut prior = BTreeMap::new();
    while let Some(row) = rows.next()? {
        let symbol: String = row.get(0)?;
        let first: NaiveDate = row.get::<_, String>(1)?.parse()?;
        let primary: String = row.get(2)?;
        ensure!(
            reference_kind(&symbol).is_some()
                && first >= NaiveDate::from_ymd_opt(2007, 1, 3).unwrap(),
            "invalid reference scope"
        );
        ensure!(
            !selected.contains_key(&symbol) || venue(ib, &symbol) == primary,
            "reference venue changed"
        );
        prior.insert(symbol, first);
    }
    Ok(prior)
}

// Only visit changed reference ranges, with exact (day,symbol) lookups. Never
// scan the full stock ledger or rewrite a completed or broker-refused job.
pub(super) fn reconcile(db: &mut Connection, cfg: &Config, planned: NaiveDate) -> Result<()> {
    let ib = cfg.ib.as_ref().context("missing IB")?;
    let selected = &ib
        .full_market
        .as_ref()
        .context("missing history")?
        .references;
    let tx = db.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
    tx.execute_batch(
        "CREATE TABLE IF NOT EXISTS reference_scope(
        symbol TEXT PRIMARY KEY, since TEXT NOT NULL, venue TEXT NOT NULL) WITHOUT ROWID;",
    )?;
    // Old VX scopes planned XNYS sessions only. Revisit the date range once
    // on upgrade so that missing CMES holidays also acquire their own jobs.
    let upgrade = tx.execute("INSERT OR IGNORE INTO reference_mode VALUES(1)", [])? == 1;
    let prior = checked_scope(&tx, cfg)?;
    for (symbol, first) in &prior {
        let until = selected.get(symbol).copied().unwrap_or(NaiveDate::MAX);
        for d in first
            .iter_days()
            .take_while(|d| *d < until && *d <= planned && expiry(symbol).is_none_or(|e| *d < e))
        {
            tx.prepare_cached(
                "UPDATE jobs SET state='blocked',due_ms=NULL,cause='unselected'
                WHERE day=?1 AND symbol=?2 AND source='ibkr' AND asset IN ('index','future')
                AND due_ms IS NOT NULL",
            )?
            .execute(params![d.to_string(), symbol])?;
        }
        if !selected.contains_key(symbol) {
            // Keep the original venue pinned even while a name is disabled.
            tx.execute(
                "UPDATE reference_scope SET since='9999-12-31' WHERE symbol=?",
                [symbol],
            )?;
        }
    }
    for (symbol, start) in selected {
        let old = if upgrade && expiry(symbol).is_some() {
            NaiveDate::MAX
        } else {
            prior.get(symbol).copied().unwrap_or(NaiveDate::MAX)
        };
        if old == *start {
            continue;
        }
        let primary = venue(ib, symbol);
        let limit = expiry(symbol).unwrap_or(NaiveDate::MAX).min(old);
        for day in start
            .iter_days()
            .take_while(|d| *d <= planned && *d < limit)
        {
            if windows::close(day, symbol, cfg) > OPEN {
                insert(&tx, windows::end(day, symbol, cfg)?, symbol, primary)?;
            }
        }
        tx.execute(
            "INSERT OR REPLACE INTO reference_scope VALUES(?,?,?)",
            params![symbol, start.to_string(), primary],
        )?;
    }
    tx.commit()?;
    Ok(())
}
