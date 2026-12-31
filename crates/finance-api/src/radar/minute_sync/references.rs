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
            && !finance_ib::market::dated_candidate(symbol)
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
                        day >= *start
                            && expiry(symbol).is_none_or(|end| {
                                day < end || (day == end && super::super::managed::path().is_some())
                            })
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

// The active set is connection-local. Never mark a rotated page unselected.
// Completed, leased and retry records retain their original keys and clocks.
pub(super) fn window(
    db: &mut Connection,
    cfg: &mut Config,
    pages: &[super::super::managed::Page],
    limit: NaiveDate,
) -> Result<()> {
    ensure!(pages.len() <= 100, "oversized managed history");
    let tx = db.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
    tx.execute_batch(
        "CREATE TEMP TABLE IF NOT EXISTS finite_window(
        name TEXT PRIMARY KEY,first TEXT,last TEXT,con_id INTEGER,version TEXT) WITHOUT ROWID;
        DELETE FROM finite_window;
        CREATE TABLE IF NOT EXISTS finite_sent(
        con_id INTEGER,day TEXT,sent INTEGER,PRIMARY KEY(con_id,day)) WITHOUT ROWID;",
    )?;
    let mut references = BTreeMap::new();
    for p in pages {
        let b = &p.binding;
        let name = b.name.as_str();
        let end = p.until.min(limit);
        if p.since > end {
            continue;
        }
        let ib = cfg.ib.as_ref().context("IB disabled")?;
        ensure!(
            venue(ib, name) == b.venue && reference_kind(name).is_some(),
            "wrong scope venue"
        );
        tx.execute(
            "INSERT INTO finite_window VALUES(?,?,?,?,?)",
            params![
                name,
                p.since.to_string(),
                end.to_string(),
                b.con_id,
                b.version
            ],
        )?;
        references.insert(name.to_string(), p.since);
        // Production cursors advance across a bounded partition at a time.
        for day in p.since.iter_days().take_while(|d| *d <= end).take(64) {
            if windows::close(day, name, cfg) > OPEN {
                insert(&tx, windows::end(day, name, cfg)?, name, &b.venue)?;
            }
        }
    }
    tx.commit()?;
    cfg.ib
        .as_mut()
        .and_then(|b| b.full_market.as_mut())
        .context("history disabled")?
        .references = references;
    Ok(())
}

// A promoted day may lie years beyond the next 64 ordinary seed dates. The
// sole writer admits only its exact approved binding, preserving the regular
// cursor and all leases, refusals, pacing records and completed evidence.
pub(super) fn promote(db: &mut Connection, cfg: &Config, ms: i64) -> Result<()> {
    let tx = db.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
    let ib = cfg.ib.as_ref().context("missing IB")?;
    {
        let mut statement = tx.prepare_cached(
            "SELECT d.day,d.symbol FROM task_demands d
             JOIN reference_terms t USING(day,symbol,task_sha256)
             JOIN finite_window w ON w.name=t.symbol AND t.day BETWEEN w.first AND w.last
               AND w.con_id=t.con_id AND w.version=t.version
             WHERE t.expires_ms>? AND NOT EXISTS (
               SELECT 1 FROM jobs WHERE day=d.day AND symbol=d.symbol)
             ORDER BY d.priority DESC,d.created_ms,d.day,d.symbol LIMIT 64",
        )?;
        let dates = statement
            .query_map([ms], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        for (day, name) in dates {
            let day = day.parse()?;
            if windows::close(day, &name, cfg) > OPEN {
                insert(&tx, windows::end(day, &name, cfg)?, &name, venue(ib, &name))?;
            }
        }
    }
    tx.commit()?;
    Ok(())
}
