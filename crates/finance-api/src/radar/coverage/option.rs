use super::*;
use crate::read_store;
use std::collections::BTreeMap;

pub(super) fn settings(db: &Connection, symbol: &str) -> Result<(u16, u16, bool)> {
    let raw: String = db.query_row("SELECT settings FROM option_owner WHERE id=1", [], |row| {
        row.get(0)
    })?;
    // Same immutable session bounds as the writer, including early closes.
    let (_, _, start, extra, _) =
        serde_json::from_str::<(String, serde_json::Value, u16, BTreeMap<String, u16>, u16)>(&raw)?;
    let minutes = extra.get(symbol).copied().unwrap_or(0);
    ensure!(start <= OPEN && minutes <= 479);
    Ok((start, minutes, read_store::has_table(db, "option_bars")?))
}

fn cause(value: &str) -> &'static str {
    match value {
        "denied" => "not_entitled",
        "parameters" => "parameters",
        "oversized" => "oversized",
        "throttled" => "pacing",
        "terminal" => "terminal",
        "invalid" => "invalid",
        "unreported" => "unreported",
        "partial" => "partial",
        _ => "other",
    }
}

fn tasks(q: &CoverageQuery, db: &Connection, day: &mut Day) -> Result<()> {
    let mut stmt = db.prepare_cached(
        "SELECT kind,lo,hi,state,reason FROM work
        WHERE day=? AND root=? AND kind IN ('ohlc','ohlc_live') AND state NOT IN ('split','expired')
        ORDER BY kind,lo LIMIT 2881",
    )?;
    let mut rows = stmt.query(params![day.date.to_string(), q.symbol])?;
    let mut slices = 0;
    let mut priority = 0;
    while let Some(row) = rows.next()? {
        slices += 1;
        let live = row.get::<_, String>(0)? == "ohlc_live";
        let lo: u32 = row.get(1)?;
        let hi: u32 = row.get(2)?;
        ensure!(
            slices <= 2880
                && lo < hi
                && hi <= 86_400_000
                && lo.is_multiple_of(60000)
                && hi.is_multiple_of(60000)
        );
        let start = (lo / 60000) as u16;
        let end = (hi / 60000) as u16;
        ensure!(start >= day.start && usize::from(end - day.start) <= day.mask.len());
        // A completed post-close slice takes precedence over a missing intraday snapshot.
        if live {
            ensure!(end == start + 1);
            if matches!(day.mask[usize::from(start - day.start)], b'n' | b'x' | b'r') {
                continue;
            }
        }
        let (weight, state, code) = match row.get::<_, String>(3)?.as_str() {
            "blocked" => (5, "blocked", b'x'),
            "retry" => (4, "retry", b'r'),
            "paused" => (3, "paused", b'x'),
            "waiting" | "running" => (2, "pending", b'w'),
            "done" | "empty" if live => (1, "pending", b'l'),
            "done" | "empty" => (1, "checked", b'n'),
            _ => anyhow::bail!("invalid option task"),
        };
        day.span(start, end, code)?;
        // Permission belongs to this exact slice, not the day's highest-priority task.
        let reason = row
            .get::<_, Option<String>>(4)?
            .as_deref()
            .map(|s| cause(s).to_string());
        let gap = match (state, reason.as_deref()) {
            ("blocked", Some("not_entitled")) => Some(GapReason::NotSubscribed),
            ("checked", _) => Some(GapReason::SettledSparse),
            ("retry", _) => Some(GapReason::PendingBackfill),
            _ => None,
        };
        day.option_gaps[usize::from(start - day.start)..usize::from(end - day.start)].fill(gap);
        if weight > priority {
            priority = weight;
            day.state = state;
            day.reason = reason;
        }
    }
    Ok(())
}

pub(super) fn load(
    q: &CoverageQuery,
    db: &Connection,
    day: &mut Day,
    has_bars: bool,
) -> Result<()> {
    if options::detail_cold(db, &day.date.to_string(), &q.symbol)? {
        // The completed work is still durable, but its local bars need hydration.
        day.set("pending", b'w');
        day.reason = Some("missing_minutes".into());
        return Ok(());
    }
    if !has_bars {
        return Ok(());
    }
    // A local exchange override can differ from the XNYS writer. Isolate
    // just that day, never resize recorded slices or invent tail gaps.
    let mismatch: bool = db
        .prepare_cached(
            "SELECT count(*)>0 AND (min(lo)<>?3 OR max(hi)<>?4)
        FROM work WHERE day=?1 AND root=?2 AND kind='ohlc'",
        )?
        .query_row(
            params![
                day.date.to_string(),
                q.symbol,
                u32::from(day.start) * 60000,
                (u32::from(day.start) + u32::try_from(day.mask.len())?) * 60000
            ],
            |row| row.get(0),
        )?;
    if mismatch {
        day.set("blocked", b'x');
        day.reason = Some("calendar".into());
        return Ok(());
    }
    tasks(q, db, day)?;
    let mut stmt = db.prepare_cached(
        "SELECT minute,open,high,low,close,volume,trades,provisional FROM option_bars
        WHERE day=? AND root=? AND expiry=? AND strike=? AND right=? ORDER BY minute LIMIT 1441",
    )?;
    let mut rows = stmt.query(params![
        day.date.to_string(),
        q.symbol,
        q.expiry.context("expiry")?.to_string(),
        q.strike
            .as_deref()
            .and_then(options::mills)
            .context("strike")?,
        q.right
    ])?;
    while let Some(r) = rows.next()? {
        let minute: u16 = r.get(0)?;
        let volume: i64 = r.get(5)?;
        let count: i64 = r.get(6)?;
        let live: bool = r.get(7)?;
        ensure!(minute < 1440 && volume >= count && count >= 0);
        if count == 0 {
            ensure!(
                volume == 0
                    && (1..=4).all(|i| matches!(r.get_ref(i), Ok(rusqlite::types::ValueRef::Null)))
            );
            day.span(minute, minute + 1, if live { b'q' } else { b'z' })?;
        } else {
            let price = Bar::parse(
                &r.get::<_, String>(1)?,
                &r.get::<_, String>(2)?,
                &r.get::<_, String>(3)?,
                &r.get::<_, String>(4)?,
                &volume.to_string(),
            )
            .context("invalid OHLC")?;
            day.bar(
                minute,
                if live { b'p' } else { b'b' },
                price,
                true,
                Some(count),
            )?;
        }
    }
    if day.state == "checked" && day.mask.iter().all(|m| matches!(m, b'b' | b'z')) {
        day.state = "complete";
    }
    Ok(())
}
