use super::*;
use crate::radar::model::Minutes;

fn cause(raw: &str) -> &'static str {
    match raw {
        "not_entitled" => "not_entitled",
        "contract" => "contract",
        "invalid" => "invalid",
        "calendar" => "calendar",
        "damaged" => "damaged",
        "unselected" => "unselected",
        "outside_lifecycle" => "outside_lifecycle",
        "timeout" => "timeout",
        "pacing" => "pacing",
        "disconnected" => "disconnected",
        "transport" => "transport",
        "foreground" => "foreground",
        "empty" => "empty",
        "partial" => "partial",
        "revision" => "revision",
        "collecting" => "collecting",
        "in_flight" => "in_flight",
        "missing_minutes" => "missing_minutes",
        "settled_sparse" => "settled_sparse",
        "no_trade_confirmed" => "no_trade_confirmed",
        _ => "other",
    }
}

pub(super) fn load(q: &CoverageQuery, db: &Connection, day: &mut Day, asset: &str) -> Result<()> {
    let date = day.date.to_string();
    let mut stmt = db.prepare_cached(
        "SELECT source,asset,state,cause,expected,actual,
        archive IS NOT NULL,CASE WHEN source='ibkr' AND length(bars)<=524288 THEN bars END,daily
        FROM jobs WHERE day=? AND symbol=?",
    )?;
    let mut rows = stmt.query(params![date, q.symbol])?;
    let Some(row) = rows.next()? else {
        if asset=="equity" && !db.prepare_cached(
            "SELECT EXISTS(SELECT 1 FROM listings WHERE symbol=?1 AND since<=?2 AND (until_day IS NULL OR until_day>=?2))")?
            .query_row(params![q.symbol,date], |r|r.get::<_,bool>(0))? {
            day.state="unlisted";
        }
        return Ok(());
    };
    // IBKR access does not confer display permission for a separate seed.
    if row.get::<_, String>(0)? == "databento" {
        day.set("seed", b's');
        return Ok(());
    }
    let actual_asset: String = row.get(1)?;
    ensure!(
        row.get::<_, String>(0)? == "ibkr"
            && (actual_asset == asset
                || (asset == "equity" && matches!(actual_asset.as_str(), "stock" | "etf")))
    );
    let state: String = row.get(2)?;
    let reason: Option<String> = row.get(3)?;
    day.reason = reason.as_deref().map(|s| cause(s).to_string());
    let expected_u16 = row.get::<_, u16>(4)?;
    let count_u16 = row.get::<_, u16>(5)?;
    let expected = usize::from(expected_u16);
    let count = usize::from(count_u16);
    if expected != day.mask.len() || reason.as_deref() == Some("damaged") {
        day.set("blocked", b'x');
        if expected != day.mask.len() {
            day.reason = Some("calendar".into());
        }
        return Ok(());
    }
    let archived = row.get::<_, bool>(6)?;
    let page: Option<Vec<u8>> = row.get(7)?;
    let daily_raw: Option<String> = row.get(8)?;
    if state == "sparse"
        && matches!(
            reason.as_deref(),
            Some("settled_sparse" | "no_trade_confirmed")
        )
    {
        let Some(meta) = daily_raw
            .as_deref()
            .and_then(|s| serde_json::from_str::<SettledSparse>(s).ok())
            .filter(|m| {
                m.validate_for_symbol(&q.symbol, expected_u16, count_u16)
                    && Some(m.cause()) == reason.as_deref()
            })
        else {
            day.set("blocked", b'x');
            day.reason = Some("damaged".into());
            return Ok(());
        };
        if page.is_none() && archived {
            day.state = "settled_sparse";
            for (slot, code) in day.mask.iter_mut().zip(meta.presence.bytes()) {
                *slot = if code == b'b' { b'a' } else { b'n' };
            }
            return Ok(());
        }
        let Some(raw_page) = page.as_deref() else {
            day.set("blocked", b'x');
            day.reason = Some("damaged".into());
            return Ok(());
        };
        let Ok(bars) = serde_json::from_slice::<Minutes>(raw_page) else {
            day.set("blocked", b'x');
            day.reason = Some("damaged".into());
            return Ok(());
        };
        if !meta.matches_for_symbol(&q.symbol, &bars) {
            day.set("blocked", b'x');
            day.reason = Some("damaged".into());
            return Ok(());
        }
        day.set("settled_sparse", b'n');
        for (end, bar) in bars {
            day.bar(
                day.start + (end - OPEN) - 1,
                b'b',
                bar,
                asset != "index",
                None,
            )?;
        }
        return Ok(());
    }
    if page.is_none() && archived && state == "complete" && count == expected {
        day.set("archived", b'a');
        return Ok(());
    }
    // The scheduler stores END minutes. Normalize only at this boundary.
    let snapshot = page
        .as_deref()
        .map(serde_json::from_slice::<Minutes>)
        .transpose();
    let Ok(bars) = snapshot.map(Option::unwrap_or_default) else {
        day.set("blocked", b'x');
        day.reason = Some("damaged".into());
        return Ok(());
    };
    if bars.len() != count
        || (state == "complete") != (count == expected)
        || bars.iter().any(|(m, b)| {
            *m <= OPEN || usize::from(*m - OPEN) > expected || !b.valid_for_symbol(&q.symbol)
        })
    {
        day.set("blocked", b'x');
        day.reason = Some("damaged".into());
        return Ok(());
    }
    match state.as_str() {
        "complete" => day.set("complete", b'b'),
        "blocked" => day.set("blocked", b'x'),
        "retry" => day.set(
            "retry",
            if matches!(reason.as_deref(), Some("empty" | "partial" | "revision")) {
                b'n'
            } else {
                b'r'
            },
        ),
        "waiting" | "running" => day.set("pending", b'w'),
        "sparse" => day.set("partial", b'n'),
        _ => anyhow::bail!("invalid state"),
    }
    // Only the minutes up to a returned intraday bar are known to have
    // been queried. Never label subsequent elapsed minutes as no-trade.
    if day.state == "pending"
        && let Some((last, _)) = bars.last_key_value()
    {
        day.span(day.start, day.start + (*last - OPEN), b'n')?;
    }
    for (end, bar) in bars {
        day.bar(
            day.start + (end - OPEN) - 1,
            b'b',
            bar,
            asset != "index",
            None,
        )?;
    }
    Ok(())
}
