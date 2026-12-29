//! Final trade date only. The capture ledger keeps its original session
//! and receipts. Display requires a fresh authorization for this exact job.
use super::*;
use crate::radar::managed::Plan;
use chrono::DateTime;
use finance_ib::market::option_market_time;
use sha2::{Digest, Sha256};

#[derive(Deserialize)]
struct Terms {
    name: String,
    venue: String,
    source: String,
    source_id: String,
    asset: String,
    contract_id: String,
    known_ns: i64,
    received_ns: i64,
    revision_ns: i64,
    valid_from: i64,
    valid_until: i64,
    last_trade_ns: i64,
}

pub(super) fn bound(
    owner: &Connection,
    db: &Connection,
    symbol: &str,
    day: NaiveDate,
    now: Clock,
) -> Result<(DateTime<Utc>, usize)> {
    let at = now.utc.timestamp_nanos_opt().context("invalid clock")?;
    let (generation, outbox): (String, Vec<u8>) = owner.query_row(
        "SELECT generation,body FROM market_head JOIN market_outbox USING(generation)
         WHERE length(body)<=1048576",
        [],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    // Finished pages leave the scheduling window. They remain readable only
    // while the owner explicitly covers this date, identity and version.
    Plan::decode(&outbox, &generation, at, 95)?;
    let date = day.to_string();
    let (venue, id): (String, Option<i32>) = db.query_row(
        "SELECT venue,con_id FROM jobs WHERE day=? AND symbol=? AND source='ibkr'
         AND asset='future' AND (con_id>0 OR (con_id IS NULL AND actual=0 AND bars IS NULL AND archive IS NULL))",
        params![date, symbol], |r| Ok((r.get(0)?,r.get(1)?)))?;
    let mut statement = owner.prepare(
        "SELECT h.identity,h.version,h.source_id,c.body FROM owner_history h
         LEFT JOIN contract_specs c ON c.version=h.version AND c.identity=h.identity
          AND c.source_id=h.source_id AND c.asset='future' AND c.source='ibkr'
          AND c.available<=?4 AND c.effective<=?4 AND c.until_ns>?4 AND length(c.body)<=65536
         WHERE h.generation=?1 AND h.name=?2 AND h.first<=?3 AND h.last>=?3 AND h.expires>?4
         LIMIT 2",
    )?;
    let mut rows = statement.query(params![generation, symbol, date, at])?;
    let row = rows.next()?.context("no current history grant")?;
    let bytes = row.get_ref(3)?.as_blob().context("missing contract")?;
    ensure!(format!("{:x}", Sha256::digest(bytes)) == row.get::<_, String>(1)?);
    let terms: Terms = serde_json::from_slice(bytes)?;
    ensure!(
        terms.name == symbol
            && terms.asset == "future"
            && terms.source == "ibkr"
            && terms.venue == venue
            && terms.contract_id == row.get::<_, String>(0)?
            && terms.source_id == row.get::<_, String>(2)?
            && terms.source_id.parse::<i32>().is_ok_and(|n| n > 0
                && n.to_string() == terms.source_id
                && id.is_none_or(|bound| bound == n))
            && terms.valid_from <= at
            && at < terms.valid_until
            && terms.known_ns.max(terms.received_ns).max(terms.revision_ns) <= at
            && rows.next()?.is_none(),
        "ambiguous or unverified final session"
    );
    let stamp = DateTime::from_timestamp_nanos(terms.last_trade_ns);
    let cutoff = option_market_time(stamp)?;
    let origin = day
        .pred_opt()
        .context("invalid trade date")?
        .and_hms_opt(18, 0, 0)
        .context("invalid open")?;
    let minutes = (cutoff - origin).num_minutes();
    ensure!(
        cutoff.date() == day && minutes > 0 && minutes <= 1380,
        "invalid last trade"
    );
    Ok((stamp, usize::try_from(minutes)?))
}
