//! Local EQUS.MINI receipts. An absent minute is never a zero-volume trade.
use super::*;
use crate::radar::mini::{digest, feed, parse_bar, start};
use crate::radar::watermarks::{DayPartitionReceipt, eastern_minute_utc};

pub(super) struct Ledger<'a> {
    db: &'a Connection,
    symbol: &'a str,
    feed: String,
    cutoff: i64,
    reconciliation: bool,
}

impl<'a> Ledger<'a> {
    pub(super) fn new(
        db: &'a Connection,
        symbol: &'a str,
        policy: &ProductPolicy,
        now: Clock,
    ) -> Result<Self> {
        Ok(Self {
            db,
            symbol,
            feed: feed(policy)?,
            cutoff: now.utc.timestamp_nanos_opt().context("invalid cutoff")?,
            reconciliation: db.query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='reconciliation')",
                [], |r| r.get(0),
            )?,
        })
    }

    pub(super) fn load(&self, day: &mut Day) -> Result<Option<DayPartitionReceipt>> {
        if day.date < start() {
            day.reason = Some("unselected".into());
            return Ok(None);
        }
        let date = day.date.to_string();
        let key = params![self.feed, date, self.symbol];
        let mut stmt = self.db.prepare_cached(
            "SELECT expected,actual,instrument,archive,venue,asset,definition,bound_ns
             FROM received WHERE feed=? AND day=? AND symbol=? AND bound_ns<=?",
        )?;
        let mut rows = stmt.query(params![self.feed, date, self.symbol, self.cutoff])?;
        let Some(row) = rows.next()? else {
            return Ok(None);
        };
        let expected: u16 = row.get(0)?;
        let actual: u16 = row.get(1)?;
        let instrument: Option<u32> = row.get(2)?;
        let archive: Option<String> = row.get(3)?;
        let venue: String = row.get(4)?;
        let asset: String = row.get(5)?;
        let version: String = row.get(6)?;
        let bound: i64 = row.get(7)?;
        ensure!(actual <= expected && (actual == 0 || instrument.is_some_and(|id| id > 0)));
        if usize::from(expected) != day.mask.len() {
            day.set("blocked", b'x');
            day.reason = Some("calendar".into());
            return Ok(None);
        }

        // Resolve the listing as of the binding, before applying its end date.
        let mut definitions = self.db.prepare_cached(
            "SELECT venue,asset,version FROM definitions d WHERE symbol=? AND since<=? AND until_day>=?
             AND available=(SELECT max(available) FROM definitions
             WHERE symbol=d.symbol AND since=d.since AND available<=?) LIMIT 2"
        )?;
        let mut definitions = definitions.query(params![self.symbol, date, date, bound])?;
        let confirmed = if let Some(listing) = definitions.next()? {
            matches!(asset.as_str(), "stock" | "etf")
                && listing.get::<_, String>(0)? == venue
                && listing.get::<_, String>(1)? == asset
                && listing.get::<_, String>(2)? == version
                && definitions.next()?.is_none()
        } else {
            false
        };
        if !confirmed {
            day.set("blocked", b'x');
            day.reason = Some("contract".into());
            return Ok(None);
        }

        let partition = digest(&[&self.feed, &format!("{}.{venue}", self.symbol), &date])?;
        let mut receipt = DayPartitionReceipt {
            partition_key: Some(partition.clone()),
            receipt_sha256: None,
            archive_replicas_verified: false,
            research_snapshot_published: false,
            attempt_count: 0,
            due_ms: None,
            failure_cause: None,
            settled_sparse: false,
            settled_sparse_detail: None,
        };
        if let Some(marker) = archive {
            let (part, sha) = marker.split_once(':').context("invalid archive")?;
            ensure!(
                actual == expected
                    && part == partition
                    && sha.len() == 64
                    && sha
                        .bytes()
                        .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
            );
            day.set("archived", b'a');
            receipt.archive_replicas_verified = true;
            receipt.receipt_sha256 = Some(sha.to_owned());
            return Ok(Some(receipt));
        }

        let retry = if self.reconciliation && actual < expected {
            self.db.prepare_cached(
                "SELECT reason,retry_after FROM reconciliation WHERE feed=? AND day=? AND symbol=?"
            )?.query_row(key, |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?))).optional()?
        } else {
            None
        };
        if actual == expected {
            day.set("complete", b'b');
        } else if let Some((reason, due)) = retry {
            let (state, code, cause) = match reason.as_str() {
                "pending" if due > self.cutoff => ("pending", b'w', "in_flight"),
                "pending" => ("pending", b'w', "pending"),
                "not_found" | "partial" => ("retry", b'r', "contract"),
                "missing" => ("retry", b'n', "empty"),
                "incomplete" => ("retry", b'n', "partial"),
                "not_entitled" => ("blocked", b'x', "not_entitled"),
                "payment_required" => ("blocked", b'x', "payment_required"),
                "rate_limited" => ("retry", b'r', "pacing"),
                "unreported" => ("retry", b'r', "unreported"),
                "unavailable" => ("retry", b'r', "unavailable"),
                _ => ("retry", b'r', "other"),
            };
            day.set(state, code);
            day.reason = Some(cause.into());
            receipt.due_ms = (due > 0).then_some(due / 1_000_000);
        } else {
            day.set("partial", b'n');
            day.reason = Some("missing_minutes".into());
        }
        receipt.failure_cause = day.reason.clone();

        let open = eastern_minute_utc(day.date, OPEN)?
            .timestamp_nanos_opt()
            .context("invalid open")?;
        let mut bars = self.db.prepare_cached(
            "SELECT slot, CASE WHEN length(values_json)<2048 THEN values_json END, available
             FROM bars WHERE feed=? AND day=? AND symbol=? ORDER BY slot",
        )?;
        let mut bars = bars.query(key)?;
        let mut count = 0;
        while let Some(row) = bars.next()? {
            let slot: u16 = row.get(0)?;
            let available: i64 = row.get(2)?;
            let close = open + (i64::from(slot) + 1) * 60_000_000_000;
            ensure!(slot < expected && (close..=self.cutoff).contains(&available));
            let raw = row.get_ref(1)?.as_blob().context("invalid MINI bar")?;
            let bar = parse_bar(raw)?;
            day.bar(OPEN + slot, b'b', bar, true, None)?;
            count += 1;
        }
        ensure!(actual == count);
        Ok(Some(receipt))
    }
}
