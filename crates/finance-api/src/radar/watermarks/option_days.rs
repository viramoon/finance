//! Daily catalog/OI and intraday work are disjoint products. Each day/root counts
//! once for the daily product, even when both chain and OI receipts are present.
use super::*;

#[allow(clippy::too_many_arguments)]
pub(super) fn summarize_options_source(
    data_root: &Path,
    cfg: &Config,
    now: Clock,
    archive_hint_ns: Option<i64>,
    snap_state: &ResearchSnapshotState,
    filter_symbol: Option<&str>,
    start: Option<NaiveDate>,
    end: Option<NaiveDate>,
    drilldown_limit: usize,
    drilldowns: &mut Vec<PartitionReceiptDrilldown>,
) -> Result<Option<RadarSourceWatermark>> {
    let intraday = summarize_intraday_source(
        data_root,
        cfg,
        now,
        archive_hint_ns,
        snap_state,
        filter_symbol,
        start,
        end,
        drilldown_limit,
        drilldowns,
    )?;
    let Some(theta) = cfg.theta.as_ref() else {
        return Ok(intraday);
    };
    let Ok(db) = options::open_ledger(data_root, "option-days-v1.sqlite") else {
        return Ok(intraday);
    };
    if !db
        .query_row(
            "SELECT license=? FROM owner WHERE id=1",
            [theta.access.license.as_str()],
            |r| r.get::<_, bool>(0),
        )
        .unwrap_or(false)
        || !read_store::has_table(&db, "snapshots")?
    {
        return Ok(intraday);
    }
    let mut wm = intraday.unwrap_or_else(|| RadarSourceWatermark {
        source: WatermarkSource::Options,
        access: Some(theta.access.clone()),
        first_day: None,
        last_day: None,
        completed: 0,
        pending: 0,
        gaps: 0,
        blocked: 0,
        archived: 0,
        latest_data_at: None,
        verified_archive_at: observed_dt_from_ns(archive_hint_ns, now.utc),
        research_snapshot_at: observed_dt_from_ns(
            snap_state
                .published_at_ns
                .get(&WatermarkSource::Options)
                .copied(),
            now.utc,
        ),
        pending_backfill_window: None,
        next_retry_due_ms: None,
        next_retry_at: None,
        backlog_by_cause: BTreeMap::new(),
        sample_gap_symbols: Vec::new(),
    });
    let mut stmt = db.prepare(
        "SELECT min(day),max(day),count(*) FILTER(WHERE state IN ('ready','not_reported')),
           count(*) FILTER(WHERE state='pending'),
           count(*) FILTER(WHERE chain_receipt IS NOT NULL OR oi_receipt IS NOT NULL),
           max(coalesce(oi_ns,chain_ns)),
           max(CASE WHEN oi_receipt IS NOT NULL THEN oi_ns WHEN chain_receipt IS NOT NULL THEN chain_ns END),
           min(CASE WHEN state='pending' AND next_ns>0 THEN next_ns END),
           min(CASE WHEN state='pending' THEN day END), max(CASE WHEN state='pending' THEN day END)
         FROM snapshots")?;
    let mut rows = stmt.query([])?;
    let row = rows.next()?.context("daily summary")?;
    let date = |idx: usize| -> Result<Option<NaiveDate>> {
        Ok(row
            .get::<_, Option<String>>(idx)?
            .and_then(|v| v.parse().ok()))
    };
    wm.first_day = wm.first_day.into_iter().chain(date(0)?).min();
    wm.last_day = wm.last_day.max(date(1)?);
    let add = |count: u64, idx: usize| -> Result<u64> {
        Ok(count
            .saturating_add(clamp_safe_u64(row.get(idx)?))
            .min(MAX_SAFE_INT))
    };
    wm.completed = add(wm.completed, 2)?;
    wm.pending = add(wm.pending, 3)?;
    wm.archived = add(wm.archived, 4)?;
    wm.latest_data_at = wm
        .latest_data_at
        .max(observed_dt_from_ns(row.get(5)?, now.utc));
    wm.verified_archive_at = wm
        .verified_archive_at
        .max(observed_dt_from_ns(row.get(6)?, now.utc));
    let directory = if read_store::has_table(&db, "directory_retry")? {
        db.query_row(
            "SELECT min(next_ns) FROM directory_retry WHERE next_ns>0",
            [],
            |r| r.get::<_, Option<i64>>(0),
        )?
    } else {
        None
    };
    let next = row
        .get::<_, Option<i64>>(7)?
        .into_iter()
        .chain(directory)
        .map(|ns| ns / 1_000_000);
    wm.next_retry_due_ms = wm.next_retry_due_ms.into_iter().chain(next).min();
    wm.next_retry_at = retry_dt_from_ms(wm.next_retry_due_ms, now.utc);
    if let (Some(mut start_day), Some(mut end_day)) = (date(8)?, date(9)?) {
        if let Some(prior) = &wm.pending_backfill_window {
            start_day = start_day.min(prior.start_day);
            end_day = end_day.max(prior.end_day);
        }
        wm.pending_backfill_window = Some(PendingBackfillWindow {
            start_day,
            end_day,
            pending_sessions: wm.pending,
        });
    }
    let mut stmt = db.prepare(
        "SELECT root FROM snapshots WHERE state='pending' ORDER BY day DESC,root LIMIT 64",
    )?;
    for symbol in stmt.query_map([], |r| r.get(0))? {
        wm.sample_gap_symbols.push(symbol?);
    }
    wm.sample_gap_symbols = sanitize_gap_symbols(wm.sample_gap_symbols, WatermarkSource::Options);
    let remaining = drilldown_limit.saturating_sub(drilldowns.len());
    if remaining > 0 {
        let mut stmt = db.prepare(
            "SELECT day,root,state,chain_receipt,oi_receipt,next_ns,chain_ns,oi_ns FROM snapshots
             WHERE (?1 IS NULL OR root=?1) AND (?2 IS NULL OR day>=?2) AND (?3 IS NULL OR day<=?3)
               AND (?1 IS NOT NULL OR ?2 IS NOT NULL OR state='pending')
             ORDER BY day DESC,root LIMIT ?4",
        )?;
        let mut rows = stmt.query(params![
            filter_symbol,
            start.map(|v| v.to_string()),
            end.map(|v| v.to_string()),
            i64::try_from(remaining)?
        ])?;
        while let Some(row) = rows.next()? {
            let symbol: String = row.get(1)?;
            let Ok(session_date) = row.get::<_, String>(0)?.parse() else {
                continue;
            };
            if !valid_gap_symbol(&symbol, WatermarkSource::Options) {
                continue;
            }
            let state: String = row.get(2)?;
            let (gap, failure_cause) = match state.as_str() {
                "pending" => ("retryable_missing", Some("pending_oi".to_string())),
                "not_reported" => ("unreported", Some("unreported".to_string())),
                "ready" => ("regular_bar", None),
                _ => continue,
            };
            // Expose the receipt of the specific daily product that was archived.
            let oi = row.get::<_, Option<String>>(4)?.is_some();
            let (channel, marker, stamp) = if oi {
                ("option.oi", 4, 7)
            } else {
                ("option.chain", 3, 6)
            };
            let receipt = row.get::<_, Option<String>>(marker)?;
            let (_, digest, verified) = parse_archive_marker(receipt.as_deref());
            let verified = verified && observed_dt_from_ns(row.get(stamp)?, now.utc).is_some();
            let next: i64 = row.get(5)?;
            drilldowns.push(PartitionReceiptDrilldown {
                source: WatermarkSource::Options,
                session_date,
                symbol: symbol.clone(),
                gap_class: gap.to_owned(),
                state: state.clone(),
                partition_key: sanitize_partition_key(&format!(
                    "thetadata/{channel}/{symbol}/{session_date}"
                )),
                receipt_sha256: digest.filter(|_| verified),
                archive_replicas_verified: verified,
                research_snapshot_published: false,
                attempt_count: 0,
                due_ms: (state == "pending" && next > 0).then_some(next / 1_000_000),
                failure_cause,
                settled_sparse: false,
                settled_sparse_detail: None,
            });
        }
    }
    Ok(Some(wm))
}
