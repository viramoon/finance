//! Day-bounded, keyset-paginated reads on a dedicated read-only WAL connection.
//! Filtering long histories must never delay the quote/line owner.
use super::{
    ApiError, ErrorBody, Journal, ReadSources, invalid, parse, session::Clock, unavailable,
};
use anyhow::Result;
use axum::{
    Extension, Json,
    extract::{Query, rejection::QueryRejection},
};
use chrono::{Days, NaiveDate, Utc};
use finance_collector::{
    market_ingress::ProductPolicy,
    radar::{
        flow::{PrintKind, RadarAlert, TakerSide},
        valid_root,
    },
};
use rusqlite::params;
use serde::{Deserialize, Serialize};
use utoipa::{IntoParams, ToSchema};

#[derive(Debug, Clone, Default, Serialize, Deserialize, ToSchema)]
pub struct RadarFlowCoverage {
    pub first_ms: Option<u32>,
    pub last_ms: Option<u32>,
    pub interruptions: u32,
    pub connections: u32,
    pub late: u32,
}

#[derive(Debug, Clone, Deserialize, IntoParams)]
#[serde(deny_unknown_fields)]
#[into_params(parameter_in=Query)]
pub struct RadarAlertQuery {
    pub session_date: NaiveDate,
    #[param(max_length = 24)]
    pub symbol: Option<String>,
    pub expiry: Option<NaiveDate>,
    pub kind: Option<PrintKind>,
    pub taker: Option<TakerSide>,
    #[param(max_length = 12)]
    pub min_premium: Option<String>,
    #[param(max_length = 82)]
    pub before: Option<String>,
}
#[derive(Debug, Serialize, ToSchema)]
pub struct RadarAlertPage {
    pub access: ProductPolicy,
    pub session: NaiveDate,
    pub coverage: RadarFlowCoverage,
    pub rows: Vec<RadarAlert>,
    pub next_cursor: Option<String>,
}

impl RadarAlertQuery {
    fn bounds(&self, today: NaiveDate) -> Option<(u32, &str)> {
        if self.session_date > today
            || self.session_date < today.checked_sub_days(Days::new(14))?
            || self.expiry.is_some_and(|d| d < self.session_date)
            || self.symbol.as_deref().is_some_and(|s| !valid_root(s))
            || self.min_premium.as_deref().is_some_and(|v| {
                !(1..=12).contains(&v.len()) || !v.bytes().all(|b| b.is_ascii_digit())
            })
        {
            return None;
        }
        let Some(raw) = self.before.as_deref() else {
            return Some((86_400_000, ""));
        };
        let (date, rest) = raw.split_once('.')?;
        let (ms, id) = rest.split_once('.')?;
        if date != self.session_date.format("%Y%m%d").to_string()
            || id.len() != 64
            || !id
                .bytes()
                .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
            || !(1..=8).contains(&ms.len())
            || !ms.bytes().all(|b| b.is_ascii_digit())
        {
            return None;
        }
        let m = ms.parse().ok()?;
        (m < 86_400_000).then_some((m, id))
    }

    fn read(
        &self,
        journal: &Journal,
        today: NaiveDate,
        access: ProductPolicy,
    ) -> Result<RadarAlertPage> {
        let (ms, id) = self
            .bounds(today)
            .ok_or_else(|| anyhow::anyhow!("invalid cursor"))?;
        // All premium values are positive canonical decimal *strings*. SQLite's
        // text-to-INTEGER conversion takes the integral part without an f64
        // intermediary. Saturation above i64::MAX exceeds every allowed floor.
        let by_symbol = if self.symbol.is_some() {
            "symbol=?4"
        } else {
            "?4 IS NULL"
        };
        let sql = format!(
            "SELECT ms,id,value FROM alerts WHERE session=?1 AND (ms,id)<(?2,?3)
             AND {by_symbol}
             AND (?5 IS NULL OR json_extract(value,'$.expiry')=?5)
             AND (?6 IS NULL OR json_extract(value,'$.kind')=?6)
             AND (?7 IS NULL OR json_extract(value,'$.taker')=?7)
             AND (?8 IS NULL OR CAST(coalesce(json_extract(value,'$.cluster_premium'),
                 json_extract(value,'$.premium_estimate')) AS INTEGER)>=?8)
             ORDER BY ms DESC,id DESC LIMIT 101"
        );
        let mut query = journal.0.prepare(&sql)?;
        let kind = serde_json::to_value(self.kind)?;
        let taker = serde_json::to_value(self.taker)?;
        let mut cursor = query.query(params![
            self.session_date.to_string(),
            ms,
            id,
            self.symbol,
            self.expiry.map(|d| d.to_string()),
            kind.as_str(),
            taker.as_str(),
            self.min_premium
                .as_deref()
                .map(str::parse::<i64>)
                .transpose()?
        ])?;
        let mut rows = Vec::new();
        let mut last = None;
        let mut next_cursor = None;
        while let Some(row) = cursor.next()? {
            if rows.len() == 100 {
                next_cursor = last;
                break;
            }
            rows.push(serde_json::from_str(&row.get::<_, String>(2)?)?);
            if rows.len() == 100 {
                last = Some(format!(
                    "{}.{}.{}",
                    self.session_date.format("%Y%m%d"),
                    row.get::<_, u32>(0)?,
                    row.get::<_, String>(1)?
                ));
            }
        }
        Ok(RadarAlertPage {
            session: self.session_date,
            access,
            coverage: journal.recent(self.session_date, "coverage")?,
            rows,
            next_cursor,
        })
    }
}

#[utoipa::path(get,path="/api/v1/market/radar/alerts",params(RadarAlertQuery),
    responses((status=200,body=RadarAlertPage),(status=400,body=ErrorBody),(status=503,body=ErrorBody)))]
pub(crate) async fn radar_alerts(
    Extension(sources): ReadSources,
    query: Result<Query<RadarAlertQuery>, QueryRejection>,
) -> Result<Json<RadarAlertPage>, ApiError> {
    let q = parse(query)?;
    let handle = sources.radar.as_ref().ok_or_else(unavailable)?;
    let today = Clock::at(Utc::now(), &handle.config).day;
    q.bounds(today).ok_or_else(invalid)?;
    let reader = handle.alerts.clone().ok_or_else(unavailable)?;
    let access = handle
        .config
        .theta
        .as_ref()
        .ok_or_else(unavailable)?
        .access
        .clone();
    let page = tokio::task::spawn_blocking(move || {
        let journal = reader
            .try_lock()
            .map_err(|_| anyhow::anyhow!("busy reader"))?;
        q.read(&journal, today, access)
    })
    .await
    .map_err(|_| unavailable())?
    .map_err(|_| unavailable())?;
    Ok(Json(page))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::radar::tests::cfg;
    use std::collections::BTreeSet;
    use tempfile::tempdir;

    fn example(day: NaiveDate, n: u32) -> RadarAlert {
        RadarAlert {
            symbol: "SYNTH".into(),
            root: "SYNTH".into(),
            session: day,
            expiry: day + Days::new(100),
            strike: "80".into(),
            right: "P".into(),
            ms: 35_012_000,
            exchange: 12,
            sequence: n.to_string(),
            condition: 18,
            kind: PrintKind::Block,
            taker: TakerSide::Unknown,
            contracts: "400".into(),
            price: "3.5".into(),
            premium_estimate: "140000".into(),
            bid: None,
            ask: None,
            quote_age_ms: None,
            inferred_dealer_change: None,
            cluster_premium: None,
        }
    }

    #[test]
    fn journal_keeps_distinct_conditions_once_per_execution() {
        let dir = tempdir().unwrap();
        let day = NaiveDate::from_ymd_opt(2026, 12, 15).unwrap();
        let journal = Journal::open(dir.path(), &cfg()).unwrap();
        let block = example(day, 9);
        let mut sweep = block.clone();
        sweep.condition = 95;
        sweep.kind = PrintKind::Sweep;
        let batch = [block, sweep];
        journal.append_alerts(day, &batch).unwrap();
        journal.append_alerts(day, &batch).unwrap();
        let rows = journal.alerts(day, None).unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(
            rows.iter().map(|r| r.condition).collect::<BTreeSet<_>>(),
            BTreeSet::from([18, 95])
        );
    }

    #[test]
    fn v2_rekeys_entire_batch_before_appending_replayed_alerts() {
        use sha2::{Digest, Sha256};
        let dir = tempdir().unwrap();
        let cfg = cfg();
        let day = NaiveDate::from_ymd_opt(2026, 12, 15).unwrap();
        let events: Vec<_> = (0..513).map(|n| example(day, n)).collect();
        {
            let journal = Journal::open(dir.path(), &cfg).unwrap();
            let tx = journal.0.unchecked_transaction().unwrap();
            for a in &events {
                let raw = format!("SYNTH:{}:80:P:12:{}", a.expiry, a.sequence);
                let id = format!("{:x}", Sha256::digest(raw));
                tx.execute(
                    "INSERT INTO alerts VALUES (?1,?2,?3,?4,?5)",
                    params![
                        day.to_string(),
                        a.ms,
                        id,
                        a.symbol,
                        serde_json::to_string(a).unwrap()
                    ],
                )
                .unwrap();
            }
            tx.pragma_update(None, "user_version", 2).unwrap();
            tx.commit().unwrap();
        }
        let journal = Journal::open(dir.path(), &cfg).unwrap();
        journal.append_alerts(day, &events).unwrap();
        let count: i64 = journal
            .0
            .query_row("SELECT count(*) FROM alerts", [], |r| r.get(0))
            .unwrap();
        assert_eq!(count, 513);
    }

    #[test]
    fn old_ledger_identity_is_migrated_once_and_never_used_as_a_cursor() {
        let dir = tempdir().unwrap();
        let cfg = cfg();
        let day = NaiveDate::from_ymd_opt(2026, 12, 15).unwrap();
        let source = Journal::open(dir.path(), &cfg).unwrap();
        let mut entry = example(day, 9);
        entry.kind = PrintKind::Cluster;
        entry.condition = 145;
        entry.taker = TakerSide::Sell;
        entry.inferred_dealer_change = Some("400".into());
        entry.cluster_premium = Some("300000".into());
        source
            .persist(
                day,
                "coverage",
                "recent",
                &RadarFlowCoverage {
                    first_ms: Some(entry.ms + 20),
                    last_ms: Some(entry.ms + 120),
                    connections: 1,
                    ..Default::default()
                },
            )
            .unwrap();
        source
            .0
            .execute(
                "INSERT INTO alerts VALUES (?1,?2,?3,?4,?5)",
                params![
                    day.to_string(),
                    entry.ms,
                    format!("SYNTH:{}:80:P:12:9", entry.expiry),
                    entry.symbol,
                    serde_json::to_string(&entry).unwrap()
                ],
            )
            .unwrap();
        source.0.pragma_update(None, "user_version", 0).unwrap();
        drop(source);
        let source = Journal::open(dir.path(), &cfg).unwrap();
        source.append_alerts(day, &[entry]).unwrap();
        assert_eq!(source.alerts(day, None).unwrap().len(), 1);
        let all = source.alerts(day, None).unwrap();
        assert_eq!(all[0].kind, PrintKind::Block);
        assert_eq!(all[0].taker, TakerSide::Unknown);
        assert_eq!(all[0].cluster_premium, None);
        assert_eq!(all[0].inferred_dealer_change, None);
        let coverage: RadarFlowCoverage = source.recent(day, "coverage").unwrap();
        assert_eq!(coverage.first_ms, Some(all[0].ms));
        assert_eq!(coverage.last_ms, Some(all[0].ms + 120));
        assert_eq!(coverage.connections, 1);
        let id: String = source
            .0
            .query_row("SELECT id FROM alerts", [], |r| r.get(0))
            .unwrap();
        assert_eq!(id.len(), 64);
        assert!(!id.contains(':'));
    }
    #[test]
    fn archive_pages_all_same_millisecond_with_later_arrivals_and_server_filters() {
        let dir = tempdir().unwrap();
        let day = NaiveDate::from_ymd_opt(2026, 12, 15).unwrap();
        let today = day + Days::new(1);
        let cfg = cfg();
        let source = Journal::open(dir.path(), &cfg).unwrap();
        let reader = Journal::reader(dir.path(), &cfg).unwrap();
        let policy = cfg.theta.as_ref().unwrap().access.clone();
        let mut q = RadarAlertQuery {
            session_date: day,
            symbol: Some("SYNTH".into()),
            expiry: None,
            before: None,
            kind: None,
            taker: Some(TakerSide::Unknown),
            min_premium: None,
        };
        let events: Vec<_> = (0..201).map(|n| example(day, n)).collect();
        source.append_alerts(day, &events).unwrap();
        source.append_alerts(day, &events[0..2]).unwrap();
        let mut distinct = BTreeSet::new();
        for expected in [100, 100, 1] {
            let page = q.read(&reader, today, policy.clone()).unwrap();
            assert_eq!(page.rows.len(), expected);
            assert_eq!(page.next_cursor.is_some(), expected == 100);
            for trade in page.rows {
                assert!(distinct.insert(trade.sequence));
            }
            q.before = page.next_cursor;
            // Newer events do not move earlier pages or repeat older prints.
            let mut newer = example(day, 240);
            newer.ms += 1;
            newer.premium_estimate = "140000.99999999999999999999".into();
            source.append_alerts(day, &[newer]).unwrap();
        }
        assert_eq!(distinct.len(), 201);
        q.min_premium = Some("140001".into());
        assert!(
            q.read(&reader, today, policy.clone())
                .unwrap()
                .rows
                .is_empty()
        );
        let mut sweep = example(day, 250);
        sweep.kind = PrintKind::Cluster;
        sweep.cluster_premium = Some("210000".into());
        source.append_alerts(day, &[sweep.clone()]).unwrap();
        q.kind = Some(PrintKind::Cluster);
        q.expiry = Some(sweep.expiry);
        let page = q.read(&reader, today, policy.clone()).unwrap();
        assert_eq!(page.rows.len(), 1);
        assert_eq!(page.rows[0].sequence, "250");
        q.expiry = Some(today);
        assert!(
            q.read(&reader, today, policy.clone())
                .unwrap()
                .rows
                .is_empty()
        );
        q.symbol = None;
        q.taker = Some(TakerSide::Buy);
        assert!(q.read(&reader, today, policy).unwrap().rows.is_empty());
        for value in ["-5", "1e2", "5.99", "9999999999999", ""] {
            q.min_premium = Some(value.into());
            assert!(q.bounds(today).is_none());
        }
        q.min_premium = None;
        q.before = Some(format!("20261216.123.{}", "0".repeat(64)));
        assert!(q.bounds(today).is_none());
        q.before = None;
        assert!(q.bounds(day + Days::new(14)).is_some());
        assert!(q.bounds(day + Days::new(15)).is_none());
        assert!(q.bounds(day - Days::new(1)).is_none());
    }
}
