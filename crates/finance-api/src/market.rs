//! Reads the collector's last published heartbeat without contacting a market data source.
use crate::AppState;
use axum::{Json, extract::State};
use chrono::{DateTime, Utc};
use finance_collector::health::{HEARTBEAT_EXPIRY_SECONDS, is_fresh};
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct InstrumentStatus {
    pub instrument: String,
    pub last_bar_at: Option<DateTime<Utc>>,
    pub age_seconds: Option<i64>,
    pub stale: bool,
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct MarketStatus {
    /// ready, starting, recovering, degraded, stopped, expired, missing, unreadable or invalid
    pub state: String,
    pub source: Option<String>,
    pub updated_at: Option<DateTime<Utc>>,
    pub max_age_seconds: Option<u32>,
    pub instruments: Vec<InstrumentStatus>,
}

impl MarketStatus {
    fn unavailable(state: &str) -> Self {
        Self {
            state: state.into(),
            source: None,
            updated_at: None,
            max_age_seconds: None,
            instruments: vec![],
        }
    }
    fn refresh(&mut self, now: DateTime<Utc>) {
        if self
            .updated_at
            .is_none_or(|t| !is_fresh(t, now, HEARTBEAT_EXPIRY_SECONDS))
        {
            self.state = "expired".into();
        }
        for item in &mut self.instruments {
            item.age_seconds = item.last_bar_at.map(|t| (now - t).num_seconds());
            item.stale = item
                .last_bar_at
                .zip(self.max_age_seconds)
                .is_none_or(|(t, limit)| !is_fresh(t, now, i64::from(limit)));
            if item.stale && self.state == "ready" {
                self.state = "degraded".into();
            }
        }
    }
}
#[utoipa::path(get,path="/api/v1/market/status",responses((status = 200, description="Latest market state including unavailable / expired heartbeat",body=MarketStatus)))]
pub async fn status(State(app): State<AppState>) -> Json<MarketStatus> {
    let path = app.data_root.join("finance-state/collector/status.json");
    let mut output = match tokio::fs::read(path).await {
        Ok(bytes) => match serde_json::from_slice::<MarketStatus>(&bytes) {
            Ok(report) => report,
            Err(_) => return Json(MarketStatus::unavailable("invalid")),
        },
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            return Json(MarketStatus::unavailable("missing"));
        }
        Err(_) => return Json(MarketStatus::unavailable("unreadable")),
    };
    output.refresh(Utc::now());
    Json(output)
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeDelta;

    #[test]
    fn heartbeat_and_bar_clocks_are_checked_before_rounding() {
        let now = DateTime::from_timestamp(1_750_000_000, 0).unwrap();
        let read = |heartbeat, bar| {
            let mut report = MarketStatus::unavailable("ready");
            report.updated_at = Some(heartbeat);
            report.max_age_seconds = Some(120);
            report.instruments.push(InstrumentStatus {
                instrument: "TEST.VENUE".into(),
                last_bar_at: Some(bar),
                age_seconds: None,
                stale: false,
            });
            report.refresh(now);
            report
        };
        for ns in [1, 1_000_000, 999_000_000, 1_000_000_000] {
            let future = now + TimeDelta::nanoseconds(ns);
            assert_eq!(read(future, now).state, "expired");
            let report = read(now, future);
            assert_eq!(report.state, "degraded");
            assert!(report.instruments[0].stale);
        }
        for ms in [0, 10_999, 11_000] {
            let report = read(now - TimeDelta::milliseconds(ms), now);
            assert_eq!(report.state, if ms < 11_000 { "ready" } else { "expired" });
            assert!(!report.instruments[0].stale);
        }
    }
}
