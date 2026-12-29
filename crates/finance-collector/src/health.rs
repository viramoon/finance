use crate::source::{SourceStatus, Watermarks};
use axum::{Json, extract::State, http::StatusCode};
use chrono::{DateTime, TimeDelta, Utc};
use serde::Serialize;
use std::{
    fs::File,
    io::{BufWriter, Write},
    ops::Range,
    path::Path,
    sync::{Arc, RwLock},
};

/// An API heartbeat is current up to and including ten completed seconds.
pub const HEARTBEAT_EXPIRY_SECONDS: i64 = 11;

/// Use the whole duration for eligibility. Whole seconds are display-only.
pub fn is_fresh(stamp: DateTime<Utc>, now: DateTime<Utc>, limit_seconds: i64) -> bool {
    (TimeDelta::zero()..TimeDelta::seconds(limit_seconds)).contains(&(now - stamp))
}

#[derive(Clone)]
pub struct HealthState {
    pub instruments: Arc<[String]>,
    pub max_age_seconds: u32,
    pub live: Arc<RwLock<Progress>>,
    pub publish_now: Arc<tokio::sync::Notify>,
}
#[derive(Clone)]
pub struct Progress {
    pub source: SourceStatus,
    pub marks: Watermarks,
    pub phase: &'static str,
    pub writable: bool,
    pub buffered: usize,
    pub heartbeat: Heartbeat,
}

/// A ready response must be backed by a fresh, durably published snapshot of
/// the same subscription. A flush can happen while the file is being synced.
#[derive(Clone, Default)]
pub struct Heartbeat {
    session: u64,
    cutoff_ns: Option<i64>,
    ready: Option<Range<DateTime<Utc>>>,
}

impl Progress {
    pub fn subscribed(&mut self, source: SourceStatus, cutoff_ns: i64) {
        self.heartbeat.cutoff_ns = (source.mode == "ib-realtime").then_some(cutoff_ns);
        self.source = source;
    }

    pub fn recovering(&mut self) {
        self.phase = "recovering";
        self.heartbeat.session += 1;
        self.heartbeat.cutoff_ns = None;
        self.heartbeat.ready = None;
    }
}
#[derive(Serialize)]
pub struct Instrument {
    instrument: String,
    last_bar_at: Option<DateTime<Utc>>,
    age_seconds: Option<i64>,
    stale: bool,
}
#[derive(Serialize)]
pub struct Check {
    name: String,
    ok: bool,
}
#[derive(Serialize)]
pub struct Report {
    pub state: String,
    pub source: String,
    pub source_detail: String,
    pub updated_at: DateTime<Utc>,
    /// First instant after subscribing. Recovery can populate any earlier
    /// watermark. A live-only bar must begin at or after this boundary.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub subscription_ns: Option<String>,
    pub max_age_seconds: u32,
    pub instruments: Vec<Instrument>,
    pub checks: Vec<Check>,
    pub buffered: usize,
}
impl HealthState {
    pub fn go_live(&self) {
        self.live.write().expect("progress lock").phase = "live";
        self.publish_now.notify_one();
    }

    pub fn report(&self) -> Report {
        self.snapshot(Utc::now(), true).1
    }

    pub fn publish(&self, path: &Path) -> anyhow::Result<()> {
        let (session, report) = self.snapshot(Utc::now(), false);
        // No lock crosses the file and directory syncs.
        let result = atomic_json(path, &report);
        self.acknowledge(session, result.as_ref().ok().map(|_| &report));
        result
    }

    fn acknowledge(&self, session: u64, report: Option<&Report>) {
        let mut p = self.live.write().expect("progress lock");
        if session == p.heartbeat.session {
            p.heartbeat.ready = report.and_then(Report::ready_window);
        }
    }

    fn snapshot(&self, now: DateTime<Utc>, require_publication: bool) -> (u64, Report) {
        let p = self.live.read().expect("progress lock");
        let instruments: Vec<_> = self
            .instruments
            .iter()
            .map(|instrument| {
                let last = p
                    .marks
                    .get(instrument)
                    .map(|ns| DateTime::<Utc>::from_timestamp_nanos(*ns));
                let age = last.map(|t| (now - t).num_seconds());
                Instrument {
                    instrument: instrument.clone(),
                    last_bar_at: last,
                    age_seconds: age,
                    stale: last.is_none_or(|t| !is_fresh(t, now, i64::from(self.max_age_seconds))),
                }
            })
            .collect();
        let mut checks = vec![
            Check {
                name: "source_connected".into(),
                ok: p.source.connected,
            },
            Check {
                name: "backfill_complete".into(),
                ok: p.phase == "live",
            },
            Check {
                name: "catalog_writable".into(),
                ok: p.writable,
            },
        ];
        checks.extend(instruments.iter().map(|i| Check {
            name: format!("fresh:{}", i.instrument),
            ok: !i.stale,
        }));
        if require_publication {
            checks.push(Check {
                name: "heartbeat_published".into(),
                ok: p
                    .heartbeat
                    .ready
                    .as_ref()
                    .is_some_and(|window| window.contains(&now)),
            });
        }
        let state = if p.phase != "live" {
            p.phase
        } else if checks.iter().all(|c| c.ok) {
            "ready"
        } else {
            "degraded"
        };
        (
            p.heartbeat.session,
            Report {
                state: state.to_string(),
                source: p.source.mode.clone(),
                source_detail: p.source.detail.clone(),
                updated_at: now,
                subscription_ns: p.heartbeat.cutoff_ns.map(|v| v.to_string()),
                max_age_seconds: self.max_age_seconds,
                instruments,
                checks,
                buffered: p.buffered,
            },
        )
    }
}

impl Report {
    fn ready_window(&self) -> Option<Range<DateTime<Utc>>> {
        if self.state != "ready" {
            return None;
        }
        // Finance API expires a heartbeat after 10 completed seconds and
        // recomputes each bar's age. Newer in-memory marks must not extend it.
        let last = self
            .instruments
            .iter()
            .map(|row| row.last_bar_at)
            .min()
            .flatten()?;
        let bars_expire = last + TimeDelta::seconds(self.max_age_seconds.into());
        let expires =
            bars_expire.min(self.updated_at + TimeDelta::seconds(HEARTBEAT_EXPIRY_SECONDS));
        Some(self.updated_at..expires)
    }
}

pub fn atomic_json(path: &Path, value: &impl Serialize) -> anyhow::Result<()> {
    let dir = path.parent().expect("output has parent");
    let mut file = tempfile::NamedTempFile::new_in(dir)?;
    {
        let mut writer = BufWriter::new(file.as_file_mut());
        serde_json::to_writer(&mut writer, value)?;
        writer.flush()?;
    }
    file.as_file().sync_all()?;
    file.persist(path)?;
    File::open(dir)?.sync_all()?;
    Ok(())
}
pub async fn ready(State(health): State<HealthState>) -> (StatusCode, Json<Report>) {
    let report = health.report();
    (
        if report.state == "ready" {
            StatusCode::OK
        } else {
            StatusCode::SERVICE_UNAVAILABLE
        },
        Json(report),
    )
}
pub async fn status(State(health): State<HealthState>) -> Json<Report> {
    Json(health.report())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn healthy(at: DateTime<Utc>, max_age_seconds: u32) -> HealthState {
        HealthState {
            instruments: vec!["TEST.VENUE".into()].into(),
            max_age_seconds,
            live: Arc::new(RwLock::new(Progress {
                source: SourceStatus {
                    connected: true,
                    mode: "replay".into(),
                    detail: "synthetic".into(),
                },
                phase: "live",
                writable: true,
                marks: Watermarks::from([("TEST.VENUE".into(), at.timestamp_nanos_opt().unwrap())]),
                buffered: 0,
                heartbeat: Heartbeat::default(),
            })),
            publish_now: Default::default(),
        }
    }

    #[tokio::test]
    async fn readiness_requires_successful_publication_and_rejects_failed_replacement() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("status.json");
        let health = healthy(Utc::now(), 60);
        assert_eq!(
            ready(State(health.clone())).await.0,
            StatusCode::SERVICE_UNAVAILABLE
        );
        health.publish(&path).unwrap();
        let disk: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        assert_eq!(disk["state"], "ready");
        assert_eq!(ready(State(health.clone())).await.0, StatusCode::OK);
        assert!(health.publish(&path.join("missing")).is_err());
        assert_eq!(
            ready(State(health)).await.0,
            StatusCode::SERVICE_UNAVAILABLE
        );
    }

    #[test]
    fn only_current_realtime_subscription_carries_a_recovery_boundary() {
        let now = Utc::now();
        let health = healthy(now, 120);
        assert!(health.report().subscription_ns.is_none());
        let start = now.timestamp_nanos_opt().unwrap();
        let mut status = health.live.read().unwrap().source.clone();
        status.mode = "ib-realtime".into();
        health
            .live
            .write()
            .unwrap()
            .subscribed(status.clone(), start);
        assert_eq!(health.report().subscription_ns, Some(start.to_string()));
        health.live.write().unwrap().recovering();
        assert!(health.report().subscription_ns.is_none());
        status.mode = "ib-delayed".into();
        health.live.write().unwrap().subscribed(status, start + 1);
        assert!(health.report().subscription_ns.is_none());
    }

    #[test]
    fn previous_session_cannot_acknowledge_a_new_subscription() {
        let now = Utc::now();
        let health = healthy(now, 120);
        let (session, report) = health.snapshot(now, false);
        health.acknowledge(session, Some(&report));
        assert_eq!(health.snapshot(now, true).1.state, "ready");
        health.live.write().unwrap().recovering();
        health.go_live();
        health.acknowledge(session, Some(&report));
        assert_eq!(health.snapshot(now, true).1.state, "degraded");
        let (session, report) = health.snapshot(now, false);
        health.acknowledge(session, Some(&report));
        assert_eq!(health.snapshot(now, true).1.state, "ready");
    }

    #[test]
    fn in_memory_updates_do_not_renew_old_disk_marks() {
        let now = Utc::now();
        let health = healthy(now - TimeDelta::seconds(2), 3);
        let (session, report) = health.snapshot(now, false);
        health.acknowledge(session, Some(&report));
        health
            .live
            .write()
            .unwrap()
            .marks
            .insert("TEST.VENUE".into(), now.timestamp_nanos_opt().unwrap());
        let at = now + TimeDelta::seconds(1);
        assert_eq!(health.snapshot(at, false).1.state, "ready");
        assert_eq!(health.snapshot(at, true).1.state, "degraded");
        health.acknowledge(session, Some(&health.snapshot(at, false).1));
        assert_eq!(health.snapshot(at, true).1.state, "ready");
    }

    #[test]
    fn future_closes_never_count_as_fresh() {
        let now = DateTime::from_timestamp(1_750_000_000, 0).unwrap();
        for ns in [1, 1_000_000, 999_000_000, 1_000_000_000] {
            let health = healthy(now + TimeDelta::nanoseconds(ns), 120);
            let (_, report) = health.snapshot(now, false);
            assert_eq!(report.state, "degraded");
            assert!(report.instruments[0].stale);
        }
    }

    #[test]
    fn ready_window_respects_api_heartbeat_expiry_and_clock_rollback() {
        let now = Utc::now();
        let health = healthy(now, 120);
        let (session, report) = health.snapshot(now, false);
        health.acknowledge(session, Some(&report));
        for (milliseconds, expected) in [
            (-1, "degraded"),
            (0, "ready"),
            (10_999, "ready"),
            (11_000, "degraded"),
        ] {
            assert_eq!(
                health
                    .snapshot(now + TimeDelta::milliseconds(milliseconds), true)
                    .1
                    .state,
                expected
            );
        }
    }
}
