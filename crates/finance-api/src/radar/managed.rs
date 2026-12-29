//! A short-lived, holder-only outbox. A missing managed plan never falls back
//! to the previous static scope. No account identifiers are written here.
use super::Config;
use anyhow::{Context, Result, ensure};
use chrono::{NaiveDate, Utc};
use finance_ib::market::{Binding, PaperMarket, discovery};
use rusqlite::{Connection, OpenFlags, params};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::PathBuf,
    sync::Arc,
    time::Duration,
};
use tokio::{sync::watch, task::JoinSet, time::Instant};

const POLICY: &[u8] = include_bytes!("../../../../python/fertile_finance/core/market_policy.json");
const NS: i64 = 1_000_000_000;

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub(super) struct Page {
    #[serde(flatten)]
    pub binding: Binding,
    pub since: NaiveDate,
    pub until: NaiveDate,
    pub expired: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
pub(super) struct Plan {
    schema: String,
    policy: String,
    asof: i64,
    pub expires: i64,
    pub roots: Vec<String>,
    pub lines: Vec<Binding>,
    pub history: Vec<Page>,
    pub history_slots: usize,
    pub ceiling: usize,
    resident: usize,
}

impl Plan {
    pub(super) fn decode(data: &[u8], digest: &str, at: i64, max: usize) -> Result<Self> {
        ensure!(
            data.len() <= 1_048_576 && format!("{:x}", Sha256::digest(data)) == digest,
            "plan digest"
        );
        let mut plan: Self = serde_json::from_slice(data)?;
        ensure!(
            plan.schema == "reference-owner.v1"
                && plan.policy == format!("{:x}", Sha256::digest(POLICY))
                && plan.asof > 0
                && plan.asof <= at
                && at < plan.expires
                && plan.expires - plan.asof <= 300 * NS,
            "stale plan"
        );
        ensure!(
            plan.resident <= max.min(95)
                && plan.ceiling <= plan.resident + 1
                && plan.lines.len() <= plan.ceiling
                && plan.history.len() <= 100
                && plan.history_slots <= 3
                && plan.roots.len() <= 128
                && plan.roots.iter().all(|root| discovery(root)),
            "invalid reference scope"
        );
        let mut ids = BTreeSet::new();
        let mut names = BTreeSet::new();
        plan.lines.retain(|b| b.ends_ns > at);
        for b in &plan.lines {
            ensure!(
                b.valid(at) && ids.insert(b.con_id) && names.insert(&b.name),
                "conflicting reference"
            );
        }
        let mut seen = BTreeSet::new();
        plan.history.retain(|p| p.binding.ends_ns > at);
        for h in &plan.history {
            ensure!(
                h.binding.valid(at)
                    && h.since <= h.until
                    && seen.insert(&h.binding.name)
                    && h.since >= NaiveDate::from_ymd_opt(2007, 1, 3).unwrap(),
                "invalid history page"
            );
        }
        Ok(plan)
    }
    pub fn live(&self, s: &str) -> Option<&Binding> {
        self.lines.iter().find(|b| b.name == s)
    }
    pub fn page(&self, s: &str, d: NaiveDate) -> Option<&Page> {
        self.history
            .iter()
            .find(|p| p.binding.name == s && (p.since..=p.until).contains(&d))
    }
}

pub(super) fn path() -> Option<PathBuf> {
    std::env::var_os("FINANCE_REFERENCE_DB").map(PathBuf::from)
}
fn open(write: bool) -> Result<Connection> {
    let p = path().context("unmanaged")?;
    ensure!(
        p.is_absolute() && !p.is_symlink() && p.is_file(),
        "invalid outbox"
    );
    let db = Connection::open_with_flags(
        &p,
        if write {
            OpenFlags::SQLITE_OPEN_READ_WRITE
        } else {
            OpenFlags::SQLITE_OPEN_READ_ONLY
        },
    )?;
    db.busy_timeout(Duration::from_millis(250))?;
    Ok(db)
}
fn read(cfg: &Config, at: i64) -> Result<Plan> {
    ensure!(
        cfg.references_only && cfg.ib.is_some(),
        "read-only owner required"
    );
    let (hash,raw):(String,Vec<u8>)=open(false)?.query_row(
        "SELECT generation,body FROM market_head JOIN market_outbox USING(generation) WHERE length(body)<=1048576",[],
        |r|Ok((r.get(0)?,r.get(1)?)))?;
    Plan::decode(&raw, &hash, at, cfg.budget.available())
}
pub(super) fn current(cfg: &Config, at: i64) -> Option<Plan> {
    path()?;
    Some(read(cfg, at).unwrap_or_default())
}

pub(super) fn now() -> i64 {
    Utc::now().timestamp_nanos_opt().unwrap_or(i64::MAX)
}

#[derive(Clone, Copy)]
pub(super) struct Proof(pub &'static str, pub i64);
pub(super) fn update(signal: &watch::Sender<Proof>, state: &'static str, at: i64) {
    signal.send_replace(Proof(state, at));
}
pub(super) fn observed(binding: &Binding, status: Proof, session: &str) -> Value {
    json!({"identity":binding.identity,"version":binding.version,"con_id":binding.con_id.to_string(),
           "state":status.0,"at":status.1,"session":session})
}

/// Bounded discovery, one query at a time. Discovery cannot create a subscription.
pub(super) struct Poller {
    pub session: String,
    next: Instant,
    due: BTreeMap<String, Instant>,
    discovery: JoinSet<()>,
    writes: JoinSet<()>,
}

impl Poller {
    pub fn new() -> Self {
        Self {
            session: format!("{}-{}", std::process::id(), now()),
            next: Instant::now(),
            due: Default::default(),
            discovery: JoinSet::new(),
            writes: JoinSet::new(),
        }
    }

    pub fn tick(
        &mut self,
        peer: Arc<PaperMarket>,
        plan: &Plan,
        rows: impl FnOnce(&str) -> Vec<Value>,
    ) {
        let time = Instant::now();
        if time < self.next || plan.expires <= now() {
            return;
        }
        self.next = time + Duration::from_secs(2);
        while self.writes.try_join_next().is_some() {}
        while self.discovery.try_join_next().is_some() {}
        if self.writes.is_empty() {
            let session = self.session.clone();
            let body = rows(&session);
            self.writes.spawn_blocking(move || {
                if let Ok(db) = open(true) {
                    let _ = db.execute(
                        "INSERT OR REPLACE INTO ib_line_snapshot(id,observed_ns,session,body)
                        VALUES(1,?1,?2,?3)",
                        params![now(), session, Value::Array(body).to_string()],
                    );
                }
            });
        }
        self.due.retain(|r, _| plan.roots.contains(r));
        if self.discovery.is_empty()
            && let Some(root) = plan
                .roots
                .iter()
                .find(|r| self.due.get(*r).is_none_or(|t| *t <= time))
                .cloned()
        {
            self.due
                .insert(root.clone(), time + Duration::from_secs(300));
            self.discovery.spawn(async move {
                if let Ok(items) = peer.reference_details(&root).await
                    && let Ok(body) = serde_json::to_vec(&items)
                    && body.len() <= 2_097_152
                {
                    let _ = tokio::task::spawn_blocking(move || {
                        if let Ok(db) = open(true) {
                            let _ = db.execute(
                                "INSERT OR REPLACE INTO ib_details(root,observed_ns,body)
                                VALUES(?1,?2,?3)",
                                params![root, now(), body],
                            );
                        }
                    })
                    .await;
                }
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn outbox_hash_window_and_budget_are_all_required() {
        let mut data = json!({"policy":format!("{:x}",Sha256::digest(POLICY)),"schema":"reference-owner.v1",
          "roots":["ES","6E"],"asof":1,"expires":20,"lines":[],"history":[],"ceiling":96,"resident":95,"history_slots":1});
        let parse = |v: &Value, at, max| {
            let bytes = serde_json::to_vec(v).unwrap();
            Plan::decode(&bytes, &format!("{:x}", Sha256::digest(&bytes)), at, max)
        };
        assert!(parse(&data, 19, 95).is_ok());
        assert!(parse(&data, 20, 95).is_err());
        assert!(parse(&data, 19, 94).is_err());
        assert!(Plan::decode(&serde_json::to_vec(&data).unwrap(), "", 19, 95).is_err());
        data["roots"] = json!(["TICK-NYSE"]);
        assert!(parse(&data, 19, 95).is_err());
    }

    #[test]
    fn real_controller_outbox_revalidates_grants_identity_and_time() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("contracts.sqlite");
        let script = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../tests/test_reference_owner.py");
        assert!(
            std::process::Command::new("python3")
                .args(["-I", "-B", "-S"])
                .arg(script)
                .arg(&path)
                .status()
                .unwrap()
                .success()
        );
        let db = Connection::open_with_flags(&path, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
        let (key, body, at): (String, Vec<u8>, i64) = db
            .query_row(
                "SELECT generation,body,asof FROM market_head JOIN market_outbox USING(generation)",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .unwrap();
        let plan = Plan::decode(&body, &key, at, 95).unwrap();
        let leg = plan.live("ES-20270319").unwrap();
        assert_eq!(leg.con_id, 42);
        assert_eq!(leg.local, "ESH7");
        let day = NaiveDate::from_ymd_opt(2026, 12, 28).unwrap();
        assert_eq!(
            plan.page(&leg.name, day).unwrap().binding.version,
            leg.version
        );
        assert!(plan.page(&leg.name, day.pred_opt().unwrap()).is_none());
        assert!(Plan::decode(&body, &key, plan.expires, 95).is_err());
        let mut bad: Value = serde_json::from_slice(&body).unwrap();
        bad["lines"][0]["con_id"] = json!(7);
        let raw = serde_json::to_vec(&bad).unwrap();
        assert!(Plan::decode(&raw, &format!("{:x}", Sha256::digest(&raw)), at, 95).is_err());
    }
}
