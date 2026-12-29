//! Read the same immutable, hashed contract versions as the history writer.
//! Keep no SQLite read transaction across ticks. Missing terms affect amounts only.
use super::options::open_ledger;
use anyhow::{Context, Result, ensure};
use chrono::NaiveDate;
use rusqlite::Connection;
use rust_decimal::{Decimal, prelude::ToPrimitive};
use serde::Deserialize;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{
    collections::{HashMap, HashSet},
    path::Path,
    time::Duration,
};

#[derive(Deserialize)]
struct Spec {
    contract_id: String,
    underlying_id: String,
    source_id: String,
    source: String,
    asset: String,
    name: String,
    trading_class: String,
    expiration: NaiveDate,
    valid_from: i64,
    valid_until: i64,
    received_ns: i64,
    known_ns: i64,
    revision_ns: i64,
    last_trade_ns: i64,
    currency: String,
    unit: String,
    scale: String,
    multiplier: Option<String>,
    series: String,
    exercise: String,
    settlement: String,
    exercise_multiplier: Option<String>,
    deliverable_shares: Option<String>,
    deliverable_cash: Option<String>,
    evidence: String,
    ticks: Vec<Value>,
    missing: Vec<String>,
}

#[derive(Clone, Debug, PartialEq)]
pub(super) struct Terms {
    pub version: String,
    pub contract_id: String,
    pub underlying_id: String,
    pub multiplier: u32,
    pub last_trade_ns: i64,
}

impl Spec {
    fn proof(&self, name: &str, version: &str, at: i64) -> Option<Terms> {
        let n = self.multiplier.as_ref()?.parse::<Decimal>().ok()?;
        let (root, rest) = name.split_once(':')?;
        if self.source != "thetadata"
            || self.asset != "option"
            || self.source_id.is_empty()
            || self.name != name
            || self.trading_class != root
            || !rest.starts_with(&format!("{}:", self.expiration))
            || self.currency != "USD"
            || self.unit != "premium"
            || self.scale.parse::<Decimal>().ok()? != Decimal::ONE
            || self.contract_id.is_empty()
            || self.underlying_id.is_empty()
            || self.series.is_empty()
            || self.evidence.is_empty()
            || !matches!(self.exercise.as_str(), "american" | "european")
            || !matches!(self.settlement.as_str(), "cash" | "physical")
            || self.exercise_multiplier.as_ref()?.parse::<Decimal>().ok()? <= Decimal::ZERO
            || self
                .deliverable_shares
                .as_ref()?
                .parse::<Decimal>()
                .is_err()
            || self.deliverable_cash.as_ref()?.parse::<Decimal>().is_err()
            || self.ticks.is_empty()
            || !self.missing.is_empty()
            || at >= self.last_trade_ns
            || n.fract() != Decimal::ZERO
            || !(1..=1_000_000).contains(&n.to_u32()?)
        {
            return None;
        }
        Some(Terms {
            version: version.to_owned(),
            contract_id: self.contract_id.clone(),
            underlying_id: self.underlying_id.clone(),
            multiplier: n.to_u32()?,
            last_trade_ns: self.last_trade_ns,
        })
    }
}

pub(super) struct Reader {
    db: Connection,
    cache: HashMap<String, Vec<(String, Spec)>>,
    revision: i64,
}
impl Reader {
    pub(super) fn open(root: &Path) -> Option<Self> {
        let db = open_ledger(root, "contracts.sqlite").ok()?;
        db.execute_batch("ROLLBACK").ok()?;
        db.busy_timeout(Duration::ZERO).ok()?;
        let revision = db.query_row("PRAGMA data_version", [], |r| r.get(0)).ok()?;
        Some(Self {
            db,
            cache: HashMap::new(),
            revision,
        })
    }
    pub(super) fn refresh(&mut self) -> Result<()> {
        let revision = self
            .db
            .query_row("PRAGMA data_version", [], |r| r.get::<_, i64>(0))?;
        if revision != self.revision {
            self.cache.clear();
            self.revision = revision;
        }
        Ok(())
    }
    fn load(&mut self, name: &str) -> Result<()> {
        let mut stmt=self.db.prepare_cached("SELECT version,body,identity,effective,revision,available,until_ns FROM contract_specs
            WHERE asset='option' AND source='thetadata'
            AND identity IN (SELECT identity FROM contract_names JOIN contract_specs USING(version) WHERE name=?)
            ORDER BY effective DESC,revision DESC LIMIT 1025")?;
        let mut rows = stmt.query([name])?;
        let mut versions = vec![];
        while let Some(row) = rows.next()? {
            let digest: String = row.get(0)?;
            let body = row.get_ref(1)?.as_blob().context("contract bytes")?;
            ensure!(
                versions.len() < 1024
                    && body.len() <= 65536
                    && format!("{:x}", Sha256::digest(body)) == digest
            );
            let spec: Spec = serde_json::from_slice(body)?;
            ensure!(
                spec.contract_id == row.get::<_, String>(2)?
                    && spec.valid_from == row.get::<_, i64>(3)?
                    && spec.revision_ns == row.get::<_, i64>(4)?
                    && spec.received_ns.max(spec.known_ns).max(spec.revision_ns)
                        == row.get::<_, i64>(5)?
                    && spec.valid_until == row.get::<_, i64>(6)?
            );
            versions.push((digest, spec));
        }
        if self.cache.len() >= 8192 {
            self.cache.clear();
        }
        self.cache.insert(name.to_owned(), versions);
        Ok(())
    }
    pub(super) fn at(&mut self, name: &str, at: i64) -> Option<Terms> {
        if !self.cache.contains_key(name) {
            self.load(name).ok()?;
        }
        let mut seen = HashSet::new();
        let mut matches = self.cache.get(name)?.iter().filter(|(_, s)| {
            // Rank the latest visible revision before testing retirement and aliases.
            s.valid_from <= at
                && s.received_ns.max(s.known_ns).max(s.revision_ns) <= at
                && seen.insert(&s.contract_id)
                && s.name == name
                && s.valid_until > at
        });
        let (version, spec) = matches.next()?;
        if matches.next().is_some() {
            return None;
        }
        spec.proof(name, version, at)
    }
}
