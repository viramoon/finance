use anyhow::{Result, ensure};
use chrono::NaiveDate;
use finance_collector::{
    market_ingress::ProductPolicy,
    radar::{pool::RadarBudget, positive_price, valid_root},
};
use finance_ib::market::ScannerCode;
use serde::Deserialize;
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, Debug, Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// Set at the writer boundary. Never configurable via a private profile.
    /// An offline projection may still replay the old scanner and line journal.
    #[serde(skip)]
    pub(super) references_only: bool,
    #[serde(default)]
    pub budget: RadarBudget,
    #[serde(default)]
    pub core: BTreeSet<String>,
    #[serde(default)]
    pub locked: BTreeSet<String>,
    #[serde(default)]
    pub watch: BTreeSet<String>,
    /// Exceptional RTH close minutes in New York. Zero means a closure.
    #[serde(default)]
    pub sessions: BTreeMap<NaiveDate, u16>,
    pub local: Option<ProductPolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mini: Option<ProductPolicy>,
    pub theta: Option<Theta>,
    pub ib: Option<Broker>,
}
#[derive(Clone, Debug, Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct Theta {
    /// Separate opt-in for local, non-display quote diagnostics.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) quotes: Option<super::quote_stream::Plan>,
    #[serde(skip)]
    pub(super) quote_dir: Option<std::path::PathBuf>,
    pub access: ProductPolicy,
    /// An independent, opt-in long-lived record, including sub-threshold trades.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub capture_trades: bool,
    /// Permit local research and explicit HTTP reads without starting a full stream.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub history_only: bool,
    #[serde(default = "stream")]
    pub stream_port: u16,
    #[serde(default = "http")]
    pub http_port: u16,
    #[serde(default = "premium")]
    pub premium: String,
    #[serde(default)]
    pub multipliers: BTreeMap<String, u32>,
}
#[derive(Clone, Debug, Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct Broker {
    pub access: ProductPolicy,
    pub client_id: i32,
    pub scanner: Option<Scanner>,
    #[serde(default)]
    pub protect_positions: bool,
    #[serde(default)]
    pub venues: BTreeMap<String, String>,
    /// Maximum distinct symbols to request once each after close. Zero disables.
    #[serde(default)]
    pub backfill: usize,
    /// Full roster jobs share the foreground session and never reserve a line.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub full_market: Option<FullMarket>,
}
#[derive(Clone, Debug, Deserialize, serde::Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct FullMarket {
    pub interval_ms: i64,
    pub max_in_flight: usize,
    /// Independently authorized start dates. Never inferred from options roots.
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub references: BTreeMap<String, NaiveDate>,
}
impl Default for FullMarket {
    fn default() -> Self {
        Self {
            interval_ms: 1500,
            max_in_flight: 3,
            references: BTreeMap::new(),
        }
    }
}
#[derive(Clone, Debug, Deserialize, serde::Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct Scanner {
    pub codes: Vec<ScannerCode>,
    pub rows: u16,
}
impl Default for Scanner {
    fn default() -> Self {
        Self {
            codes: ScannerCode::DEFAULTS.to_vec(),
            rows: 50,
        }
    }
}

fn stream() -> u16 {
    25520
}
fn http() -> u16 {
    25503
}
fn premium() -> String {
    "100000".into()
}
fn permitted(access: &ProductPolicy, source: &str, product: &str) -> bool {
    access.source.as_str() == source
        && access.product.as_str() == product
        && access.display_live
        && access.record_local
        && access.derive_non_display
        && !access.backup_personal_drive
}
impl Config {
    pub fn policies(&self) -> Vec<ProductPolicy> {
        self.local
            .iter()
            .chain(self.theta.iter().map(|t| &t.access))
            .chain(self.ib.iter().map(|b| &b.access))
            .cloned()
            .collect()
    }
    pub(super) fn theta_stream(&self) -> Option<&Theta> {
        self.theta.as_ref().filter(|theta| !theta.history_only)
    }

    pub(super) fn for_owner(mut self) -> Self {
        // Standalone local archives have no IB owner or socket.
        self.references_only = self.ib.is_some();
        self
    }

    pub(super) fn live_reference(&self, symbol: &str, today: NaiveDate) -> bool {
        self.ib.is_some()
            && (self.core.contains(symbol) || self.locked.contains(symbol))
            && (super::is_reference_index(symbol)
                || finance_ib::market::future_spec(symbol)
                    .is_some_and(|(_, expiry)| today < expiry))
    }

    pub(super) fn positions_enabled(&self) -> bool {
        !self.references_only && self.ib.as_ref().is_some_and(|c| c.protect_positions)
    }
    pub(super) fn local_history_enabled(&self) -> bool {
        self.local.is_some() && (!self.references_only || self.ib.is_none())
    }

    pub fn scanner(&self) -> Option<&Scanner> {
        if self.references_only {
            return None;
        }
        self.ib.as_ref()?.scanner.as_ref()
    }
    pub fn capacity(&self) -> RadarBudget {
        let mut b = self.budget.clone();
        if self.references_only {
            b.core = b.lines.saturating_sub(b.reserve);
            b.locked = 0;
            b.premarket = 0;
            b.expiring = 0;
            b.flow = 0;
            b.scanner = None;
            b.hold_minutes = 0;
            b.replacement_margin = 0;
        } else if self.scanner().is_some() && b.scanner.is_none() {
            // Enabling discovery with the stock defaults keeps 95 usable
            // lines and gives up to 20 of those to scanner candidates.
            let seats = 20.min(b.lines.saturating_sub(b.reserve));
            let pre = 15.min(seats).min(b.premarket);
            b.premarket -= pre;
            b.flow = b.flow.saturating_sub(seats - pre);
            b.scanner = Some(seats);
        }
        b
    }
    pub fn validate(&self) -> Result<()> {
        self.budget.validate()?;
        if let Some(scan) = self.ib.as_ref().and_then(|b| b.scanner.as_ref()) {
            ensure!(
                (1..=50).contains(&scan.rows)
                    && (1..=10).contains(&scan.codes.len())
                    && scan.codes.iter().collect::<BTreeSet<_>>().len() == scan.codes.len(),
                "radar scanner requires 1 to 10 distinct boards with 1 to 50 rows"
            );
        } else {
            ensure!(
                self.budget.scanner.is_none(),
                "scanner quota requires IB scanner"
            );
        }
        ensure!(
            // MINI coverage has its own grant and ledger, independent of the
            // legacy radar journal and its broker/option access policies.
            self.mini.is_some() || !self.policies().is_empty(),
            "radar requires an authorized data source"
        );
        ensure!(
            self.core
                .iter()
                .chain(&self.locked)
                .chain(&self.watch)
                .all(|s| valid_root(s))
                && self
                    .sessions
                    .values()
                    .all(|m| *m == 0 || (571..=960).contains(m)),
            "invalid radar symbol or session override"
        );
        if let Some(local) = &self.local {
            ensure!(
                permitted(local, "local", "ohlcv"),
                "invalid private local OHLCV grant"
            );
        }
        if let Some(mini) = &self.mini {
            ensure!(
                permitted(mini, "databento", "equs.mini"),
                "invalid MINI display grant"
            );
        }
        if let Some(t) = &self.theta {
            ensure!(
                permitted(&t.access, "thetadata", "options")
                    && !(t.history_only && t.capture_trades)
                    && t.quotes
                        .as_ref()
                        .is_none_or(|plan| !t.history_only && plan.valid())
                    && t.http_port != 0
                    && t.stream_port != 0
                    && t.http_port != t.stream_port
                    && positive_price(&t.premium).is_some()
                    && t.multipliers
                        .iter()
                        .all(|(s, m)| valid_root(s) && (1..=100000).contains(m)),
                "invalid private Theta options grant or settings"
            );
        }
        if let Some(b) = &self.ib {
            let today = finance_ib::market::option_market_date(chrono::Utc::now())?;
            ensure!(
                self.budget.lines <= 100
                    && self
                        .core
                        .union(&self.locked)
                        .filter(|s| self.live_reference(s, today))
                        .count()
                        <= self.budget.available(),
                "static references exceed IB line budget"
            );
            ensure!(
                permitted(&b.access, "ibkr", "underlying")
                    && b.client_id > 0
                    && b.full_market
                        .as_ref()
                        .is_none_or(|f| (400..=60_000).contains(&f.interval_ms)
                            && (1..=3).contains(&f.max_in_flight)
                            && super::minute_sync::valid_references(b, f))
                    && b.backfill <= 20_000
                    && b.venues.iter().all(|(s, v)| valid_root(s)
                        && v.len() <= 16
                        && valid_root(v)
                        && v.bytes().all(|x| x.is_ascii_alphanumeric())),
                "invalid private IB underlying grant or settings"
            );
        }
        Ok(())
    }
}

/// Sampled by the supervisor. No observation means no discretionary I/O.
#[derive(Clone, Debug)]
pub(super) struct BackfillHealth(pub Option<std::path::PathBuf>);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Sample {
    schema: String,
    observed: i64,
    valid_until: i64,
    cpu_bps: u64,
    load_bps: u64,
    memory: u64,
    swap: u64,
    disk: u64,
    cache_disk: u64,
    io_ms: u64,
    clock_error: u64,
    ibkr_ready: bool,
    #[serde(rename = "theta_ready")]
    _theta_ready: bool,
    #[serde(default, deserialize_with = "present_flag")]
    databento_ready: Option<bool>,
    #[serde(default, deserialize_with = "present_flag")]
    realtime_ready: Option<bool>,
}

// v1 omits the new fields. An explicit null is not an omitted flag.
fn present_flag<'de, D: serde::Deserializer<'de>>(input: D) -> Result<Option<bool>, D::Error> {
    bool::deserialize(input).map(Some)
}

impl BackfillHealth {
    pub fn from_env() -> Self {
        Self(
            std::env::var_os("FINANCE_BACKFILL_HEALTH")
                .filter(|p| !p.is_empty())
                .map(Into::into),
        )
    }

    /// Run on the blocking lane. Bad, missing or expired observations only
    /// suspend background work. They must never suppress live subscriptions.
    pub fn available(&self, now: i64) -> bool {
        let Some(path) = self.0.as_ref() else {
            return false;
        };
        Self::read(path).is_ok_and(|s| {
            const GIB: u64 = 1 << 30;
            let valid = match s.schema.as_str() {
                "production-backfill.v1" => {
                    s.databento_ready.is_none() && s.realtime_ready.is_none()
                }
                "production-backfill.v2" => {
                    s.databento_ready.is_some() && s.realtime_ready == Some(true)
                }
                _ => false,
            };
            valid
                && s.observed > 0
                && s.observed <= now
                && now < s.valid_until
                && s.valid_until - s.observed <= 30
                && s.cpu_bps <= 7500
                && s.load_bps <= 8500
                && s.memory >= GIB
                && s.swap <= GIB / 2
                && s.disk >= 2 * GIB
                && s.cache_disk >= 2 * GIB
                && s.io_ms <= 50
                && s.clock_error <= 1
                && s.ibkr_ready
        })
    }

    pub async fn acquire(&self) -> Option<std::fs::File> {
        let signal = self.clone();
        tokio::task::spawn_blocking(move || signal.try_slot(chrono::Utc::now().timestamp()))
            .await
            .ok()?
    }

    /// Same nonblocking flock as Python. The signal itself is atomically
    /// replaced, so its inode cannot be used for interprocess exclusion.
    pub fn try_slot(&self, now: i64) -> Option<std::fs::File> {
        let root = std::path::Path::new("/");
        let run = self.0.as_ref()?.strip_prefix(root).ok()?.parent()?;
        let _parent = crate::read_store::private_directory(root, run, false).ok()??;
        let slot = crate::read_store::lock_directory(root, &run.join("history-slot")).ok()?;
        self.available(now).then_some(slot)
    }

    fn read(path: &std::path::Path) -> Result<Sample> {
        use std::{io::Read, os::unix::fs::MetadataExt, path::Path};
        let file = crate::read_store::open_file(Path::new("/"), path.strip_prefix("/")?)?
            .ok_or_else(|| anyhow::anyhow!("absent health signal"))?;
        let meta = file.metadata()?;
        ensure!(
            meta.uid() == rustix::process::geteuid().as_raw()
                && meta.mode() & 0o777 == 0o600
                && meta.nlink() == 1
                && meta.len() <= 4096,
            "invalid health signal"
        );
        let mut bytes = Vec::new();
        file.take(4097).read_to_end(&mut bytes)?;
        ensure!(bytes.len() <= 4096, "oversized health signal");
        Ok(serde_json::from_slice(&bytes)?)
    }
}
