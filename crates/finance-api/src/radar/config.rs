use anyhow::{Result, ensure};
use chrono::NaiveDate;
use finance_collector::{
    market_ingress::ProductPolicy,
    radar::{pool::RadarBudget, positive_price, valid_root},
};
use serde::Deserialize;
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    #[serde(default)]
    pub budget: RadarBudget,
    #[serde(default = "core")]
    pub core: BTreeSet<String>,
    #[serde(default)]
    pub locked: BTreeSet<String>,
    #[serde(default)]
    pub watch: BTreeSet<String>,
    /// Exceptional RTH close minutes in New York. Zero means a closure.
    #[serde(default)]
    pub sessions: BTreeMap<NaiveDate, u16>,
    pub local: Option<ProductPolicy>,
    pub theta: Option<Theta>,
    pub ib: Option<Broker>,
}
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Theta {
    pub access: ProductPolicy,
    #[serde(default = "stream")]
    pub stream_port: u16,
    #[serde(default = "http")]
    pub http_port: u16,
    #[serde(default = "premium")]
    pub premium: String,
    #[serde(default)]
    pub multipliers: BTreeMap<String, u32>,
}
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Broker {
    pub access: ProductPolicy,
    pub client_id: i32,
    #[serde(default)]
    pub protect_positions: bool,
    #[serde(default)]
    pub venues: BTreeMap<String, String>,
    /// Maximum distinct symbols to request once each after close. Zero disables.
    #[serde(default)]
    pub backfill: usize,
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
fn core() -> BTreeSet<String> {
    "SPY QQQ IWM DIA SPX NDX RUT VIX VVIX TLT HYG GLD USO XLF XLK NVDA AAPL MSFT AMZN TSLA"
        .split_whitespace()
        .map(str::to_string)
        .collect()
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
    pub fn validate(&self) -> Result<()> {
        self.budget.validate()?;
        ensure!(
            !self.policies().is_empty(),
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
        if let Some(t) = &self.theta {
            ensure!(
                permitted(&t.access, "thetadata", "options")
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
            ensure!(
                permitted(&b.access, "ibkr", "underlying")
                    && b.client_id > 0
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
