//! Shared identity and exact OHLCV representation of the licensed MINI ledger.
use anyhow::{Context, Result, ensure};
use chrono::NaiveDate;
use finance_collector::{market_ingress::ProductPolicy, radar::bars::Bar};
use serde::Deserialize;
use sha2::{Digest, Sha256};

pub(super) fn start() -> NaiveDate {
    NaiveDate::from_ymd_opt(2023, 3, 28).unwrap()
}

pub(super) fn digest(fields: &[&str]) -> Result<String> {
    Ok(format!("{:x}", Sha256::digest(serde_json::to_vec(fields)?)))
}

// Same series identity as history_partitions.Series, shared with the overlay.
pub(super) fn feed(policy: &ProductPolicy) -> Result<String> {
    ensure!(policy.source.as_str() == "databento" && policy.product.as_str() == "equs.mini");
    digest(&[
        "xnys-history-v1",
        "databento",
        "equs.mini",
        "bars.1m",
        policy.license.as_str(),
        "v1",
        "raw_unadjusted",
    ])
}

pub(super) fn parse_bar(raw: &[u8]) -> Result<Bar> {
    // Reject numeric JSON before any conversion to floating point.
    #[derive(Deserialize)]
    struct Fields<'a> {
        open: &'a str,
        high: &'a str,
        low: &'a str,
        close: &'a str,
        volume: &'a str,
    }
    let fields: Fields = serde_json::from_slice(raw)?;
    let bar = Bar::parse(
        fields.open,
        fields.high,
        fields.low,
        fields.close,
        fields.volume,
    )
    .context("invalid MINI bar")?;
    ensure!(bar.volume.fract().is_zero());
    Ok(bar)
}
