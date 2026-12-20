//! The execution side can read one eligible index minute. Never infer
//! eligibility from the historical catalogue or an HTTP quote alone.
use super::{Config, is_reference_index, session::Clock, store::Journal};
use anyhow::{Context, Result, ensure};
use chrono::DateTime;
use finance_collector::radar::bars::Bar;
use rusqlite::{OptionalExtension, params};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    fs::{File, TryLockError},
    path::{Path, PathBuf},
};

fn lease_path(cfg: &Config) -> Result<PathBuf> {
    Ok(Path::new("market-radar").join(format!(".paper-{}", fingerprint(cfg)?)))
}

// Only the live state worker holds this configuration-specific lease. A
// process exit releases it even on a crash. Old receipts are removed before
// acquiring it on startup, under the existing parent writer lock.
pub(super) fn activate(journal: &Journal, cfg: &Config) -> Result<Option<File>> {
    if cfg.ib.is_none()
        || !cfg
            .core
            .iter()
            .chain(&cfg.locked)
            .any(|s| is_reference_index(s))
    {
        return Ok(None);
    }
    invalidate(journal, None)?;
    Ok(Some(crate::read_store::lock_directory(
        &journal.1,
        &lease_path(cfg)?,
    )?))
}

pub(super) fn invalidate(journal: &Journal, symbol: Option<&str>) -> Result<()> {
    if symbol.is_none_or(is_reference_index) {
        journal.0.execute(
            "DELETE FROM entries WHERE kind='paper_index' AND (?1 IS NULL OR key=?1)",
            [symbol],
        )?;
    }
    Ok(())
}

fn require_owner(root: &Path, cfg: &Config) -> Result<()> {
    crate::read_store::private_directory(root, Path::new("market-radar"), false)?
        .context("missing radar")?;
    let fd = crate::read_store::private_directory(root, &lease_path(cfg)?, false)?
        .context("no index owner")?;
    ensure!(
        matches!(fd.try_lock_shared(), Err(TryLockError::WouldBlock)),
        "inactive index owner"
    );
    Ok(())
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Observation {
    end_ns: i64,
    seen_ns: i64,
    config: String,
    bar: Bar,
}

fn fingerprint(config: &Config) -> Result<String> {
    Ok(format!("{:x}", Sha256::digest(serde_json::to_vec(config)?)))
}

pub(super) fn record(
    journal: &Journal,
    cfg: &Config,
    now: Clock,
    symbol: &str,
    m: u16,
    bar: &Bar,
) -> Result<()> {
    let end_ms = now.utc.timestamp_millis() - i64::from(now.ms) + i64::from(m) * 60_000;
    journal.persist(
        now.day,
        "paper_index",
        symbol,
        &Observation {
            end_ns: end_ms.checked_mul(1_000_000).context("index time")?,
            seen_ns: now.utc.timestamp_nanos_opt().context("index clock")?,
            config: fingerprint(cfg)?,
            bar: *bar,
        },
    )
}

/// Private CLI transport. The caller separately checks the grant, publication
/// clock and event sequence before joining this minute.
pub fn paper_index(
    root: &Path,
    bytes: &[u8],
    symbol: &str,
    end_ns: i64,
) -> Result<Option<serde_json::Value>> {
    ensure!(
        bytes.len() <= 65536
            && is_reference_index(symbol)
            && end_ns > 0
            && end_ns % 60_000_000_000 == 0,
        "invalid index input"
    );
    let cfg: Config = serde_yaml::from_slice(bytes)?;
    cfg.validate()?;
    let license = cfg
        .ib
        .as_ref()
        .context("missing grant")?
        .access
        .license
        .as_str();
    ensure!(
        cfg.core.contains(symbol) || cfg.locked.contains(symbol),
        "index must be reserved"
    );
    require_owner(root, &cfg)?;
    let clock = Clock::at(DateTime::from_timestamp_nanos(end_ns), &cfg);
    let journal = Journal::reader(root, &cfg)?;
    // Read the receipt and the bar in one SQLite snapshot. A later correction
    // to this minute must not silently change a previously observed input.
    let row = journal
        .0
        .query_row(
            "SELECT e.value,m.value FROM entries e LEFT JOIN minutes m
        ON e.session=m.session AND e.key=m.symbol AND m.end_minute=?3
        WHERE e.kind='paper_index' AND e.session=?1 AND e.key=?2",
            params![clock.day.to_string(), symbol, clock.minute()],
            |row| Ok((row.get::<_, String>(0)?, row.get::<_, Option<String>>(1)?)),
        )
        .optional()?;
    let Some((raw, value)) = row else {
        return Ok(None);
    };
    let observation: Observation = serde_json::from_str(&raw)?;
    if observation.end_ns < end_ns {
        return Ok(None);
    }
    let bar = observation.bar;
    ensure!(
        observation.end_ns == end_ns
            && observation
                .seen_ns
                .checked_sub(end_ns)
                .is_some_and(|ms| (0..=90_000_000_000).contains(&ms))
            && observation.config == fingerprint(&cfg)?
            && bar.valid()
            && serde_json::from_str::<Bar>(&value.context("missing bar")?)? == bar,
        "stale or revised index"
    );
    require_owner(root, &cfg)?;
    Ok(Some(serde_json::json!({
        "instrument_id":format!("{symbol}.INDEX"),
        "end_ns":end_ns.to_string(), "seen_ns":observation.seen_ns.to_string(),
        "license":license, "config_sha256":observation.config,
        "open":bar.open.to_string(), "high":bar.high.to_string(),
        "low":bar.low.to_string(), "close":bar.close.to_string(), "volume":"0",
    })))
}
