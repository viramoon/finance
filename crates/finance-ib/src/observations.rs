//! Closed, best-effort request evidence. No instrument, error text or account
//! crosses the queue. A slow disk or full queue never blocks the feed.
use crate::market::MarketError;
use chrono::Utc;
use rustix::fs::{Mode, OFlags, open, openat};
use serde::Serialize;
use std::{
    fs::File,
    io::{self, Write},
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    sync::{
        OnceLock,
        atomic::{AtomicI64, Ordering},
        mpsc::{SyncSender, sync_channel},
    },
    time::Instant,
};

#[derive(Clone, Copy, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Source {
    IbkrGateway,
    IbkrHistory,
    IbkrSubscription,
    Thetadata,
}

#[derive(Clone, Copy, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Outcome {
    Success,
    Timeout,
    Network,
    RateLimit,
    Permission,
    Rejected,
    NotFound,
    Format,
    Service,
    Local,
    Disconnect,
    Persist,
}

impl From<&crate::Error> for Outcome {
    fn from(error: &crate::Error) -> Self {
        match error {
            crate::Error::Timeout(_) => Self::Timeout,
            crate::Error::UnsafeAccount | crate::Error::WritableApi => Self::Permission,
            crate::Error::Disconnected(_) => Self::Network,
            crate::Error::Gateway(_) => Self::Service,
            crate::Error::Config(_) | crate::Error::Recovery(_) => Self::Local,
        }
    }
}

impl From<&MarketError> for Outcome {
    fn from(error: &MarketError) -> Self {
        match error {
            MarketError::UnsafeAccount | MarketError::WritableApi | MarketError::NotEntitled => {
                Self::Permission
            }
            MarketError::Pacing => Self::RateLimit,
            MarketError::Timeout => Self::Timeout,
            MarketError::Disconnected | MarketError::Transport | MarketError::HandshakeFailed => {
                Self::Network
            }
            MarketError::IncompleteResponse => Self::Format,
            MarketError::UnconfirmedContract | MarketError::ExpiredContract => Self::NotFound,
            MarketError::InvalidConfiguration => Self::Local,
            MarketError::InvalidRequest => Self::Rejected,
        }
    }
}

#[derive(Serialize, Default)]
pub struct Facts {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retry: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub download_bytes: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub new_rows: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub duplicate_downloads: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub duplicate_writes: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reused_rows: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub revisions: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub conflicts: Option<usize>,
}

#[derive(Serialize)]
struct Record {
    source: Source,
    outcome: Outcome,
    at_ms: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    latency_ms: Option<u64>,
    #[serde(flatten)]
    facts: Facts,
}

const HOUR: i64 = 3_600_000;
const LIMIT: u64 = 8 * 1024 * 1024;

fn append(root: &Path, event: &Record) -> io::Result<()> {
    if !root.is_absolute() || root.canonicalize()? != root {
        return Err(io::ErrorKind::PermissionDenied.into());
    }
    let safe = OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC;
    let dir = File::from(open(root, OFlags::DIRECTORY | safe, Mode::empty())?);
    let meta = dir.metadata()?;
    let uid = rustix::process::geteuid().as_raw();
    if meta.uid() != uid || meta.mode() & 0o7777 != 0o700 {
        return Err(io::ErrorKind::PermissionDenied.into());
    }
    let mut file = File::from(openat(
        &dir,
        format!("sources-{}.jsonl", event.at_ms / HOUR),
        safe | OFlags::APPEND | OFlags::CREATE | OFlags::WRONLY,
        Mode::RUSR | Mode::WUSR,
    )?);
    file.try_lock()?;
    let meta = file.metadata()?;
    let mut row = serde_json::to_vec(event)?;
    row.push(b'\n');
    if !meta.is_file()
        || meta.uid() != uid
        || meta.mode() & 0o7777 != 0o600
        || meta.nlink() != 1
        || meta.len() + row.len() as u64 > LIMIT
        || file.write(&row)? != row.len()
    {
        return Err(io::Error::other("observation unavailable"));
    }
    Ok(())
}

fn dropped(at_ms: i64) {
    static LAST: AtomicI64 = AtomicI64::new(-1);
    let hour = at_ms / HOUR;
    if LAST.swap(hour, Ordering::Relaxed) != hour {
        tracing::warn!("source_observation_dropped");
    }
}

fn sender() -> Option<SyncSender<Record>> {
    let dir = PathBuf::from(std::env::var_os("FINANCE_SOURCE_OBSERVATIONS")?);
    let (tx, rx) = sync_channel::<Record>(1024);
    std::thread::Builder::new()
        .name("source-evidence".into())
        .spawn(move || {
            for event in rx {
                if append(&dir, &event).is_err() {
                    dropped(event.at_ms);
                }
            }
        })
        .ok()?;
    Some(tx)
}

pub fn emit(source: Source, outcome: Outcome, started: Option<Instant>, facts: Facts) {
    static SINK: OnceLock<Option<SyncSender<Record>>> = OnceLock::new();
    if let Some(tx) = SINK.get_or_init(sender) {
        let at_ms = Utc::now().timestamp_millis();
        let event = Record {
            source,
            outcome,
            at_ms,
            facts,
            latency_ms: started.map(|t| t.elapsed().as_millis() as u64),
        };
        if tx.try_send(event).is_err() {
            dropped(at_ms);
        }
    }
}

pub fn request<T>(
    source: Source,
    started: Instant,
    result: &Result<T, MarketError>,
    retry: Option<bool>,
) {
    emit(
        source,
        result
            .as_ref()
            .err()
            .map_or(Outcome::Success, Outcome::from),
        Some(started),
        Facts {
            retry,
            ..Default::default()
        },
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        fs,
        os::unix::fs::{PermissionsExt, symlink},
    };

    #[test]
    fn hourly_file_contains_no_raw_input_and_rejects_aliases() {
        let dir = tempfile::tempdir().unwrap();
        fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o700)).unwrap();
        let row = Record {
            source: Source::IbkrHistory,
            outcome: Outcome::from(&MarketError::NotEntitled),
            at_ms: HOUR + 10,
            latency_ms: Some(5),
            facts: Facts {
                retry: Some(true),
                ..Default::default()
            },
        };
        append(dir.path(), &row).unwrap();
        let path = dir.path().join("sources-1.jsonl");
        let text = fs::read_to_string(&path).unwrap();
        assert_eq!(
            text,
            "{\"source\":\"ibkr_history\",\"outcome\":\"permission\",\"at_ms\":3600010,\"latency_ms\":5,\"retry\":true}\n"
        );
        let other = dir.path().join("other");
        fs::hard_link(&path, &other).unwrap();
        assert!(append(dir.path(), &row).is_err());
        fs::remove_file(&path).unwrap();
        symlink(&other, &path).unwrap();
        assert!(append(dir.path(), &row).is_err());
        assert_eq!(fs::read_to_string(other).unwrap(), text);
    }
}
