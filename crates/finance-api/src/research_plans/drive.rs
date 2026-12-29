//! Only the bounded, separately committed public summary is readable here.
//! Never forward the source manifest, object identifiers or machine output.
use super::*;
use crate::read_store;
use chrono::{Datelike, NaiveDate, Utc};
use rusqlite::Row;
use rustix::fs::{AtFlags, FileType, statat};

const DIR: &str = "drive-colab";
const NAME: &str = "colab-tasks-v1.sqlite";

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Summary {
    // Alphabetical declaration order is the canonical wire order.
    allow_partial_symbols: bool,
    end_date: String,
    expires_at: i64,
    frequency: String,
    hardware: String,
    manifest_sha256: String,
    option_count: u32,
    schema: String,
    start_date: String,
    symbol_count: u32,
    task_id: String,
    timeout_seconds: u32,
}

fn day(s: &str) -> bool {
    s.len() == 10
        && s.parse::<NaiveDate>()
            .is_ok_and(|d| (2007..=2100).contains(&d.year()) && d.to_string() == s)
}

impl Summary {
    fn valid(&self, key: &str) -> bool {
        let id = self.task_id.as_bytes();
        let upper = self.task_id.to_ascii_uppercase();
        let account = upper
            .strip_prefix("DU")
            .or_else(|| upper.strip_prefix('U'))
            .is_some_and(|s| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit()));
        self.schema == "colab-task.v1"
            && self.manifest_sha256 == key
            && hash_ok(key)
            && (1..=64).contains(&id.len())
            && id[0].is_ascii_alphanumeric()
            && id
                .iter()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
            && !account
            && crate::read_values::display_text(&self.task_id, 64)
            && day(&self.start_date)
            && day(&self.end_date)
            && self.start_date <= self.end_date
            && (1..=1_i64 << 40).contains(&self.expires_at)
            && self.option_count <= 500
            && self.symbol_count <= 500
            && self.option_count + self.symbol_count > 0
            && matches!(self.frequency.as_str(), "1m" | "1d")
            && matches!(
                self.hardware.as_str(),
                "CPU" | "T4" | "L4" | "A100" | "H100"
            )
            && (60..=86400).contains(&self.timeout_seconds)
    }
}

pub(super) fn valid_state(state: &str) -> bool {
    matches!(
        state,
        "DISCOVERED"
            | "CHECKING_DATA"
            | "PULLING_DATABENTO"
            | "PULLING_IBKR"
            | "PULLING_THETADATA"
            | "PULLING_BOTH"
            | "SYNCING_CLOUD"
            | "READY_FOR_COLAB"
            | "RUNNING_COLAB"
            | "COMPLETED"
            | "BLOCKED"
            | "FAILED"
            | "CONFLICT"
            | "CANCELLED"
    )
}

fn entry(row: &Row<'_>) -> Result<StudyEntry> {
    let sha: String = row.get(0)?;
    let canonical: String = row.get(1)?;
    let summary: Summary = object_bounded(&canonical, 2048)?;
    let priority: u32 = row.get(2)?;
    let state: String = row.get(3)?;
    let reason: String = row.get(4)?;
    let synced_at: i64 = row.get(5)?;
    let verified: u32 = row.get(6)?;
    let required: u32 = row.get(7)?;
    let excluded: u32 = row.get(8)?;
    let attempts: u32 = row.get(9)?;
    let report: String = row.get(10)?;
    if !summary.valid(&sha)
        || serde_json::to_string(&summary).ok().as_ref() != Some(&canonical)
        || priority > 1000
        || attempts > 1
        || !(1..=Utc::now().timestamp() + 60).contains(&synced_at)
        || verified > required
        || required > 100_000
        || excluded > summary.symbol_count + summary.option_count
        || (!summary.allow_partial_symbols && excluded > 0)
        || (!report.is_empty() && !hash_ok(&report))
        || !valid_state(&state)
        || (matches!(
            state.as_str(),
            "READY_FOR_COLAB" | "RUNNING_COLAB" | "COMPLETED"
        ) && (verified != required || required == 0))
        || !matches!(
            reason.as_str(),
            "none"
                | "resources"
                | "expired"
                | "conflict"
                | "permission"
                | "not_entitled"
                | "denied"
                | "parameters"
                | "oversized"
                | "contract"
                | "invalid"
                | "unlisted"
                | "outside_lifecycle"
                | "retry_exhausted"
                | "unreported"
                | "partial_symbols"
                | "input"
                | "offline"
                | "failed"
                | "timeout"
                | "cancelled"
                | "unconfigured"
                | "verifying_release"
        )
    {
        return Err(Problem::Invalid);
    }
    let plan = StudyPreview {
        research_id: summary.task_id,
        version: 1,
        digest: format!("{:x}", Sha256::digest(canonical.as_bytes())),
        canonical,
        max_attempts: 1,
        rounds: 1,
        schema_version: None,
        task_type: None,
        request_id: None,
        lifecycle_stage: None,
    };
    let progress = StudyProgress {
        frequency: Some(summary.frequency),
        start_date: summary.start_date.parse().ok(),
        end_date: summary.end_date.parse().ok(),
        instrument_count: Some(summary.symbol_count + summary.option_count),
        revision: 0,
        synced_at,
        status: state.clone(),
        reason,
        attempts,
        failures: u32::from(state == "FAILED"),
        conflicts: u32::from(state == "CONFLICT"),
        duplicates: 0,
        report,
        coverage: format!("{verified}/{required}/{excluded}"),
        accepted: vec![],
        pending: vec![],
        sessions: vec![],
        finding: None,
        event_finding: None,
        event_gaps: None,
        matrix_finding: None,
        permission: "unknown".into(),
        paper: "unknown".into(),
        resource_trend: "unknown".into(),
        verdict: "unknown".into(),
        ..Default::default()
    };
    Ok(StudyEntry {
        plan,
        revision: 0,
        priority,
        state,
        actions: vec![],
        attempt_limit: 1,
        lifecycle_stage: None,
        progress: Some(progress),
        ..Default::default()
    })
}

pub(super) fn visit(
    root: &Path,
    accept: &mut impl FnMut(StudyEntry) -> Result<bool>,
) -> Result<bool> {
    if !root.is_absolute() {
        return Err(Problem::Unavailable);
    }
    let Some(dir) = read_store::private_directory(root, Path::new(DIR), false)
        .map_err(|_| Problem::Unavailable)?
    else {
        return Ok(true);
    };
    match statat(&dir, NAME, AtFlags::SYMLINK_NOFOLLOW) {
        Ok(st)
            if FileType::from_raw_mode(st.st_mode) == FileType::RegularFile
                && st.st_uid == rustix::process::geteuid().as_raw()
                && st.st_mode & 0o077 == 0
                && st.st_nlink == 1 => {}
        Err(rustix::io::Errno::NOENT) => return Ok(true),
        _ => return Err(Problem::Unavailable),
    }
    let db = read_store::open(root, &Path::new(DIR).join(NAME))
        .map_err(|_| Problem::Unavailable)?
        .ok_or(Problem::Unavailable)?;
    db.execute_batch("PRAGMA query_only=ON;PRAGMA trusted_schema=OFF;")?;
    let db = db.unchecked_transaction()?;
    if !read_store::has_table(&db, "task_status")? {
        return Ok(true);
    }
    let has_sources = read_store::has_table(&db, "task_source_status")?;
    let mut stmt=db.prepare("SELECT manifest_sha256,summary,priority,state,reason,updated,verified,required,excluded,attempts,report
        FROM task_status WHERE length(CAST(summary AS BLOB))<=2048 AND length(CAST(manifest_sha256 AS BLOB))=64
        AND length(CAST(state AS BLOB))<=32 AND length(CAST(reason AS BLOB))<=32 AND length(CAST(report AS BLOB))<=64
        ORDER BY updated DESC,manifest_sha256")?;
    let mut rows = stmt.query([])?;
    while let Some(row) = rows.next()? {
        // A single damaged projection is isolated from unrelated tasks.
        let Ok(mut view) = entry(row) else { continue };
        view.bind_reference();
        if has_sources && let Some(progress) = &mut view.progress {
            progress.source_coverage = sources(&db, row).unwrap_or_default();
        }
        if !accept(view)? {
            return Ok(false);
        }
    }
    Ok(true)
}

#[derive(Debug, Serialize, ToSchema)]
pub struct SourceCoverage {
    pub source: String,
    pub required: u32,
    pub verified: u32,
    pub state: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub code: Option<String>,
}

fn sources(db: &rusqlite::Connection, status: &Row<'_>) -> Result<Vec<SourceCoverage>> {
    let key: String = status.get(0)?;
    let mut stmt = db.prepare_cached(
        "SELECT source, required, verified, failed, excluded, code
         FROM task_source_status WHERE manifest_sha256=?1 ORDER BY source LIMIT 6",
    )?;
    let mut rows = stmt.query([key])?;
    let mut out = Vec::new();
    let mut seen = std::collections::BTreeSet::new();
    let (mut totals, mut signed) = (0, 0);
    while let Some(row) = rows.next()? {
        let source: String = row.get(0)?;
        let required: u32 = row.get(1)?;
        let verified: u32 = row.get(2)?;
        let failed: u32 = row.get(3)?;
        let excluded: u32 = row.get(4)?;
        let cause: Option<String> = row.get(5)?;
        if !matches!(
            source.as_str(),
            "databento" | "ibkr_reference" | "thetadata" | "drive_macro" | "unmapped"
        ) || !seen.insert(source.clone())
            || required > 100_000
            || verified > required
            || failed > required - verified
            || excluded > 100_000
            || required + excluded == 0
            || cause.as_deref().is_some_and(|value| {
                !matches!(
                    value,
                    "permission"
                        | "not_entitled"
                        | "denied"
                        | "parameters"
                        | "oversized"
                        | "contract"
                        | "invalid"
                        | "unlisted"
                        | "outside_lifecycle"
                        | "retry_exhausted"
                        | "unreported"
                        | "unconfigured"
                        | "resources"
                        | "offline"
                        | "failed"
                        | "timeout"
                ) || failed + excluded == 0
            })
        {
            return Err(Problem::Invalid);
        }
        totals += required;
        signed += verified;
        if source == "unmapped" {
            continue;
        }
        let (state, code) = if failed > 0 {
            ("blocked", cause.as_deref().unwrap_or("failed"))
        } else if required == 0 {
            ("blocked", cause.as_deref().unwrap_or("partial_symbols"))
        } else if excluded > 0 {
            ("partial", "partial_symbols")
        } else if verified == required {
            ("ready", "verified")
        } else if verified > 0 {
            ("partial", "syncing")
        } else {
            ("pending", "missing")
        };
        out.push(SourceCoverage {
            source,
            required,
            verified,
            state: state.to_owned(),
            code: Some(code.to_owned()),
        });
    }
    if totals != status.get::<_, u32>(7)? || signed != status.get::<_, u32>(6)? {
        return Err(Problem::Invalid);
    }
    Ok(out)
}
