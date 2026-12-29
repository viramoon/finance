use super::*;
use crate::read_store;
use rusqlite::{Connection, OptionalExtension, params};

#[cfg(test)]
#[path = "fixtures.rs"]
mod fixtures;

const DIR: &str = "research-v2";
const DB: &str = "research-v2/requests.sqlite";
#[cfg(test)]
const CAPACITY: i64 = 64;
const MAX_CHANGES: u32 = 128;

fn open(root: &Path) -> Result<Option<Connection>> {
    if !root.is_absolute() {
        return Err(Problem::Unavailable);
    }
    let Some(_dir) = read_store::private_directory(root, Path::new(DIR), false)
        .map_err(|_| Problem::Unavailable)?
    else {
        return Ok(None);
    };
    read_store::open(root, Path::new(DB)).map_err(|_| Problem::Unavailable)
}

impl StudyEntry {
    fn apply(&mut self, c: StudyAction) -> Result<()> {
        if self.state == "cancelled" || c.revision != self.revision + 1 || c.revision > MAX_CHANGES
        {
            return Err(Problem::Conflict);
        }
        match c.action.as_str() {
            "pause" if c.value == 0 && self.state == "active" => self.state = "paused".to_owned(),
            "resume" if c.value == 0 && self.state == "paused" => self.state = "active".to_owned(),
            "cancel" if c.value == 0 => self.state = "cancelled".to_owned(),
            "lower_budget" if c.value < self.attempt_limit => self.attempt_limit = c.value,
            "priority" if c.value <= 9 => self.priority = c.value,
            _ => return Err(Problem::Conflict),
        }
        // Reserve one journal position for a terminal stop.
        if c.revision == MAX_CHANGES && self.state != "cancelled" {
            return Err(Problem::Conflict);
        }
        if c.created <= 0
            || self
                .actions
                .last()
                .is_some_and(|prev| prev.created > c.created)
        {
            return Err(Problem::Conflict);
        }
        self.revision = c.revision;
        self.actions.push(c);
        self.progress = None;
        self.stage_timestamps.retain(|v| v.stage == "registered");
        self.held_reasons.clear();
        if self.lifecycle_stage.is_some() {
            self.lifecycle_stage = Some("registered".to_owned());
        }
        Ok(())
    }

    fn accepts_progress(&self, p: &StudyProgress) -> bool {
        if p.revision != self.revision {
            return false;
        }
        let outcome = (p.status.as_str(), p.reason.as_str());
        match self.state.as_str() {
            // View.project rebuilds attempts before cancellation, but never
            // expands candidates or reads their results after that stop.
            "cancelled" => {
                p.accepted.is_empty()
                    && p.pending.is_empty()
                    && p.duplicates == 0
                    && match outcome {
                        ("cancelled", "cancelled") | ("blocked", "permission") => p.conflicts == 0,
                        ("review", "conflict") => true,
                        _ => false,
                    }
            }
            // A pause permits review of existing results. Sync also handles
            // expiry before projecting a paused request.
            "paused" => matches!(
                outcome,
                ("paused", "paused")
                    | ("complete", "none")
                    | ("blocked", "no_score" | "permission")
                    | ("review", "conflict" | "unverified" | "divergence")
                    | ("expired", "expired")
            ),
            "active" => {
                !matches!(
                    outcome,
                    ("paused" | "cancelled", _) | (_, "paused" | "cancelled")
                ) && (self.attempt_limit != 0 || !matches!(p.status.as_str(), "queued" | "running"))
            }
            _ => false,
        }
    }
}

// Keep the full coefficient. The research context has 34 significant
// digits, more than a trading decimal, and supports scientific notation.
pub(super) struct Metric {
    pub negative: bool,
    // Absolute significant digits with decimal point at width. Zero is empty.
    pub digits: String,
    pub width: i32,
}

impl Metric {
    pub fn within_unit(&self) -> bool {
        self.width < 1 || (self.width == 1 && self.digits == "1")
    }
}

pub(super) fn metric(value: &str) -> Option<Metric> {
    static NUMBER: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| {
        regex::Regex::new(r"^-?[0-9]{1,40}(\.[0-9]{1,40})?(E[+-]?[0-9]{1,5})?$")
            .expect("constant decimal expression")
    });
    if value.len() > 96 || !NUMBER.is_match(value) {
        return None;
    }
    let (mantissa, exp) = value
        .trim_start_matches('-')
        .split_once('E')
        .map_or(Some((value.trim_start_matches('-'), 0)), |(m, e)| {
            e.parse::<i32>().ok().map(|n| (m, n))
        })?;
    let point = mantissa.find('.').unwrap_or(mantissa.len()) as i32;
    let digits = mantissa.replace('.', "");
    let Some(first) = digits.find(|c| c != '0') else {
        return Some(Metric {
            negative: false,
            digits: String::new(),
            width: 0,
        });
    };
    Some(Metric {
        negative: value.starts_with('-'),
        digits: digits[first..].trim_end_matches('0').to_owned(),
        width: point + exp - first as i32,
    })
}

pub(super) fn bounds(value: &str) -> Option<(bool, bool)> {
    metric(value).map(|n| (n.negative, n.within_unit()))
}

fn valid_summary(p: &StudyProgress, r: &Request) -> bool {
    if p.matrix_finding.is_some() {
        return false;
    }
    let mut lags = std::collections::BTreeSet::new();
    let completed = p.status == "complete";
    if p.event_gaps.is_some()
        != (r.schema == "research.v3" && p.status == "blocked" && p.reason == "no_score")
        || p.event_gaps.as_ref().is_some_and(|gaps| !gaps.valid(p, r))
    {
        return false;
    }
    if !(p.permission == "unknown"
        || (p.permission == "generated" && r.snapshot == "synthetic")
        || (p.permission == "report_approved" && r.snapshot != "synthetic"))
        || (completed && p.permission == "unknown")
    {
        return false;
    }
    if completed {
        if !hash_ok(&p.report)
            || p.reason != "none"
            || p.finding.is_some() != (r.schema == "research.v2")
            || p.event_finding.is_some() != (r.schema == "research.v3")
            || p.event_finding.as_ref().is_some_and(|f| !f.valid(p, r))
            || !p.pending.is_empty()
            || p.accepted.len() != r.trials as usize
            || p.attempts <= r.trials
            || p.conflicts != 0
            || if r.snapshot == "synthetic" {
                p.verdict != "simulation"
            } else {
                !matches!(p.verdict.as_str(), "inconclusive" | "rejected")
            }
        {
            return false;
        }
    } else if p.verdict != "unknown"
        || !p.report.is_empty()
        || p.finding.is_some()
        || p.event_finding.is_some()
    {
        return false;
    }
    p.finding.as_ref().is_none_or(|f| {
        p.status == "complete"
            && p.accepted.contains(&f.chosen_lag)
            && (1..=r.trials).contains(&f.tied)
            && f.at_boundary
                == (r.lookbacks.first() == Some(&f.chosen_lag)
                    || r.lookbacks.last() == Some(&f.chosen_lag))
            && f.rank_ic
                .as_deref()
                .is_none_or(|s| bounds(s).is_some_and(|(_, unit)| unit))
            && bounds(&f.turnover).is_some_and(|(negative, _)| !negative)
            && bounds(&f.drawdown).is_some_and(|(negative, unit)| {
                unit && (negative
                    || f.drawdown
                        .split('E')
                        .next()
                        .is_some_and(|s| s.trim_matches(['-', '0', '.']).is_empty()))
            })
            && [&f.net_return, &f.benchmark]
                .iter()
                .all(|s| bounds(s).is_some_and(|(negative, unit)| !negative || unit))
    }) && p.synced_at > 0
        && p.synced_at <= chrono::Utc::now().timestamp() + 60
        && p.sessions.len() <= 64
        && p.sessions.iter().all(|s| {
            s.accepted <= s.attempts
                && s.attempts <= p.attempts
                && s.session.len() == 12
                && s.session.bytes().all(|b| b.is_ascii_hexdigit())
                && matches!(s.capability.as_str(), "cpu" | "gpu")
                && matches!(
                    s.availability.as_str(),
                    "ready" | "busy" | "protected" | "incompatible"
                )
        })
        && p.accepted
            .iter()
            .chain(&p.pending)
            .all(|n| r.lookbacks.contains(n) && lags.insert(n))
        && p.accepted.len() <= r.trials as usize
        && matches!(
            p.status.as_str(),
            "queued"
                | "running"
                | "paused"
                | "cancelled"
                | "blocked"
                | "complete"
                | "review"
                | "expired"
        )
        && matches!(
            p.reason.as_str(),
            "none"
                | "budget"
                | "ownership"
                | "expired"
                | "cancelled"
                | "paused"
                | "permission"
                | "resources"
                | "incompatible"
                | "lease"
                | "conflict"
                | "input"
                | "no_score"
                | "holdout"
                | "offline"
                | "unverified"
                | "divergence"
                | "failed"
        )
        && u64::from(p.attempts)
            >= p.accepted.len() as u64
                + u64::from(p.duplicates)
                + u64::from(p.failures)
                + u64::from(completed)
        && matches!(
            p.resource_trend.as_str(),
            "unknown" | "rising" | "stable" | "falling"
        )
        && matches!(
            p.coverage.as_str(),
            "unknown" | "ready" | "review" | "blocked"
        )
        && matches!(p.paper.as_str(), "unknown" | "matched" | "review")
}

fn load(db: &Connection, key: &str) -> Result<StudyEntry> {
    let (body, id, version, created): (String, String, u32, i64) = db
        .query_row(
            "SELECT canonical,research_id,version,created FROM requests WHERE digest=?1",
            [key],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )
        .optional()?
        .ok_or(Problem::Missing)?;
    let (r, plan) = compile_any(&body).map_err(|_| {
        if v4::is_v4_candidate(&body) && format!("{:x}", Sha256::digest(body.as_bytes())) == key {
            Problem::Invalid
        } else {
            Problem::Unavailable
        }
    })?;
    if plan.digest != key
        || plan.canonical != body
        || id != plan.research_id
        || version != plan.version
    {
        return Err(Problem::Unavailable);
    }
    let is_v4 = r.is_v4();
    let mut view = StudyEntry {
        revision: 0,
        state: "active".to_owned(),
        lifecycle_stage: is_v4.then(|| "registered".to_owned()),
        priority: r.priority(),
        attempt_limit: plan.max_attempts,
        plan,
        actions: Vec::new(),
        progress: None,
        ..Default::default()
    };
    if is_v4 {
        view.stage("registered", created);
    }
    let mut rows = db.prepare(
        "SELECT revision,action,value,created FROM controls WHERE digest=?1 ORDER BY revision",
    )?;
    for action in rows.query_map([key], |row| {
        Ok(StudyAction {
            revision: row.get(0)?,
            action: row.get(1)?,
            value: row.get(2)?,
            created: row.get(3)?,
        })
    })? {
        view.apply(action?).map_err(|_| Problem::Unavailable)?;
    }
    let max_summary = if is_v4 { v4::MAX_V4_BYTES } else { MAX_BYTES };
    // A broken projection cannot block a cancellation. Never forward its bytes.
    if let Some(data) = db
        .query_row(
            "SELECT CAST(snapshot AS BLOB) FROM summaries
             WHERE digest=?1 AND revision=?2 AND length(CAST(snapshot AS BLOB))<=?3",
            params![key, view.revision, max_summary as i64],
            |row| row.get::<_, Vec<u8>>(0),
        )
        .optional()?
        && let Ok(text) = std::str::from_utf8(&data)
        && let Ok(p) = object_bounded::<StudyProgress>(text, max_summary)
        && view.accepts_progress(&p)
        && match &r {
            CompiledRequest::Legacy(req) => valid_summary(&p, req),
            CompiledRequest::V4(req) => v4::valid_summary(&p, req, &view.plan.digest),
        }
    {
        if is_v4 {
            view.lifecycle_stage =
                Some(v4::derive_lifecycle_stage(&view.state, Some(&p)).to_owned());
        }
        let mut p = p;
        if is_v4 && let Some(matrix) = &p.matrix_finding {
            p.total_shards = Some(matrix.total_shards);
            p.completed_shards = Some(matrix.completed_shards);
            view.stage("verified_complete", p.synced_at);
        } else if is_v4
            && p.status == "running"
            && chrono::Utc::now().timestamp() - p.synced_at > runtime::STALE_AFTER
        {
            p.status = "review".to_owned();
            p.reason = "unverified".to_owned();
            view.held_reasons.push("unverified".to_owned());
        }
        view.progress = Some(p);
    }
    view.bind_reference();
    Ok(view)
}

pub(super) fn visit(
    root: &Path,
    accept: &mut impl FnMut(StudyEntry) -> Result<bool>,
) -> Result<bool> {
    let Some(mut db) = open(root)? else {
        return Ok(true);
    };
    let tx = db.transaction()?;
    let mut rows = tx.prepare("SELECT digest FROM requests ORDER BY created DESC, digest")?;
    let mut valid = false;
    let mut incompatible = 0;
    for key in rows.query_map([], |row| row.get::<_, String>(0))? {
        match load(&tx, &key?) {
            Ok(entry) => {
                valid = true;
                if !accept(entry)? {
                    return Ok(false);
                }
            }
            Err(Problem::Invalid) => incompatible += 1,
            Err(other) => return Err(other),
        }
    }
    if incompatible != 0 {
        eprintln!("research list: {incompatible} incompatible V4 plans omitted");
        if !valid {
            return Err(Problem::Unavailable);
        }
    }
    Ok(true)
}
