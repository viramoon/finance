//! The controller can only publish short-lived observations. It cannot
//! register requests, provide performance scores or approve their adoption.
use super::*;
use crate::{read_store, research_index::load_capacity_snapshot};
use chrono::{DateTime, Utc};
use std::{
    collections::BTreeSet,
    path::{Component, PathBuf},
};

const DIRECTORY: &str = "plan-views";
const MAX_VIEW_BYTES: usize = 256 * 1024;
pub(crate) const STALE_AFTER: i64 = 300;
pub(crate) const ROOT_ENV: &str = "FINANCE_RESEARCH_VIEWS_ROOT";

pub(crate) fn location(root: &Path) -> Option<PathBuf> {
    let path = std::env::var_os(ROOT_ENV).map_or_else(|| root.to_owned(), PathBuf::from);
    (path.is_absolute()
        && path
            .components()
            .all(|part| matches!(part, Component::RootDir | Component::Normal(_))))
    .then_some(path)
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct ActivePlanBinding {
    pub plan_digest: String,
    pub active_venue_tier: String,
    pub lease_expires_at: i64,
    pub shard_count: u32,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct StudyStageTimestamp {
    pub stage: String,
    pub at: i64,
}

impl StudyEntry {
    pub(super) fn stage(&mut self, stage: &str, at: i64) {
        if at > 0
            && at <= Utc::now().timestamp() + 5
            && self
                .stage_timestamps
                .last()
                .is_none_or(|prev| prev.at <= at && prev.stage != stage)
        {
            self.stage_timestamps.push(StudyStageTimestamp {
                stage: stage.to_owned(),
                at,
            });
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ObservedLease {
    owner: Option<String>,
    binding: ActivePlanBinding,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Snapshot {
    schema: String,
    canonical: String,
    plan_digest: String,
    observed_at: i64,
    published_at: i64,
    claimed_at: Option<i64>,
    status: String,
    total_shards: Option<u32>,
    completed_shards: Option<u32>,
    failed_shards: Option<u32>,
    attempts: u32,
    withheld: bool,
    bindings: Vec<ObservedLease>,
}

impl Snapshot {
    fn outcome(&self) -> Option<(&'static str, &'static str)> {
        Some(match self.status.as_str() {
            "queued" | "in_progress" => ("queued", "none"),
            "running" => ("running", "none"),
            // A machine receipt contains no attribution or verified study score.
            "computation_verified"
            | "validation_complete"
            | "simulation_complete"
            | "verified_complete" => ("review", "no_score"),
            "expired" => ("expired", "expired"),
            "paused" | "paused_production_health_guard" => ("paused", "paused"),
            "cancelled" => ("cancelled", "cancelled"),
            "monitoring_24h_node_leases" => ("queued", "lease"),
            "budget_exhausted" => ("blocked", "budget"),
            "failed" => ("review", "failed"),
            "unverified" | "release_required" | "claimed_or_final" => ("review", "unverified"),
            "authority_unavailable" => ("blocked", "offline"),
            "resources" | "route_to_local_node_only" => ("blocked", "resources"),
            "program_mismatch"
            | "program_input_required"
            | "missing_metadata"
            | "metadata_mismatch" => ("blocked", "input"),
            "approval_required"
            | "program_required"
            | "hosted_license_required"
            | "hosted_evidence_required"
            | "not_enabled"
            | "program_withdrawn"
            | "revoked"
            | "withdrawn"
            | "blocked_policy" => ("blocked", "permission"),
            _ => return None,
        })
    }

    fn load(root: &Path, key: &str, now: i64) -> Option<(Self, v4::V4Request, StudyPreview)> {
        let raw = views::read(root, DIRECTORY, key, MAX_VIEW_BYTES)?;
        let row: Self = object_bounded(&raw, MAX_VIEW_BYTES).ok()?;
        let (request, preview) = v4::compile(&row.canonical).ok()?;
        if row.schema != "study-dispatch.v1"
            || row.plan_digest != key
            || preview.digest != key
            || preview.canonical != row.canonical
            || row.outcome().is_none()
            || row.observed_at > now + 5
            || !(1..=row.observed_at).contains(&row.published_at)
            || row
                .claimed_at
                .is_some_and(|t| !(row.published_at..=row.observed_at).contains(&t))
            || row.attempts > 1_000_000
            || row.bindings.len() > 32
        {
            return None;
        }
        let total = row.total_shards.unwrap_or(0);
        let completed = row.completed_shards.unwrap_or(0);
        let failed = row.failed_shards.unwrap_or(0);
        if row.total_shards.is_some() != row.completed_shards.is_some()
            || row.completed_shards.is_some() != row.failed_shards.is_some()
            || row.total_shards == Some(0)
            || total > request.matrix_mode.max_parallel_shards
            || completed > total
            || failed > total - completed
            || (row.outcome() == Some(("review", "no_score")) && (total == 0 || completed != total))
            || (!row.bindings.is_empty()
                && !matches!(
                    row.status.as_str(),
                    "running" | "monitoring_24h_node_leases" | "in_progress"
                ))
            || row.bindings.iter().any(|lease| {
                let b = &lease.binding;
                lease
                    .owner
                    .as_deref()
                    .is_some_and(|id| !crate::read_values::display_text(id, 64))
                    || b.plan_digest != key
                    || !(1..=32).contains(&b.shard_count)
                    || !matches!(
                        b.active_venue_tier.as_str(),
                        "CPU" | "T4" | "L4" | "A100" | "H100"
                    )
                    || b.lease_expires_at <= row.observed_at
                    || b.lease_expires_at > request.budget.expires_at
                    || b.lease_expires_at - row.observed_at > 86_400
            })
            || row
                .bindings
                .iter()
                .map(|b| b.binding.shard_count)
                .sum::<u32>()
                > total - completed - failed
        {
            return None;
        }
        Some((row, request, preview))
    }

    fn entry(
        self,
        request: v4::V4Request,
        plan: StudyPreview,
        now: DateTime<Utc>,
        capacity: &[ActivePlanBinding],
    ) -> Option<StudyEntry> {
        let (mut status, mut reason) = self.outcome()?;
        let active = self
            .bindings
            .iter()
            .map(|v| &v.binding)
            .filter(|b| capacity.contains(b))
            .collect::<Vec<_>>();
        let fresh = now.timestamp() - self.observed_at <= STALE_AFTER;
        let mut held = Vec::new();
        if !matches!(self.status.as_str(), "running" | "queued" | "in_progress")
            && reason != "no_score"
        {
            held.push(self.status.clone());
        }
        if matches!(status, "running" | "queued") {
            if request.budget.expires_at <= now.timestamp() {
                status = "expired";
                reason = "expired";
                held = vec!["expired".to_owned()];
            } else if !fresh || (status == "running" && active.is_empty()) {
                status = "review";
                reason = "unverified";
                held = vec!["unverified".to_owned()];
            } else if !active.is_empty() {
                status = "running";
                reason = "none";
            }
        }
        let mut progress = StudyProgress {
            completed_shards: self.completed_shards,
            total_shards: self.total_shards,
            failed_shards: self.failed_shards,
            synced_at: self.observed_at,
            status: status.to_owned(),
            reason: reason.to_owned(),
            attempts: self.attempts,
            permission: "unknown".to_owned(),
            verdict: "unknown".to_owned(),
            coverage: "unknown".to_owned(),
            paper: "unknown".to_owned(),
            resource_trend: "unknown".to_owned(),
            ..Default::default()
        };
        if status == "running" {
            // A single progress slot describes the first expiring live tier.
            // Capacity keeps all separately leased tiers and shard counts.
            let first = active
                .iter()
                .min_by_key(|b| (b.lease_expires_at, &b.active_venue_tier))?;
            progress.active_venue_tier = Some(first.active_venue_tier.clone());
            progress.lease_expires_at = Some(first.lease_expires_at);
        }
        if !v4::valid_summary(&progress, &request, &plan.digest) {
            return None;
        }
        let mut view = StudyEntry {
            state: match status {
                "paused" | "cancelled" => status,
                _ => "active",
            }
            .to_owned(),
            priority: request.budget.priority,
            attempt_limit: plan.max_attempts,
            lifecycle_stage: Some(
                if self.claimed_at.is_some() || status == "running" {
                    "claimed"
                } else {
                    "published"
                }
                .to_owned(),
            ),
            plan,
            progress: Some(progress),
            held_reasons: held,
            withheld: self.withheld,
            ..Default::default()
        };
        view.bind_reference();
        view.stage("published", self.published_at);
        if let Some(t) = self.claimed_at {
            view.stage("claimed", t);
        }
        Some(view)
    }
}

/// A lease alone is insufficient. Both private observations must agree and
/// neither may have timed out. A torn publication loses its live annotation.
pub(crate) fn retain_current(
    root: &Path,
    bindings: &mut Vec<ActivePlanBinding>,
    owner: Option<&str>,
    now: i64,
    observed_at: Option<i64>,
) {
    let mut available = BTreeMap::new();
    bindings.retain(|b| {
        if !hash_ok(&b.plan_digest)
            || b.lease_expires_at <= now
            || !observed_at.is_some_and(|at| now - at <= STALE_AFTER && at <= now + 5)
        {
            return false;
        }
        let expected = available.entry(b.plan_digest.clone()).or_insert_with(|| {
            Snapshot::load(root, &b.plan_digest, now)
                .filter(|(s, _, _)| !s.withheld && Some(s.observed_at) == observed_at)
                .map(|(s, _, _)| s.bindings)
                .unwrap_or_default()
        });
        if let Some(i) = expected
            .iter()
            .position(|other| other.owner.as_deref() == owner && &other.binding == b)
        {
            expected.swap_remove(i);
            return true;
        }
        false
    });
}

pub(super) fn visit(
    research_root: &Path,
    accept: &mut impl FnMut(StudyEntry) -> Result<bool>,
) -> Result<()> {
    let Some(root) = location(research_root) else {
        return Ok(());
    };
    let Ok(Some(dir)) = read_store::private_directory(&root, Path::new(DIRECTORY), false) else {
        return Ok(());
    };
    let entries = rustix::fs::Dir::read_from(&dir).map_err(|_| Problem::Unavailable)?;
    let mut keys = BTreeSet::new();
    for entry in entries {
        let entry = entry.map_err(|_| Problem::Unavailable)?;
        if let Ok(name) = entry.file_name().to_str()
            && let Some(key) = name.strip_suffix(".json")
            && hash_ok(key)
        {
            keys.insert(key.to_owned());
        }
    }
    let now = Utc::now();
    let mut live = None;
    for key in keys {
        let Some((row, request, plan)) = Snapshot::load(&root, &key, now.timestamp()) else {
            continue;
        };
        if !row.bindings.is_empty() && live.is_none() {
            live = Some(
                load_capacity_snapshot(research_root, research_root, now)
                    .ok()
                    .map(|capacity| {
                        let mut bindings = capacity.dispatcher.active_plans;
                        for node in capacity.nodes {
                            bindings.extend(node.active_plans);
                        }
                        bindings
                    })
                    .unwrap_or_default(),
            );
        }
        if let Some(view) = row.entry(request, plan, now, live.as_deref().unwrap_or_default())
            && !accept(view)?
        {
            break;
        }
    }
    Ok(())
}
