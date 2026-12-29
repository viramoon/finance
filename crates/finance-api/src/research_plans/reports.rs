//! Display approvals are verified against the exact plan, result and current
//! development catalog. Dispositions use a separate, append-only review log.
use super::*;
use crate::research_index::{LoadedResearchGraph, ResearchObjectRef, load_study_graph};
use chrono::Utc;
use std::{cell::OnceCell, collections::BTreeSet};
use trials::{EpochLoss, TopTrial, TrialHistogramBin};

const FINDINGS: &str = "plan-findings";
const REVIEWS: &str = "plan-reviews";
const MAX_RECORD: usize = 2 * 1024 * 1024;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Pointer {
    schema: String,
    family: String,
    plan_digest: String,
    entry_sha256: String,
}

fn ledger(root: &Path, family: &str, key: &str) -> Option<(String, serde_json::Value)> {
    let pointer = views::read(root, family, key, 4096)?;
    let head: Pointer = object(&pointer).ok()?;
    if head.schema != "study-pointer.v1" || head.family != family || head.plan_digest != key {
        return None;
    }
    let raw = views::read(
        root,
        &format!("{family}-records"),
        &head.entry_sha256,
        MAX_RECORD,
    )?;
    if format!("{:x}", Sha256::digest(raw.as_bytes())) != head.entry_sha256 {
        return None;
    }
    let node = v4::parse_strict_object(&raw, MAX_RECORD).ok()?;
    Some((head.entry_sha256, node))
}

#[derive(Debug, Deserialize, Serialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct StudyDisposition {
    pub object_ref: ResearchObjectRef,
    pub status: String,
    pub reviewed_at: i64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Review {
    schema: String,
    plan_digest: String,
    report_sha256: String,
    finding_sha256: String,
    previous_sha256: Option<String>,
    recorded_at: i64,
    revoked: bool,
    dispositions: Vec<StudyDisposition>,
}

fn dispositions(
    root: &Path,
    approval: &Finding,
    evidence: &str,
    emitted: &[ResearchObjectRef],
) -> Option<Vec<StudyDisposition>> {
    let (_, raw) = ledger(root, REVIEWS, &approval.plan_digest)?;
    let receipt: Review = serde_json::from_value(raw).ok()?;
    let mut seen = BTreeSet::new();
    if receipt.schema != "study-review.v1"
        || receipt.revoked
        || receipt
            .previous_sha256
            .as_deref()
            .is_some_and(|v| !hash_ok(v))
        || receipt.plan_digest != approval.plan_digest
        || receipt.report_sha256 != approval.report_sha256
        || receipt.finding_sha256 != evidence
        || !(approval.recorded_at..=Utc::now().timestamp() + 5).contains(&receipt.recorded_at)
        || receipt.dispositions.is_empty()
        || receipt.dispositions.len() > emitted.len()
        || !receipt.dispositions.iter().all(|row| {
            row.reviewed_at == receipt.recorded_at
                && emitted.contains(&row.object_ref)
                && seen.insert(row.object_ref.slot())
                && matches!(
                    row.status.as_str(),
                    "pending_review"
                        | "adopted_to_validation"
                        | "rejected_counterexample"
                        | "deflated_below_threshold"
                )
        })
    {
        return None;
    }
    Some(receipt.dispositions)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Observations {
    schema: String,
    plan_digest: String,
    source_digest: String,
    raw_digest: Option<String>,
    model_digest: Option<String>,
    accepted: Vec<u32>,
    #[serde(default)]
    top_trials: Vec<TopTrial>,
    #[serde(default)]
    trial_score_histogram: Vec<TrialHistogramBin>,
    #[serde(default)]
    loss_curve: Vec<EpochLoss>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Finding {
    schema: String,
    plan_digest: String,
    report_sha256: String,
    previous_sha256: Option<String>,
    recorded_at: i64,
    source: String,
    run_ref: Option<ResearchObjectRef>,
    canonical: String,
    manifest: String,
    observations: Observations,
    stage_timestamps: BTreeMap<String, i64>,
    verdict: String,
    revoked: bool,
}

fn reference(value: &v4::CanonicalObjectRef) -> ResearchObjectRef {
    ResearchObjectRef {
        kind: value.kind.clone(),
        id: value.id.clone(),
        version: value.version.key(),
        digest: value.digest.clone(),
    }
}

struct Checked {
    doc: Finding,
    commitment: String,
    observation_digest: String,
    request: v4::V4Request,
    plan: StudyPreview,
    matrix: v4::MatrixFinding,
    emitted: Vec<ResearchObjectRef>,
}

pub(super) struct Reports<'a> {
    root: &'a Path,
    graph: OnceCell<Option<LoadedResearchGraph>>,
}

impl<'a> Reports<'a> {
    pub(super) fn new(root: &'a Path) -> Self {
        Self {
            root,
            graph: OnceCell::new(),
        }
    }

    fn catalog(&self) -> Option<&LoadedResearchGraph> {
        self.graph
            .get_or_init(|| load_study_graph(self.root).ok())
            .as_ref()
    }

    fn checked(&self, key: &str) -> Option<Checked> {
        let (commitment, node) = ledger(self.root, FINDINGS, key)?;
        let observation_digest = format!(
            "{:x}",
            Sha256::digest(serde_json::to_vec(node.get("observations")?).ok()?)
        );
        let doc: Finding = serde_json::from_value(node).ok()?;
        if doc.schema != "study-finding.v1"
            || doc.plan_digest != key
            || doc.revoked
            || !matches!(doc.source.as_str(), "sdk" | "dispatcher" | "registry")
            || doc.previous_sha256.as_deref().is_some_and(|v| !hash_ok(v))
            || !(1..=Utc::now().timestamp() + 5).contains(&doc.recorded_at)
            || doc.observations.schema != "study-observations.v1"
            || doc.observations.plan_digest != key
            || !hash_ok(&doc.observations.source_digest)
            || doc
                .observations
                .raw_digest
                .as_deref()
                .is_some_and(|v| !hash_ok(v))
            || doc
                .observations
                .model_digest
                .as_deref()
                .is_some_and(|v| !hash_ok(v))
            || doc.report_sha256 != format!("{:x}", Sha256::digest(doc.manifest.as_bytes()))
        {
            return None;
        }
        let (request, plan) = v4::compile(&doc.canonical).ok()?;
        if plan.digest != key || plan.canonical != doc.canonical {
            return None;
        }
        let obj = v4::parse_strict_object(&doc.manifest, v4::MAX_V4_BYTES).ok()?;
        if serde_json::to_string(&obj).ok()? != doc.manifest {
            return None;
        }
        let matrix: v4::MatrixFinding = serde_json::from_value(obj).ok()?;
        if !matrix.valid(&request, key) {
            return None;
        }
        let graph = self.catalog()?;
        let emitted = matrix
            .emitted_refs
            .iter()
            .map(reference)
            .collect::<Vec<_>>();
        let mut slots = BTreeSet::new();
        if !emitted
            .iter()
            .all(|r| slots.insert(r.slot()) && graph.may_display(r))
            || !std::iter::once(&request.universe_ref)
                .chain(&request.dataset_refs)
                .chain(&request.factor_refs)
                .chain(&request.corr_matrix_refs)
                .chain(&request.model_refs)
                .all(|r| graph.may_display(&reference(r)))
        {
            return None;
        }
        Some(Checked {
            doc,
            commitment,
            observation_digest,
            request,
            plan,
            matrix,
            emitted,
        })
    }

    fn apply(&self, view: &mut StudyEntry, mut checked: Checked) -> Option<()> {
        let doc = &checked.doc;
        let obs = &doc.observations;
        let sdk = doc.source == "sdk";
        if doc.source != "dispatcher" && doc.report_sha256 != obs.source_digest {
            return None;
        }
        match doc.source.as_str() {
            "sdk" => {
                if view.progress.is_some() || obs.raw_digest.is_none() || obs.model_digest.is_some()
                {
                    return None;
                }
                let run = doc.run_ref.as_ref()?;
                if run.kind != "study_run"
                    || run.digest != format!("sha256:{}", doc.report_sha256)
                    || !self.catalog()?.verifies_run(
                        run,
                        view.object_ref.as_ref()?,
                        &checked.emitted,
                    )
                {
                    return None;
                }
            }
            "dispatcher" => {
                let p = view.progress.as_ref()?;
                if p.status != "review"
                    || p.reason != "no_score"
                    || p.synced_at > doc.recorded_at
                    || p.completed_shards != Some(checked.matrix.completed_shards)
                    || p.total_shards != Some(checked.matrix.total_shards)
                    || view.dispatch_digest.as_deref() != Some(&obs.source_digest)
                    || view.observation_digest.as_deref() != Some(&checked.observation_digest)
                    || !checked.emitted.iter().any(|r| {
                        r.kind == "model_artifact"
                            && r.digest.strip_prefix("sha256:") == obs.model_digest.as_deref()
                    })
                {
                    return None;
                }
            }
            "registry" => {
                let p = view.progress.as_ref()?;
                if p.status != "complete"
                    || p.report != doc.report_sha256
                    || p.matrix_finding.as_ref() != Some(&checked.matrix)
                    || p.accepted != obs.accepted
                    || p.verdict != doc.verdict
                {
                    return None;
                }
            }
            _ => return None,
        }
        checked.matrix.top_trials = obs.top_trials.clone();
        checked.matrix.trial_score_histogram = obs.trial_score_histogram.clone();
        checked.matrix.loss_curve = obs.loss_curve.clone();
        if !trials::valid(&checked.matrix, &checked.request, &obs.accepted, sdk) {
            return None;
        }

        if sdk || doc.source == "dispatcher" {
            let count = obs.accepted.len() as u32;
            let p = StudyProgress {
                completed_shards: Some(checked.matrix.completed_shards),
                total_shards: Some(checked.matrix.total_shards),
                failed_shards: view.progress.as_ref().and_then(|p| p.failed_shards),
                matrix_finding: Some(checked.matrix),
                synced_at: doc.recorded_at,
                status: "complete".to_owned(),
                reason: "none".to_owned(),
                observed_trials: Some(count),
                accepted: obs.accepted.clone(),
                attempts: count,
                permission: if checked.request.is_synthetic() {
                    "generated"
                } else {
                    "report_approved"
                }
                .to_owned(),
                report: doc.report_sha256.clone(),
                verdict: doc.verdict.clone(),
                resource_trend: "unknown".to_owned(),
                coverage: "unknown".to_owned(),
                paper: "unknown".to_owned(),
                ..Default::default()
            };
            if !v4::valid_summary(&p, &checked.request, &doc.plan_digest) {
                return None;
            }
            if sdk {
                let mut count = 0;
                for stage in ["registered", "published", "claimed", "verified_complete"] {
                    if let Some(&timestamp) = doc.stage_timestamps.get(stage) {
                        if timestamp > doc.recorded_at {
                            return None;
                        }
                        view.stage(stage, timestamp);
                        count += 1;
                    }
                }
                if count != doc.stage_timestamps.len() || view.stage_timestamps.len() != count {
                    return None;
                }
            } else {
                view.stage("verified_complete", doc.recorded_at);
            }
            view.lifecycle_stage = Some("verified_complete".to_owned());
            view.progress = Some(p);
        } else {
            let p = view.progress.as_mut()?;
            p.observed_trials = Some(obs.accepted.len() as u32);
            p.matrix_finding = Some(checked.matrix);
        }
        view.dispositions =
            dispositions(self.root, doc, &checked.commitment, &checked.emitted).unwrap_or_default();
        Some(())
    }

    pub(super) fn enrich(&self, view: &mut StudyEntry) {
        if !view.withheld
            && view.state == "active"
            && view.plan.schema_version.as_deref() == Some(v4::SCHEMA_V4)
            && view.progress.as_ref().is_some_and(|p| {
                p.observed_trials.is_none() && matches!(p.status.as_str(), "review" | "complete")
            })
            && let Some(checked) = self.checked(&view.plan.digest)
        {
            self.apply(view, checked);
        }
    }

    /// Historical SDK runs already have both a canonical study_plan and an
    /// exact study_run in the verified catalog. No approval can mint a plan.
    pub(super) fn visit(&self, accept: &mut impl FnMut(StudyEntry) -> Result<bool>) -> Result<()> {
        for key in views::keys(self.root, FINDINGS)? {
            let Some(checked) = self.checked(&key) else {
                continue;
            };
            if checked.doc.source != "sdk" {
                continue;
            }
            let mut view = StudyEntry {
                plan: checked.plan.clone(),
                state: "active".to_owned(),
                priority: checked.request.budget.priority,
                attempt_limit: checked.plan.max_attempts,
                ..Default::default()
            };
            view.bind_reference();
            if self.apply(&mut view, checked).is_some() && !accept(view)? {
                break;
            }
        }
        Ok(())
    }
}
