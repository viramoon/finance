//! A closed extension to the existing inbox. No paths or free-form metadata.
//! Unknown and duplicate keys are rejected by the typed deserializer first.
use super::{Request, StudyProgress, hash_ok, registry::bounds};
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

const DAY: u64 = 86_400_000_000_000;
fn nanos(value: &Option<String>) -> Option<u64> {
    let text = value.as_deref()?;
    if text.is_empty()
        || (text.len() > 1 && text.starts_with('0'))
        || !text.bytes().all(|b| b.is_ascii_digit())
    {
        return None;
    }
    text.parse::<u64>().ok().filter(|n| *n <= i64::MAX as u64)
}

fn alias(value: &str, instrument: bool) -> bool {
    if value.is_empty() || value.len() > if instrument { 24 } else { 64 } {
        return false;
    }
    let first = value.as_bytes()[0];
    (if instrument {
        first.is_ascii_uppercase()
    } else {
        first.is_ascii_lowercase() || first.is_ascii_digit()
    }) && value.bytes().all(|b| {
        b.is_ascii_digit()
            || matches!(b, b'.' | b'-')
            || if instrument {
                b.is_ascii_uppercase()
            } else {
                b.is_ascii_lowercase() || b == b'_'
            }
    })
}

pub(super) fn allowed(r: &Request, keys: usize) -> bool {
    if r.schema == "research.v2" {
        // Even an extra key set to null is outside the old byte contract.
        return keys == 19 && r.template == "daily-ridge-v1";
    }
    let (Some(cutoff), Some(delay), Some(width)) = (
        nanos(&r.as_of_ns),
        nanos(&r.latency_ns),
        nanos(&r.window_ns),
    ) else {
        return false;
    };
    r.schema == "research.v3"
        && keys == 30
        && matches!(r.compute.as_str(), "cpu" | "data_local")
        && r.card_digest.as_deref().is_some_and(hash_ok)
        && r.timezone.as_deref() == Some("UTC")
        && r.baseline.as_deref() == Some("matched-direction-v1")
        && r.source_id.as_deref().is_some_and(|x| alias(x, false))
        && r.instrument.as_deref().is_some_and(|x| alias(x, true))
        && matches!(r.visibility.as_deref(), Some("public" | "recorded"))
        && matches!(r.verification.as_deref(), Some("verified" | "historical"))
        && cutoff > 0
        && u128::from(cutoff) <= r.expires_at as u128 * 1_000_000_000
        && delay <= DAY
        && (1..=366 * DAY).contains(&width)
        && match (r.template.as_str(), r.category.as_deref()) {
            ("prediction-audit-v1", Some("prediction"))
            | ("drawdown-audit-v1", Some("drawdown"))
            | ("expiry-pricing-v1", Some("expiry")) => true,
            ("intraday-direction-v1", Some("intraday")) => width == 1_800_000_000_000,
            ("news-window-v1", Some("news"))
            | ("event-surprise-v1", Some("macro" | "earnings")) => {
                r.verification.as_deref() == Some("verified")
            }
            _ => false,
        }
}

/// Matched event outcomes, never an IC, approval, or executable order.
#[derive(Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct EventFinding {
    pub chosen_lag: u32,
    pub at_boundary: bool,
    pub tied: u32,
    pub evaluated: u32,
    pub excluded: u32,
    pub overlapping: u32,
    pub joint_misses: u32,
    pub hit_rate: Option<String>,
    pub baseline_rate: Option<String>,
    /// Average of the matched rolling differences. Omitted for too few observations.
    pub score: Option<String>,
    pub mean_net_return: Option<String>,
    pub source_sha256: String,
    pub development_sha256: String,
    pub holdout_sha256: String,
    pub code_sha256: String,
}
impl EventFinding {
    pub(super) fn valid(&self, p: &StudyProgress, r: &Request) -> bool {
        let unit = |x: &str| bounds(x).is_some_and(|(negative, one)| !negative && one);
        p.accepted.contains(&self.chosen_lag)
            && (1..=r.trials).contains(&self.tied)
            && self.at_boundary
                == (r.lookbacks.first() == Some(&self.chosen_lag)
                    || r.lookbacks.last() == Some(&self.chosen_lag))
            && (self.evaluated > 0 || self.excluded > 0)
            && u64::from(self.evaluated) + u64::from(self.excluded) <= 1_000_000
            && self.joint_misses <= self.evaluated
            && self.overlapping <= self.excluded
            && [&self.hit_rate, &self.baseline_rate]
                .iter()
                .all(|s| s.is_some() == (self.evaluated > 0) && s.as_deref().is_none_or(unit))
            && self.mean_net_return.is_some()
                == (self.evaluated > 0
                    && !matches!(r.category.as_deref(), Some("prediction" | "drawdown")))
            && self.score.is_some() == (self.evaluated >= self.chosen_lag)
            && self
                .score
                .as_deref()
                .is_none_or(|s| bounds(s).is_some_and(|(_, unit)| unit))
            && self
                .mean_net_return
                .as_deref()
                .is_none_or(|s| bounds(s).is_some())
            && self.development_sha256 != self.holdout_sha256
            && [
                &self.source_sha256,
                &self.development_sha256,
                &self.holdout_sha256,
                &self.code_sha256,
            ]
            .iter()
            .all(|k| hash_ok(k))
    }
}
