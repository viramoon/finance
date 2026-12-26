//! A closed extension to the existing inbox. No paths or free-form metadata.
//! Unknown and duplicate keys are rejected by the typed deserializer first.
use super::{
    Request, StudyProgress, hash_ok,
    registry::{bounds, metric},
};
use crate::indicators::math::rounded_quotient;
use num_bigint_dig::BigInt;
use num_traits::{Pow, ToPrimitive};
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

const DAY: u64 = 86_400_000_000_000;
pub(super) fn parse_nanos(text: &str) -> Option<u64> {
    if text.is_empty()
        || (text.len() > 1 && text.starts_with('0'))
        || !text.bytes().all(|b| b.is_ascii_digit())
    {
        return None;
    }
    text.parse::<u64>().ok().filter(|n| *n <= i64::MAX as u64)
}

fn nanos(value: &Option<String>) -> Option<u64> {
    parse_nanos(value.as_deref()?)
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
        && matches!(
            (r.category.as_deref(), r.baseline.as_deref()),
            (_, Some("matched-direction-v1"))
                | (Some("prediction"), Some("equal-width-v1"))
                | (Some("drawdown"), Some("matched-probability-v1"))
        )
        && r.source_id.as_deref().is_some_and(|x| alias(x, false))
        && r.instrument.as_deref().is_some_and(|x| alias(x, true))
        && matches!(r.visibility.as_deref(), Some("public" | "recorded"))
        && matches!(r.verification.as_deref(), Some("verified" | "historical"))
        && cutoff > 0
        && u128::from(cutoff) <= r.expires_at as u128 * 1_000_000_000
        && delay <= DAY
        && (1..=366 * DAY).contains(&width)
        && (r.snapshot != "synthetic"
            || (cutoff >= 1_704_067_200_000_000_000 && width + delay.max(1) <= 14_400_000_000_000))
        && match (r.template.as_str(), r.category.as_deref()) {
            ("prediction-audit-v1", Some("prediction"))
            | ("drawdown-audit-v1", Some("drawdown"))
            | ("expiry-pricing-v1", Some("expiry")) => true,
            ("intraday-direction-v1", Some("intraday")) => width == 1_800_000_000_000,
            ("news-window-v1", Some("news"))
            | ("decision-window-v1", Some("macro"))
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
    pub brier: Option<String>,
    pub baseline_brier: Option<String>,
    /// Average of the matched rolling differences. Omitted for too few observations.
    pub score: Option<String>,
    pub mean_net_return: Option<String>,
    pub source_sha256: String,
    pub development_sha256: String,
    pub holdout_sha256: String,
    pub code_sha256: String,
    pub checkpoint: Option<String>,
    pub exclusions: std::collections::BTreeMap<String, u32>,
}

/// Invert Window.result at its original precision. With at most a million
/// observations the rounded rate identifies at most one integer count.
fn hit_count(text: &str, n: u32) -> Option<u32> {
    let rate = metric(text)?;
    if !(1..=1_000_000).contains(&n) || rate.negative || !rate.within_unit() {
        return None;
    }
    if rate.digits.is_empty() {
        return Some(0);
    }
    // The smallest nonzero rate is 1E-6. Check the exponent before pow.
    if rate.width < -5 || rate.digits.len() > 34 {
        return None;
    }
    let scale = BigInt::from(10_u8).pow((34 - rate.width) as u32);
    let value = rate.digits.parse::<BigInt>().ok()? * 10_u128.pow(34 - rate.digits.len() as u32);
    let total = BigInt::from(n);
    let hits = rounded_quotient(&(&value * &total), &scale);
    // Do not just round fractional hit counts to the closest plausible one.
    if rounded_quotient(&(&hits * &scale), &total) != value {
        return None;
    }
    hits.to_u32()
}

impl EventFinding {
    fn pairs_match(&self) -> bool {
        let hits = |value: &Option<String>| hit_count(value.as_deref()?, self.evaluated);
        let (Some(a), Some(b)) = (hits(&self.hit_rate), hits(&self.baseline_rate)) else {
            return false;
        };
        let least = self.evaluated.saturating_sub(a + b);
        let most = self.evaluated - a.max(b);
        (least..=most).contains(&self.joint_misses)
    }

    fn verdict_matches(&self, p: &StudyProgress, r: &Request) -> bool {
        let mut rejected = false;
        for (text, bounded) in [(&self.score, true), (&self.mean_net_return, false)] {
            if let Some(text) = text {
                let Some(number) = metric(text) else {
                    return false;
                };
                if bounded && !number.within_unit() {
                    return false;
                }
                rejected |= number.negative || number.digits.is_empty();
            }
        }
        r.snapshot == "synthetic" || (p.verdict == "rejected") == rejected
    }

    pub(super) fn valid(&self, p: &StudyProgress, r: &Request) -> bool {
        let unit = |x: &str| bounds(x).is_some_and(|(negative, one)| !negative && one);
        p.accepted.contains(&self.chosen_lag)
            && (1..=r.trials).contains(&self.tied)
            && self.at_boundary
                == (r.lookbacks.first() == Some(&self.chosen_lag)
                    || r.lookbacks.last() == Some(&self.chosen_lag))
            // A fully excluded holdout is blocked/no_score with EventGaps.
            && self.evaluated > 0
            && u64::from(self.evaluated) + u64::from(self.excluded) <= 1_000_000
            && self.pairs_match()
            && self.overlapping <= self.excluded
            && self.checkpoint.is_some()
                == matches!(r.category.as_deref(), Some("macro" | "earnings" | "news"))
            && self.checkpoint.as_deref().is_none_or(hash_ok)
            && valid_exclusions(&self.exclusions, self.excluded)
            && self.exclusions.get("overlap").copied().unwrap_or(0) == self.overlapping
            && [&self.brier, &self.baseline_brier].iter().all(|s| {
                s.is_some() == (r.baseline.as_deref() == Some("matched-probability-v1"))
                    && s.as_deref().is_none_or(unit)
            })
            && self.mean_net_return.is_none()
                == matches!(r.category.as_deref(), Some("prediction" | "drawdown"))
            && self.score.is_some() == (self.evaluated >= self.chosen_lag)
            && self.verdict_matches(p,r)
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

fn valid_exclusions(reasons: &std::collections::BTreeMap<String, u32>, count: u32) -> bool {
    reasons.len() <= 32
        && reasons.iter().all(|(name, n)| {
            *n > 0
                && matches!(
                    name.as_str(),
                    "unsettled"
                        | "unscored"
                        | "missing_partition"
                        | "withdrawn"
                        | "insufficient_evidence"
                        | "untradable"
                        | "overlap"
                        | "expiry_mismatch"
                        | "iv_outside_quote"
                        | "self_report"
                        | "horizon_mismatch"
                        | "flat_surprise"
                        | "unchanged_decision"
                        | "outside_session"
                        | "incomplete_window"
                        | "missing_verified_first"
                        | "missing_comparable_snapshot"
                        | "non_point_value"
                        | "incomplete_tradable_window"
                )
        })
        && reasons.values().map(|n| u64::from(*n)).sum::<u64>() == u64::from(count)
}

/// Accepted receipt diagnostics only. No verdict, report or factor approval.
#[derive(Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct EventGaps {
    pub phase: String,
    pub evaluated: u32,
    pub excluded: u32,
    pub exclusions: std::collections::BTreeMap<String, u32>,
}

impl EventGaps {
    pub(super) fn valid(&self, p: &StudyProgress, r: &Request) -> bool {
        let count = u64::from(self.evaluated) + u64::from(self.excluded);
        r.schema == "research.v3"
            && p.status == "blocked"
            && p.reason == "no_score"
            && p.permission != "unknown"
            && p.conflicts == 0
            && p.pending.is_empty()
            && p.accepted.len() == r.trials as usize
            && (1..=1_000_000).contains(&count)
            && valid_exclusions(&self.exclusions, self.excluded)
            && match self.phase.as_str() {
                "holdout" => {
                    self.evaluated == 0
                        && u64::from(p.attempts)
                            > u64::from(r.trials) + u64::from(p.failures) + u64::from(p.duplicates)
                }
                "validation" => p.accepted.iter().all(|lag| self.evaluated < *lag),
                _ => false,
            }
    }
}
