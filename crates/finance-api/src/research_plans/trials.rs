//! Exact validation of observed validation scores and per-epoch measurements.
//! Some SDK scores have more than 32 decimal places. Preserve the source text.
use super::*;
use crate::read_values::{compare, display_text, within_unit};
use regex::Regex;
use std::{collections::BTreeSet, sync::LazyLock};

static NUMBER: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^-?(?:0|[1-9][0-9]{0,47})(?:\.[0-9]{1,80})?$").unwrap());
static KEY: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"^[a-z][a-z0-9_]{0,63}$").unwrap());

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(try_from = "String")]
#[schema(value_type=String,pattern=r"^-?(?:0|[1-9][0-9]{0,47})(?:\.[0-9]{1,80})?$")]
pub struct TrialDecimalText(String);

impl TryFrom<String> for TrialDecimalText {
    type Error = &'static str;
    fn try_from(value: String) -> std::result::Result<Self, Self::Error> {
        if NUMBER.is_match(&value) && !(value.starts_with('-') && compare(&value, "0").is_eq()) {
            Ok(Self(value))
        } else {
            Err("Expected a fixed-point validation measurement")
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct TrialHistogramBin {
    pub lower: TrialDecimalText,
    pub upper: TrialDecimalText,
    pub count: u32,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct TopTrial {
    pub trial_index: u32,
    pub score: TrialDecimalText,
    pub parameters: BTreeMap<String, String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct EpochLoss {
    pub epoch: u32,
    pub train_loss: TrialDecimalText,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub validation_loss: Option<TrialDecimalText>,
}

fn parameter(request: &v4::V4Request, key: &str, value: &str) -> bool {
    if !KEY.is_match(key)
        || !display_text(key, 64)
        || !value.is_ascii()
        || !display_text(value, 128)
    {
        return false;
    }
    if request
        .search_space
        .param_grid
        .get(key)
        .is_some_and(|v| v.iter().any(|x| x == value))
    {
        return true;
    }
    if request.task_type != "factor_combination_search" || !NUMBER.is_match(value) {
        return false;
    }
    if let Some(index) = key.strip_prefix("weight_") {
        return index
            .parse::<usize>()
            .is_ok_and(|i| i < request.factor_refs.len() && i.to_string() == index)
            && within_unit(value);
    }
    match key {
        "rebalance_horizon" => value.parse::<u16>().is_ok_and(|n| (1..=252).contains(&n)),
        "threshold" | "turnover_penalty" | "shrinkage" => !value.starts_with('-'),
        _ => false,
    }
}

// The SDK's existing v4 manifest fixes the selected scalar at 12 decimal
// places. Validate that rounding exactly without changing the trial text.
fn rounded_12(text: &str) -> Option<i128> {
    let abs = text.trim_start_matches('-');
    let (whole, tail) = abs.split_once('.').unwrap_or((abs, ""));
    if whole.len() > 18 {
        return None;
    }
    let padded = format!("{tail:0<12}");
    let (fraction, rest) = padded.split_at(12);
    let mut ticks = format!("{whole}{fraction}").parse::<i128>().ok()?;
    if let Some((first, rest)) = rest.as_bytes().split_first() {
        let above =
            *first > b'5' || *first == b'5' && (ticks % 2 != 0 || rest.iter().any(|d| *d != b'0'));
        ticks += i128::from(above);
    }
    Some(if text.starts_with('-') { -ticks } else { ticks })
}

// A constant or sub-32-tick range uses a full set of one-tick bins.
// Validate the expanded frame at the source scale without rounding. All
// other histograms must still carry their exact observed extrema.
fn expanded_frame(bins: &[TrialHistogramBin]) -> bool {
    use num_bigint_dig::BigInt;
    if bins.len() != 32 {
        return false;
    }
    let first = &bins[0].lower.0;
    let Some((_, tail)) = first.split_once('.') else {
        return false;
    };
    let ticks = |value: &str| {
        value
            .split_once('.')
            .filter(|(_, fraction)| fraction.len() == tail.len())?;
        value.replace('.', "").parse::<BigInt>().ok()
    };
    let Some(start) = ticks(first) else {
        return false;
    };
    bins.iter().enumerate().all(|(i, bin)| {
        ticks(&bin.lower.0) == Some(&start + i as u32)
            && ticks(&bin.upper.0) == Some(&start + (i + 1) as u32)
    })
}

fn matches_primary(value: &str, primary: &str, sdk: bool) -> bool {
    compare(value, primary).is_eq()
        || (sdk
            && rounded_12(value).is_some_and(|ticks| Some(ticks) == rounded_12(primary))
            && primary
                .split_once('.')
                .is_none_or(|(_, f)| f.trim_end_matches('0').len() <= 12))
}

fn scores(
    bins: &[TrialHistogramBin],
    top: &[TopTrial],
    accepted: &[u32],
    req: &v4::V4Request,
    primary: &str,
    sdk: bool,
) -> bool {
    if bins.is_empty() {
        return top.is_empty();
    }
    if top.is_empty()
        || !((24..=64).contains(&bins.len())
            || bins.len() == 1 && compare(&bins[0].lower.0, &bins[0].upper.0).is_eq())
    {
        return false;
    }
    let mut mass = 0_u64;
    let mut remaining = Vec::new();
    for (i, bin) in bins.iter().enumerate() {
        let order = compare(&bin.lower.0, &bin.upper.0);
        if order.is_gt()
            || req.objective.primary_metric == "rank_ic"
                && (!within_unit(&bin.lower.0) || !within_unit(&bin.upper.0))
            || req.objective.primary_metric == "validation_huber_loss"
                && bin.lower.0.starts_with('-')
            || order.is_eq() && bins.len() > 1
            || i > 0 && !compare(&bins[i - 1].upper.0, &bin.lower.0).is_eq()
        {
            return false;
        }
        mass += u64::from(bin.count);
        remaining.push(bin.count);
    }
    if mass > accepted.len() as u64 || top.len() != mass.min(16) as usize {
        return false;
    }
    let best = &top[0].score.0;
    let descending = req.objective.direction == "maximize";
    let extreme = if descending {
        &bins[bins.len() - 1].upper.0
    } else {
        &bins[0].lower.0
    };
    let padded = bins[0].count == 0
        || bins.last().is_some_and(|b| b.count == 0)
        || !compare(best, extreme).is_eq();
    if padded && !expanded_frame(bins) || !matches_primary(best, primary, sdk) {
        return false;
    }
    let mut seen = BTreeSet::new();
    for (i, trial) in top.iter().enumerate() {
        let score = &trial.score.0;
        if !accepted.contains(&trial.trial_index)
            || !seen.insert(trial.trial_index)
            || trial.parameters.len() > 260
            || !trial.parameters.iter().all(|(k, v)| parameter(req, k, v))
            || req.objective.primary_metric == "rank_ic" && !within_unit(score)
            || req.objective.primary_metric == "validation_huber_loss" && score.starts_with('-')
        {
            return false;
        }
        if i > 0 {
            let previous = &top[i - 1];
            let order = compare(&previous.score.0, score);
            if order.is_eq() && previous.trial_index > trial.trial_index
                || order.is_lt() && descending
                || order.is_gt() && !descending
            {
                return false;
            }
        }
        let Some(index) = bins.iter().enumerate().position(|(j, b)| {
            !compare(score, &b.lower.0).is_lt()
                && (compare(score, &b.upper.0).is_lt()
                    || j + 1 == bins.len() && compare(score, &b.upper.0).is_eq())
        }) else {
            return false;
        };
        if i == 0
            && (if descending {
                &bins[index + 1..]
            } else {
                &bins[..index]
            })
            .iter()
            .any(|b| b.count != 0)
        {
            return false;
        }
        if remaining[index] == 0 {
            return false;
        }
        remaining[index] -= 1;
    }
    true
}

pub(super) fn valid(
    finding: &v4::MatrixFinding,
    req: &v4::V4Request,
    accepted: &[u32],
    sdk: bool,
) -> bool {
    let curve = &finding.loss_curve;
    let mut validation = curve.iter().filter_map(|row| row.validation_loss.as_ref());
    if sdk && finding.trial_score_histogram.is_empty() && accepted != [1]
        || validation.clone().next().is_some()
            && !validation.any(|v| matches_primary(&v.0, &finding.primary_metric_value, sdk))
        || accepted.is_empty()
        || accepted.len() > req.search_space.trials as usize
        || !accepted.windows(2).all(|p| p[0] < p[1])
        || accepted
            .iter()
            .any(|i| !(1..=req.search_space.trials).contains(i))
        || curve.len() > 256
        || (!curve.is_empty() && req.task_type != "deep_learning_factor")
        || (curve.is_empty() && finding.trial_score_histogram.is_empty())
        || !curve.windows(2).all(|p| p[0].epoch < p[1].epoch)
        || curve.iter().any(|point| {
            !(1..=256).contains(&point.epoch)
                || point.train_loss.0.starts_with('-')
                || point
                    .validation_loss
                    .as_ref()
                    .is_some_and(|v| v.0.starts_with('-'))
        })
    {
        return false;
    }
    scores(
        &finding.trial_score_histogram,
        &finding.top_trials,
        accepted,
        req,
        &finding.primary_metric_value,
        sdk,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    fn point(value: &str) -> TrialDecimalText {
        TrialDecimalText::try_from(value.to_owned()).unwrap()
    }

    #[test]
    fn guarded_density_edges_and_constants_preserve_real_sample_mass() {
        let (request, _, _) = v4::synthetic_v4_pair("factor_mining", 4_102_444_800).unwrap();
        let top = |i, value: &str| TopTrial {
            trial_index: i,
            score: point(value),
            parameters: BTreeMap::new(),
        };
        let best = [top(1, "0.64"), top(2, "0")];
        for length in [23_u32, 24, 32, 64, 65] {
            let edge = |i| point(&format!("0.{:02}", 64 * i / length));
            let bins = (0..length)
                .map(|i| TrialHistogramBin {
                    lower: edge(i),
                    upper: edge(i + 1),
                    count: u32::from(i == 0 || i + 1 == length),
                })
                .collect::<Vec<_>>();
            assert_eq!(
                scores(&bins, &best, &[1, 2], &request, "0.64", false),
                (24..=64).contains(&length)
            );
        }
        let single = [top(1, "1")];
        let old = [TrialHistogramBin {
            lower: point("1"),
            upper: point("1.0"),
            count: 1,
        }];
        assert!(scores(&old, &single, &[1], &request, "1", false));
        let edge = |i| {
            if i == 32 {
                point("1.00000")
            } else {
                point(&format!("0.{:05}", 100_000 - 32 + i))
            }
        };
        let mut bins = (0..32)
            .map(|i| TrialHistogramBin {
                lower: edge(i),
                upper: edge(i + 1),
                count: u32::from(i == 31),
            })
            .collect::<Vec<_>>();
        assert!(scores(&bins, &single, &[1], &request, "1", false));
        bins[0].lower = point("0.00000");
        assert!(!scores(&bins, &single, &[1], &request, "1", false));
        let tiny = |i| point(&format!("0.{i:080}"));
        let bins = (0..32)
            .map(|i| TrialHistogramBin {
                lower: tiny(i),
                upper: tiny(i + 1),
                count: u32::from(i < 2),
            })
            .collect::<Vec<_>>();
        let adjacent = [top(1, &tiny(1).0), top(2, "0")];
        assert!(scores(&bins, &adjacent, &[1, 2], &request, "0", true));
        assert!(!scores(
            &bins,
            &[top(1, "0"), top(2, "0")],
            &[1, 2],
            &request,
            "0",
            true
        ));
    }

    #[test]
    fn sdk_rounding_is_half_even_and_preserves_adjacent_high_precision_scores() {
        assert_eq!(rounded_12("-1.0000000000005"), Some(-1_000_000_000_000));
        assert_eq!(rounded_12("0.00000000000150000000000000"), Some(2));
        assert_eq!(rounded_12("0.00000000000050000000000001"), Some(1));
        assert_eq!(
            rounded_12("0.09403575672401354599094938705282178"),
            Some(94_035_756_724)
        );
        for bad in ["-0", "-0.000", "1e-12", "NaN", "00.4", "+1"] {
            assert!(TrialDecimalText::try_from(bad.to_owned()).is_err());
        }
    }
}
