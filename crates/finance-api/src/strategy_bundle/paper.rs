//! A minute plan is data, never executable code. The CLI, API and runtime use
//! this compiler before accepting a plan. No account or order permissions fit
//! in the document, and the approval digest covers every field.
use super::{Diagnostic, InputFormat, diagnostic, parse, valid_recipe_id, valid_strategy_version};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use utoipa::ToSchema;

mod roles;
pub use roles::{BoundPaperPlan, bind_paper};

pub const PAPER_MAX_BYTES: usize = 32 * 1024;

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Document {
    #[serde(rename = "apiVersion")]
    api_version: String,
    kind: String,
    metadata: Metadata,
    #[serde(skip_serializing_if = "Option::is_none")]
    evidence: Option<roles::Evidence>,
    spec: Spec,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Metadata {
    id: String,
    version: String,
    title: String,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Spec {
    #[serde(skip_serializing_if = "Option::is_none")]
    instrument_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    asset: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    inputs: Option<BTreeMap<String, String>>,
    factors: BTreeMap<String, Factor>,
    sleeves: Vec<Sleeve>,
    risk: Risk,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Factor {
    #[serde(skip_serializing_if = "Option::is_none")]
    input: Option<String>,
    #[serde(rename = "use")]
    method: String,
    bars: u16,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Sleeve {
    id: String,
    shares: u16,
    entry: Vote,
    exit: Vote,
    stop_bps: u16,
    trail_bps: u16,
    take_bps: u16,
    max_hold_bars: u16,
    cooldown_bars: u16,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Vote {
    at_least: u16,
    rules: Vec<Condition>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Condition {
    factor: String,
    op: String,
    threshold: String,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Risk {
    max_shares: u16,
    max_position_usd: String,
    min_volume: String,
    max_range_bps: u16,
    max_gap_bps: u16,
    max_drawdown_bps: u16,
    max_entries_per_session: u16,
    open_delay_bars: u16,
    flatten_before_close: u16,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct PaperStrategyVersion {
    pub id: String,
    pub version: String,
    pub title: String,
    /// Only legacy plans carry a fixed instrument.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub instrument_id: Option<String>,
    /// Digest of the reusable logic, independent of research metadata.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub spec_sha256: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reference_count: Option<u16>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub backtest_count: Option<u16>,
    pub asset: String,
    pub factor_count: u16,
    pub sleeve_count: u16,
    pub warmup_bars: u16,
    pub max_shares: u16,
    pub max_position_usd: String,
    #[schema(pattern = r"^[0-9a-f]{64}$")]
    pub content_sha256: String,
    /// Last verified read of this exact object, not an activation or a lease.
    pub verified_at_ms: Option<i64>,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct PaperStrategyPreview {
    pub(crate) strategy: PaperStrategyVersion,
    /// Sorted compact JSON, including metadata. SHA-256 covers its UTF-8 bytes.
    pub(crate) canonical: String,
    /// Cash-index roots recognized by this compiler. Only for v2 preflight,
    /// never a watchlist, permission, or part of the canonical document.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) supported_index_roots: Option<Vec<String>>,
}

fn decimal(text: &str, signed: bool) -> Option<Decimal> {
    let raw = if signed {
        text.strip_prefix('-').unwrap_or(text)
    } else {
        text
    };
    let (whole, fraction) = raw
        .split_once('.')
        .map_or((raw, None), |(w, f)| (w, Some(f)));
    if !(1..=10).contains(&whole.len())
        || (whole.starts_with('0') && whole.len() > 1)
        || !whole.bytes().all(|c| c.is_ascii_digit())
        || fraction
            .is_some_and(|s| !(1..=8).contains(&s.len()) || !s.bytes().all(|c| c.is_ascii_digit()))
    {
        return None;
    }
    Decimal::from_str_exact(text).ok()
}

pub fn compile_paper(
    bytes: &[u8],
    format: InputFormat,
) -> Result<PaperStrategyPreview, Diagnostic> {
    if bytes.len() > PAPER_MAX_BYTES {
        return Err(Diagnostic {
            code: "PAPER_TOO_LARGE",
            path: String::new(),
            location: super::Location { line: 1, column: 1 },
            message: "Paper strategies are limited to 32 KiB".into(),
        });
    }
    let mut parsed = parse::parse(bytes, format)?;
    parsed.value.sort_all_objects();
    let invalid = |path: &str, message: &'static str| {
        diagnostic(&parsed, path, "INVALID_PAPER_STRATEGY", message)
    };
    let doc: Document = serde_json::from_value(parsed.value.clone()).map_err(|_| {
        invalid(
            "",
            "Check PaperStrategy fields and types. Use quoted decimal strings.",
        )
    })?;
    // Serde can also decode named structs from positional sequences.
    // Every downstream reader expects named fields, including nested ones.
    if serde_json::to_value(&doc).ok().as_ref() != Some(&parsed.value) {
        return Err(invalid(
            "",
            "Use named object fields for each PaperStrategy section",
        ));
    }
    let meta = doc.metadata;
    let spec = doc.spec;
    let template = match doc.api_version.as_str() {
        "fertile.finance/paper-strategy/v1" if doc.kind == "PaperStrategy" => false,
        "fertile.finance/paper-strategy/v2" if doc.kind == "PaperStrategy" => true,
        _ => return Err(invalid("/kind", "Expected PaperStrategy v1 or v2")),
    };
    if !valid_strategy_version(&meta.id, &meta.version)
        || meta.id.len() > 96
        || meta.title.trim().is_empty()
        || meta.title.chars().count() > 128
        || meta.title.chars().any(char::is_control)
    {
        return Err(invalid(
            "/metadata",
            "Use a lowercase strategy ID, numeric x.y.z version and a short title",
        ));
    }
    if !(1..=24).contains(&spec.factors.len()) || !(1..=8).contains(&spec.sleeves.len()) {
        return Err(invalid("/spec", "Require 1..24 factors and 1..8 sleeves"));
    }
    let spec_sha256 =
        template.then(|| format!("{:x}", Sha256::digest(parsed.value["spec"].to_string())));
    let asset = roles::validate(&spec, doc.evidence.as_ref(), spec_sha256.as_deref())
        .map_err(|(path, message)| invalid(path, message))?;
    let mut warmup = 0;
    for (name, f) in &spec.factors {
        if !valid_recipe_id(name)
            || !(1..=240).contains(&f.bars)
            || !matches!(
                f.method.as_str(),
                "return_bps"
                    | "efficiency_bps"
                    | "breakout_bps"
                    | "drawdown_bps"
                    | "vwap_distance_bps"
                    | "volume_ratio_bps"
                    | "range_position_bps"
                    | "true_range_bps"
                    | "money_flow_bps"
                    | "downside_bps"
                    | "slope_bps"
                    | "rsi_bps"
            )
            || (f.method == "slope_bps" && f.bars < 2)
        {
            return Err(invalid(
                &format!("/spec/factors/{name}"),
                "Check the factor name, method and 1..240 bar period (slope needs 2)",
            ));
        }
        // Every series has access to a prior close for the first bar.
        warmup = warmup.max(f.bars + 1);
    }
    let mut names = BTreeSet::new();
    let mut used = BTreeSet::new();
    let mut crosses = false;
    for (i, leg) in spec.sleeves.iter().enumerate() {
        let path = format!("/spec/sleeves/{i}");
        if !valid_recipe_id(&leg.id)
            || !names.insert(&leg.id)
            || !(1..=1000).contains(&leg.shares)
            || !(1..=390).contains(&leg.max_hold_bars)
            || leg.cooldown_bars > 390
            || [leg.stop_bps, leg.trail_bps, leg.take_bps]
                .iter()
                .any(|v| !(1..=10000).contains(v))
        {
            return Err(invalid(
                &path,
                "Check the unique sleeve ID, shares, holding period, cooldown and stops",
            ));
        }
        for (key, vote) in [("entry", &leg.entry), ("exit", &leg.exit)] {
            let vote_path = format!("{path}/{key}");
            if !(1..=12).contains(&vote.rules.len())
                || !(1..=vote.rules.len()).contains(&usize::from(vote.at_least))
            {
                return Err(invalid(
                    &vote_path,
                    "Require 1..12 rules and an attainable vote count",
                ));
            }
            let mut distinct = BTreeSet::new();
            for (j, rule) in vote.rules.iter().enumerate() {
                let value = decimal(&rule.threshold, true);
                if !spec.factors.contains_key(&rule.factor)
                    || !matches!(
                        rule.op.as_str(),
                        "gt" | "lt" | "gte" | "lte" | "cross_up" | "cross_down"
                    )
                    || value.is_none_or(|d| d.abs() > Decimal::from(1_000_000))
                    || !distinct.insert((&rule.factor, &rule.op, value))
                {
                    return Err(invalid(
                        &format!("{vote_path}/rules/{j}"),
                        "Check the factor reference, operator, unique rule and quoted threshold",
                    ));
                }
                used.insert(&rule.factor);
                crosses |= rule.op.starts_with("cross_");
            }
        }
    }
    if used.len() != spec.factors.len() {
        return Err(invalid("/spec/factors", "Remove unused factors"));
    }
    let risk = spec.risk;
    warmup += u16::from(crosses);
    if !(1..=1000).contains(&risk.max_shares)
        || decimal(&risk.max_position_usd, false)
            .is_none_or(|v| v <= Decimal::ZERO || v.scale() > 2)
        || decimal(&risk.min_volume, false).is_none_or(|v| v <= Decimal::ZERO)
        || [risk.max_range_bps, risk.max_gap_bps, risk.max_drawdown_bps]
            .iter()
            .any(|v| !(1..=10000).contains(v))
        || !(1..=390).contains(&risk.max_entries_per_session)
        || risk.open_delay_bars > 389
        || !(1..=60).contains(&risk.flatten_before_close)
        || warmup.max(risk.open_delay_bars + 1) >= 390 - risk.flatten_before_close
    {
        return Err(invalid(
            "/spec/risk",
            "Check positive risk limits and a reachable regular-session entry window",
        ));
    }
    let canonical = parsed.value.to_string();
    if canonical.len() > PAPER_MAX_BYTES {
        return Err(invalid("", "Canonical paper strategy exceeds 32 KiB"));
    }
    let content_sha256 = format!("{:x}", Sha256::digest(canonical.as_bytes()));
    Ok(PaperStrategyPreview {
        supported_index_roots: spec.inputs.as_ref().map(|_| {
            crate::radar::REFERENCE_INDEX_ROOTS
                .iter()
                .map(|root| (*root).to_owned())
                .collect()
        }),
        strategy: PaperStrategyVersion {
            id: meta.id,
            version: meta.version,
            title: meta.title,
            spec_sha256,
            reference_count: spec.inputs.as_ref().map(|inputs| (inputs.len() - 1) as u16),
            backtest_count: doc.evidence.as_ref().map(|e| e.backtests.len() as u16),
            instrument_id: spec.instrument_id,
            asset,
            factor_count: spec.factors.len() as u16,
            sleeve_count: spec.sleeves.len() as u16,
            warmup_bars: warmup,
            max_shares: risk.max_shares,
            max_position_usd: risk.max_position_usd,
            content_sha256,
            verified_at_ms: None,
        },
        canonical,
    })
}
