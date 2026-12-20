//! A template names roles. Research assignments are evidence only and never
//! select an order instrument. A separate immutable binding selects every role.
use super::{Document, PaperStrategyPreview, Spec, decimal};
use crate::strategy_bundle::{InputFormat, parse, valid_recipe_id, valid_strategy_version};
use chrono::NaiveDate;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

type Roles = BTreeMap<String, String>;
type Invalid = (&'static str, &'static str);
const TARGET: &str = "target";

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Evidence {
    development: Vec<String>,
    pub(super) backtests: Vec<Backtest>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Backtest {
    id: String,
    kind: String,
    partition: String,
    start: String,
    end: String,
    spec_sha256: String,
    data_sha256: String,
    instruments: Roles,
    metrics: Metrics,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Metrics {
    bars: u32,
    fills: u32,
    initial_cash_usd: String,
    turnover_usd: String,
    fees_usd: String,
    net_return_bps: String,
    max_drawdown_bps: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    sharpe: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    slippage_bps: Option<String>,
}

fn digest(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
}

fn instrument(value: &str, asset: &str) -> bool {
    let Some((ticker, venue)) = value.rsplit_once('.') else {
        return false;
    };
    if crate::radar::is_reference_index(ticker) {
        asset == "index" && venue == "INDEX"
    } else {
        matches!(asset, "stock" | "etf")
            && super::super::compile::paper_instrument_valid(value)
            && !ticker.starts_with("VX-")
    }
}

fn assignment(inputs: &Roles, assigned: &Roles) -> bool {
    // A second venue spelling of the same ticker is not another observation.
    let mut seen = BTreeSet::new();
    inputs.len() == assigned.len()
        && inputs.iter().all(|(role, asset)| {
            assigned.get(role).is_some_and(|value| {
                instrument(value, asset) && seen.insert(value.split('.').next())
            })
        })
}

fn valid_date(value: &str) -> Option<NaiveDate> {
    let date = NaiveDate::parse_from_str(value, "%Y-%m-%d").ok()?;
    (value.len() == 10 && date.to_string() == value).then_some(date)
}

impl Backtest {
    fn valid(&self, inputs: &Roles, logic: &str) -> bool {
        let m = &self.metrics;
        valid_recipe_id(&self.id)
            && matches!(self.kind.as_str(), "historical" | "synthetic")
            && matches!(
                self.partition.as_str(),
                "train" | "validation" | "out_of_sample" | "stress"
            )
            && valid_date(&self.start)
                .zip(valid_date(&self.end))
                .is_some_and(|(a, b)| a <= b)
            && self.spec_sha256 == logic
            && digest(&self.data_sha256)
            && assignment(inputs, &self.instruments)
            && m.bars > 0
            && decimal(&m.initial_cash_usd, false).is_some_and(|n| n > Decimal::ZERO)
            && decimal(&m.turnover_usd, false).is_some()
            && decimal(&m.fees_usd, false).is_some()
            && decimal(&m.net_return_bps, true).is_some()
            && decimal(&m.max_drawdown_bps, false).is_some_and(|n| n <= Decimal::from(10_000))
            && m.sharpe
                .as_deref()
                .is_none_or(|n| decimal(n, true).is_some())
            && m.slippage_bps
                .as_deref()
                .is_none_or(|n| decimal(n, false).is_some())
    }
}

pub(super) fn validate(
    spec: &Spec,
    evidence: Option<&Evidence>,
    logic: Option<&str>,
) -> Result<String, Invalid> {
    let Some(logic) = logic else {
        if spec
            .instrument_id
            .as_deref()
            .is_some_and(super::super::compile::paper_instrument_valid)
            && matches!(spec.asset.as_deref(), Some("stock" | "etf"))
            && spec.inputs.is_none()
            && evidence.is_none()
            && spec.factors.values().all(|f| f.input.is_none())
        {
            return Ok(spec.asset.clone().expect("validated legacy asset"));
        }
        return Err((
            "/spec/instrument_id",
            "Choose a US stock or ETF and primary exchange for v1",
        ));
    };
    let invalid = (
        "/spec/inputs",
        "Declare a target and up to three references, at most three equities total. Omit fixed instruments.",
    );
    let inputs = spec.inputs.as_ref().ok_or(invalid)?;
    let target = inputs.get(TARGET).ok_or(invalid)?;
    if spec.instrument_id.is_some()
        || spec.asset.is_some()
        || inputs.len() > 4
        || inputs.values().filter(|asset| *asset != "index").count() > 3
        || !matches!(target.as_str(), "stock" | "etf")
        || inputs.iter().any(|(role, asset)| {
            !valid_recipe_id(role)
                || role == "constructor"
                || role == "prototype"
                || !matches!(asset.as_str(), "stock" | "etf" | "index")
        })
    {
        return Err(invalid);
    }
    let mut used = BTreeSet::from([TARGET]);
    for factor in spec.factors.values() {
        let input = factor.input.as_deref().ok_or(invalid)?;
        let asset = inputs.get(input).ok_or(invalid)?;
        if asset == "index"
            && matches!(
                factor.method.as_str(),
                "volume_ratio_bps" | "vwap_distance_bps" | "money_flow_bps"
            )
        {
            return Err(("/spec/factors", "Index levels have no trade volume"));
        }
        used.insert(input);
    }
    if used.len() != inputs.len() {
        return Err(("/spec/inputs", "Remove unused reference roles"));
    }
    let evidence = evidence.ok_or((
        "/evidence",
        "Provide development instruments and a backtest list, empty if unknown",
    ))?;
    let dev = &evidence.development;
    if dev.len() > 128
        || dev.iter().collect::<BTreeSet<_>>().len() != dev.len()
        || dev
            .iter()
            .any(|i| !instrument(i, "stock") && !instrument(i, "index"))
    {
        return Err((
            "/evidence/development",
            "List distinct equity or reference index identifiers",
        ));
    }
    let mut ids = BTreeSet::new();
    if evidence.backtests.len() > 32
        || evidence
            .backtests
            .iter()
            .any(|r| !ids.insert(&r.id) || !r.valid(inputs, logic))
    {
        return Err((
            "/evidence/backtests",
            "Check unique IDs, dates, all assignments, logic and data digests, and exact metrics",
        ));
    }
    Ok(target.clone())
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Binding {
    #[serde(rename = "apiVersion")]
    api_version: String,
    kind: String,
    id: String,
    version: String,
    strategy_sha256: String,
    instruments: Roles,
    backtest_id: Option<String>,
}

/// This is a local input to the existing approval workflow, never a publication.
#[derive(Serialize)]
pub struct BoundPaperPlan {
    strategy: PaperStrategyPreview,
    canonical: String,
    plan_sha256: String,
    evidence: &'static str,
}

/// A named run must match *every* role, even for an explicitly experimental run.
/// No match or only synthetic data needs a separate opt-in when pinning locally.
pub fn bind_paper(root: &Path, bytes: &[u8]) -> Result<BoundPaperPlan, &'static str> {
    const INVALID: &str = "invalid_paper_binding";
    if bytes.len() > 4096 {
        return Err(INVALID);
    }
    let mut parsed = parse::parse(bytes, InputFormat::Json)
        .map_err(|_| INVALID)?
        .value;
    parsed.sort_all_objects();
    let requested: Binding = serde_json::from_value(parsed.clone()).map_err(|_| INVALID)?;
    if serde_json::to_value(&requested).ok().as_ref() != Some(&parsed)
        || requested.api_version != "fertile.finance/paper-binding/v1"
        || requested.kind != "PaperBinding"
        || !valid_strategy_version(&requested.id, &requested.version)
        || requested.id.len() > 96
        || !digest(&requested.strategy_sha256)
    {
        return Err(INVALID);
    }
    let strategy = crate::paper_strategies::get_version(root, &requested.id, &requested.version)
        .map_err(crate::paper_strategies::LibraryError::code)?;
    if strategy.strategy.content_sha256 != requested.strategy_sha256 {
        return Err("strategy_digest_mismatch");
    }
    if strategy.strategy.verified_at_ms.is_none() {
        return Err("strategy_not_verified");
    }
    let doc: Document = serde_json::from_str(&strategy.canonical).map_err(|_| INVALID)?;
    let inputs = doc.spec.inputs.ok_or(INVALID)?;
    if !assignment(&inputs, &requested.instruments) {
        return Err(INVALID);
    }
    let evidence = if let Some(run) = requested.backtest_id {
        let tests = doc.evidence.ok_or(INVALID)?.backtests;
        let matching = tests
            .iter()
            .find(|r| r.id == run && r.instruments == requested.instruments)
            .ok_or("paper_backtest_mismatch")?;
        if matching.kind == "historical" {
            "historical"
        } else {
            "synthetic"
        }
    } else {
        "unmatched"
    };
    let canonical = parsed.to_string();
    let plan_sha256 = format!("{:x}", Sha256::digest(canonical.as_bytes()));
    Ok(BoundPaperPlan {
        strategy,
        canonical,
        plan_sha256,
        evidence,
    })
}
