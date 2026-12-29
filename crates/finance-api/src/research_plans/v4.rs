//! Versioned `research.v4` matrix and GPU study plan protocol.
//! Preserves `research.v2` and `research.v3` byte-for-byte while supporting
//! pinned `ObjectRef` inputs, leak-free windows, exact `Decimal` cost/objective
//! contracts, sharded matrix execution, tolerance spot-checking, and GPU tier policies.

use super::{Problem, Result, StudyPreview, StudyProgress, evidence::parse_nanos, hash_ok};
use serde::{Deserialize, Deserializer, Serialize, de};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
};
use utoipa::ToSchema;

pub const SCHEMA_V4: &str = "research.v4";
pub const RESULT_SCHEMA_V4: &str = "research-v4-result.v1";
pub const MAX_V4_BYTES: usize = 65_536;

pub const TASK_TYPES: &[&str] = &[
    "factor_mining",
    "factor_correlation",
    "deep_learning_factor",
    "factor_combination_search",
];

pub const EXECUTION_VENUES: &[&str] = &["local_worker", "research_node", "hosted_colab"];

pub const MATRIX_LAYOUTS: &[&str] = &[
    "panel_chunked",
    "time_major",
    "asset_major",
    "symmetric_tiles",
];

pub const COMPUTE_DTYPES: &[&str] = &["decimal_exact", "float64", "float32"];
pub const GPU_TIERS: &[&str] = &["T4", "L4", "A100", "H100"];

const OBJECT_KINDS: &[&str] = &[
    "dataset_bars",
    "dataset_options",
    "dataset_macro",
    "library_card",
    "library_source",
    "factor_definition",
    "factor_panel",
    "factor_corr_matrix",
    "study_plan",
    "study_run",
    "model_artifact",
    "strategy_template",
    "strategy_binding",
    "backtest_report",
];

const UNIVERSE_KINDS: &[&str] = &[
    "dataset_bars",
    "dataset_options",
    "dataset_macro",
    "library_card",
    "library_source",
];
const DATASET_KINDS: &[&str] = &["dataset_bars", "dataset_options", "dataset_macro"];
const FACTOR_KINDS: &[&str] = &["factor_definition", "factor_panel"];

const MUTABLE_VERSIONS: &[&str] = &[
    "latest", "current", "head", "main", "master", "trunk", "tip", "mutable", "draft", "unpinned",
    "default", "*",
];

const ALLOWED_ARCHITECTURES: &[&str] = &[
    "ridge_linear_v1",
    "elastic_net_v1",
    "mlp_tabular_v1",
    "tcn_sequence_v1",
    "gru_sequence_v1",
];

const ALLOWED_WEIGHTS_FORMATS: &[&str] = &["safetensors", "canonical_json_weights"];

const FORBIDDEN_UNSAFE_TOKENS: &[&str] = &[
    ".pkl",
    ".pickle",
    ".pt",
    ".pth",
    ".ckpt",
    ".joblib",
    ".dill",
    ".cloudpickle",
    ".marshal",
    ".pyc",
    ".py",
    ".so",
    "pickle",
    "joblib",
    "torch.load",
    "eval(",
    "exec(",
    "__import__",
];

/// Strict JSON AST rejecting duplicate object keys and floating-point numbers at every depth.
#[derive(Clone, Debug)]
enum StrictJson {
    Null,
    Bool(bool),
    Int(i64),
    Uint(u64),
    Str(String),
    Array(Vec<Self>),
    Object(BTreeMap<String, Self>),
}

impl StrictJson {
    fn into_serde_value(self) -> serde_json::Value {
        match self {
            Self::Null => serde_json::Value::Null,
            Self::Bool(v) => serde_json::Value::Bool(v),
            Self::Int(v) => serde_json::Value::Number(v.into()),
            Self::Uint(v) => serde_json::Value::Number(v.into()),
            Self::Str(v) => serde_json::Value::String(v),
            Self::Array(items) => {
                serde_json::Value::Array(items.into_iter().map(Self::into_serde_value).collect())
            }
            Self::Object(map) => {
                let mut out = serde_json::Map::with_capacity(map.len());
                for (k, v) in map {
                    out.insert(k, v.into_serde_value());
                }
                serde_json::Value::Object(out)
            }
        }
    }
}

impl<'de> Deserialize<'de> for StrictJson {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        struct StrictVisitor;

        impl<'de> de::Visitor<'de> for StrictVisitor {
            type Value = StrictJson;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("canonical JSON value without floats or duplicate keys")
            }

            fn visit_bool<E: de::Error>(self, v: bool) -> std::result::Result<Self::Value, E> {
                Ok(StrictJson::Bool(v))
            }

            fn visit_i64<E: de::Error>(self, v: i64) -> std::result::Result<Self::Value, E> {
                Ok(StrictJson::Int(v))
            }

            fn visit_u64<E: de::Error>(self, v: u64) -> std::result::Result<Self::Value, E> {
                Ok(StrictJson::Uint(v))
            }

            fn visit_f64<E: de::Error>(self, _v: f64) -> std::result::Result<Self::Value, E> {
                Err(E::custom("floating-point JSON numbers are forbidden"))
            }

            fn visit_str<E: de::Error>(self, v: &str) -> std::result::Result<Self::Value, E> {
                if !v.is_ascii() || v.bytes().any(|b| b < 0x20 || b == 0x7f) {
                    return Err(E::custom("non-ASCII or control characters are forbidden"));
                }
                Ok(StrictJson::Str(v.to_owned()))
            }

            fn visit_string<E: de::Error>(self, v: String) -> std::result::Result<Self::Value, E> {
                self.visit_str(&v)
            }

            fn visit_none<E: de::Error>(self) -> std::result::Result<Self::Value, E> {
                Ok(StrictJson::Null)
            }

            fn visit_unit<E: de::Error>(self) -> std::result::Result<Self::Value, E> {
                Ok(StrictJson::Null)
            }

            fn visit_seq<A: de::SeqAccess<'de>>(
                self,
                mut seq: A,
            ) -> std::result::Result<Self::Value, A::Error> {
                let mut out = Vec::new();
                while let Some(elem) = seq.next_element::<StrictJson>()? {
                    out.push(elem);
                }
                Ok(StrictJson::Array(out))
            }

            fn visit_map<A: de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> std::result::Result<Self::Value, A::Error> {
                let mut out = BTreeMap::new();
                while let Some((key, val)) = map.next_entry::<String, StrictJson>()? {
                    if !key.is_ascii() || key.bytes().any(|b| b < 0x20 || b == 0x7f) {
                        return Err(de::Error::custom("non-ASCII JSON key"));
                    }
                    if out.insert(key, val).is_some() {
                        return Err(de::Error::custom("duplicate JSON key"));
                    }
                }
                Ok(StrictJson::Object(out))
            }
        }

        deserializer.deserialize_any(StrictVisitor)
    }
}

pub(super) fn parse_strict_object(s: &str, limit: usize) -> Result<serde_json::Value> {
    if s.len() > limit || !s.trim_start().starts_with('{') {
        return Err(Problem::Invalid);
    }
    let parsed: StrictJson = serde_json::from_str(s).map_err(|_| Problem::Invalid)?;
    if !matches!(parsed, StrictJson::Object(_)) {
        return Err(Problem::Invalid);
    }
    Ok(parsed.into_serde_value())
}

pub(super) fn is_v4_candidate(s: &str) -> bool {
    if s.len() > MAX_V4_BYTES || !s.trim_start().starts_with('{') {
        return false;
    }
    #[derive(Deserialize)]
    struct SchemaPeek {
        schema: Option<String>,
    }
    serde_json::from_str::<SchemaPeek>(s)
        .ok()
        .and_then(|p| p.schema)
        .is_some_and(|schema| schema == SCHEMA_V4)
}

/// Canonical sorting serializer independent of `serde_json`'s `preserve_order` feature.
fn canonical_json_value(value: &serde_json::Value, out: &mut String) -> Result<()> {
    match value {
        serde_json::Value::Null => out.push_str("null"),
        serde_json::Value::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
        serde_json::Value::Number(n) => {
            if n.is_f64() {
                return Err(Problem::Invalid);
            }
            out.push_str(&n.to_string());
        }
        serde_json::Value::String(s) => {
            if !s.is_ascii() || s.bytes().any(|b| b < 0x20 || b == 0x7f) {
                return Err(Problem::Invalid);
            }
            out.push_str(&serde_json::to_string(s).map_err(|_| Problem::Invalid)?);
        }
        serde_json::Value::Array(items) => {
            out.push('[');
            for (idx, item) in items.iter().enumerate() {
                if idx > 0 {
                    out.push(',');
                }
                canonical_json_value(item, out)?;
            }
            out.push(']');
        }
        serde_json::Value::Object(map) => {
            let mut sorted: Vec<(&String, &serde_json::Value)> = map.iter().collect();
            sorted.sort_by(|a, b| a.0.cmp(b.0));
            out.push('{');
            for (idx, (k, v)) in sorted.iter().enumerate() {
                if idx > 0 {
                    out.push(',');
                }
                out.push_str(&serde_json::to_string(k).map_err(|_| Problem::Invalid)?);
                out.push(':');
                canonical_json_value(v, out)?;
            }
            out.push('}');
        }
    }
    Ok(())
}

pub(super) fn to_canonical_json<T: Serialize>(item: &T) -> Result<String> {
    let val = serde_json::to_value(item).map_err(|_| Problem::Invalid)?;
    let mut out = String::new();
    canonical_json_value(&val, &mut out)?;
    Ok(out)
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(untagged)]
pub enum PinnedVersion {
    Int(u32),
    Text(String),
}

impl PinnedVersion {
    pub fn key(&self) -> String {
        match self {
            Self::Int(v) => v.to_string(),
            Self::Text(s) => s.clone(),
        }
    }

    pub fn valid(&self) -> bool {
        match self {
            Self::Int(v) => (1..=i32::MAX as u32).contains(v),
            Self::Text(s) => valid_pinned_version_str(s),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct CanonicalObjectRef {
    pub kind: String,
    pub id: String,
    pub version: PinnedVersion,
    pub digest: String,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(untagged)]
enum ObjectRefWire {
    Object(CanonicalObjectRef),
    Uri(String),
}

impl CanonicalObjectRef {
    fn parse_uri(uri: &str) -> Result<Self> {
        let rest = uri.strip_prefix("fertile://").ok_or(Problem::Invalid)?;
        let (left, digest) = rest.split_once('#').ok_or(Problem::Invalid)?;
        let (kind_and_id, ver_str) = left.split_once('@').ok_or(Problem::Invalid)?;
        let (kind, id) = kind_and_id.split_once('/').ok_or(Problem::Invalid)?;
        if ver_str.is_empty() {
            return Err(Problem::Invalid);
        }
        let version = if is_pos_int_digits(ver_str) {
            let n = ver_str.parse::<u32>().map_err(|_| Problem::Invalid)?;
            PinnedVersion::Int(n)
        } else {
            PinnedVersion::Text(ver_str.to_owned())
        };
        Ok(Self {
            kind: kind.to_owned(),
            id: id.to_owned(),
            version,
            digest: digest.to_owned(),
        })
    }

    pub fn identity_slot(&self) -> (String, String, String) {
        (self.kind.clone(), self.id.clone(), self.version.key())
    }

    pub fn validate(&self, allowed_kinds: &[&str]) -> bool {
        OBJECT_KINDS.contains(&self.kind.as_str())
            && allowed_kinds.contains(&self.kind.as_str())
            && valid_object_id(&self.id)
            && !contains_holdout_token(&self.id)
            && self
                .id
                .split('/')
                .all(|s| crate::read_values::display_text(s, 64) && !has_unsafe_token(s))
            && self.version.valid()
            && valid_prefixed_sha256(&self.digest)
    }
}

fn deserialize_ref<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<CanonicalObjectRef, D::Error> {
    let wire = ObjectRefWire::deserialize(deserializer)?;
    match wire {
        ObjectRefWire::Object(obj) => Ok(obj),
        ObjectRefWire::Uri(uri) => CanonicalObjectRef::parse_uri(&uri)
            .map_err(|_| de::Error::custom("invalid ObjectRef URI")),
    }
}

fn deserialize_ref_vec<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<Vec<CanonicalObjectRef>, D::Error> {
    let wires = Vec::<ObjectRefWire>::deserialize(deserializer)?;
    let mut out = Vec::with_capacity(wires.len());
    for wire in wires {
        match wire {
            ObjectRefWire::Object(obj) => out.push(obj),
            ObjectRefWire::Uri(uri) => out.push(
                CanonicalObjectRef::parse_uri(&uri)
                    .map_err(|_| de::Error::custom("invalid ObjectRef URI"))?,
            ),
        }
    }
    Ok(out)
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct WindowSpan {
    pub start_ns: String,
    pub end_ns: String,
    pub bars: u32,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct StudyWindowsV4 {
    pub train: WindowSpan,
    pub validation: WindowSpan,
    pub bar_interval_ns: String,
    pub label_horizon_bars: u32,
    pub purge_bars: u32,
    pub embargo_bars: u32,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct CostModelV4 {
    pub commission_bps: String,
    pub slippage_bps: String,
    pub borrow_bps_annual: String,
    pub min_trade_notional: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct SearchSpaceV4 {
    pub method: String,
    pub seed: u32,
    pub trials: u32,
    pub batch_size: u32,
    pub param_grid: BTreeMap<String, Vec<String>>,
    pub architecture_id: Option<String>,
    pub weights_format: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct ConstraintsV4 {
    pub long_only: bool,
    pub max_turnover: String,
    pub max_pairwise_corr: String,
    pub min_single_weight: String,
    pub max_single_weight: String,
    pub min_coverage_ratio: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct ObjectiveV4 {
    pub primary_metric: String,
    pub direction: String,
    pub min_accept_threshold: String,
    pub weights: BTreeMap<String, String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct BudgetV4 {
    pub max_wall_seconds: u32,
    pub max_compute_units: String,
    pub max_attempts: u32,
    pub priority: u32,
    pub expires_at: i64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct VerificationPolicyV4 {
    pub mode: String,
    pub abs_tol: String,
    pub rel_tol: String,
    pub spotcheck_fraction: String,
    pub deterministic_seed: u32,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct MatrixModeV4 {
    pub layout: String,
    pub tensor_shape: [u32; 3],
    pub block_shape: [u32; 2],
    pub max_parallel_shards: u32,
    pub compute_dtype: String,
    pub verification_policy: VerificationPolicyV4,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct GpuPolicyV4 {
    pub estimated_vram_mb: u32,
    pub preferred_tiers: Vec<String>,
    pub allow_chunk_downsize: bool,
    pub min_block_shape: [u32; 2],
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct V4Request {
    pub schema: String,
    pub task_type: String,
    pub request_id: String,
    pub research_id: String,
    pub version: u32,
    pub as_of_ns: String,
    pub execution_venue: String,
    #[serde(deserialize_with = "deserialize_ref")]
    pub universe_ref: CanonicalObjectRef,
    #[serde(deserialize_with = "deserialize_ref_vec")]
    pub dataset_refs: Vec<CanonicalObjectRef>,
    #[serde(deserialize_with = "deserialize_ref_vec")]
    pub factor_refs: Vec<CanonicalObjectRef>,
    #[serde(deserialize_with = "deserialize_ref_vec")]
    pub corr_matrix_refs: Vec<CanonicalObjectRef>,
    #[serde(deserialize_with = "deserialize_ref_vec")]
    pub model_refs: Vec<CanonicalObjectRef>,
    pub windows: StudyWindowsV4,
    pub cost_model: CostModelV4,
    pub search_space: SearchSpaceV4,
    pub constraints: ConstraintsV4,
    pub objective: ObjectiveV4,
    pub budget: BudgetV4,
    pub matrix_mode: MatrixModeV4,
    pub compute: String,
    pub cpu_fallback: bool,
    pub gpu_policy: GpuPolicyV4,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct MatrixFinding {
    #[serde(
        default,
        deserialize_with = "super::projection_only",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub trial_score_histogram: Vec<super::trials::TrialHistogramBin>,
    #[serde(
        default,
        deserialize_with = "super::projection_only",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub top_trials: Vec<super::trials::TopTrial>,
    #[serde(
        default,
        deserialize_with = "super::projection_only",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub loss_curve: Vec<super::trials::EpochLoss>,
    pub schema: String,
    pub task_type: String,
    pub request_digest: String,
    pub completed_shards: u32,
    pub total_shards: u32,
    pub verification_mode: String,
    pub verification_passed: bool,
    pub max_abs_error: String,
    pub max_rel_error: String,
    pub primary_metric_name: String,
    pub primary_metric_value: String,
    pub net_return: Option<String>,
    pub rank_ic: Option<String>,
    pub turnover: Option<String>,
    pub emitted_refs: Vec<CanonicalObjectRef>,
    pub allocated_tier: String,
    pub estimated_vram_mb: u32,
    pub peak_vram_mb: u32,
    pub wall_seconds: u32,
    pub compute_units_charged: String,
    pub degradation_reason: String,
    pub execution_verification: String,
}

fn is_pos_int_digits(s: &str) -> bool {
    (1..=10).contains(&s.len())
        && !s.starts_with('0')
        && s.bytes().all(|b| b.is_ascii_digit())
        && s.parse::<u32>().is_ok_and(|n| n <= i32::MAX as u32)
}

fn valid_semver(s: &str) -> bool {
    let (core, pre) = s
        .split_once('-')
        .map_or((s, None), |(left, right)| (left, Some(right)));
    let parts: Vec<&str> = core.split('.').collect();
    if parts.len() != 3 || s == "0.0.0" {
        return false;
    }
    let part_ok = parts.iter().all(|p| {
        !p.is_empty()
            && p.len() <= 9
            && (p.len() == 1 || !p.starts_with('0'))
            && p.bytes().all(|b| b.is_ascii_digit())
    });
    if !part_ok {
        return false;
    }
    pre.is_none_or(|tag| {
        (1..=32).contains(&tag.len())
            && tag.as_bytes()[0].is_ascii_lowercase() | tag.as_bytes()[0].is_ascii_digit()
            && tag
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'.' | b'-'))
    })
}

fn valid_revision_tag(s: &str) -> bool {
    let rest = s
        .strip_prefix("rev-")
        .or_else(|| s.strip_prefix('v'))
        .or_else(|| s.strip_prefix('r'));
    let Some(rest) = rest else {
        return false;
    };
    let parts: Vec<&str> = rest.split('.').collect();
    if !(1..=3).contains(&parts.len()) {
        return false;
    }
    let head = parts[0];
    if !(1..=18).contains(&head.len())
        || head.starts_with('0')
        || !head.bytes().all(|b| b.is_ascii_digit())
    {
        return false;
    }
    parts[1..]
        .iter()
        .all(|p| !p.is_empty() && p.bytes().all(|b| b.is_ascii_digit()))
}

fn valid_pinned_version_str(s: &str) -> bool {
    if s.is_empty() {
        return false;
    }
    let lowered = s.trim().to_ascii_lowercase();
    if MUTABLE_VERSIONS.contains(&lowered.as_str())
        || lowered.contains("latest")
        || lowered.contains('*')
        || lowered.contains('^')
        || lowered.contains('~')
    {
        return false;
    }
    is_pos_int_digits(s) || valid_semver(s) || valid_revision_tag(s)
}

fn valid_prefixed_sha256(s: &str) -> bool {
    s.strip_prefix("sha256:").is_some_and(hash_ok)
}

fn valid_object_id(s: &str) -> bool {
    if s.is_empty() || s.len() > 255 {
        return false;
    }
    let segments: Vec<&str> = s.split('/').collect();
    if !(1..=8).contains(&segments.len()) {
        return false;
    }
    segments.iter().all(|seg| {
        (1..=64).contains(&seg.len())
            && *seg != "."
            && *seg != ".."
            && (seg.as_bytes()[0].is_ascii_lowercase() || seg.as_bytes()[0].is_ascii_digit())
            && seg.bytes().all(|b| {
                b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'_' | b'.' | b'-')
            })
    })
}

fn contains_holdout_token(id: &str) -> bool {
    id.split(['/', '_', '-', '.'])
        .any(|tok| tok.eq_ignore_ascii_case("holdout"))
}

fn valid_research_id(s: &str) -> bool {
    if !crate::read_values::display_text(s, 48) {
        return false;
    }
    let bytes = s.as_bytes();
    (1..=48).contains(&bytes.len())
        && bytes[0].is_ascii_lowercase()
        && bytes
            .iter()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'-')
}

fn valid_request_id(s: &str) -> bool {
    if !crate::read_values::display_text(s, 64) {
        return false;
    }
    let bytes = s.as_bytes();
    (1..=64).contains(&bytes.len())
        && bytes[0].is_ascii_lowercase()
        && bytes
            .iter()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(*b, b'-' | b'_'))
}

fn valid_ident_key(s: &str) -> bool {
    let bytes = s.as_bytes();
    crate::read_values::display_text(s, 64)
        && (1..=64).contains(&bytes.len())
        && bytes[0].is_ascii_lowercase()
        && bytes
            .iter()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'_')
}

// V4 accepts up to 18 integer and 16 fractional digits. The signed
// coefficient fits i128, even for values outside rust_decimal's mantissa.
// Only compare these units. Canonical bytes retain the original text.
const SCALE: i128 = 10_i128.pow(16);

fn parse_exact_decimal(text: &str, signed: bool) -> Option<i128> {
    if text.is_empty() || text.len() > 36 {
        return None;
    }
    let unsigned = if let Some(rest) = text.strip_prefix('-') {
        if !signed {
            return None;
        }
        rest
    } else {
        if text.starts_with('+') {
            return None;
        }
        text
    };
    let (whole, frac) = match unsigned.split_once('.') {
        Some((w, f)) => {
            if f.is_empty() || f.len() > 16 {
                return None;
            }
            (w, f)
        }
        None => (unsigned, ""),
    };
    if whole.is_empty()
        || whole.len() > 18
        || (whole.len() > 1 && whole.starts_with('0'))
        || !whole
            .bytes()
            .chain(frac.bytes())
            .all(|b| b.is_ascii_digit())
    {
        return None;
    }
    if text.starts_with('-') && whole.bytes().all(|b| b == b'0') && frac.bytes().all(|b| b == b'0')
    {
        return None;
    }
    let whole = whole.parse::<i128>().ok()?;
    let fraction = if frac.is_empty() {
        0
    } else {
        frac.parse::<i128>().ok()? * 10_i128.pow(16 - frac.len() as u32)
    };
    let value = whole * SCALE + fraction;
    Some(if text.starts_with('-') { -value } else { value })
}

fn has_unsafe_token(s: &str) -> bool {
    let lowered = s.to_ascii_lowercase();
    FORBIDDEN_UNSAFE_TOKENS
        .iter()
        .any(|tok| lowered.contains(tok))
}

impl V4Request {
    pub fn is_synthetic(&self) -> bool {
        self.universe_ref.id.starts_with("synthetic/")
            && self
                .dataset_refs
                .iter()
                .all(|r| r.id.starts_with("synthetic/"))
    }

    fn validate_refs(&self) -> Result<()> {
        if !self.universe_ref.validate(UNIVERSE_KINDS)
            || self.dataset_refs.len() > 64
            || self.factor_refs.len() > 256
            || self.corr_matrix_refs.len() > 16
            || self.model_refs.len() > 16
            || !self.dataset_refs.iter().all(|r| r.validate(DATASET_KINDS))
            || !self.factor_refs.iter().all(|r| r.validate(FACTOR_KINDS))
            || !self
                .corr_matrix_refs
                .iter()
                .all(|r| r.validate(&["factor_corr_matrix"]))
            || !self
                .model_refs
                .iter()
                .all(|r| r.validate(&["model_artifact"]))
        {
            return Err(Problem::Invalid);
        }

        // Reject any (kind, id, version) referenced with conflicting digests across the plan.
        let mut slots: BTreeMap<(String, String, String), String> = BTreeMap::new();
        for item in std::iter::once(&self.universe_ref)
            .chain(&self.dataset_refs)
            .chain(&self.factor_refs)
            .chain(&self.corr_matrix_refs)
            .chain(&self.model_refs)
        {
            let slot = item.identity_slot();
            if let Some(prev) = slots.get(&slot) {
                if prev != &item.digest {
                    return Err(Problem::Invalid);
                }
            } else {
                slots.insert(slot, item.digest.clone());
            }
        }

        let inputs_ok = match self.task_type.as_str() {
            "factor_mining" => !self.dataset_refs.is_empty(),
            "factor_correlation" => {
                self.factor_refs.len() >= 2
                    || (!self.factor_refs.is_empty() && self.corr_matrix_refs.len() == 1)
            }
            "deep_learning_factor" => !self.dataset_refs.is_empty() || !self.factor_refs.is_empty(),
            "factor_combination_search" => {
                self.factor_refs.len() >= 2
                    && (!self.corr_matrix_refs.is_empty() || !self.dataset_refs.is_empty())
            }
            _ => false,
        };
        if !inputs_ok {
            return Err(Problem::Invalid);
        }
        Ok(())
    }

    fn validate_windows_and_matrix(&self, cutoff_ns: u64) -> bool {
        let w = &self.windows;
        let (Some(tr_start), Some(tr_end), Some(va_start), Some(va_end), Some(bar_ns)) = (
            parse_nanos(&w.train.start_ns),
            parse_nanos(&w.train.end_ns),
            parse_nanos(&w.validation.start_ns),
            parse_nanos(&w.validation.end_ns),
            parse_nanos(&w.bar_interval_ns),
        ) else {
            return false;
        };
        if !(60_000_000_000..=31_622_400_000_000_000).contains(&bar_ns)
            || !(5..=1_000_000).contains(&w.train.bars)
            || !(3..=1_000_000).contains(&w.validation.bars)
            || tr_start == 0
            || tr_start >= tr_end
            || va_start >= va_end
            || va_end > cutoff_ns
            || w.label_horizon_bars > 10_000
            || w.purge_bars > 10_000
            || w.embargo_bars > 10_000
            || (self.task_type != "factor_correlation" && w.label_horizon_bars == 0)
            // Zero cross-window label leakage guard.
            || w.purge_bars < w.label_horizon_bars
        {
            return false;
        }
        let required_gap_bars = u128::from(w.purge_bars) + u128::from(w.embargo_bars);
        let min_va_start = u128::from(tr_end) + required_gap_bars * u128::from(bar_ns);
        if u128::from(va_start) < min_va_start {
            return false;
        }

        let m = &self.matrix_mode;
        let [t, n, f] = m.tensor_shape;
        let [b_rows, b_cols] = m.block_shape;
        if !MATRIX_LAYOUTS.contains(&m.layout.as_str())
            || !COMPUTE_DTYPES.contains(&m.compute_dtype.as_str())
            || !(1..=1_000_000).contains(&t)
            || !(1..=100_000).contains(&n)
            || !(1..=100_000).contains(&f)
            || !(1..=65_536).contains(&b_rows)
            || !(1..=65_536).contains(&b_cols)
            || !(1..=32).contains(&m.max_parallel_shards)
        {
            return false;
        }
        let min_total_bars = u64::from(w.train.bars)
            + u64::from(w.purge_bars)
            + u64::from(w.embargo_bars)
            + u64::from(w.validation.bars);
        if u64::from(t) < min_total_bars {
            return false;
        }
        if m.layout == "symmetric_tiles" {
            if b_rows != b_cols || b_rows > f {
                return false;
            }
        } else if b_rows > t || b_cols > n.max(f) {
            return false;
        }

        let vp = &m.verification_policy;
        if vp.deterministic_seed > i32::MAX as u32 {
            return false;
        }
        let (Some(abs_tol), Some(rel_tol), Some(frac)) = (
            parse_exact_decimal(&vp.abs_tol, false),
            parse_exact_decimal(&vp.rel_tol, false),
            parse_exact_decimal(&vp.spotcheck_fraction, false),
        ) else {
            return false;
        };
        let one = SCALE;
        match vp.mode.as_str() {
            "exact_decimal" => {
                m.compute_dtype == "decimal_exact" && abs_tol == 0 && rel_tol == 0 && frac == one
            }
            "seeded_cpu_spotcheck" => {
                let max_abs = SCALE / 100; // 0.01
                let max_rel = 5 * SCALE / 100; // 0.05
                abs_tol > 0
                    && abs_tol <= max_abs
                    && rel_tol > 0
                    && rel_tol <= max_rel
                    && frac > 0
                    && frac <= one
            }
            _ => false,
        }
    }

    fn validate_economics_and_search(&self) -> bool {
        let cm = &self.cost_model;
        let (Some(comm), Some(slip), Some(borrow), Some(min_notional)) = (
            parse_exact_decimal(&cm.commission_bps, false),
            parse_exact_decimal(&cm.slippage_bps, false),
            parse_exact_decimal(&cm.borrow_bps_annual, false),
            parse_exact_decimal(&cm.min_trade_notional, false),
        ) else {
            return false;
        };
        if comm > 1_000 * SCALE
            || slip > 1_000 * SCALE
            || borrow > 10_000 * SCALE
            || min_notional > 1_000_000_000 * SCALE
        {
            return false;
        }

        let ss = &self.search_space;
        if !matches!(
            ss.method.as_str(),
            "grid" | "random" | "sobol" | "bayes" | "coordinate_descent" | "adamw_deterministic"
        ) || ss.seed > i32::MAX as u32
            || !(1..=4_096).contains(&ss.trials)
            || !(1..=ss.trials).contains(&ss.batch_size)
            || !(1..=32).contains(&ss.param_grid.len())
            || !ss.param_grid.iter().all(|(k, vals)| {
                valid_ident_key(k)
                    && (1..=64).contains(&vals.len())
                    && vals
                        .iter()
                        .all(|v| crate::read_values::display_text(v, 128) && !has_unsafe_token(v))
            })
        {
            return false;
        }
        if self.task_type == "deep_learning_factor" {
            if !ss
                .architecture_id
                .as_deref()
                .is_some_and(|a| ALLOWED_ARCHITECTURES.contains(&a))
                || !ss
                    .weights_format
                    .as_deref()
                    .is_some_and(|w| ALLOWED_WEIGHTS_FORMATS.contains(&w))
            {
                return false;
            }
        } else if ss
            .architecture_id
            .as_deref()
            .is_some_and(|a| !ALLOWED_ARCHITECTURES.contains(&a))
            || ss
                .weights_format
                .as_deref()
                .is_some_and(|w| !ALLOWED_WEIGHTS_FORMATS.contains(&w))
        {
            return false;
        }

        let c = &self.constraints;
        let (Some(turnover), Some(corr), Some(min_w), Some(max_w), Some(cov)) = (
            parse_exact_decimal(&c.max_turnover, false),
            parse_exact_decimal(&c.max_pairwise_corr, false),
            parse_exact_decimal(&c.min_single_weight, true),
            parse_exact_decimal(&c.max_single_weight, false),
            parse_exact_decimal(&c.min_coverage_ratio, false),
        ) else {
            return false;
        };
        if turnover <= 0
            || turnover > 100 * SCALE
            || corr <= 0
            || corr > SCALE
            || !(-SCALE..=SCALE).contains(&min_w)
            || (c.long_only && min_w < 0)
            || max_w <= 0
            || max_w > SCALE
            || min_w > max_w
            || cov <= 0
            || cov > SCALE
        {
            return false;
        }

        let obj = &self.objective;
        let single_asset = self.matrix_mode.tensor_shape[1] == 1;
        if !matches!(
            obj.primary_metric.as_str(),
            "rank_ic"
                | "ic_ir"
                | "net_sharpe"
                | "net_return"
                | "matrix_reconstruction"
                | "validation_huber_loss"
        ) || (single_asset && matches!(obj.primary_metric.as_str(), "rank_ic" | "ic_ir"))
            || !matches!(obj.direction.as_str(), "maximize" | "minimize")
            || parse_exact_decimal(&obj.min_accept_threshold, true).is_none()
            || !(1..=16).contains(&obj.weights.len())
        {
            return false;
        }
        let mut has_nonzero = false;
        for (k, v) in &obj.weights {
            if !valid_ident_key(k) {
                return false;
            }
            let Some(w) = parse_exact_decimal(v, true) else {
                return false;
            };
            if w != 0 {
                has_nonzero = true;
            }
        }
        has_nonzero
    }

    fn validate_compute_and_budget(&self, cutoff_ns: u64) -> bool {
        let b = &self.budget;
        let Some(max_cu) = parse_exact_decimal(&b.max_compute_units, false) else {
            return false;
        };
        if !(30..=86_400).contains(&b.max_wall_seconds)
            || max_cu <= 0
            || max_cu > 100_000 * SCALE
            || !(1..=128).contains(&b.max_attempts)
            || b.priority > 9
            || !(1..=1_i64 << 40).contains(&b.expires_at)
            || u128::from(cutoff_ns) > b.expires_at as u128 * 1_000_000_000
        {
            return false;
        }

        if !matches!(
            self.compute.as_str(),
            "cpu" | "data_local" | "prefer_gpu" | "gpu_only"
        ) || (self.cpu_fallback && self.compute != "prefer_gpu")
        {
            return false;
        }

        let gp = &self.gpu_policy;
        let [b_rows, b_cols] = self.matrix_mode.block_shape;
        let [min_rows, min_cols] = gp.min_block_shape;
        if min_rows == 0
            || min_cols == 0
            || min_rows > b_rows
            || min_cols > b_cols
            || (!gp.allow_chunk_downsize && gp.min_block_shape != self.matrix_mode.block_shape)
            || (self.matrix_mode.layout == "symmetric_tiles" && min_rows != min_cols)
        {
            return false;
        }

        match self.compute.as_str() {
            "cpu" | "data_local" => {
                gp.estimated_vram_mb == 0
                    && gp.preferred_tiers.is_empty()
                    && !gp.allow_chunk_downsize
            }
            "prefer_gpu" | "gpu_only" => {
                let mut seen = BTreeSet::new();
                (128..=655_360).contains(&gp.estimated_vram_mb)
                    && (1..=4).contains(&gp.preferred_tiers.len())
                    && gp
                        .preferred_tiers
                        .iter()
                        .all(|t| GPU_TIERS.contains(&t.as_str()) && seen.insert(t.as_str()))
            }
            _ => false,
        }
    }

    pub(super) fn validate(&self) -> Result<()> {
        if self.schema != SCHEMA_V4
            || !TASK_TYPES.contains(&self.task_type.as_str())
            || !valid_request_id(&self.request_id)
            || !valid_research_id(&self.research_id)
            || !(1..=1_000_000).contains(&self.version)
            || !EXECUTION_VENUES.contains(&self.execution_venue.as_str())
        {
            return Err(Problem::Invalid);
        }
        let cutoff_ns = parse_nanos(&self.as_of_ns).ok_or(Problem::Invalid)?;
        if cutoff_ns == 0 {
            return Err(Problem::Invalid);
        }
        self.validate_refs()?;
        if !self.validate_windows_and_matrix(cutoff_ns)
            || !self.validate_economics_and_search()
            || !self.validate_compute_and_budget(cutoff_ns)
        {
            return Err(Problem::Invalid);
        }
        Ok(())
    }
}

pub(super) fn compile(s: &str) -> Result<(V4Request, StudyPreview)> {
    let val = parse_strict_object(s, MAX_V4_BYTES)?;
    let req: V4Request = serde_json::from_value(val).map_err(|_| Problem::Invalid)?;
    req.validate()?;
    let canonical = to_canonical_json(&req)?;
    if canonical.len() > MAX_V4_BYTES {
        return Err(Problem::Invalid);
    }
    let digest = format!("{:x}", Sha256::digest(canonical.as_bytes()));
    let preview = StudyPreview {
        research_id: req.research_id.clone(),
        version: req.version,
        digest,
        canonical,
        max_attempts: req.budget.max_attempts,
        rounds: req
            .search_space
            .trials
            .div_ceil(req.search_space.batch_size),
        schema_version: Some(SCHEMA_V4.to_owned()),
        task_type: Some(req.task_type.clone()),
        request_id: Some(req.request_id.clone()),
        lifecycle_stage: Some("draft".to_owned()),
    };
    Ok((req, preview))
}

pub(super) fn derive_lifecycle_stage(
    entry_state: &str,
    progress: Option<&StudyProgress>,
) -> &'static str {
    let Some(p) = progress else {
        return "registered";
    };
    if p.status == "complete" && p.matrix_finding.is_some() && entry_state != "cancelled" {
        "verified_complete"
    } else if p.status == "running" || p.attempts > 0 || !p.sessions.is_empty() {
        "claimed"
    } else {
        "published"
    }
}

pub(super) fn valid_summary(p: &StudyProgress, r: &V4Request, expected_digest: &str) -> bool {
    if p.finding.is_some() || p.event_finding.is_some() || p.event_gaps.is_some() {
        return false;
    }
    let completed = p.status == "complete";
    let synthetic = r.is_synthetic();
    let permission_ok = matches!(p.permission.as_str(), "unknown")
        || (p.permission == "generated" && synthetic)
        || (matches!(p.permission.as_str(), "policy_derived" | "report_approved") && !synthetic);
    if !permission_ok || (completed && p.permission == "unknown") {
        return false;
    }

    if completed {
        let Some(mf) = p.matrix_finding.as_ref() else {
            return false;
        };
        let observed = p.observed_trials.unwrap_or(r.search_space.trials);
        if !(1..=r.search_space.trials).contains(&observed)
            || !hash_ok(&p.report)
            || p.reason != "none"
            || !p.pending.is_empty()
            || p.accepted.len() != observed as usize
            || p.attempts < observed
            || p.conflicts != 0
            || !mf.valid(r, expected_digest)
            || if synthetic {
                p.verdict != "simulation"
            } else {
                !matches!(
                    p.verdict.as_str(),
                    "inconclusive" | "rejected" | "candidate_verified"
                )
            }
        {
            return false;
        }
    } else if p.verdict != "unknown" || !p.report.is_empty() || p.matrix_finding.is_some() {
        return false;
    }

    let mut seen_trials = BTreeSet::new();
    p.synced_at > 0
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
            .all(|n| (1..=r.search_space.trials).contains(n) && seen_trials.insert(*n))
        && p.accepted.len() <= r.search_space.trials as usize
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
            >= p.accepted.len() as u64 + u64::from(p.duplicates) + u64::from(p.failures)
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

impl MatrixFinding {
    pub(super) fn valid(&self, r: &V4Request, expected_digest: &str) -> bool {
        let Some(primary) = parse_exact_decimal(&self.primary_metric_value, true) else {
            return false;
        };
        if self.schema != RESULT_SCHEMA_V4
            || self.task_type != r.task_type
            || self.request_digest != expected_digest
            || self.total_shards == 0
            || self.total_shards > r.matrix_mode.max_parallel_shards
            || self.completed_shards != self.total_shards
            || self.verification_mode != r.matrix_mode.verification_policy.mode
            || !self.verification_passed
            || self.primary_metric_name != r.objective.primary_metric
            || self.peak_vram_mb > 1_048_576
            || self.emitted_refs.is_empty()
            || self.emitted_refs.len() > 64
            || !self
                .emitted_refs
                .iter()
                .all(|item| item.validate(OBJECT_KINDS))
            || self.wall_seconds == 0
            || self.wall_seconds > r.budget.max_wall_seconds
            || !valid_ident_key(&self.degradation_reason)
            || !matches!(
                self.execution_verification.as_str(),
                "hardware_verified" | "simulated_verification" | "cpu_exact"
            )
        {
            return false;
        }
        let named_value = match self.primary_metric_name.as_str() {
            "rank_ic" => self.rank_ic.as_deref(),
            "net_return" => self.net_return.as_deref(),
            _ => Some(self.primary_metric_value.as_str()),
        };
        if named_value.and_then(|v| parse_exact_decimal(v, true)) != Some(primary) {
            return false;
        }
        // Single-asset panels (N == 1) must never fabricate cross-sectional rank_ic.
        if r.matrix_mode.tensor_shape[1] == 1 && self.rank_ic.is_some() {
            return false;
        }
        if let Some(ic) = &self.rank_ic {
            let Some(val) = parse_exact_decimal(ic, true) else {
                return false;
            };
            if val.abs() > SCALE {
                return false;
            }
        }
        if let Some(ret) = &self.net_return
            && parse_exact_decimal(ret, true).is_none()
        {
            return false;
        }
        if let Some(turn) = &self.turnover
            && parse_exact_decimal(turn, false).is_none()
        {
            return false;
        }

        let (Some(abs_err), Some(rel_err), Some(abs_tol), Some(rel_tol), Some(cu), Some(max_cu)) = (
            parse_exact_decimal(&self.max_abs_error, false),
            parse_exact_decimal(&self.max_rel_error, false),
            parse_exact_decimal(&r.matrix_mode.verification_policy.abs_tol, false),
            parse_exact_decimal(&r.matrix_mode.verification_policy.rel_tol, false),
            parse_exact_decimal(&self.compute_units_charged, false),
            parse_exact_decimal(&r.budget.max_compute_units, false),
        ) else {
            return false;
        };
        if abs_err > abs_tol || rel_err > rel_tol || cu > max_cu {
            return false;
        }

        match self.allocated_tier.as_str() {
            "CPU" => {
                self.peak_vram_mb == 0
                    && self.execution_verification == "cpu_exact"
                    && (matches!(r.compute.as_str(), "cpu" | "data_local")
                        || (r.compute == "prefer_gpu" && r.cpu_fallback))
            }
            tier if GPU_TIERS.contains(&tier) => {
                matches!(r.compute.as_str(), "prefer_gpu" | "gpu_only")
                    && self.peak_vram_mb > 0
                    && self.execution_verification != "cpu_exact"
            }
            _ => false,
        }
    }
}

fn synthetic_ref(kind: &str, slug: &str, version: PinnedVersion) -> CanonicalObjectRef {
    let ver_key = version.key();
    let payload =
        serde_json::to_string(&["synthetic-v4", kind, slug, &ver_key]).expect("ascii ref seed");
    let digest = format!("sha256:{:x}", Sha256::digest(payload.as_bytes()));
    CanonicalObjectRef {
        kind: kind.to_owned(),
        id: slug.to_owned(),
        version,
        digest,
    }
}

/// Construct a deterministic synthetic `research.v4` request, preview, and verified result manifest
/// byte-identical to `fertile_finance.core.study_v4.build_synthetic_v4_pair`.
pub fn synthetic_v4_pair(
    task_type: &str,
    expires_at: i64,
) -> Option<(V4Request, StudyPreview, MatrixFinding)> {
    let as_of_ns = "1717200000000000000".to_owned();
    let universe = synthetic_ref(
        "library_source",
        "synthetic/universe_us_eq_64",
        PinnedVersion::Text("1.0.0".to_owned()),
    );
    let bars = synthetic_ref(
        "dataset_bars",
        "synthetic/equities_1d_dev",
        PinnedVersion::Text("1.0.0".to_owned()),
    );
    let fac_a = synthetic_ref("factor_panel", "synthetic/mom_20d", PinnedVersion::Int(1));
    let fac_b = synthetic_ref("factor_panel", "synthetic/rev_5d", PinnedVersion::Int(1));
    let fac_c = synthetic_ref(
        "factor_panel",
        "synthetic/vol_ratio_10d",
        PinnedVersion::Int(1),
    );
    let corr_ref = synthetic_ref(
        "factor_corr_matrix",
        "synthetic/corr_base_3f",
        PinnedVersion::Int(1),
    );

    let is_corr = task_type == "factor_correlation";
    let windows = StudyWindowsV4 {
        train: WindowSpan {
            start_ns: "1704067200000000000".to_owned(),
            end_ns: "1711929600000000000".to_owned(),
            bars: 90,
        },
        validation: WindowSpan {
            start_ns: "1712620800000000000".to_owned(),
            end_ns: "1717200000000000000".to_owned(),
            bars: 50,
        },
        bar_interval_ns: "86400000000000".to_owned(),
        label_horizon_bars: if is_corr { 0 } else { 5 },
        purge_bars: if is_corr { 0 } else { 5 },
        embargo_bars: if is_corr { 1 } else { 2 },
    };
    let cost_model = CostModelV4 {
        commission_bps: "1.5".to_owned(),
        slippage_bps: "2.5".to_owned(),
        borrow_bps_annual: "0".to_owned(),
        min_trade_notional: "100".to_owned(),
    };
    let constraints = ConstraintsV4 {
        long_only: false,
        max_turnover: "0.45".to_owned(),
        max_pairwise_corr: "0.70".to_owned(),
        min_single_weight: "-0.20".to_owned(),
        max_single_weight: "0.20".to_owned(),
        min_coverage_ratio: "0.85".to_owned(),
    };

    let (req, mut finding) = match task_type {
        "factor_mining" => {
            let mut grid = BTreeMap::new();
            grid.insert(
                "dag_template".to_owned(),
                vec![
                    "cs_rank_pct_change".to_owned(),
                    "winsorized_ema_spread".to_owned(),
                ],
            );
            grid.insert(
                "lookback_bars".to_owned(),
                vec!["5".to_owned(), "10".to_owned()],
            );
            let mut weights = BTreeMap::new();
            weights.insert("rank_ic".to_owned(), "1.0".to_owned());
            weights.insert("turnover_penalty".to_owned(), "-0.05".to_owned());

            let req = V4Request {
                schema: SCHEMA_V4.to_owned(),
                task_type: task_type.to_owned(),
                request_id: "req-factor-mining-v1".to_owned(),
                research_id: "syn-factor-mining".to_owned(),
                version: 1,
                as_of_ns,
                execution_venue: "local_worker".to_owned(),
                universe_ref: universe,
                dataset_refs: vec![bars],
                factor_refs: vec![],
                corr_matrix_refs: vec![],
                model_refs: vec![],
                windows,
                cost_model,
                search_space: SearchSpaceV4 {
                    method: "grid".to_owned(),
                    seed: 42,
                    trials: 4,
                    batch_size: 2,
                    param_grid: grid,
                    architecture_id: None,
                    weights_format: None,
                },
                constraints,
                objective: ObjectiveV4 {
                    primary_metric: "rank_ic".to_owned(),
                    direction: "maximize".to_owned(),
                    min_accept_threshold: "0.02".to_owned(),
                    weights,
                },
                budget: BudgetV4 {
                    max_wall_seconds: 900,
                    max_compute_units: "5.0".to_owned(),
                    max_attempts: 6,
                    priority: 3,
                    expires_at,
                },
                matrix_mode: MatrixModeV4 {
                    layout: "panel_chunked".to_owned(),
                    tensor_shape: [160, 32, 8],
                    block_shape: [40, 16],
                    max_parallel_shards: 4,
                    compute_dtype: "decimal_exact".to_owned(),
                    verification_policy: VerificationPolicyV4 {
                        mode: "exact_decimal".to_owned(),
                        abs_tol: "0".to_owned(),
                        rel_tol: "0".to_owned(),
                        spotcheck_fraction: "1".to_owned(),
                        deterministic_seed: 42,
                    },
                },
                compute: "cpu".to_owned(),
                cpu_fallback: false,
                gpu_policy: GpuPolicyV4 {
                    estimated_vram_mb: 0,
                    preferred_tiers: vec![],
                    allow_chunk_downsize: false,
                    min_block_shape: [40, 16],
                },
            };
            let finding = MatrixFinding {
                trial_score_histogram: Vec::new(),
                top_trials: Vec::new(),
                loss_curve: Vec::new(),
                schema: RESULT_SCHEMA_V4.to_owned(),
                task_type: task_type.to_owned(),
                request_digest: String::new(),
                completed_shards: 4,
                total_shards: 4,
                verification_mode: "exact_decimal".to_owned(),
                verification_passed: true,
                max_abs_error: "0".to_owned(),
                max_rel_error: "0".to_owned(),
                primary_metric_name: "rank_ic".to_owned(),
                primary_metric_value: "0.0415".to_owned(),
                net_return: Some("0.0284".to_owned()),
                rank_ic: Some("0.0415".to_owned()),
                turnover: Some("0.22".to_owned()),
                emitted_refs: vec![synthetic_ref(
                    "factor_panel",
                    "synthetic/mined_cs_rank_10d",
                    PinnedVersion::Int(1),
                )],
                allocated_tier: "CPU".to_owned(),
                estimated_vram_mb: 0,
                peak_vram_mb: 0,
                wall_seconds: 18,
                compute_units_charged: "0.25".to_owned(),
                degradation_reason: "none".to_owned(),
                execution_verification: "cpu_exact".to_owned(),
            };
            (req, finding)
        }
        "factor_correlation" => {
            let mut grid = BTreeMap::new();
            grid.insert(
                "corr_method".to_owned(),
                vec!["spearman".to_owned(), "pearson".to_owned()],
            );
            grid.insert("min_valid_pairs".to_owned(), vec!["30".to_owned()]);
            let mut weights = BTreeMap::new();
            weights.insert("matrix_reconstruction".to_owned(), "1.0".to_owned());

            let req = V4Request {
                schema: SCHEMA_V4.to_owned(),
                task_type: task_type.to_owned(),
                request_id: "req-factor-corr-v1".to_owned(),
                research_id: "syn-factor-corr".to_owned(),
                version: 1,
                as_of_ns,
                execution_venue: "hosted_colab".to_owned(),
                universe_ref: universe,
                dataset_refs: vec![],
                factor_refs: vec![fac_a, fac_b, fac_c],
                corr_matrix_refs: vec![],
                model_refs: vec![],
                windows,
                cost_model,
                search_space: SearchSpaceV4 {
                    method: "grid".to_owned(),
                    seed: 7,
                    trials: 2,
                    batch_size: 2,
                    param_grid: grid,
                    architecture_id: None,
                    weights_format: None,
                },
                constraints,
                objective: ObjectiveV4 {
                    primary_metric: "matrix_reconstruction".to_owned(),
                    direction: "maximize".to_owned(),
                    min_accept_threshold: "0.95".to_owned(),
                    weights,
                },
                budget: BudgetV4 {
                    max_wall_seconds: 1200,
                    max_compute_units: "8.0".to_owned(),
                    max_attempts: 4,
                    priority: 4,
                    expires_at,
                },
                matrix_mode: MatrixModeV4 {
                    layout: "symmetric_tiles".to_owned(),
                    tensor_shape: [160, 32, 16],
                    block_shape: [8, 8],
                    max_parallel_shards: 3,
                    compute_dtype: "float64".to_owned(),
                    verification_policy: VerificationPolicyV4 {
                        mode: "seeded_cpu_spotcheck".to_owned(),
                        abs_tol: "0.000001".to_owned(),
                        rel_tol: "0.00001".to_owned(),
                        spotcheck_fraction: "0.25".to_owned(),
                        deterministic_seed: 7,
                    },
                },
                compute: "prefer_gpu".to_owned(),
                cpu_fallback: true,
                gpu_policy: GpuPolicyV4 {
                    estimated_vram_mb: 2048,
                    preferred_tiers: vec!["T4".to_owned(), "L4".to_owned()],
                    allow_chunk_downsize: true,
                    min_block_shape: [4, 4],
                },
            };
            let finding = MatrixFinding {
                trial_score_histogram: Vec::new(),
                top_trials: Vec::new(),
                loss_curve: Vec::new(),
                schema: RESULT_SCHEMA_V4.to_owned(),
                task_type: task_type.to_owned(),
                request_digest: String::new(),
                completed_shards: 3,
                total_shards: 3,
                verification_mode: "seeded_cpu_spotcheck".to_owned(),
                verification_passed: true,
                max_abs_error: "0.00000012".to_owned(),
                max_rel_error: "0.00000045".to_owned(),
                primary_metric_name: "matrix_reconstruction".to_owned(),
                primary_metric_value: "1.0".to_owned(),
                net_return: None,
                rank_ic: None,
                turnover: None,
                emitted_refs: vec![synthetic_ref(
                    "factor_corr_matrix",
                    "synthetic/corr_spearman_16f",
                    PinnedVersion::Int(1),
                )],
                allocated_tier: "T4".to_owned(),
                estimated_vram_mb: 2048,
                peak_vram_mb: 1792,
                wall_seconds: 35,
                compute_units_charged: "0.50".to_owned(),
                degradation_reason: "none".to_owned(),
                execution_verification: "simulated_verification".to_owned(),
            };
            (req, finding)
        }
        "deep_learning_factor" => {
            let mut grid = BTreeMap::new();
            grid.insert(
                "hidden_dim".to_owned(),
                vec!["64".to_owned(), "128".to_owned()],
            );
            grid.insert(
                "learning_rate".to_owned(),
                vec!["0.0005".to_owned(), "0.001".to_owned()],
            );
            grid.insert("weight_decay".to_owned(), vec!["0.01".to_owned()]);
            let mut weights = BTreeMap::new();
            weights.insert("validation_huber_loss".to_owned(), "1.0".to_owned());
            weights.insert("turnover_penalty".to_owned(), "0.02".to_owned());

            let req = V4Request {
                schema: SCHEMA_V4.to_owned(),
                task_type: task_type.to_owned(),
                request_id: "req-dl-factor-v1".to_owned(),
                research_id: "syn-dl-factor".to_owned(),
                version: 1,
                as_of_ns,
                execution_venue: "hosted_colab".to_owned(),
                universe_ref: universe,
                dataset_refs: vec![bars],
                factor_refs: vec![fac_a, fac_b],
                corr_matrix_refs: vec![],
                model_refs: vec![],
                windows,
                cost_model,
                search_space: SearchSpaceV4 {
                    method: "adamw_deterministic".to_owned(),
                    seed: 101,
                    trials: 3,
                    batch_size: 1,
                    param_grid: grid,
                    architecture_id: Some("tcn_sequence_v1".to_owned()),
                    weights_format: Some("safetensors".to_owned()),
                },
                constraints,
                objective: ObjectiveV4 {
                    primary_metric: "validation_huber_loss".to_owned(),
                    direction: "minimize".to_owned(),
                    min_accept_threshold: "0.05".to_owned(),
                    weights,
                },
                budget: BudgetV4 {
                    max_wall_seconds: 3600,
                    max_compute_units: "20.0".to_owned(),
                    max_attempts: 5,
                    priority: 5,
                    expires_at,
                },
                matrix_mode: MatrixModeV4 {
                    layout: "time_major".to_owned(),
                    tensor_shape: [160, 64, 12],
                    block_shape: [32, 64],
                    max_parallel_shards: 2,
                    compute_dtype: "float32".to_owned(),
                    verification_policy: VerificationPolicyV4 {
                        mode: "seeded_cpu_spotcheck".to_owned(),
                        abs_tol: "0.0001".to_owned(),
                        rel_tol: "0.001".to_owned(),
                        spotcheck_fraction: "0.20".to_owned(),
                        deterministic_seed: 101,
                    },
                },
                compute: "gpu_only".to_owned(),
                cpu_fallback: false,
                gpu_policy: GpuPolicyV4 {
                    estimated_vram_mb: 10240,
                    preferred_tiers: vec!["T4".to_owned(), "L4".to_owned()],
                    allow_chunk_downsize: true,
                    min_block_shape: [16, 32],
                },
            };
            let finding = MatrixFinding {
                trial_score_histogram: Vec::new(),
                top_trials: Vec::new(),
                loss_curve: Vec::new(),
                schema: RESULT_SCHEMA_V4.to_owned(),
                task_type: task_type.to_owned(),
                request_digest: String::new(),
                completed_shards: 2,
                total_shards: 2,
                verification_mode: "seeded_cpu_spotcheck".to_owned(),
                verification_passed: true,
                max_abs_error: "0.000018".to_owned(),
                max_rel_error: "0.00021".to_owned(),
                primary_metric_name: "validation_huber_loss".to_owned(),
                primary_metric_value: "0.0194".to_owned(),
                net_return: Some("0.0312".to_owned()),
                rank_ic: Some("0.0480".to_owned()),
                turnover: Some("0.29".to_owned()),
                emitted_refs: vec![
                    synthetic_ref(
                        "model_artifact",
                        "synthetic/tcn_seq_v1_weights",
                        PinnedVersion::Int(1),
                    ),
                    synthetic_ref(
                        "factor_panel",
                        "synthetic/tcn_seq_v1_pred",
                        PinnedVersion::Int(1),
                    ),
                ],
                allocated_tier: "L4".to_owned(),
                estimated_vram_mb: 10240,
                peak_vram_mb: 9480,
                wall_seconds: 140,
                compute_units_charged: "1.88".to_owned(),
                degradation_reason: "preferred_tier_stockout".to_owned(),
                execution_verification: "simulated_verification".to_owned(),
            };
            (req, finding)
        }
        "factor_combination_search" => {
            let mut grid = BTreeMap::new();
            grid.insert(
                "l1_penalty".to_owned(),
                vec!["0.001".to_owned(), "0.01".to_owned()],
            );
            grid.insert(
                "l2_penalty".to_owned(),
                vec!["0.01".to_owned(), "0.05".to_owned()],
            );
            let mut weights = BTreeMap::new();
            weights.insert("net_sharpe".to_owned(), "1.0".to_owned());
            weights.insert("ic_ir".to_owned(), "0.25".to_owned());
            weights.insert("turnover_penalty".to_owned(), "-0.10".to_owned());

            let req = V4Request {
                schema: SCHEMA_V4.to_owned(),
                task_type: task_type.to_owned(),
                request_id: "req-combo-search-v1".to_owned(),
                research_id: "syn-combo-search".to_owned(),
                version: 1,
                as_of_ns,
                execution_venue: "research_node".to_owned(),
                universe_ref: universe,
                dataset_refs: vec![bars],
                factor_refs: vec![fac_a, fac_b, fac_c],
                corr_matrix_refs: vec![corr_ref],
                model_refs: vec![],
                windows,
                cost_model,
                search_space: SearchSpaceV4 {
                    method: "coordinate_descent".to_owned(),
                    seed: 23,
                    trials: 4,
                    batch_size: 2,
                    param_grid: grid,
                    architecture_id: None,
                    weights_format: None,
                },
                constraints,
                objective: ObjectiveV4 {
                    primary_metric: "net_sharpe".to_owned(),
                    direction: "maximize".to_owned(),
                    min_accept_threshold: "0.80".to_owned(),
                    weights,
                },
                budget: BudgetV4 {
                    max_wall_seconds: 1800,
                    max_compute_units: "12.0".to_owned(),
                    max_attempts: 5,
                    priority: 4,
                    expires_at,
                },
                matrix_mode: MatrixModeV4 {
                    layout: "asset_major".to_owned(),
                    tensor_shape: [160, 64, 3],
                    block_shape: [80, 32],
                    max_parallel_shards: 2,
                    compute_dtype: "float64".to_owned(),
                    verification_policy: VerificationPolicyV4 {
                        mode: "seeded_cpu_spotcheck".to_owned(),
                        abs_tol: "0.000001".to_owned(),
                        rel_tol: "0.00001".to_owned(),
                        spotcheck_fraction: "0.50".to_owned(),
                        deterministic_seed: 23,
                    },
                },
                compute: "prefer_gpu".to_owned(),
                cpu_fallback: false,
                gpu_policy: GpuPolicyV4 {
                    estimated_vram_mb: 3072,
                    preferred_tiers: vec!["T4".to_owned(), "L4".to_owned()],
                    allow_chunk_downsize: false,
                    min_block_shape: [80, 32],
                },
            };
            let finding = MatrixFinding {
                trial_score_histogram: Vec::new(),
                top_trials: Vec::new(),
                loss_curve: Vec::new(),
                schema: RESULT_SCHEMA_V4.to_owned(),
                task_type: task_type.to_owned(),
                request_digest: String::new(),
                completed_shards: 2,
                total_shards: 2,
                verification_mode: "seeded_cpu_spotcheck".to_owned(),
                verification_passed: true,
                max_abs_error: "0.00000009".to_owned(),
                max_rel_error: "0.00000031".to_owned(),
                primary_metric_name: "net_sharpe".to_owned(),
                primary_metric_value: "1.42".to_owned(),
                net_return: Some("0.0520".to_owned()),
                rank_ic: Some("0.0545".to_owned()),
                turnover: Some("0.24".to_owned()),
                emitted_refs: vec![synthetic_ref(
                    "factor_panel",
                    "synthetic/combo_opt_3f",
                    PinnedVersion::Int(1),
                )],
                allocated_tier: "T4".to_owned(),
                estimated_vram_mb: 3072,
                peak_vram_mb: 2640,
                wall_seconds: 42,
                compute_units_charged: "0.58".to_owned(),
                degradation_reason: "none".to_owned(),
                execution_verification: "simulated_verification".to_owned(),
            };
            (req, finding)
        }
        _ => return None,
    };

    let raw = to_canonical_json(&req).ok()?;
    let (compiled_req, preview) = compile(&raw).ok()?;
    finding.request_digest = preview.digest.clone();
    if !finding.valid(&compiled_req, &preview.digest) {
        return None;
    }
    Some((compiled_req, preview, finding))
}

#[cfg(test)]
mod validation_tests {
    use super::*;

    #[test]
    fn v4_primary_metric_device_label_and_peak_must_agree() {
        let (req, preview, mut result) = synthetic_v4_pair("factor_mining", 4_102_444_800).unwrap();
        result.primary_metric_value = "0.0415000".into();
        assert!(result.valid(&req, &preview.digest));
        result.peak_vram_mb = 2048;
        assert!(!result.valid(&req, &preview.digest));
        result.peak_vram_mb = 0;
        result.primary_metric_value = "9999".into();
        assert!(!result.valid(&req, &preview.digest));
        result.rank_ic = None;
        assert!(!result.valid(&req, &preview.digest));
        result.rank_ic = Some("9999".into());
        assert!(!result.valid(&req, &preview.digest));
        let (gpu, preview, mut finding) =
            synthetic_v4_pair("factor_correlation", 4_102_444_800).unwrap();
        finding.execution_verification = "cpu_exact".into();
        assert!(!finding.valid(&gpu, &preview.digest));
    }
}
