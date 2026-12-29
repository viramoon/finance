//! Decimal values, sequence numbers and nanosecond clocks never pass through f64.
use super::*;

#[derive(Debug, Deserialize, Serialize, ToSchema)]
pub struct OptionMark {
    pub spot: String,
    pub net: String,
}
#[derive(Debug, Deserialize, Serialize, ToSchema)]
pub struct OptionTaskCount {
    pub kind: String,
    pub total: u32,
    pub ready: u32,
    pub paused: u32,
    pub empty: u32,
    pub failed: u32,
    pub latest: Option<String>,
}
#[derive(Debug, Deserialize, Serialize, ToSchema)]
pub struct PairComparison {
    pub pair: String,
    pub base: u64,
    pub other: u64,
    pub matched: u64,
    pub conflicts: u64,
    pub quoted: u64,
    pub same_quote: u64,
    pub signed: u64,
    pub agreed: u64,
    pub premium: Option<String>,
    pub agreed_premium: Option<String>,
    #[serde(default)]
    pub unpriced: u64,
    pub coverage: Option<String>,
    pub quote_rate: Option<String>,
    pub signed_rate: Option<String>,
    pub agreement: Option<String>,
    pub weighted: Option<String>,
    pub max_weight: Option<String>,
    pub effective: Option<String>,
}

#[derive(Debug, Deserialize, Serialize, ToSchema)]
pub struct OptionSession {
    pub priced_contracts: Option<u64>,
    pub unpriced_contracts: Option<u64>,
    pub pending: bool,
    pub session_date: NaiveDate,
    pub prior_date: NaiveDate,
    pub business_date: NaiveDate,
    pub multiplier: Option<u32>,
    pub generated_ns: String,
    pub sources: Vec<OptionTaskCount>,
    pub interruptions: Option<u64>,
    pub source_conflicts: Option<u64>,
    /// Feed-wide count. Invalid packets cannot reliably be attributed to a root.
    pub stream_invalid: Option<u64>,
    /// Still open at the time of the last live-tape observation.
    pub stream_open: Option<bool>,
    pub released: bool,
    pub rejected: u64,
    pub contracts: u32,
    pub eligible: u32,
    pub positive_oi: u32,
    pub modelled: u32,
    pub spot: Option<String>,
    pub valuation_ms: Option<u32>,
    pub curve: Vec<OptionMark>,
    pub crossings: Vec<FlipCrossing>,
    pub trades: u64,
    pub live: u64,
    pub recovered: u64,
    pub missing: u64,
    pub corrections: u64,
    pub conflicts: u64,
    pub same_ms: u64,
    pub unstable: u64,
    pub signed: u64,
    pub unusual: u64,
    pub comparisons: Vec<PairComparison>,
}

#[derive(Debug, Deserialize, Serialize, ToSchema)]
pub struct OptionCell {
    pub expiry: NaiveDate,
    pub strike: String,
    pub right: String,
    pub last_trade: NaiveDate,
    pub verified_last_trade: Option<NaiveDate>,
    pub native_id: Option<String>,
    pub underlying_id: Option<String>,
    pub contract_id: Option<String>,
    pub spec_version: Option<String>,
    pub multiplier: Option<u32>,
    pub unpriced: Option<String>,
    pub known_premium: Option<String>,
    pub amount_reason: Option<String>,
    pub oi: Option<String>,
    pub previous: Option<String>,
    pub change: Option<String>,
    pub publication_ms: Option<u32>,
    pub oi_ns: Option<String>,
    pub volume: Option<String>,
    pub tape_volume: Option<String>,
    pub eod_volume: Option<String>,
    pub premium: Option<String>,
    pub buy: Option<String>,
    pub sell: Option<String>,
    pub dealer: Option<String>,
    pub unknown: Option<String>,
    pub gamma: Option<String>,
    pub iv: Option<String>,
    pub spot: Option<String>,
    pub greek_ms: Option<u32>,
    pub spot_ms: Option<u32>,
    pub greek_ns: Option<String>,
    pub greek_source: Option<String>,
    pub gex: Option<String>,
    pub flow_gex: Option<String>,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct OptionHeatmap {
    pub access: ProductPolicy,
    pub root: String,
    pub session_date: NaiveDate,
    pub report: Option<OptionSession>,
    pub pending: bool,
    pub strike_offset: u32,
    pub strike_count: u32,
    pub expiry_offset: u32,
    pub expiry_count: u32,
    pub strikes: Vec<String>,
    pub expiries: Vec<NaiveDate>,
    pub cells: Vec<OptionCell>,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct OptionReconciliation {
    pub access: ProductPolicy,
    pub root: String,
    pub start: NaiveDate,
    pub end: NaiveDate,
    pub sessions: Vec<OptionSession>,
}

#[derive(Debug, Deserialize, Serialize, ToSchema)]
pub struct QuoteMatch {
    pub price: String,
    pub size: String,
    pub available_ns: String,
    pub side: String,
    pub dealer: Option<String>,
    pub stream_start_ns: Option<String>,
    pub trade_order: Option<String>,
    pub quote_order: Option<String>,
    pub quote_ms: Option<u32>,
    pub bid: Option<String>,
    pub ask: Option<String>,
    pub bid_size: Option<String>,
    pub ask_size: Option<String>,
    pub bid_exchange: Option<i32>,
    pub ask_exchange: Option<i32>,
    pub bid_condition: Option<i32>,
    pub ask_condition: Option<i32>,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct OptionPrint {
    pub native_id: Option<String>,
    pub contract_id: Option<String>,
    pub underlying_id: Option<String>,
    pub spec_version: Option<String>,
    pub multiplier: Option<u32>,
    pub amount_reason: Option<String>,
    pub ms: u32,
    pub expiry: NaiveDate,
    pub strike: String,
    pub right: String,
    pub sequence: String,
    pub exchange: u32,
    pub condition: u32,
    pub live: Option<QuoteMatch>,
    pub ordered: Option<QuoteMatch>,
    pub strict: Option<QuoteMatch>,
    pub inclusive: Option<QuoteMatch>,
    pub unusual: bool,
    pub cluster: Option<String>,
    pub quality: String,
}
#[derive(Debug, Deserialize, Serialize, ToSchema)]
pub struct MinuteFlow {
    pub known_premium: Option<String>,
    pub unpriced: Option<String>,
    pub priced: Option<String>,
    pub volume: String,
    pub premium: Option<String>,
    pub buy: Option<String>,
    pub sell: Option<String>,
    pub dealer: Option<String>,
    pub unknown: String,
}
#[derive(Debug, Deserialize, Serialize, ToSchema)]
pub struct MinuteGreeks {
    pub ms: u32,
    pub available_ns: String,
    pub spot_ms: Option<u32>,
    pub spot: Option<String>,
    pub gamma: Option<String>,
    pub iv: Option<String>,
}

#[derive(Debug, Serialize, ToSchema, Default)]
pub struct OptionMinute {
    pub minute: u32,
    pub flow: Option<MinuteFlow>,
    pub greeks: Option<MinuteGreeks>,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct ContractSession {
    pub pending: bool,
    pub session_date: NaiveDate,
    pub cell: OptionCell,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct ContractCoverage {
    pub first: NaiveDate,
    pub last: NaiveDate,
    pub days: u32,
    pub flow_days: u32,
    pub pending_days: u32,
    pub volume: Option<String>,
    pub unknown: Option<String>,
    pub dealer: Option<String>,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct OptionPrintPage {
    pub pending: bool,
    pub expiry: Option<NaiveDate>,
    pub strike: Option<String>,
    pub right: Option<String>,
    pub unusual: bool,
    pub before: Option<String>,
    pub observed: Option<ContractCoverage>,
    pub access: ProductPolicy,
    pub root: String,
    pub session_date: NaiveDate,
    pub rows: Vec<OptionPrint>,
    pub minutes: Vec<OptionMinute>,
    pub history: Vec<ContractSession>,
    pub next_cursor: Option<String>,
}
