use chrono::{DateTime, NaiveDate, Utc};
use finance_collector::{
    market_ingress::ProductPolicy,
    radar::{
        bars::{Bar, DailyScreen, Factors, Signal},
        flow::{Batch, RadarAlert},
        pool::{RadarBudget, RadarGroup},
    },
};
use finance_ib::market::{ScannerCode, ScannerListing};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashSet};
use tokio::sync::oneshot;
use utoipa::{IntoParams, ToSchema};

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum RadarScope {
    #[default]
    All,
    Selected,
    Live,
    Expiring,
    Flow,
    Premarket,
    Waiting,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum RadarFocus {
    Scanned,
    Multiple,
    RapidUp,
    RapidDown,
}

#[derive(Default, Deserialize, IntoParams)]
#[serde(deny_unknown_fields)]
#[into_params(parameter_in=Query)]
pub struct RadarQuery {
    pub scope: Option<RadarScope>,
    pub focus: Option<RadarFocus>,
    pub board: Option<ScannerCode>,
    #[param(max_length = 24)]
    pub symbol: Option<String>,
    #[param(minimum = 0, maximum = 100000)]
    pub offset: Option<usize>,
    #[param(minimum = 1, maximum = 100)]
    pub limit: Option<usize>,
}

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum FeedState {
    #[default]
    Disabled,
    Connecting,
    Connected,
    Offline,
    Refused,
    Paused,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum LineState {
    Waiting,
    Pending,
    Subscribed,
    Live,
    Stale,
    Delayed,
    Blocked,
    Closed,
}

#[derive(Clone, Debug, Serialize, Deserialize, ToSchema)]
pub struct RadarExpiry {
    pub root: String,
    pub expiry: NaiveDate,
}
#[derive(Clone, Copy, Debug, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum BoardState {
    Paused,
    Connecting,
    Active,
    Unsupported,
    Refused,
    Offline,
    Stale,
    Paced,
}
#[derive(Clone, Debug, Serialize, Deserialize, ToSchema)]
pub struct RadarHit {
    pub code: ScannerCode,
    pub rank: u16,
    pub previous_rank: Option<u16>,
    pub streak: u16,
}
#[derive(Clone, Debug, Serialize, Deserialize, ToSchema)]
pub struct RadarBoard {
    pub code: ScannerCode,
    pub state: BoardState,
    pub updated_ms: Option<u32>,
    pub matched: u16,
    pub selected: u16,
    pub live: u16,
}
#[derive(Clone, Debug, Serialize, Deserialize, ToSchema)]
pub struct RadarScanner {
    pub rows_per_board: u16,
    pub boards: Vec<RadarBoard>,
    pub seen: usize,
    pub matched: u16,
    pub selected: u16,
    pub live: u16,
    pub multiple: u16,
}
#[derive(Clone, Debug, Default, Serialize, Deserialize, ToSchema)]
pub struct RadarMotion {
    pub measured: usize,
    pub up: usize,
    pub down: usize,
}
/// Latest live top-of-book in this subscription generation. AD and VOL
/// carry advancing/declining/unchanged instead of executable bid/ask fields.
#[derive(Clone, Debug, Default, Serialize, Deserialize, ToSchema)]
pub struct RadarL1 {
    pub updated_ms: u32,
    pub bid: Option<String>,
    pub ask: Option<String>,
    pub bid_size: Option<String>,
    pub ask_size: Option<String>,
    pub last: Option<String>,
    pub last_size: Option<String>,
    pub cumulative_volume: Option<String>,
    pub volume_delta: Option<String>,
    pub advancing: Option<String>,
    pub declining: Option<String>,
    pub unchanged: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize, ToSchema)]
pub struct RadarRow {
    pub symbol: String,
    pub group: RadarGroup,
    pub score: u16,
    pub core: bool,
    pub locked: bool,
    pub watched: bool,
    pub expiring: bool,
    pub series: Vec<RadarExpiry>,
    pub premarket: Option<DailyScreen>,
    pub flow_at: Option<u32>,
    pub alert_count: u32,
    pub zero_volume: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub gross_premium: String,
    pub known_premium: Option<String>,
    #[serde(default)]
    pub priced_contracts: String,
    #[serde(default)]
    pub unpriced_contracts: String,
    pub amount_reason: Option<String>,
    pub selected_since: Option<u32>,
    pub state: LineState,
    pub price: Option<String>,
    pub quote_ms: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub l1: Option<RadarL1>,
    pub latest: Option<Factors>,
    pub ready: bool,
    pub consecutive: u16,
    pub history_stopped: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub scan_hits: Option<Vec<RadarHit>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub move_3m_pct: Option<String>,
}
#[derive(Clone, Debug, Default, Serialize, Deserialize, ToSchema)]
pub struct RadarTotals {
    pub universe: usize,
    pub candidates: usize,
    pub daily_ready: usize,
    pub selected: usize,
    pub subscribed: usize,
    pub effective_capacity: usize,
    pub live: usize,
    pub ready: usize,
    pub blocked: usize,
    pub protected_overflow: usize,
    pub expiring: usize,
    pub premarket: usize,
    pub alerts: u32,
    pub trades: String,
    pub corrections: String,
    pub invalid: String,
    pub backfilled: usize,
    pub backfill_errors: usize,
}
#[derive(Clone, Debug, Serialize, Deserialize, ToSchema)]
pub struct RadarMove {
    pub symbol: String,
    pub minute: u16,
    pub joined: bool,
    pub group: RadarGroup,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub scan_hit: Option<RadarHit>,
}
#[derive(Clone, Debug, Serialize, Deserialize, ToSchema)]
pub struct RadarSignal {
    pub symbol: String,
    pub minute: u16,
    pub signal: Signal,
    pub group: RadarGroup,
    pub emitted_ms: u32,
}
#[derive(Clone, Debug, Serialize, Deserialize, ToSchema)]
pub struct RadarOutcome {
    pub symbol: String,
    pub minute: u16,
    pub signal: Signal,
    pub captured: bool,
    pub group: Option<RadarGroup>,
    pub return_15m_pct: Option<String>,
}
#[derive(Clone, Debug, Default, Serialize, Deserialize, ToSchema)]
pub struct RadarReview {
    pub session: NaiveDate,
    pub universe: usize,
    pub complete: usize,
    pub partial: usize,
    pub unknown: usize,
    pub detected: usize,
    pub captured: usize,
    pub missed: usize,
    pub via_premarket: usize,
    pub via_flow: usize,
    #[serde(default)]
    pub via_scanner: usize,
    pub revised: usize,
    pub outcomes: Vec<RadarOutcome>,
}
#[derive(Debug, Serialize, ToSchema)]
pub struct RadarResponse {
    pub access: Vec<ProductPolicy>,
    pub generated_at: DateTime<Utc>,
    pub session: NaiveDate,
    pub minute: u16,
    pub close_minute: u16,
    pub regular: bool,
    pub budget: RadarBudget,
    pub ib: FeedState,
    pub theta: FeedState,
    pub expirations: FeedState,
    pub history: FeedState,
    pub positions: FeedState,
    pub minutes: FeedState,
    pub totals: RadarTotals,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub scanner: Option<RadarScanner>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub motion: Option<RadarMotion>,
    pub matched: usize,
    pub offset: usize,
    pub rows: Vec<RadarRow>,
    pub alerts: Vec<RadarAlert>,
    pub signals: Vec<RadarSignal>,
    pub changes: Vec<RadarMove>,
    pub review: Option<RadarReview>,
}

pub(super) type Minutes = BTreeMap<u16, Bar>;
pub(super) type Expiring = HashSet<(String, NaiveDate)>;
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(super) struct Targets {
    pub managed: Option<super::managed::Plan>,
    pub line_limited: bool,
    pub day: NaiveDate,
    pub lines: Vec<String>,
    pub scanner_ids: BTreeMap<String, i32>,
    pub scan: bool,
    pub history_stopped: HashSet<String>,
    pub backfill: Vec<String>,
    pub run: bool,
}
pub(super) enum Event {
    Tick,
    Stop,
    Read(RadarQuery, oneshot::Sender<RadarResponse>),
    Theta(FeedState),
    Expirations(NaiveDate, Option<Expiring>),
    Trades(NaiveDate, Batch),
    Broker(FeedState),
    Confirmed(NaiveDate, String, i32),
    Board(NaiveDate, ScannerCode, BoardState),
    Rankings(NaiveDate, ScannerCode, u32, Vec<ScannerListing>),
    Limit(NaiveDate, usize),
    Held(NaiveDate, Option<BTreeSet<String>>),
    Line(NaiveDate, String, LineEvent),
    ReserveBackfill(NaiveDate, String, oneshot::Sender<bool>),
    StopBackfill(NaiveDate, String),
    Bars {
        day: NaiveDate,
        symbol: String,
        bars: Option<Minutes>,
        backfill: bool,
    },
    Archive(NaiveDate, Option<super::store::Archive>),
}
pub(super) enum LineEvent {
    Open,
    Last {
        ms: u32,
        price: String,
    },
    Quote {
        ms: u32,
        field: finance_ib::market::QuoteField,
        value: Option<finance_market_protocol::DecimalText>,
    },
    Delayed,
    Denied,
    Closed,
}
pub(super) type Sender = tokio::sync::mpsc::Sender<Event>;
