//! Read the local Theta Terminal US options full trade stream. All timestamps
//! here are exchange-local. A print is evidence of a trade, not a dealer position.
use super::{exact, positive_price, underlying, valid_root};
use chrono::NaiveDate;
use rust_decimal::Decimal as D;
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use utoipa::ToSchema;

pub mod capture;

const HISTORY: usize = 100_000;
const MAX_WINDOWS: usize = 100_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum PrintKind {
    Block,
    Sweep,
    Cluster,
    Complex,
    Auction,
    Unclassified,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum TakerSide {
    Buy,
    Sell,
    Unknown,
}

#[derive(Clone, Debug, Serialize, Deserialize, ToSchema)]
pub struct RadarAlert {
    pub symbol: String,
    pub root: String,
    pub session: NaiveDate,
    pub expiry: NaiveDate,
    pub strike: String,
    pub right: String,
    pub ms: u32,
    pub sequence: String,
    pub exchange: u16,
    pub condition: u16,
    pub kind: PrintKind,
    pub taker: TakerSide,
    pub contracts: String,
    pub price: String,
    pub premium_estimate: String,
    pub bid: Option<String>,
    pub ask: Option<String>,
    pub quote_age_ms: Option<u32>,
    pub inferred_dealer_change: Option<String>,
    pub cluster_premium: Option<String>,
}

#[derive(Default, Debug, Clone, Serialize, Deserialize)]
pub struct Pulse {
    pub trades: u64,
    #[serde(default)]
    pub eligible_trades: u64,
    #[serde(default)]
    pub fresh_books: u64,
    #[serde(default)]
    pub signed_trades: u64,
    pub zero_volume: u64,
    #[serde(default)]
    pub eligible_zero_volume: u64,
    pub gross: D,
    #[serde(default)]
    pub priced_contracts: u64,
    #[serde(default)]
    pub unpriced_contracts: u64,
    pub alert_count: u32,
    pub last_ms: Option<u32>,
    pub catalyst_ms: Option<u32>,
    pub strength: u16,
}

#[derive(Deserialize)]
struct Frame<'a> {
    #[serde(borrow)]
    header: Header<'a>,
    #[serde(borrow)]
    contract: Option<Contract<'a>>,
    #[serde(borrow)]
    quote: Option<Quote<'a>>,
    #[serde(borrow)]
    trade: Option<Trade<'a>>,
}
#[derive(Deserialize)]
struct Header<'a> {
    r#type: &'a str,
    status: Option<&'a str>,
    response: Option<&'a str>,
    req_id: Option<u32>,
}
#[derive(Deserialize)]
struct Contract<'a> {
    security_type: &'a str,
    root: &'a str,
    expiration: u32,
    strike: u64,
    right: &'a str,
}
#[derive(Deserialize)]
struct Quote<'a> {
    date: u32,
    ms_of_day: u32,
    bid_size: Option<u64>,
    ask_size: Option<u64>,
    bid_exchange: Option<i32>,
    ask_exchange: Option<i32>,
    bid_condition: Option<i32>,
    ask_condition: Option<i32>,
    #[serde(borrow)]
    bid: Option<&'a RawValue>,
    #[serde(borrow)]
    ask: Option<&'a RawValue>,
}
#[derive(Deserialize)]
struct Trade<'a> {
    date: u32,
    ms_of_day: u32,
    sequence: i64,
    condition: u16,
    exchange: u16,
    size: u64,
    #[serde(borrow)]
    price: &'a RawValue,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq)]
struct Key {
    root: String,
    expiry: NaiveDate,
    strike: u64,
    call: bool,
}
#[derive(Clone, Copy)]
struct Book {
    ms: u32,
    bid: D,
    ask: D,
}

// The session and contract are scoped by Tape and Key. Match the remaining
// columns in the archived prints and the historical trade/quote pairs.
#[derive(Clone, Copy, Hash, PartialEq, Eq)]
struct PrintKey {
    ms: u32,
    sequence: i64,
    exchange: u16,
    condition: u16,
}

// Separate buy and sell windows. Each accepted leg has a matching entry
// in the same bounded FIFO used for retransmission detection.
#[derive(Default)]
struct Window {
    prints: VecDeque<(PrintKey, D)>,
    venues: BTreeMap<u16, usize>,
    gross: D,
}
impl Window {
    fn pop(&mut self) {
        if let Some((print, amount)) = self.prints.pop_front() {
            self.gross = self.gross.saturating_sub(amount);
            if let Some(count) = self.venues.get_mut(&print.exchange) {
                *count -= 1;
                if *count == 0 {
                    self.venues.remove(&print.exchange);
                }
            }
        }
    }
    fn record(&mut self, print: PrintKey, premium: D, threshold: D) -> Option<String> {
        let ts = print.ms;
        // A late trade can still be an individual block, but the aggregate
        // attached to it must never contain later exchange timestamps.
        if self.prints.back().is_some_and(|(p, _)| p.ms > ts) {
            return None;
        }
        while self.prints.front().is_some_and(|(p, _)| ts - p.ms > 500) {
            self.pop();
        }
        self.prints.push_back((print, premium));
        *self.venues.entry(print.exchange).or_default() += 1;
        self.gross = self.gross.saturating_add(premium);
        if self.venues.len() < 2 || self.gross < threshold {
            return None;
        }
        let total = exact(self.gross);
        // A new alert must be supported entirely by new executions.
        *self = Self::default();
        Some(total)
    }
}
#[derive(Default)]
pub struct Tape {
    session: Option<NaiveDate>,
    books: HashMap<Key, (u32, Option<Book>)>,
    pruned_ms: Option<u32>,
    windows: HashMap<Key, [Window; 2]>,
    versions: HashMap<Key, String>,
    seen: HashSet<PrintId>,
    queue: VecDeque<PrintId>,
}
type PrintId = (Key, PrintKey);

#[derive(Debug, PartialEq, Eq)]
pub enum FrameState {
    Connected,
    Subscribed(u32),
    Refused,
    Disconnected,
    Ignored,
    Quote,
    Trade,
    Invalid,
    Correction,
}

pub struct FlowRules<'a> {
    pub day: NaiveDate,
    pub now_ms: u32,
    pub threshold: D,
    pub multipliers: &'a BTreeMap<String, u32>,
    pub zero: &'a HashSet<(String, NaiveDate)>,
    /// Actual trading date for AM-settled contracts is the preceding session.
    pub next_session: Option<NaiveDate>,
}
#[derive(Default)]
pub struct Batch {
    pub pulses: HashMap<String, Pulse>,
    pub expiring: HashSet<(String, NaiveDate)>,
    pub alerts: Vec<RadarAlert>,
    pub corrections: u64,
    pub invalid: u64,
    pub first_ms: Option<u32>,
    pub last_ms: Option<u32>,
    pub late: u32,
}

fn date(d: u32) -> Option<NaiveDate> {
    NaiveDate::from_ymd_opt((d / 10000) as i32, (d / 100) % 100, d % 100)
}
fn decimal(v: &RawValue) -> Option<D> {
    positive_price(v.get().trim_matches('"'))
}

fn control(h: &Header<'_>) -> Option<FrameState> {
    if h.r#type == "REQ_RESPONSE" && h.response != Some("SUBSCRIBED") {
        return Some(FrameState::Refused);
    }
    if h.status.is_some_and(|s| s != "CONNECTED") || h.r#type == "ERROR" {
        return Some(FrameState::Disconnected);
    }
    match h.r#type {
        "STATUS" => Some(FrameState::Connected),
        "REQ_RESPONSE" => Some(h.req_id.map_or(FrameState::Invalid, FrameState::Subscribed)),
        "TRADE" | "QUOTE" => None,
        _ => Some(FrameState::Ignored),
    }
}

impl Tape {
    /// Until the current request is acknowledged, never touch deduplication,
    /// direction or sweep state, even for syntactically valid prints.
    pub fn handshake(line: &[u8]) -> FrameState {
        match serde_json::from_slice::<Frame>(line) {
            Ok(f) => control(&f.header).unwrap_or(FrameState::Ignored),
            Err(_) => FrameState::Invalid,
        }
    }
    /// A fresh book is required after reconnect. Preserve the sequence cache
    /// for short retransmissions but never match an old quote or a split sweep.
    pub fn disconnected(&mut self) {
        self.books.clear();
        self.pruned_ms = None;
        self.windows.clear();
        self.versions.clear();
    }
    /// Decode a v1 replay. Managed streams must use ingest_verified.
    pub fn ingest(&mut self, line: &[u8], rules: &FlowRules<'_>, out: &mut Batch) -> FrameState {
        self.ingest_recording(line, rules, out, None)
    }
    pub fn ingest_recording(
        &mut self,
        line: &[u8],
        rules: &FlowRules<'_>,
        out: &mut Batch,
        recording: Option<(&mut capture::Recorder, i64)>,
    ) -> FrameState {
        // V1 archived replay only. No live collector is wired to this method.
        self.ingest_verified(line, rules, out, recording, |name, _| {
            let root = name.split_once(':')?.0;
            let m = rules
                .multipliers
                .get(root)
                .copied()
                .or_else(|| (!root.bytes().any(|b| b.is_ascii_digit())).then_some(100))?;
            Some((m, "v1".to_owned()))
        })
    }

    /// Look up the actual series after recording. A missing amount cannot be a zero.
    pub fn ingest_verified(
        &mut self,
        line: &[u8],
        rules: &FlowRules<'_>,
        out: &mut Batch,
        recording: Option<(&mut capture::Recorder, i64)>,
        resolve: impl FnOnce(&str, u32) -> Option<(u32, String)>,
    ) -> FrameState {
        if self.session != Some(rules.day) {
            *self = Self {
                session: Some(rules.day),
                ..Default::default()
            };
        }
        let state = self
            .parse(line, rules, out, recording, resolve)
            .unwrap_or(FrameState::Invalid);
        if state == FrameState::Invalid {
            out.invalid += 1
        }
        if state == FrameState::Correction {
            out.corrections += 1
        }
        state
    }
    fn parse(
        &mut self,
        line: &[u8],
        rules: &FlowRules<'_>,
        out: &mut Batch,
        recording: Option<(&mut capture::Recorder, i64)>,
        resolve: impl FnOnce(&str, u32) -> Option<(u32, String)>,
    ) -> Option<FrameState> {
        let f: Frame = serde_json::from_slice(line).ok()?;
        if let Some(state) = control(&f.header) {
            if matches!(state, FrameState::Refused | FrameState::Disconnected) {
                self.disconnected();
            }
            return Some(state);
        }
        let c = f.contract?;
        if c.security_type != "OPTION" {
            return Some(FrameState::Ignored);
        }
        if !valid_root(c.root)
            || !matches!(c.right, "C" | "P")
            || c.strike == 0
            || c.strike > 100_000_000_000
        {
            return None;
        }
        let key = Key {
            root: c.root.to_owned(),
            expiry: date(c.expiration)?,
            strike: c.strike,
            call: c.right == "C",
        };
        // Record before the radar's latency, notional, multiplier and anomaly
        // filters. A correction remains evidence, never an executable signal.
        if let Some((recorder, received_ns)) = recording {
            if f.header.r#type == "QUOTE" {
                recorder.quote(&key, f.quote.as_ref()?, rules, received_ns);
            } else {
                recorder.trade(&key, f.trade.as_ref()?, rules, received_ns);
            }
        }
        if f.header.r#type == "QUOTE" {
            let q = f.quote?;
            let ms = q.ms_of_day;
            if date(q.date) != Some(rules.day)
                || ms >= 86_400_000
                || ms > rules.now_ms.saturating_add(3_000)
                || self.books.get(&key).is_some_and(|(latest, _)| ms < *latest)
            {
                return Some(FrameState::Ignored);
            }
            // Keep the timestamp even on a locked, crossed or empty update:
            // delayed delivery of an older valid quote cannot revive the book.
            // Match option_history.rows.classify. Legacy feeds may omit
            // conditions, but both sides must have positive displayed size.
            let firm = [q.bid_condition, q.ask_condition]
                .into_iter()
                .all(|c| matches!(c, None | Some(0 | 1 | 50)));
            let sized = [q.bid_size, q.ask_size]
                .into_iter()
                .all(|s| s.is_some_and(|n| n > 0));
            let book = match (q.bid.and_then(decimal), q.ask.and_then(decimal)) {
                (Some(bid), Some(ask)) if firm && sized && ask > bid => Some(Book { ms, bid, ask }),
                _ => None,
            };
            if self.books.len() >= MAX_WINDOWS && !self.books.contains_key(&key) {
                if self
                    .pruned_ms
                    .is_none_or(|at| rules.now_ms.saturating_sub(at) >= 250)
                {
                    self.books
                        .retain(|_, (ts, _)| rules.now_ms.saturating_sub(*ts) <= 1_500);
                    self.pruned_ms = Some(rules.now_ms);
                }
                if self.books.len() >= MAX_WINDOWS {
                    return Some(FrameState::Ignored);
                }
            }
            self.books.insert(key, (ms, book));
            return Some(FrameState::Quote);
        }
        let t = f.trade?;
        let ts = t.ms_of_day;
        if ts >= 86_400_000
            || date(t.date) != Some(rules.day)
            || ts > rules.now_ms.saturating_add(3_000)
            || key.expiry < rules.day
        {
            return Some(FrameState::Ignored);
        }
        if rules.now_ms.saturating_sub(ts) > 60_000 {
            out.late = out.late.saturating_add(1);
            return Some(FrameState::Ignored);
        }
        if matches!(t.condition, 40..=44 | 117) {
            return Some(FrameState::Correction);
        }
        if t.size == 0 || t.size > 1_000_000_000 {
            return None;
        }
        let price = decimal(t.price)?;
        let print = PrintKey {
            ms: ts,
            sequence: t.sequence,
            exchange: t.exchange,
            condition: t.condition,
        };
        let id = (key.clone(), print);
        if !self.seen.insert(id.clone()) {
            return Some(FrameState::Ignored);
        }
        self.queue.push_back(id);
        if self.queue.len() > HISTORY
            && let Some(old) = self.queue.pop_front()
        {
            self.seen.remove(&old);
            if let Some(pair) = self.windows.get_mut(&old.0) {
                for w in &mut *pair {
                    if w.prints.front().is_some_and(|(p, _)| *p == old.1) {
                        w.pop();
                    }
                }
                if pair.iter().all(|w| w.prints.is_empty()) {
                    self.windows.remove(&old.0);
                    self.versions.remove(&old.0);
                }
            }
        }
        let symbol = underlying(c.root);
        let pulse = out.pulses.entry(symbol.to_owned()).or_default();
        out.first_ms = Some(out.first_ms.unwrap_or(ts).min(ts));
        out.last_ms = Some(out.last_ms.unwrap_or(ts).max(ts));
        pulse.trades += 1;
        pulse.last_ms = pulse.last_ms.max(Some(ts));
        let zero = rules.zero.contains(&(c.root.to_owned(), key.expiry))
            || rules.next_session.is_some_and(|next| {
                if super::morning_settlement(c.root) {
                    key.expiry == next
                } else {
                    key.expiry == rules.day
                }
            });
        if zero {
            out.expiring.insert((c.root.to_owned(), key.expiry));
            pulse.zero_volume = pulse.zero_volume.saturating_add(t.size);
        }
        pulse.last_ms = Some(ts.max(pulse.last_ms.unwrap_or(0)));
        let kind = match t.condition {
            35..=38 | 130..=144 | 147 => PrintKind::Complex,
            92 | 125..=126 => PrintKind::Auction,
            95 => PrintKind::Sweep,
            0 | 18 | 145 | 146 => PrintKind::Block,
            _ => PrintKind::Unclassified,
        };
        let eligible = matches!(kind, PrintKind::Block | PrintKind::Sweep);
        if zero && eligible {
            pulse.eligible_zero_volume = pulse.eligible_zero_volume.saturating_add(t.size);
        }
        let book = self
            .books
            .get(&key)
            .and_then(|(_, book)| *book)
            .filter(|q| ts.checked_sub(q.ms).is_some_and(|dt| dt <= 1500));
        let weight = book
            .filter(|q| eligible && q.bid <= price && price <= q.ask)
            .and_then(|q| ((price - q.bid) - (q.ask - price)).checked_div(q.ask - q.bid));
        let side = match weight {
            // A price heuristic must not contradict explicit aggressor
            // conditions. Keep a conflicting trade visible but unsigned.
            Some(v) if v >= D::new(5, 1) && t.condition != 146 => TakerSide::Buy,
            Some(v) if v <= D::new(-5, 1) && t.condition != 145 => TakerSide::Sell,
            _ => TakerSide::Unknown,
        };
        // Count observations before applying the premium threshold. An
        // unsigned trade cannot contribute to a directional cluster.
        if eligible {
            pulse.eligible_trades += 1;
            pulse.fresh_books += u64::from(book.is_some());
            pulse.signed_trades += u64::from(side != TakerSide::Unknown);
        }
        let name = format!("{}:{}:{}:{}", c.root, key.expiry, c.strike, c.right);
        let Some((multiplier, version)) =
            resolve(&name, ts).filter(|(m, v)| (1..=1_000_000).contains(m) && !v.is_empty())
        else {
            pulse.unpriced_contracts = pulse.unpriced_contracts.saturating_add(t.size);
            self.windows.remove(&key);
            self.versions.remove(&key);
            return Some(FrameState::Trade);
        };
        let premium = price
            .checked_mul(D::from(t.size))?
            .checked_mul(D::from(multiplier))?;
        pulse.priced_contracts = pulse.priced_contracts.saturating_add(t.size);
        pulse.gross = pulse.gross.checked_add(premium)?;
        let cluster = match side {
            TakerSide::Unknown => None,
            _ => {
                if self
                    .versions
                    .insert(key.clone(), version.clone())
                    .is_some_and(|v| v != version)
                {
                    self.windows.remove(&key);
                }
                let pair = self.windows.entry(key.clone()).or_default();
                pair[usize::from(side == TakerSide::Sell)].record(print, premium, rules.threshold)
            }
        };
        if premium < rules.threshold && cluster.is_none() {
            return Some(FrameState::Trade);
        }
        let kind = if cluster.is_some() {
            PrintKind::Cluster
        } else {
            kind
        };
        pulse.alert_count = pulse.alert_count.saturating_add(1);
        if eligible {
            let strength = if matches!(kind, PrintKind::Sweep | PrintKind::Cluster) {
                80
            } else {
                50
            };
            pulse.strength = pulse.strength.max(strength);
            pulse.catalyst_ms = Some(ts.max(pulse.catalyst_ms.unwrap_or(0)));
        }
        out.alerts.push(RadarAlert {
            symbol: symbol.to_owned(),
            root: c.root.to_owned(),
            session: rules.day,
            expiry: key.expiry,
            strike: exact(D::from(c.strike) / D::from(1000)),
            right: c.right.to_owned(),
            ms: ts,
            exchange: t.exchange,
            sequence: t.sequence.to_string(),
            condition: t.condition,
            kind,
            taker: side,
            contracts: t.size.to_string(),
            price: exact(price),
            premium_estimate: exact(premium),
            bid: book.map(|q| exact(q.bid)),
            ask: book.map(|q| exact(q.ask)),
            quote_age_ms: book.map(|q| ts - q.ms),
            inferred_dealer_change: weight
                .filter(|_| side != TakerSide::Unknown)
                .map(|w| exact((-w * D::from(t.size)).round_dp(6))),
            cluster_premium: cluster,
        });
        Some(FrameState::Trade)
    }
}
