//! Prices are stored as precise decimals. The minute is the END of a
//! completed regular-session bar, in Eastern wall-clock minutes.
use super::exact;
use chrono::NaiveDate;
use finance_ib::market::signed_reference;
use rust_decimal::Decimal as D;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use utoipa::ToSchema;

pub const OPEN: u16 = 570;
pub const CLOSE: u16 = 960;
/// End offsets are always relative to the ledger origin OPEN, including night sessions.
pub const FUTURE_MINUTES: u16 = 23 * 60;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Bar {
    pub open: D,
    pub high: D,
    pub low: D,
    pub close: D,
    pub volume: D,
}

impl Bar {
    pub fn parse(open: &str, high: &str, low: &str, close: &str, volume: &str) -> Option<Self> {
        Self::parse_for_symbol("", open, high, low, close, volume)
    }

    pub fn parse_for_symbol(
        symbol: &str,
        open: &str,
        high: &str,
        low: &str,
        close: &str,
        volume: &str,
    ) -> Option<Self> {
        let bar = Self {
            open: D::from_str_exact(open).ok()?,
            high: D::from_str_exact(high).ok()?,
            low: D::from_str_exact(low).ok()?,
            close: D::from_str_exact(close).ok()?,
            volume: D::from_str_exact(volume).ok()?,
        };
        bar.valid_for_symbol(symbol).then_some(bar)
    }

    /// Validate typed values too, e.g. when resuming a staged partial page.
    pub fn valid(&self) -> bool {
        self.valid_for_symbol("")
    }

    pub fn valid_for_symbol(&self, symbol: &str) -> bool {
        (self.low > D::ZERO || (signed_reference(symbol) && self.low >= D::from(-100_000_000i32)))
            && self.low <= self.open.min(self.close)
            && self.high >= self.open.max(self.close)
            && self.high <= D::from(100_000_000u32)
            && self.volume >= D::ZERO
            && self.volume <= D::from(10_000_000_000_000i64)
    }

    fn join(&mut self, bar: Self) {
        self.high = self.high.max(bar.high);
        self.low = self.low.min(bar.low);
        self.close = bar.close;
        self.volume += bar.volume;
    }
}

#[derive(Default)]
struct Wilder {
    previous: Option<D>,
    n: u32,
    gain: D,
    loss: D,
}
impl Wilder {
    fn push(&mut self, price: D) -> Option<D> {
        let change = price - self.previous.replace(price)?;
        let up = change.max(D::ZERO);
        let down = (-change).max(D::ZERO);
        self.n += 1;
        if self.n <= 14 {
            self.gain += up;
            self.loss += down;
            if self.n != 14 {
                return None;
            }
            self.gain /= D::from(14);
            self.loss /= D::from(14);
        } else {
            self.gain = (self.gain * D::from(13) + up) / D::from(14);
            self.loss = (self.loss * D::from(13) + down) / D::from(14);
        }
        let total = self.gain + self.loss;
        Some(if total.is_zero() {
            D::from(50)
        } else {
            self.gain * D::ONE_HUNDRED / total
        })
    }

    /// After a down move x, RSI = 100*13*G / (13*(G+L) + x).
    fn oversold_price(&self) -> Option<D> {
        if self.n < 14 || (self.gain + self.loss).is_zero() {
            return None;
        }
        let drop = (self.gain * D::from(7) / D::from(3) - self.loss) * D::from(13);
        let target = self.previous? - drop.max(D::ZERO);
        (target > D::ZERO).then_some(target)
    }
}
fn display(value: D) -> String {
    exact(value.round_dp(6))
}
#[derive(Debug, Clone, Default, Serialize, Deserialize, ToSchema)]
pub struct DailyScreen {
    pub as_of: NaiveDate,
    pub close: String,
    pub rsi: Option<String>,
    pub oversold_at: Option<String>,
    pub atr: Option<String>,
    pub distance_atr: Option<String>,
    pub ma_20: Option<String>,
    pub high_20: Option<String>,
    pub low_20: Option<String>,
    pub priority: u16,
}

/// Only settled sessions strictly before the target day enter the scan.
pub fn daily(history: &BTreeMap<NaiveDate, Bar>, session: NaiveDate) -> Option<DailyScreen> {
    let (&day, last) = history.range(..session).next_back()?;
    let mut w = Wilder::default();
    let mut rsi = None;
    let mut atr = D::ZERO;
    let mut n = 0;
    for b in history.range(..session).map(|(_, b)| b) {
        if let Some(prev) = w.previous {
            let tr = b.high.max(prev) - b.low.min(prev);
            n += 1;
            if n <= 14 {
                atr += tr;
                if n == 14 {
                    atr /= D::from(14)
                }
            } else {
                atr = (atr * D::from(13) + tr) / D::from(14)
            }
        }
        rsi = w.push(b.close);
    }
    let target = w.oversold_price();
    let distance = target.and_then(|p| (last.close - p).checked_div(atr));
    let extrema = history
        .range(..session)
        .rev()
        .take(20)
        .map(|(_, b)| b)
        .collect::<Vec<_>>();
    let levels = (extrema.len() == 20).then(|| {
        (
            extrema.iter().map(|b| b.high).max().unwrap(),
            extrema.iter().map(|b| b.low).min().unwrap(),
        )
    });
    let ma_20 = levels.map(|_| extrema.iter().map(|b| b.close).sum::<D>() / D::from(20));
    let mut priority = 0;
    if rsi.is_some_and(|r| r <= D::from(30)) {
        priority += 40;
    } else if let Some(x) = distance
        && x <= D::from(2)
    {
        priority += if x <= D::new(5, 1) {
            35
        } else if x <= D::ONE {
            25
        } else {
            12
        };
    }
    if let Some((high, low)) = levels
        && !atr.is_zero()
        && (high - last.close).min(last.close - low) <= atr / D::from(4)
    {
        priority += 15;
    }
    if !atr.is_zero() && ma_20.is_some_and(|ma| (last.close - ma).abs() <= atr / D::from(4)) {
        priority += 5;
    }
    // Keep stale history visible without admitting it as today's signal.
    if (session - day).num_days() > 6 {
        priority = 0
    }
    Some(DailyScreen {
        as_of: day,
        close: exact(last.close),
        rsi: rsi.map(display),
        oversold_at: target.map(display),
        atr: (n >= 14).then(|| display(atr)),
        distance_atr: distance.map(display),
        ma_20: ma_20.map(display),
        high_20: levels.map(|(h, _)| exact(h)),
        low_20: levels.map(|(_, l)| exact(l)),
        priority,
    })
}

#[derive(Debug, Default, Clone, Serialize, Deserialize, ToSchema)]
pub struct Factors {
    pub end_minute: u16,
    pub rsi_1m: Option<String>,
    pub rsi_5m: Option<String>,
    /// Approximation from regular session typical prices, never tick VWAP.
    pub vwap_estimate: Option<String>,
    pub volume_ratio: Option<String>,
    pub close: String,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, ToSchema, PartialEq, Eq, Ord, PartialOrd)]
#[serde(rename_all = "snake_case")]
pub enum Signal {
    Rsi1m,
    Rsi5m,
    Breakout,
    VwapReclaim,
}
#[derive(Clone, Debug, Default)]
pub struct Scan {
    pub latest: Option<Factors>,
    pub signals: Vec<(u16, Signal)>,
    /// Comparisons with all required inputs, including negative results.
    pub evaluated: BTreeMap<Signal, u16>,
    pub contiguous: u16,
}

pub fn session_bar(bars: &BTreeMap<u16, Bar>, end: u16) -> Option<Bar> {
    if !(OPEN + 1..=CLOSE).contains(&end) {
        return None;
    }
    aggregate_session(bars, end)
}

pub fn aggregate_session(bars: &BTreeMap<u16, Bar>, end: u16) -> Option<Bar> {
    if !(OPEN + 1..=OPEN + FUTURE_MINUTES).contains(&end) {
        return None;
    }
    let mut bar = *bars.get(&(OPEN + 1))?;
    for m in OPEN + 2..=end {
        bar.join(*bars.get(&m)?);
    }
    Some(bar)
}

pub const SETTLED_SPARSE_SCHEMA: &str = "settled-sparse.v1";
pub const MIN_SPARSE_CONFIRMATIONS: u16 = 2;

/// Unified explicit minute & session gap taxonomy across IBKR underlyings and
/// ThetaData options. Missing or silent intervals are never zero-filled.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GapClass {
    /// Observed closed or provisional OHLCV bar (`b`, `p`, or released `a`/`s`).
    RegularBar,
    /// Source explicitly reported zero volume/trades (`z`, `q`) with OHLC kept `NULL`.
    ExplicitZeroTrade,
    /// Post-close multi-pass re-verified sparse omission (`settled_sparse` / `no_trade_confirmed`).
    SettledSparse,
    /// Full-day market holiday/weekend (`closed`) or outside scheduled half-day close.
    MarketClosed,
    /// Equity/ETF outside effective dated universe membership (`unlisted`).
    Unlisted,
    /// Option after expiry or morning-settled index/VX future on/after settlement (`outside`).
    OutsideLifecycle,
    /// Late / not-yet-published provider report (`unreported`, e.g. Theta HTTP 472).
    Unreported,
    /// Missing market data entitlement (`not_entitled` / `denied`).
    Unauthorized,
    /// Unsupported contract or request parameters (`parameters`, `oversized`, `contract`, `invalid`).
    Unsupported,
    /// Intraday unclosed/waiting or single-pass/transient gap awaiting retry (`pending`, `retry`).
    RetryableMissing,
    /// Quarantined for calendar, integrity, or scope review (`calendar`, `damaged`, `unselected`, `paused`).
    Isolated,
}

pub fn classify_minute_code(
    code: u8,
    session_state: &str,
    reason: Option<&str>,
) -> Option<GapClass> {
    match code {
        b'b' | b'p' | b'a' | b's' => Some(GapClass::RegularBar),
        b'o' => Some(GapClass::OutsideLifecycle),
        b'z' | b'q' => Some(GapClass::ExplicitZeroTrade),
        b'n' if session_state == "settled_sparse"
            || matches!(reason, Some("settled_sparse" | "no_trade_confirmed")) =>
        {
            Some(GapClass::SettledSparse)
        }
        b'n' | b'l' | b'w' | b'f' => Some(GapClass::RetryableMissing),
        b'r' => Some(match reason {
            Some("unreported") => GapClass::Unreported,
            _ => GapClass::RetryableMissing,
        }),
        b'u' => Some(if session_state == "unlisted" {
            GapClass::Unlisted
        } else {
            GapClass::RetryableMissing
        }),
        b'x' => Some(classify_session_gap(session_state, reason, false)),
        _ => None,
    }
}

pub fn classify_session_gap(state: &str, reason: Option<&str>, is_option: bool) -> GapClass {
    match state {
        "complete" | "archived" | "seed" => GapClass::RegularBar,
        "closed" => GapClass::MarketClosed,
        "unlisted" => GapClass::Unlisted,
        "outside" => GapClass::OutsideLifecycle,
        "settled_sparse" => GapClass::SettledSparse,
        "sparse" if matches!(reason, Some("settled_sparse" | "no_trade_confirmed")) => {
            GapClass::SettledSparse
        }
        "checked" if is_option => GapClass::SettledSparse,
        "paused" => GapClass::Isolated,
        "blocked" => match reason {
            Some("outside_lifecycle") => GapClass::OutsideLifecycle,
            Some("not_entitled" | "denied") => GapClass::Unauthorized,
            Some("parameters" | "oversized" | "contract" | "invalid") => GapClass::Unsupported,
            Some("calendar" | "damaged" | "unselected") => GapClass::Isolated,
            _ => GapClass::Isolated,
        },
        "retry" => match reason {
            Some("unreported") => GapClass::Unreported,
            _ => GapClass::RetryableMissing,
        },
        "pending" | "waiting" | "running" | "partial" | "unplanned" => GapClass::RetryableMissing,
        _ => GapClass::Isolated,
    }
}

/// Durable metadata for an IBKR regular session whose sparse zero-trade omissions
/// were confirmed across post-close re-verification passes without fabricating bars.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SettledSparse {
    pub schema: String,
    pub expected: u16,
    pub observed: u16,
    pub confirmations: u16,
    /// ASCII mask of length `expected` (`OPEN..OPEN+expected` start minutes):
    /// `'b'` = observed validated OHLCV bar, `'n'` = confirmed no-trade omission.
    pub presence: String,
    /// Aggregate OHLCV across ONLY the observed traded bars (`None` when `observed == 0`).
    pub observed_bar: Option<Bar>,
}

impl SettledSparse {
    pub fn from_session(bars: &BTreeMap<u16, Bar>, end: u16, confirmations: u16) -> Option<Self> {
        Self::for_symbol("", bars, end, confirmations)
    }

    pub fn for_symbol(
        symbol: &str,
        bars: &BTreeMap<u16, Bar>,
        end: u16,
        confirmations: u16,
    ) -> Option<Self> {
        let limit = if finance_ib::market::future_spec(symbol).is_some() {
            OPEN + FUTURE_MINUTES
        } else {
            CLOSE
        };
        if !(OPEN + 1..=limit).contains(&end) || confirmations < MIN_SPARSE_CONFIRMATIONS {
            return None;
        }
        let expected = end - OPEN;
        let observed = u16::try_from(bars.len()).ok()?;
        if observed >= expected
            || bars
                .iter()
                .any(|(&m, b)| !(OPEN + 1..=end).contains(&m) || !b.valid_for_symbol(symbol))
        {
            return None;
        }
        let mut presence = String::with_capacity(usize::from(expected));
        let mut agg: Option<Bar> = None;
        for m in OPEN + 1..=end {
            if let Some(&bar) = bars.get(&m) {
                presence.push('b');
                if let Some(current) = &mut agg {
                    current.join(bar);
                } else {
                    agg = Some(bar);
                }
            } else {
                presence.push('n');
            }
        }
        let out = Self {
            schema: SETTLED_SPARSE_SCHEMA.to_owned(),
            expected,
            observed,
            confirmations,
            presence,
            observed_bar: agg,
        };
        out.validate_for_symbol(symbol, expected, observed)
            .then_some(out)
    }

    pub fn cause(&self) -> &'static str {
        if self.observed == 0 {
            "no_trade_confirmed"
        } else {
            "settled_sparse"
        }
    }

    pub fn validate(&self, expected: u16, observed: u16) -> bool {
        self.validate_for_symbol("", expected, observed)
    }

    pub fn validate_for_symbol(&self, symbol: &str, expected: u16, observed: u16) -> bool {
        let limit = if finance_ib::market::future_spec(symbol).is_some() {
            FUTURE_MINUTES
        } else {
            CLOSE - OPEN
        };
        self.schema == SETTLED_SPARSE_SCHEMA
            && (1..=limit).contains(&expected)
            && self.expected == expected
            && self.observed == observed
            && observed < expected
            && self.confirmations >= MIN_SPARSE_CONFIRMATIONS
            && self.presence.len() == usize::from(expected)
            && self.presence.bytes().all(|c| matches!(c, b'b' | b'n'))
            && self.presence.bytes().filter(|&c| c == b'b').count() == usize::from(observed)
            && match (observed, self.observed_bar) {
                (0, None) => true,
                (1.., Some(bar)) => bar.valid_for_symbol(symbol),
                _ => false,
            }
    }

    pub fn matches_bars(&self, bars: &BTreeMap<u16, Bar>) -> bool {
        self.matches_for_symbol("", bars)
    }

    pub fn matches_for_symbol(&self, symbol: &str, bars: &BTreeMap<u16, Bar>) -> bool {
        if bars.len() != usize::from(self.observed) {
            return false;
        }
        let mut agg: Option<Bar> = None;
        for (idx, code) in self.presence.bytes().enumerate() {
            let minute = OPEN + 1 + idx as u16;
            match (code, bars.get(&minute)) {
                (b'b', Some(&bar)) if bar.valid_for_symbol(symbol) => {
                    if let Some(current) = &mut agg {
                        current.join(bar);
                    } else {
                        agg = Some(bar);
                    }
                }
                (b'n', None) => {}
                _ => return false,
            }
        }
        agg == self.observed_bar
    }
}

/// Rebuild from at most one session so that historical revisions are honored.
/// Gaps reset the rolling window. An incomplete day cannot produce a session VWAP.
pub fn scan(bars: &BTreeMap<u16, Bar>, cutoff: u16) -> Scan {
    scan_observing(bars, cutoff, |_, _| {})
}

/// Count the actual comparisons. The caller can restrict its own live counts
/// to forward edges without retaining an extra time series for every symbol.
pub fn scan_observing(
    bars: &BTreeMap<u16, Bar>,
    cutoff: u16,
    mut observe: impl FnMut(u16, Signal),
) -> Scan {
    let mut out = Scan::default();
    let mut evaluated = |t, signal| {
        *out.evaluated.entry(signal).or_default() += 1;
        observe(t, signal);
    };
    let cutoff = cutoff.min(CLOSE);
    if cutoff <= OPEN {
        return out;
    }
    let mut one = Wilder::default();
    let mut five = Wilder::default();
    let mut prev1 = None;
    let mut prev5 = None;
    let mut last = OPEN;
    let mut contiguous = true;
    let mut weighted = D::ZERO;
    let mut volume = D::ZERO;
    let mut above_vwap = None;
    let latest = bars.range(..=cutoff).next_back().map(|(k, _)| *k);
    for (&t, bar) in bars.range(OPEN + 1..=cutoff) {
        if t != last + 1 {
            one = Wilder::default();
            five = Wilder::default();
            prev1 = None;
            prev5 = None;
            out.contiguous = 0;
            contiguous = false;
        }
        last = t;
        out.contiguous += 1;
        let rsi = one.push(bar.close);
        if prev1.is_some() && rsi.is_some() {
            evaluated(t, Signal::Rsi1m);
        }
        if cross_below(prev1, rsi) {
            out.signals.push((t, Signal::Rsi1m))
        }
        prev1 = rsi;
        if (t - OPEN).is_multiple_of(5) && out.contiguous >= 5 {
            let r = five.push(bar.close);
            if prev5.is_some() && r.is_some() {
                evaluated(t, Signal::Rsi5m);
            }
            if cross_below(prev5, r) {
                out.signals.push((t, Signal::Rsi5m))
            }
            prev5 = r;
        }
        let mut ratio = None;
        if out.contiguous > 20 {
            let mut sum = D::ZERO;
            let mut high = D::ZERO;
            for (_, b) in bars.range(t - 20..t) {
                sum += b.volume;
                high = high.max(b.high);
            }
            ratio = (bar.volume * D::from(20)).checked_div(sum);
            if ratio.is_some() {
                evaluated(t, Signal::Breakout);
            }
            if bar.close > high && ratio.is_some_and(|r| r >= D::from(2)) {
                out.signals.push((t, Signal::Breakout))
            }
        }
        let mut vwap = None;
        if contiguous {
            weighted += (bar.high + bar.low + bar.close) / D::from(3) * bar.volume;
            volume += bar.volume;
            vwap = weighted.checked_div(volume);
            if let Some(avg) = vwap {
                let above = bar.close > avg;
                if above_vwap.is_some() {
                    evaluated(t, Signal::VwapReclaim);
                }
                if above && above_vwap == Some(false) {
                    out.signals.push((t, Signal::VwapReclaim))
                }
                above_vwap = Some(above);
            }
        }
        if Some(t) == latest {
            out.latest = Some(Factors {
                end_minute: t,
                rsi_1m: rsi.map(display),
                rsi_5m: prev5.map(display),
                vwap_estimate: vwap.map(display),
                volume_ratio: ratio.map(display),
                close: exact(bar.close),
            });
        }
    }
    out
}

fn cross_below(before: Option<D>, now: Option<D>) -> bool {
    before.is_some_and(|v| v > D::from(30)) && now.is_some_and(|v| v <= D::from(30))
}

#[cfg(test)]
mod gap_taxonomy_tests {
    use super::*;

    #[test]
    fn unified_taxonomy_distinguishes_zero_trade_sparse_closed_outside_and_refusals() {
        assert_eq!(
            classify_minute_code(b'b', "complete", None),
            Some(GapClass::RegularBar)
        );
        assert_eq!(
            classify_minute_code(b'p', "pending", None),
            Some(GapClass::RegularBar)
        );
        assert_eq!(
            classify_minute_code(b'z', "checked", None),
            Some(GapClass::ExplicitZeroTrade)
        );
        assert_eq!(
            classify_minute_code(b'q', "pending", None),
            Some(GapClass::ExplicitZeroTrade)
        );
        assert_eq!(
            classify_minute_code(b'n', "settled_sparse", Some("settled_sparse")),
            Some(GapClass::SettledSparse)
        );
        assert_eq!(
            classify_minute_code(b'n', "settled_sparse", Some("no_trade_confirmed")),
            Some(GapClass::SettledSparse)
        );
        assert_eq!(
            classify_minute_code(b'n', "retry", Some("partial")),
            Some(GapClass::RetryableMissing)
        );
        assert_eq!(
            classify_minute_code(b'r', "retry", Some("unreported")),
            Some(GapClass::Unreported)
        );
        assert_eq!(
            classify_session_gap("closed", None, false),
            GapClass::MarketClosed
        );
        assert_eq!(
            classify_session_gap("unlisted", None, false),
            GapClass::Unlisted
        );
        assert_eq!(
            classify_session_gap("outside", None, true),
            GapClass::OutsideLifecycle
        );
        assert_eq!(
            classify_session_gap("retry", Some("unreported"), true),
            GapClass::Unreported
        );
        assert_eq!(
            classify_session_gap("blocked", Some("not_entitled"), false),
            GapClass::Unauthorized
        );
        assert_eq!(
            classify_session_gap("blocked", Some("denied"), true),
            GapClass::Unauthorized
        );
        for unsupported in ["parameters", "oversized", "contract", "invalid"] {
            assert_eq!(
                classify_session_gap("blocked", Some(unsupported), true),
                GapClass::Unsupported
            );
        }
        assert_eq!(
            classify_session_gap("retry", Some("partial"), false),
            GapClass::RetryableMissing
        );
        assert_eq!(
            classify_session_gap("pending", Some("collecting"), false),
            GapClass::RetryableMissing
        );
    }

    #[test]
    fn settled_sparse_bitmap_never_fabricates_bars_and_detects_tampering() {
        let first = Bar::parse("10.25", "10.50", "10.00", "10.40", "12.5").unwrap();
        let last = Bar::parse("10.45", "10.80", "10.10", "10.75", "7.5").unwrap();
        let mut bars = BTreeMap::from([(571, first), (780, last)]);
        assert!(session_bar(&bars, 780).is_none());
        assert!(SettledSparse::from_session(&bars, 780, 1).is_none());

        let settled = SettledSparse::from_session(&bars, 780, 2).unwrap();
        assert_eq!(settled.cause(), "settled_sparse");
        assert_eq!(settled.expected, 210);
        assert_eq!(settled.observed, 2);
        assert!(settled.presence.starts_with('b'));
        assert!(settled.presence.ends_with('b'));
        assert_eq!(settled.presence.bytes().filter(|&c| c == b'n').count(), 208);
        let agg = settled.observed_bar.unwrap();
        assert_eq!(exact(agg.open), "10.25");
        assert_eq!(exact(agg.high), "10.8");
        assert_eq!(exact(agg.low), "10");
        assert_eq!(exact(agg.close), "10.75");
        assert_eq!(exact(agg.volume), "20");
        assert!(settled.matches_bars(&bars));

        bars.insert(572, first);
        assert!(!settled.matches_bars(&bars));

        let empty = SettledSparse::from_session(&BTreeMap::new(), 780, 2).unwrap();
        assert_eq!(empty.cause(), "no_trade_confirmed");
        assert!(empty.observed_bar.is_none());
        assert!(empty.presence.bytes().all(|c| c == b'n'));
        assert!(empty.matches_bars(&BTreeMap::new()));
    }
}
