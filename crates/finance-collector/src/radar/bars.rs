//! Prices are stored as precise decimals. The minute is the END of a
//! completed regular-session bar, in Eastern wall-clock minutes.
use super::{exact, positive_price};
use chrono::NaiveDate;
use rust_decimal::Decimal as D;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use utoipa::ToSchema;

pub const OPEN: u16 = 570;
pub const CLOSE: u16 = 960;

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
        let bar = Self {
            open: positive_price(open)?,
            high: positive_price(high)?,
            low: positive_price(low)?,
            close: positive_price(close)?,
            volume: D::from_str_exact(volume).ok()?,
        };
        bar.valid().then_some(bar)
    }

    /// Validate typed values too, e.g. when resuming a staged partial page.
    pub fn valid(&self) -> bool {
        self.low > D::ZERO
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
    let mut bar = *bars.get(&(OPEN + 1))?;
    for m in OPEN + 2..=end {
        bar.join(*bars.get(&m)?);
    }
    Some(bar)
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
