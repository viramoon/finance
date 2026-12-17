use super::model::*;
use finance_collector::radar::{
    bars::{self, Scan, Signal},
    exact,
    pool::RadarGroup,
};
use rust_decimal::Decimal;
use std::collections::{BTreeMap, HashMap};

pub(super) type Ledger = BTreeMap<(String, u16, Signal), RadarSignal>;

#[derive(Default)]
pub(super) struct Review {
    by_symbol: HashMap<String, (bool, Vec<RadarOutcome>)>,
}
impl Review {
    /// Classification is based on durable, emitted events. Never reconstruct a
    /// live result from today's final ranking or from backfilled bars.
    pub fn replay(
        &mut self,
        close: u16,
        symbol: &str,
        bars: &Minutes,
        scan: &Scan,
        ledger: &Ledger,
    ) {
        let complete = bars::session_bar(bars, close).is_some();
        let mut rows = Vec::new();
        let mut run = 0;
        let mut end = 0;
        let mut useful = false;
        for &minute in bars.keys() {
            run = if minute == end + 1 { run + 1 } else { 1 };
            end = minute;
            useful |= run >= 16;
        }
        for &(minute, signal) in &scan.signals {
            let key = (symbol.to_string(), minute, signal);
            let matched = ledger.get(&key);
            let return_15m_pct = bars.get(&(minute + 15)).and_then(|later| {
                let start = bars[&minute].close;
                ((later.close - start) * Decimal::ONE_HUNDRED)
                    .checked_div(start)
                    .map(|p| exact(p.round_dp(6)))
            });
            rows.push(RadarOutcome {
                symbol: symbol.into(),
                minute,
                signal,
                captured: matched.is_some(),
                group: matched.map(|s| s.group),
                return_15m_pct,
            });
        }
        if complete || useful || !rows.is_empty() {
            self.by_symbol.insert(symbol.into(), (complete, rows));
        } else {
            self.by_symbol.remove(symbol);
        }
    }
    pub fn recent(&self, symbol: &str) -> Vec<RadarOutcome> {
        self.by_symbol
            .get(symbol)
            .map_or_else(Vec::new, |(_, rows)| {
                rows.iter().rev().take(100).cloned().collect()
            })
    }
    pub fn summary(
        &self,
        day: chrono::NaiveDate,
        universe: usize,
        ledger: &Ledger,
        filter: Option<&str>,
    ) -> RadarReview {
        let mut out = RadarReview {
            session: day,
            universe,
            ..Default::default()
        };
        for (symbol, (complete, rows)) in &self.by_symbol {
            if *complete {
                out.complete += 1
            } else {
                out.partial += 1
            }
            for event in rows {
                out.detected += 1;
                out.captured += usize::from(event.captured);
                out.via_premarket += usize::from(event.group == Some(RadarGroup::Premarket));
                out.via_flow += usize::from(event.group == Some(RadarGroup::Flow));
                out.via_scanner += usize::from(event.group == Some(RadarGroup::Scanner));
                if filter.is_none_or(|s| s == symbol) {
                    out.outcomes.push(event.clone());
                }
            }
        }
        out.unknown = universe.saturating_sub(out.complete + out.partial);
        out.missed = out.detected - out.captured;
        out.revised = ledger.len().saturating_sub(out.captured);
        out.outcomes.sort_unstable_by(|a, b| {
            b.minute
                .cmp(&a.minute)
                .then(a.captured.cmp(&b.captured))
                .then(a.symbol.cmp(&b.symbol))
                .then(a.signal.cmp(&b.signal))
        });
        out.outcomes.truncate(100);
        out
    }
}
