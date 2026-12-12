use std::collections::BTreeMap;

use finance_market_protocol::{BookSide, ConnectionState, Event, Message, TradeSide, U64Text};
use num_bigint_dig::BigInt;
use num_traits::{Signed, Zero};
use serde::Serialize;
use utoipa::ToSchema;

use super::{
    AnalyticsWindow, Observed,
    precision::{RATIO_SCALE, SCALE, amount, average_scaled, fixed, ratio, weighted_price},
};

#[derive(Default)]
struct OrderBook {
    bids: BTreeMap<BigInt, BigInt>,
    asks: BTreeMap<BigInt, BigInt>,
    initialized: bool,
    available: u64,
}

impl OrderBook {
    fn clear(&mut self) {
        self.bids.clear();
        self.asks.clear();
        self.initialized = false;
        self.available = 0;
    }

    fn apply(&mut self, event: &Event) -> bool {
        match &event.message {
            Message::Snapshot(snapshot) => {
                self.bids = snapshot
                    .bids
                    .iter()
                    .map(|level| (amount(&level.price), amount(&level.quantity)))
                    .collect();
                self.asks = snapshot
                    .asks
                    .iter()
                    .map(|level| (amount(&level.price), amount(&level.quantity)))
                    .collect();
                self.initialized = true;
                self.available = event.first_available_ts.get();
                true
            }
            Message::Delta(delta) if self.initialized => {
                for update in &delta.updates {
                    let side = match update.side {
                        BookSide::Bid => &mut self.bids,
                        BookSide::Ask => &mut self.asks,
                    };
                    let price = amount(&update.price);
                    let quantity = amount(&update.quantity);
                    if quantity.is_zero() {
                        side.remove(&price);
                    } else {
                        side.insert(price, quantity);
                    }
                }
                self.available = self.available.max(event.first_available_ts.get());
                true
            }
            _ => false,
        }
    }

    fn top(&self) -> Option<Top> {
        let (bid, bid_quantity) = self.bids.last_key_value()?;
        let (ask, ask_quantity) = self.asks.first_key_value()?;
        if bid > ask {
            return None;
        }
        Some(Top {
            bid: bid.clone(),
            bid_quantity: bid_quantity.clone(),
            ask: ask.clone(),
            ask_quantity: ask_quantity.clone(),
        })
    }

    fn liquidity(&self, ts: u64, top: &Top, query: &AnalyticsWindow) -> Liquidity {
        let depth_bids: BigInt = self.bids.values().rev().take(query.book_levels).sum();
        let depth_asks: BigInt = self.asks.values().take(query.book_levels).sum();
        let mid_twice = top.mid_twice();
        let (bid_depth_near, ask_depth_near) = if mid_twice.is_positive() {
            let limit = &mid_twice * query.depth_bps;
            let within = |price: &BigInt| (2u8 * price - &mid_twice).abs() * 10_000u16 <= limit;
            let bids: BigInt = self
                .bids
                .iter()
                .rev()
                .take_while(|(price, _)| within(price))
                .map(|(_, q)| q)
                .sum();
            let asks: BigInt = self
                .asks
                .iter()
                .take_while(|(price, _)| within(price))
                .map(|(_, q)| q)
                .sum();
            (Some(fixed(&bids, SCALE)), Some(fixed(&asks, SCALE)))
        } else {
            (None, None)
        };
        let spread = &top.ask - &top.bid;
        Liquidity {
            ts: ts.into(),
            bid: fixed(&top.bid, SCALE),
            ask: fixed(&top.ask, SCALE),
            bid_quantity: fixed(&top.bid_quantity, SCALE),
            ask_quantity: fixed(&top.ask_quantity, SCALE),
            midpoint: fixed(&(&mid_twice * 5u8), SCALE + 1),
            spread: fixed(&spread, SCALE),
            spread_bps: mid_twice
                .is_positive()
                .then(|| ratio(&(spread * 20_000u16), &mid_twice, RATIO_SCALE))
                .flatten(),
            top_imbalance: imbalance(&top.bid_quantity, &top.ask_quantity),
            depth_imbalance: imbalance(&depth_bids, &depth_asks),
            depth_bid: fixed(&depth_bids, SCALE),
            depth_ask: fixed(&depth_asks, SCALE),
            near_depth_bid: bid_depth_near,
            near_depth_ask: ask_depth_near,
            buy_sweep: query
                .sweep_quantity
                .as_ref()
                .map(|quantity| sweep(self.asks.iter(), quantity, &mid_twice, 1)),
            sell_sweep: query
                .sweep_quantity
                .as_ref()
                .map(|quantity| sweep(self.bids.iter().rev(), quantity, &mid_twice, -1)),
        }
    }
}

fn imbalance(bid: &BigInt, ask: &BigInt) -> Option<String> {
    ratio(&(bid - ask), &(bid + ask), RATIO_SCALE)
}

fn sweep<'a>(
    levels: impl Iterator<Item = (&'a BigInt, &'a BigInt)>,
    requested: &BigInt,
    mid_twice: &BigInt,
    side: i8,
) -> Sweep {
    let mut remaining = requested.clone();
    let mut notional = BigInt::zero();
    for (price, quantity) in levels {
        let filled = std::cmp::min(&remaining, quantity).clone();
        notional += price * &filled;
        remaining -= filled;
        if remaining.is_zero() {
            break;
        }
    }
    let filled = requested - &remaining;
    let cost = (&notional * 2u8 - &filled * mid_twice) * side;
    Sweep {
        quantity_requested: fixed(requested, SCALE),
        quantity_filled: fixed(&filled, SCALE),
        complete: remaining.is_zero(),
        average_price: weighted_price(&notional, &filled),
        cost_bps: mid_twice
            .is_positive()
            .then(|| ratio(&(cost * 10_000u16), &(mid_twice * filled), RATIO_SCALE))
            .flatten(),
    }
}

#[derive(Clone)]
struct Top {
    bid: BigInt,
    ask: BigInt,
    bid_quantity: BigInt,
    ask_quantity: BigInt,
}

impl Top {
    fn mid_twice(&self) -> BigInt {
        &self.bid + &self.ask
    }

    fn ofi(&self, prev: &Self) -> BigInt {
        let mut flow = BigInt::zero();
        if self.bid >= prev.bid {
            flow += &self.bid_quantity;
        }
        if self.bid <= prev.bid {
            flow -= &prev.bid_quantity;
        }
        if self.ask >= prev.ask {
            flow += &prev.ask_quantity;
        }
        if self.ask <= prev.ask {
            flow -= &self.ask_quantity;
        }
        flow
    }
}

#[derive(Serialize, ToSchema)]
pub(super) struct Sweep {
    quantity_requested: String,
    quantity_filled: String,
    complete: bool,
    #[schema(required = true)]
    average_price: Option<String>,
    #[schema(required = true)]
    cost_bps: Option<String>,
}

#[derive(Serialize, ToSchema)]
pub(super) struct Liquidity {
    #[schema(inline)]
    ts: U64Text,
    bid: String,
    ask: String,
    bid_quantity: String,
    ask_quantity: String,
    midpoint: String,
    spread: String,
    #[schema(required = true)]
    spread_bps: Option<String>,
    #[schema(required = true)]
    top_imbalance: Option<String>,
    depth_bid: String,
    depth_ask: String,
    #[schema(required = true)]
    depth_imbalance: Option<String>,
    #[schema(required = true)]
    near_depth_bid: Option<String>,
    #[schema(required = true)]
    near_depth_ask: Option<String>,
    #[schema(required = true)]
    buy_sweep: Option<Sweep>,
    #[schema(required = true)]
    sell_sweep: Option<Sweep>,
}

#[derive(Serialize, ToSchema)]
pub(super) struct BookAnalytics {
    #[schema(required = true, inline)]
    first_ts: Option<U64Text>,
    #[schema(required = true, inline)]
    last_ts: Option<U64Text>,
    #[schema(required = true)]
    latest: Option<Liquidity>,
    #[schema(required = true)]
    ofi: Option<String>,
    #[schema(inline)]
    ofi_transitions: U64Text,
    trade_quotes: TradeQuoteAnalytics,
}

#[derive(Serialize, ToSchema)]
pub(super) struct TradeQuoteAnalytics {
    #[schema(inline)]
    effective_spread_records: U64Text,
    #[schema(required = true)]
    mean_effective_spread: Option<String>,
    #[schema(inline)]
    impact_records: U64Text,
    #[schema(required = true)]
    mean_price_impact: Option<String>,
    #[schema(required = true)]
    mean_realized_spread: Option<String>,
}

struct Quote {
    ts: u64,
    available: u64,
    top: Top,
}

struct Midpoint {
    generation: usize,
    ts: u64,
    available: u64,
    mid_twice: BigInt,
}

struct TradeSample {
    ts: u64,
    side: i8,
    price: BigInt,
    mid_twice: BigInt,
    generation: usize,
}

struct FlowChange {
    ts: u64,
    generation: usize,
    amount: BigInt,
}

struct QuoteHistory {
    book: OrderBook,
    previous: Option<Quote>,
    close_by_generation: Vec<Option<u64>>,
    quotes: Vec<Midpoint>,
    samples: Vec<TradeSample>,
    flow_changes: Vec<FlowChange>,
    first: Option<u64>,
    last: Option<u64>,
    seen: bool,
}

impl Default for QuoteHistory {
    fn default() -> Self {
        Self {
            book: OrderBook::default(),
            previous: None,
            close_by_generation: vec![None],
            quotes: Vec::new(),
            samples: Vec::new(),
            flow_changes: Vec::new(),
            first: None,
            last: None,
            seen: false,
        }
    }
}

fn event_ts(event: &Event) -> u64 {
    event.exchange_ts.unwrap_or(event.receive_ts).get()
}

fn book_break(observed: &Observed) -> Option<u64> {
    match &observed.event.message {
        Message::Gap(gap) => Some(gap.from_ts.get()),
        Message::Reset(_) => Some(event_ts(&observed.event)),
        Message::Status(status) if status.state != ConnectionState::Connected => {
            Some(event_ts(&observed.event))
        }
        _ if observed.break_before => Some(event_ts(&observed.event)),
        _ => None,
    }
}

impl QuoteHistory {
    fn generation(&self) -> usize {
        self.close_by_generation.len() - 1
    }

    fn close_generation(&mut self, ts: u64) {
        if self.previous.take().is_some() {
            let generation = self.generation();
            self.close_by_generation[generation] = Some(ts);
            self.close_by_generation.push(None);
        }
    }

    fn on_book(&mut self, observed: &Observed, query: &AnalyticsWindow) {
        let event = &observed.event;
        if let Some(ts) = book_break(observed) {
            self.close_generation(ts);
            self.book.clear();
        }
        if !matches!(&event.message, Message::Snapshot(_) | Message::Delta(_)) {
            return;
        }
        self.seen = true;
        let ts = event_ts(event);
        if self.previous.as_ref().is_some_and(|prev| ts < prev.ts) {
            self.close_generation(ts);
            self.book.clear();
        }
        if !self.book.apply(event) {
            return;
        }
        let Some(top) = self.book.top() else {
            self.close_generation(ts);
            return;
        };
        if query.contains(ts) {
            self.first = Some(self.first.map_or(ts, |old| old.min(ts)));
            self.last = Some(self.last.map_or(ts, |old| old.max(ts)));
            if let Some(previous) = &self.previous
                && ts - previous.ts <= query.max_quote_age_ns
            {
                self.flow_changes.push(FlowChange {
                    ts,
                    generation: self.generation(),
                    amount: top.ofi(&previous.top),
                });
            }
        }
        self.quotes.push(Midpoint {
            generation: self.generation(),
            ts,
            available: self.book.available,
            mid_twice: top.mid_twice(),
        });
        self.previous = Some(Quote {
            ts,
            available: self.book.available,
            top,
        });
    }

    fn on_trade(&mut self, event: &Event, query: &AnalyticsWindow) {
        let (Message::Trade(trade), Some(quote), Some(ts)) =
            (&event.message, &self.previous, event.exchange_ts)
        else {
            return;
        };
        let ts = ts.get();
        if !query.contains(ts)
            || quote.ts >= ts
            || ts - quote.ts > query.max_quote_age_ns
            || quote.available > event.first_available_ts.get()
        {
            return;
        }
        let side = match trade.side {
            TradeSide::Buy => 1,
            TradeSide::Sell => -1,
            TradeSide::Unknown => return,
        };
        self.samples.push(TradeSample {
            ts,
            side,
            price: amount(&trade.price),
            mid_twice: quote.top.mid_twice(),
            generation: self.generation(),
        });
    }

    fn trade_quotes(&mut self, query: &AnalyticsWindow) -> TradeQuoteAnalytics {
        let mut effective_sum = BigInt::zero();
        let mut impact_sum = BigInt::zero();
        let mut realized_sum = BigInt::zero();
        let mut effective_count = 0;
        let mut impact_count = 0;
        // Visit impact targets in time order so each quote becomes eligible
        // once. WAL order breaks ties between equal exchange timestamps.
        self.samples.sort_unstable_by_key(|sample| sample.ts);
        let mut pending: Vec<_> = self.quotes.iter().enumerate().collect();
        pending.sort_unstable_by_key(|(_, quote)| quote.available);
        let mut pending = pending.into_iter().peekable();
        let mut eligible = BTreeMap::new();
        for sample in &self.samples {
            let close = self.close_by_generation[sample.generation];
            if close.is_some_and(|close| sample.ts >= close) {
                continue;
            }
            let effective = (&sample.price * 2u8 - &sample.mid_twice) * sample.side;
            effective_sum += &effective;
            effective_count += 1;
            let Some(target) = sample.ts.checked_add(query.impact_horizon_ns) else {
                continue;
            };
            if target > query.as_of || close.is_some_and(|close| target >= close) {
                continue;
            }
            while let Some((index, quote)) = pending.next_if(|(_, quote)| quote.available <= target)
            {
                eligible.insert((quote.generation, quote.ts, index), &quote.mid_twice);
            }
            let range =
                (sample.generation, sample.ts + 1, 0)..=(sample.generation, target, usize::MAX);
            let Some(((_, quote_ts, _), &future_mid)) = eligible.range(range).next_back() else {
                continue;
            };
            if target - quote_ts > query.max_quote_age_ns {
                continue;
            }
            let impact = (future_mid - &sample.mid_twice) * sample.side;
            realized_sum += &effective - &impact;
            impact_sum += impact;
            impact_count += 1;
        }
        TradeQuoteAnalytics {
            effective_spread_records: effective_count.into(),
            mean_effective_spread: average_scaled(&effective_sum, effective_count),
            impact_records: impact_count.into(),
            mean_price_impact: average_scaled(&impact_sum, impact_count),
            mean_realized_spread: average_scaled(&realized_sum, impact_count),
        }
    }

    fn order_flow(&self) -> (u64, Option<String>) {
        let mut count = 0;
        let mut flow = BigInt::zero();
        for change in &self.flow_changes {
            if self.close_by_generation[change.generation].is_none_or(|end| change.ts < end) {
                count += 1;
                flow += &change.amount;
            }
        }
        (count, (count > 0).then(|| fixed(&flow, SCALE)))
    }
}

fn latest(events: &[Observed], query: &AnalyticsWindow) -> Option<Liquidity> {
    let mut book = OrderBook::default();
    let mut ts = None;
    let mut previous_market_ts = None;
    let mut skip_post_end_segment = false;
    for observed in events
        .iter()
        .filter(|event| event.event.channel == query.book_channel)
    {
        if let Some(break_ts) = book_break(observed) {
            previous_market_ts = None;
            skip_post_end_segment = break_ts >= query.end;
            if !skip_post_end_segment {
                book.clear();
                ts = None;
            }
        }
        if skip_post_end_segment
            || !matches!(
                &observed.event.message,
                Message::Snapshot(_) | Message::Delta(_)
            )
        {
            continue;
        }
        let next = event_ts(&observed.event);
        let previous = previous_market_ts.replace(next);
        if next >= query.end {
            continue;
        }
        if previous.is_some_and(|ts| next < ts) || ts.is_some_and(|ts| next < ts) {
            book.clear();
            ts = None;
        }
        if book.apply(&observed.event) {
            ts = Some(next);
        }
    }
    let ts = ts.filter(|ts| query.end - ts <= query.max_quote_age_ns)?;
    Some(book.liquidity(ts, &book.top()?, query))
}

pub(super) fn summarize(events: &[Observed], query: &AnalyticsWindow) -> Option<BookAnalytics> {
    let mut history = QuoteHistory::default();
    for event in events {
        if event.event.channel == query.book_channel {
            history.on_book(event, query);
        } else if event.event.channel == query.trade_channel {
            history.on_trade(&event.event, query);
        }
    }
    history.seen.then(|| {
        let (count, ofi) = history.order_flow();
        BookAnalytics {
            first_ts: history.first.map(Into::into),
            last_ts: history.last.map(Into::into),
            latest: latest(events, query),
            ofi,
            ofi_transitions: count.into(),
            trade_quotes: history.trade_quotes(query),
        }
    })
}

#[cfg(test)]
mod tests {
    use finance_market_protocol::decode_json;
    use serde_json::{Value, json};

    use super::*;
    use crate::market_analytics::AnalyticsQuery;

    fn event(kind: &str, channel: &str, ts: u64, payload: Value) -> Observed {
        let fixture: Value =
            serde_json::from_str(include_str!("../../../../protocol/v1/examples.json")).unwrap();
        let mut wire = fixture["events"][9].clone();
        wire["channel"] = json!(channel);
        wire["kind"] = json!(kind);
        wire["payload"] = payload;
        for field in ["exchange_ts", "receive_ts", "first_available_ts"] {
            wire[field] = json!(ts.to_string());
        }
        Observed {
            event: decode_json(&wire.to_string()).unwrap(),
            break_before: false,
        }
    }

    fn snapshot(ts: u64, bid: &str, ask: &str) -> Observed {
        event(
            "snapshot",
            "book",
            ts,
            json!({
                "bids": [{"price": bid, "quantity": "10"}],
                "asks": [{"price": ask, "quantity": "10"}],
            }),
        )
    }

    #[test]
    fn impact_uses_the_latest_quote_available_at_the_target_including_equal_timestamps() {
        let query = serde_json::from_value::<AnalyticsQuery>(json!({
            "source": "fixture",
            "product": "perp-replay",
            "instrument_id": "BTC-USDT-PERP.BINANCE",
            "start": "100",
            "end": "190",
            "impact_horizon_ns": "20",
            "max_quote_age_ns": "60"
        }))
        .unwrap();
        let window = AnalyticsWindow::from_query(&query, 300)
            .unwrap_or_else(|(status, body)| panic!("{status}: {}", body.0.error.message));
        let mut events = vec![
            snapshot(110, "99", "101"),
            event(
                "trade",
                "trades",
                120,
                json!({"price": "101", "quantity": "1", "side": "buy"}),
            ),
            snapshot(130, "101", "103"),
        ];
        events[2].event.first_available_ts = 170.into();
        let late = summarize(&events, &window).unwrap().trade_quotes;
        assert_eq!(late.effective_spread_records.get(), 1);
        assert_eq!(late.impact_records.get(), 0);
        assert_eq!(late.mean_price_impact, None);
        assert_eq!(late.mean_realized_spread, None);

        events[2].event.first_available_ts = 140.into();
        events.push(snapshot(130, "102", "104"));
        events[3].event.first_available_ts = 141.into();
        let exact = summarize(&events, &window).unwrap().trade_quotes;
        assert_eq!(exact.impact_records.get(), 1);
        assert_eq!(exact.mean_price_impact.as_deref(), Some("4"));
        assert_eq!(exact.mean_realized_spread.as_deref(), Some("-2"));

        events[3].event.first_available_ts = 140.into();
        let latest = summarize(&events, &window).unwrap().trade_quotes;
        assert_eq!(latest.mean_price_impact.as_deref(), Some("6"));
    }

    #[test]
    fn trade_quotes_require_fresh_book_and_future_mid_in_one_generation() {
        let query = serde_json::from_value::<AnalyticsQuery>(json!({
            "source": "fixture",
            "product": "perp-replay",
            "instrument_id": "BTC-USDT-PERP.BINANCE",
            "start": "100",
            "end": "190",
            "impact_horizon_ns": "20",
            "max_quote_age_ns": "60"
        }))
        .unwrap();
        let window = AnalyticsWindow::from_query(&query, 300)
            .unwrap_or_else(|(status, body)| panic!("{status}: {}", body.0.error.message));
        let mut events = vec![
            snapshot(110, "99", "101"),
            event(
                "trade",
                "trades",
                120,
                json!({"price": "101", "quantity": "1", "side": "buy"}),
            ),
            snapshot(130, "101", "103"),
        ];
        let result = summarize(&events, &window).unwrap();
        assert_eq!(result.ofi.as_deref(), Some("20"));
        assert_eq!(
            result.trade_quotes.mean_effective_spread.as_deref(),
            Some("2")
        );
        assert_eq!(result.trade_quotes.mean_price_impact.as_deref(), Some("4"));
        assert_eq!(
            result.trade_quotes.mean_realized_spread.as_deref(),
            Some("-2")
        );

        events.last_mut().unwrap().break_before = true;
        let broken = summarize(&events, &window).unwrap();
        assert_eq!(broken.ofi, None);
        assert_eq!(broken.trade_quotes.effective_spread_records.get(), 1);
        assert_eq!(broken.trade_quotes.impact_records.get(), 0);

        events[0].event.first_available_ts = 125.into();
        events.insert(
            1,
            event(
                "delta",
                "book",
                115,
                json!({"updates": [{"side": "bid", "price": "99", "quantity": "20"}]}),
            ),
        );
        let delayed = summarize(&events, &window).unwrap();
        assert_eq!(delayed.trade_quotes.effective_spread_records.get(), 0);
    }
}
