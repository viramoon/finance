use std::collections::BTreeMap;

use finance_market_protocol::{Message, Trade, TradeSide, U64Text};
use num_bigint_dig::BigInt;
use num_integer::Integer;
use num_traits::Zero;
use serde::Serialize;
use utoipa::ToSchema;

use super::{
    AnalyticsWindow, Observed, WindowTooLarge,
    precision::{RATIO_SCALE, SCALE, amount, average_scaled, fixed, ratio, weighted_price},
};

const MAX_FOOTPRINT_ROWS: usize = 8192;

#[derive(Default)]
struct Volume {
    buy: BigInt,
    sell: BigInt,
    unknown: BigInt,
    count: u64,
}

impl Volume {
    fn add(&mut self, trade: &Trade, quantity: &BigInt) {
        let side = match trade.side {
            TradeSide::Buy => &mut self.buy,
            TradeSide::Sell => &mut self.sell,
            TradeSide::Unknown => &mut self.unknown,
        };
        *side += quantity;
        self.count += 1;
    }

    fn total(&self) -> BigInt {
        self.known() + &self.unknown
    }

    fn known(&self) -> BigInt {
        &self.buy + &self.sell
    }

    fn delta(&self) -> BigInt {
        &self.buy - &self.sell
    }

    fn wire(&self) -> Volumes {
        let known = self.known();
        let total = &known + &self.unknown;
        let delta = self.delta();
        Volumes {
            records: self.count.into(),
            buy: fixed(&self.buy, SCALE),
            sell: fixed(&self.sell, SCALE),
            unknown: fixed(&self.unknown, SCALE),
            total: fixed(&total, SCALE),
            delta: fixed(&delta, SCALE),
            buy_fraction: ratio(&self.buy, &known, RATIO_SCALE),
            delta_fraction: ratio(&delta, &known, RATIO_SCALE),
            direction_coverage: ratio(&known, &total, RATIO_SCALE),
        }
    }
}

#[derive(Serialize, ToSchema)]
pub(super) struct Volumes {
    /// Source trade records, including aggregate records if the feed supplies those.
    #[schema(inline)]
    records: U64Text,
    buy: String,
    sell: String,
    unknown: String,
    total: String,
    delta: String,
    #[schema(required = true)]
    buy_fraction: Option<String>,
    #[schema(required = true)]
    delta_fraction: Option<String>,
    #[schema(required = true)]
    direction_coverage: Option<String>,
}

#[derive(Default)]
struct Flow {
    volume: Volume,
    notional: BigInt,
}

impl Flow {
    fn add(&mut self, trade: &Trade, price: &BigInt, quantity: &BigInt) {
        self.volume.add(trade, quantity);
        self.notional += price * quantity;
    }

    fn wire(&self, duration_ns: u64) -> TradeFlow {
        let total = self.volume.total();
        TradeFlow {
            volume: self.volume.wire(),
            price_times_quantity: fixed(&self.notional, 2 * SCALE),
            vwap: weighted_price(&self.notional, &total),
            average_record_quantity: average_scaled(&total, self.volume.count),
            records_per_second: ratio(
                &(BigInt::from(self.volume.count) * 1_000_000_000u32),
                &duration_ns.into(),
                RATIO_SCALE,
            )
            .expect("positive window"),
            quantity_per_second: ratio(
                &(total * 1_000_000_000u32),
                &(BigInt::from(duration_ns) * 10u128.pow(SCALE)),
                SCALE,
            )
            .expect("positive window"),
        }
    }
}

#[derive(Serialize, ToSchema)]
pub(super) struct TradeFlow {
    volume: Volumes,
    /// Exact sum of price times supplied quantity. Uses the source's quantity basis.
    price_times_quantity: String,
    #[schema(required = true)]
    vwap: Option<String>,
    #[schema(required = true)]
    average_record_quantity: Option<String>,
    records_per_second: String,
    quantity_per_second: String,
}

#[derive(Default)]
struct Bucket {
    flow: Flow,
    footprint: BTreeMap<BigInt, Volume>,
}

#[derive(Serialize, ToSchema)]
pub(super) struct TradeBucket {
    #[schema(inline)]
    start: U64Text,
    #[schema(inline)]
    end: U64Text,
    flow: TradeFlow,
    cumulative_delta: String,
    anchored_vwap: String,
    footprint: Vec<FootprintRow>,
}

#[derive(Serialize, ToSchema)]
pub(super) struct FootprintRow {
    /// The exact trade price, or the inclusive lower edge when price_step is supplied.
    price: String,
    volume: Volumes,
    /// Buy volume at this level divided by sell volume one price_step below it.
    #[schema(required = true)]
    buy_diagonal_ratio: Option<String>,
    /// Sell volume at this level divided by buy volume one price_step above it.
    #[schema(required = true)]
    sell_diagonal_ratio: Option<String>,
}

fn footprint(levels: BTreeMap<BigInt, Volume>, price_step: Option<&BigInt>) -> Vec<FootprintRow> {
    levels
        .iter()
        .map(|(price, volume)| FootprintRow {
            price: fixed(price, SCALE),
            volume: volume.wire(),
            buy_diagonal_ratio: price_step
                .and_then(|step| levels.get(&(price - step)))
                .and_then(|lower| ratio(&volume.buy, &lower.sell, RATIO_SCALE)),
            sell_diagonal_ratio: price_step
                .and_then(|step| levels.get(&(price + step)))
                .and_then(|upper| ratio(&volume.sell, &upper.buy, RATIO_SCALE)),
        })
        .collect()
}

#[derive(Serialize, ToSchema)]
pub(super) struct ProfileRow {
    price: String,
    volume: Volumes,
}

#[derive(Serialize, ToSchema)]
pub(super) struct VolumeProfile {
    point_of_control: String,
    value_area_low: String,
    value_area_high: String,
    value_area_volume_fraction: String,
    high_volume_nodes: Vec<String>,
    low_volume_nodes: Vec<String>,
    rows: Vec<ProfileRow>,
}

fn profile(levels: BTreeMap<BigInt, Volume>, percent: u8) -> Option<VolumeProfile> {
    let totals: Vec<_> = levels.values().map(Volume::total).collect();
    let peak = totals
        .iter()
        .enumerate()
        .rev()
        .max_by_key(|(_, total)| *total)?
        .0;
    let prices: Vec<_> = levels.keys().map(|price| fixed(price, SCALE)).collect();
    let grand_total: BigInt = totals.iter().sum();
    let target = &grand_total * percent;
    let (mut lo, mut hi) = (peak, peak);
    let mut cumulative = totals[peak].clone();
    while &cumulative * 100u8 < target {
        let lower = lo.checked_sub(1);
        let upper = (hi + 1 < totals.len()).then_some(hi + 1);
        match (lower, upper) {
            (Some(index), None) => lo = index,
            (None, Some(index)) => hi = index,
            (Some(below), Some(above)) if totals[below] >= totals[above] => lo = below,
            (Some(_), Some(index)) => hi = index,
            (None, None) => break,
        }
        cumulative += if lower == Some(lo) {
            &totals[lo]
        } else {
            &totals[hi]
        };
    }
    let mut high_volume_nodes = Vec::new();
    let mut low_volume_nodes = Vec::new();
    for (price, volume) in prices.iter().skip(1).zip(totals.windows(3)) {
        if volume[1] > volume[0] && volume[1] > volume[2] {
            high_volume_nodes.push(price.clone());
        }
        if volume[1] < volume[0] && volume[1] < volume[2] {
            low_volume_nodes.push(price.clone());
        }
    }
    let rows = prices
        .iter()
        .cloned()
        .zip(levels.into_values())
        .map(|(price, volume)| ProfileRow {
            price,
            volume: volume.wire(),
        })
        .collect();
    Some(VolumeProfile {
        point_of_control: prices[peak].clone(),
        value_area_low: prices[lo].clone(),
        value_area_high: prices[hi].clone(),
        value_area_volume_fraction: ratio(&cumulative, &grand_total, RATIO_SCALE)
            .expect("positive profile volume"),
        high_volume_nodes,
        low_volume_nodes,
        rows,
    })
}

#[derive(Serialize, ToSchema)]
pub(super) struct TradeAnalytics {
    #[schema(inline)]
    first_ts: U64Text,
    #[schema(inline)]
    last_ts: U64Text,
    totals: TradeFlow,
    buckets: Vec<TradeBucket>,
    volume_profile: VolumeProfile,
}

pub(super) fn summarize(
    events: &[Observed],
    query: &AnalyticsWindow,
) -> Result<Option<TradeAnalytics>, WindowTooLarge> {
    let mut totals = Flow::default();
    let mut buckets = BTreeMap::<u64, Bucket>::new();
    let mut profile_rows = BTreeMap::<BigInt, Volume>::new();
    let mut first = None::<u64>;
    let mut last = 0;
    let mut footprint_rows = 0;
    for observed in events {
        if observed.event.channel != query.trade_channel {
            continue;
        }
        let (Message::Trade(trade), Some(ts)) =
            (&observed.event.message, observed.event.exchange_ts)
        else {
            continue;
        };
        let ts = ts.get();
        if !(query.start..query.end).contains(&ts) {
            continue;
        }
        first = Some(first.map_or(ts, |value| value.min(ts)));
        last = last.max(ts);
        let price = amount(&trade.price);
        let quantity = amount(&trade.quantity);
        let price_bin = query
            .price_step
            .as_ref()
            .map_or_else(|| price.clone(), |step| price.div_floor(step) * step);
        let time_bin = query.start + (ts - query.start) / query.bucket_ns * query.bucket_ns;
        let bucket = buckets.entry(time_bin).or_default();
        totals.add(trade, &price, &quantity);
        bucket.flow.add(trade, &price, &quantity);
        if !bucket.footprint.contains_key(&price_bin) {
            footprint_rows += 1;
            if footprint_rows > MAX_FOOTPRINT_ROWS {
                return Err(WindowTooLarge);
            }
        }
        bucket
            .footprint
            .entry(price_bin.clone())
            .or_default()
            .add(trade, &quantity);
        profile_rows
            .entry(price_bin)
            .or_default()
            .add(trade, &quantity);
    }
    let Some(first) = first else {
        return Ok(None);
    };
    let mut cumulative_delta = BigInt::zero();
    let mut cumulative_notional = BigInt::zero();
    let mut cumulative_quantity = BigInt::zero();
    let buckets = buckets
        .into_iter()
        .map(|(start, bucket)| {
            let end = start.saturating_add(query.bucket_ns).min(query.end);
            cumulative_delta += bucket.flow.volume.delta();
            cumulative_notional += &bucket.flow.notional;
            cumulative_quantity += bucket.flow.volume.total();
            TradeBucket {
                start: start.into(),
                end: end.into(),
                flow: bucket.flow.wire(end - start),
                cumulative_delta: fixed(&cumulative_delta, SCALE),
                anchored_vwap: weighted_price(&cumulative_notional, &cumulative_quantity)
                    .expect("a nonempty trade bucket has positive quantity"),
                footprint: footprint(bucket.footprint, query.price_step.as_ref()),
            }
        })
        .collect();
    Ok(Some(TradeAnalytics {
        first_ts: first.into(),
        last_ts: last.into(),
        totals: totals.wire(query.end - query.start),
        buckets,
        volume_profile: profile(profile_rows, query.value_area_percent).expect("nonempty profile"),
    }))
}
