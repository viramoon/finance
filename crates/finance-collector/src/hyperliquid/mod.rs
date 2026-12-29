//! Public Hyperliquid perpetual market data published through F3.

mod wire;

use std::{
    collections::{BTreeMap, BTreeSet, HashSet, VecDeque},
    fmt,
    path::Path,
    time::Duration,
};

use anyhow::{Context, Result, bail, ensure};
use finance_market_protocol::{
    AssetKind, BookSnapshot, Capability, DelayTier, Event, Gap, Instrument, MarketKind, Message,
    NonEmptyText, Reset, SchemaVersion, SettlementKind, SupplierSymbol, Token,
};
use serde::Deserialize;
use tokio::time::Instant;

use crate::{
    market_ingress::{
        GapCause, MarketIngress, ProductPolicy, QualityReport, RecoveryOutcome, wal_root,
    },
    market_wal::{MAX_REPLAY_RECORDS, WalReader},
};
pub use wire::TransportEvent;
use wire::{Frame, Metadata};

pub const SOURCE: &str = "hyperliquid";
pub const PRODUCT: &str = "perp-public";
const REPLAY_DEPTH: u32 = 20;
const NS_PER_MS: u64 = 1_000_000;
const RECORD_DEDUP_NS: u64 = 120_000_000_000;
const DISPLAY_DEDUP_NS: u64 = 5_000_000_000;
const MAX_TRADE_IDS: usize = 32_768;
const RESTART_LOOKBACK: u64 = 65_536;
const MAX_PIPE_LAG: Duration = Duration::from_secs(45);
const CONTINUITY_UNKNOWN: &str = "continuity_unknown";

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum Coin {
    Btc,
    Eth,
    Sol,
}

impl Coin {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Btc => "BTC",
            Self::Eth => "ETH",
            Self::Sol => "SOL",
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub coins: BTreeSet<Coin>,
    pub policy: ProductPolicy,
}

impl Config {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            !self.coins.is_empty(),
            "select at least one Hyperliquid coin"
        );
        ensure!(
            self.policy.source.as_str() == SOURCE && self.policy.product.as_str() == PRODUCT,
            "Hyperliquid policy must bind hyperliquid/perp-public"
        );
        ensure!(
            self.policy.record_local || self.policy.display_live,
            "Hyperliquid policy must permit recording or live display"
        );
        ensure!(
            !self.policy.backup_personal_drive || self.policy.record_local,
            "WAL backup requires permission to record locally"
        );
        Ok(())
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Channel {
    Book,
    Trades,
    Context,
}

impl Channel {
    const ALL: [Self; 3] = [Self::Book, Self::Trades, Self::Context];

    fn token(self) -> Token {
        match self {
            Self::Book => "book",
            Self::Trades => "trades",
            Self::Context => "perpetual_context",
        }
        .parse()
        .expect("static channel token")
    }
}

#[derive(Default)]
struct Stream {
    seq: u64,
    last_receive_ts: Option<u64>,
    gap_from_ts: Option<u64>,
}

#[derive(Default)]
struct TradeIds {
    order: VecDeque<(u64, (u64, u64))>,
    seen: HashSet<(u64, u64)>,
}

impl TradeIds {
    fn expire(&mut self, now: u64, window: u64) {
        while self
            .order
            .front()
            .is_some_and(|(received, _)| now.saturating_sub(*received) >= window)
        {
            let (_, id) = self.order.pop_front().expect("front was present");
            self.seen.remove(&id);
        }
    }

    fn insert(&mut self, now: u64, id: (u64, u64)) {
        if !self.seen.insert(id) {
            return;
        }
        if self.order.len() == MAX_TRADE_IDS {
            let (_, oldest) = self.order.pop_front().expect("trade ID cache is full");
            self.seen.remove(&oldest);
        }
        self.order.push_back((now, id));
    }
}

struct Asset {
    instrument: Instrument,
    streams: [Stream; 3],
    last_book_time: Option<u64>,
    trade_ids: TradeIds,
}

fn step(decimals: u32) -> String {
    if decimals == 0 {
        return "1".into();
    }
    format!("0.{}1", "0".repeat((decimals - 1) as usize))
}

fn instrument(coin: Coin, size_decimals: u32, policy: &ProductPolicy) -> Result<Instrument> {
    let symbol = coin.as_str();
    ensure!(
        size_decimals <= 6,
        "unsupported size precision for {symbol}"
    );
    let instrument = Instrument {
        schema_version: SchemaVersion::V1,
        instrument_id: format!("{symbol}-USD-PERP.HYPERLIQUID").parse()?,
        asset_kind: AssetKind::Perpetual,
        venue: "HYPERLIQUID".parse()?,
        quote_currency: "USD".parse()?,
        tick_size: step(6 - size_decimals).parse()?,
        lot_size: step(size_decimals).parse()?,
        contract_multiplier: "1".parse()?,
        settlement_kind: SettlementKind::Cash,
        settlement_currency: Some("USDC".parse()?),
        calendar_id: "24X7".parse()?,
        supplier_symbols: vec![SupplierSymbol {
            source: policy.source.clone(),
            product: policy.product.clone(),
            symbol: symbol.parse()?,
        }],
    };
    instrument.validate()?;
    Ok(instrument)
}

fn configured_instruments(
    coins: impl IntoIterator<Item = Coin>,
    policy: &ProductPolicy,
    metadata: &str,
) -> Result<BTreeMap<Coin, Instrument>> {
    let metadata: Metadata = decode(metadata, "metadata")?;
    coins
        .into_iter()
        .map(|coin| {
            let mut definitions = metadata
                .universe
                .iter()
                .filter(|asset| asset.name == coin.as_str());
            let definition = definitions
                .next()
                .with_context(|| format!("missing metadata for {}", coin.as_str()))?;
            ensure!(
                !definition.is_delisted && definitions.next().is_none(),
                "invalid metadata for {}",
                coin.as_str()
            );
            Ok((coin, instrument(coin, definition.sz_decimals, policy)?))
        })
        .collect()
}

/// A venue frame failed validation before any of its rows reached ingress.
#[derive(Debug)]
pub struct RejectedFrame;

impl fmt::Display for RejectedFrame {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("invalid Hyperliquid market frame")
    }
}

impl std::error::Error for RejectedFrame {}

struct Connection {
    receive_ts: u64,
    started: Instant,
}

impl Connection {
    // Compare elapsed times. The exchange clock is independent, and the
    // transport clock may start at a synthetic epoch in an offline drill.
    fn timely(&self, received: u64) -> bool {
        received.checked_sub(self.receive_ts).is_some_and(|delta| {
            self.started.elapsed().abs_diff(Duration::from_nanos(delta)) < MAX_PIPE_LAG
        })
    }
}

pub struct Hyperliquid {
    ingress: MarketIngress,
    policy: ProductPolicy,
    capability: Capability,
    assets: BTreeMap<Coin, Asset>,
    epoch_base: u64,
    session: u32,
    connection: Option<Connection>,
    // All channels arrive through one ordered pipe. Preserve its last good
    // time across reconnects. Historical replay has no real-time deadline.
    live_watermark: Option<u64>,
    dedup_window: u64,
}

impl Hyperliquid {
    /// Legacy WAL and offline fixture replay.
    pub fn open(data_root: &Path, config: Config, metadata: &str, receive_ts: u64) -> Result<Self> {
        Self::open_with_depth(data_root, config, metadata, receive_ts, REPLAY_DEPTH)
    }

    pub fn open_live(
        data_root: &Path,
        config: Config,
        metadata: &str,
        receive_ts: u64,
    ) -> Result<Self> {
        Self::open_with_depth(data_root, config, metadata, receive_ts, 1)
    }

    fn open_with_depth(
        data_root: &Path,
        config: Config,
        metadata: &str,
        receive_ts: u64,
        max_depth: u32,
    ) -> Result<Self> {
        config.validate()?;
        let mut assets = configured_instruments(config.coins, &config.policy, metadata)?
            .into_iter()
            .map(|(coin, instrument)| {
                (
                    coin,
                    Asset {
                        instrument,
                        streams: Default::default(),
                        last_book_time: None,
                        trade_ids: TradeIds::default(),
                    },
                )
            })
            .collect();
        let policy = config.policy;
        let capability = Capability {
            schema_version: SchemaVersion::V2,
            source: policy.source.clone(),
            product: policy.product.clone(),
            message_kinds: vec![
                MarketKind::Trade,
                MarketKind::Snapshot,
                MarketKind::PerpetualContext,
            ],
            max_depth,
            can_backfill: false,
            delay_tier: DelayTier::Realtime,
        };
        capability.validate()?;
        let ingress = MarketIngress::open(data_root, policy.clone())?;
        // The high bits separate persisted epochs across WAL writer restarts.
        let mut latest = receive_ts;
        let epoch_base = if let Some(generation) = ingress.writer_generation() {
            latest = restore_recent(data_root, &mut assets, receive_ts)?;
            generation
                .checked_mul(1 << 32)
                .context("Hyperliquid writer epoch exhausted")?
        } else {
            receive_ts
        };
        let dedup_window = if policy.record_local {
            RECORD_DEDUP_NS
        } else {
            DISPLAY_DEDUP_NS
        };
        Ok(Self {
            ingress,
            policy,
            capability,
            assets,
            epoch_base,
            session: 0,
            connection: None,
            live_watermark: (max_depth == 1).then_some(latest),
            dedup_window,
        })
    }

    /// A replacement transport may refetch metadata while the current writer remains open.
    pub fn verify_metadata(&self, metadata: &str) -> Result<()> {
        let refreshed =
            configured_instruments(self.assets.keys().copied(), &self.policy, metadata)?;
        ensure!(
            refreshed
                .into_iter()
                .all(|(coin, instrument)| self.assets[&coin].instrument == instrument),
            "Hyperliquid instrument metadata changed during recovery"
        );
        Ok(())
    }

    pub fn instruments(&self) -> impl Iterator<Item = &Instrument> {
        self.assets.values().map(|asset| &asset.instrument)
    }

    pub fn capability(&self) -> &Capability {
        &self.capability
    }

    pub fn ingress(&mut self) -> &mut MarketIngress {
        &mut self.ingress
    }

    pub fn expire_display(&mut self, receive_ts: u64) {
        self.ingress.expire_display();
        for asset in self.assets.values_mut() {
            asset.trade_ids.expire(receive_ts, self.dedup_window);
        }
    }

    pub fn apply(&mut self, event: TransportEvent) -> Result<()> {
        match event {
            TransportEvent::Metadata { .. } => bail!("unexpected second metadata message"),
            TransportEvent::Connected { receive_ts } => self.connect(receive_ts.get()),
            TransportEvent::Disconnected { receive_ts } => self.disconnect(receive_ts.get()),
            TransportEvent::Frame { data, receive_ts } => self.frame(&data, receive_ts.get()),
        }
    }

    fn connect(&mut self, receive_ts: u64) -> Result<()> {
        ensure!(
            self.connection.is_none(),
            "duplicate Hyperliquid connected message"
        );
        let connection = Connection {
            receive_ts,
            started: Instant::now(),
        };
        let receive_ts = self.control_time(receive_ts);
        if self.session == 0 {
            self.reset_streams(receive_ts, "subscription_started")?;
        }
        self.connection = Some(connection);
        Ok(())
    }

    fn control_time(&mut self, received: u64) -> u64 {
        let Some(last) = &mut self.live_watermark else {
            return received;
        };
        // A rejected market frame may supply the disconnect timestamp.
        // Never turn a bad clock into a new reset or recovery baseline.
        if self
            .connection
            .as_ref()
            .is_none_or(|session| session.timely(received))
        {
            *last = (*last).max(received);
        }
        *last
    }

    pub fn disconnect(&mut self, receive_ts: u64) -> Result<()> {
        let Some(session) = &self.connection else {
            return Ok(());
        };
        let started = session.receive_ts;
        let receive_ts = self.control_time(receive_ts);
        self.connection = None;
        let mut reports = Vec::new();
        for asset in self.assets.values_mut() {
            for channel in Channel::ALL {
                let stream = &mut asset.streams[channel as usize];
                if stream.gap_from_ts.is_none() {
                    let from = stream
                        .last_receive_ts
                        .take()
                        .map_or(started, |last| last.saturating_add(1));
                    stream.gap_from_ts = Some(from);
                    reports.push(quality(
                        &asset.instrument,
                        channel,
                        from,
                        receive_ts.max(from),
                        None,
                        None,
                    ));
                }
            }
        }
        if !reports.is_empty() {
            self.ingress.report_quality_batch(reports)?;
            self.reset_streams(receive_ts, "disconnected")?;
            self.ingress.flush()?;
        }
        Ok(())
    }

    fn reset_streams(&mut self, receive_ts: u64, reason: &str) -> Result<()> {
        self.session = self
            .session
            .checked_add(1)
            .context("Hyperliquid session epoch exhausted")?;
        let epoch = self.epoch()?;
        let reason: NonEmptyText = reason.parse()?;
        for asset in self.assets.values_mut() {
            for channel in Channel::ALL {
                self.ingress.publish(
                    event(
                        &self.policy,
                        &asset.instrument,
                        channel,
                        epoch,
                        0,
                        Observation {
                            message: Message::Reset(Reset {
                                reason: reason.clone(),
                            }),
                            exchange_ts: None,
                            receive_ts,
                            native_id: None,
                        },
                    ),
                    &asset.instrument,
                    &self.capability,
                )?;
                asset.streams[channel as usize].seq = 0;
            }
        }
        Ok(())
    }

    fn epoch(&self) -> Result<u64> {
        self.epoch_base
            .checked_add(u64::from(self.session))
            .context("Hyperliquid epoch exhausted")
    }

    fn frame(&mut self, frame: &str, receive_ts: u64) -> Result<()> {
        let session = self
            .connection
            .as_ref()
            .context("Hyperliquid frame outside a connected session")?;
        if let Some(last) = self.live_watermark
            && (receive_ts < last || !session.timely(receive_ts))
        {
            return Err(RejectedFrame.into());
        }
        let epoch = self.epoch()?;
        // Validate an entire frame before touching the dedup cache, WAL or coverage state.
        let updates = self
            .prepare_updates(frame, receive_ts, epoch)
            .map_err(|_| RejectedFrame)?;
        if let Some(last) = &mut self.live_watermark {
            *last = receive_ts;
        }
        for Update {
            coin,
            channel,
            event,
            trade_id,
        } in updates
        {
            if let Some(id) = trade_id {
                let dedup = &mut self.assets.get_mut(&coin).expect("mapped coin").trade_ids;
                dedup.expire(receive_ts, self.dedup_window);
                if dedup.seen.contains(&id) {
                    continue;
                }
            }
            let exchange_ts = event.exchange_ts;
            self.publish(coin, channel, event)?;
            let asset = self.assets.get_mut(&coin).expect("mapped coin");
            if let Some(id) = trade_id {
                asset.trade_ids.insert(receive_ts, id);
            }
            if channel == Channel::Book {
                asset.last_book_time = exchange_ts.map(|ts| ts.get() / NS_PER_MS);
            }
        }
        Ok(())
    }

    fn prepare_updates(&self, frame: &str, receive_ts: u64, epoch: u64) -> Result<Vec<Update>> {
        let prepare = |coin, channel, message, exchange_ts, trade_id: Option<(u64, u64)>| {
            let asset = self.assets.get(&coin).context("unexpected market coin")?;
            let native_id = trade_id
                .map(|(time, tid)| format!("{}:{time}:{tid}", coin.as_str()).parse())
                .transpose()?;
            let event = event(
                &self.policy,
                &asset.instrument,
                channel,
                epoch,
                1,
                Observation {
                    message,
                    exchange_ts,
                    receive_ts,
                    native_id,
                },
            );
            event.validate_against(&asset.instrument, &self.capability)?;
            Ok(Update {
                coin,
                channel,
                event,
                trade_id,
            })
        };
        match decode(frame, "WebSocket frame")? {
            Frame::Book(book) => {
                let asset = self
                    .assets
                    .get(&book.coin)
                    .context("unexpected book coin")?;
                let recovering = asset.streams[Channel::Book as usize].gap_from_ts.is_some();
                if asset
                    .last_book_time
                    .is_some_and(|latest| book.time < latest || (recovering && book.time == latest))
                {
                    return Ok(Vec::new());
                }
                let [bids, asks] = book.sides.levels(self.capability.max_depth);
                let snapshot = BookSnapshot {
                    bids: bids
                        .into_iter()
                        .map(TryInto::try_into)
                        .collect::<Result<_>>()?,
                    asks: asks
                        .into_iter()
                        .map(TryInto::try_into)
                        .collect::<Result<_>>()?,
                };
                Ok(vec![prepare(
                    book.coin,
                    Channel::Book,
                    Message::Snapshot(snapshot),
                    Some(nanos(book.time)?),
                    None,
                )?])
            }
            Frame::Trades(trades) => trades
                .into_iter()
                .map(|raw| {
                    let (coin, time, tid) = (raw.coin, raw.time, raw.tid);
                    prepare(
                        coin,
                        Channel::Trades,
                        Message::Trade(raw.try_into()?),
                        Some(nanos(time)?),
                        Some((time, tid)),
                    )
                })
                .collect(),
            Frame::Context(context) => Ok(vec![prepare(
                context.coin,
                Channel::Context,
                Message::PerpetualContext(context.ctx.into()),
                None,
                None,
            )?]),
            Frame::Error => bail!("Hyperliquid refused a public subscription"),
            Frame::Other => Ok(Vec::new()),
        }
    }

    fn publish(&mut self, coin: Coin, channel: Channel, mut market: Event) -> Result<()> {
        let epoch = market.epoch.get();
        let asset = self.assets.get_mut(&coin).expect("mapped coin");
        let stream = &mut asset.streams[channel as usize];
        let receive_ts = market.receive_ts.get();
        let from = stream.gap_from_ts;
        let has_gap = from.is_some_and(|start| start < receive_ts);
        let seq = stream
            .seq
            .checked_add(if has_gap { 2 } else { 1 })
            .context("Hyperliquid sequence exhausted")?;
        market.seq = seq.into();
        market.cursor = cursor(epoch, seq);

        if let Some(from) = from.filter(|_| has_gap) {
            let to = receive_ts - 1;
            self.ingress.publish(
                event(
                    &self.policy,
                    &asset.instrument,
                    channel,
                    epoch,
                    seq - 1,
                    Observation {
                        message: Message::Gap(Gap {
                            from_ts: from.into(),
                            to_ts: to.into(),
                            reason: CONTINUITY_UNKNOWN.parse()?,
                        }),
                        exchange_ts: None,
                        receive_ts,
                        native_id: None,
                    },
                ),
                &asset.instrument,
                &self.capability,
            )?;
        }
        self.ingress
            .publish(market, &asset.instrument, &self.capability)?;
        if let Some(from) = from {
            self.ingress.flush()?;
            let mut reports = Vec::new();
            if has_gap {
                reports.push(quality(
                    &asset.instrument,
                    channel,
                    from,
                    receive_ts - 1,
                    Some(RecoveryOutcome::HistoryUnrecoverable),
                    None,
                ));
            }
            if channel == Channel::Book {
                reports.push(quality(
                    &asset.instrument,
                    channel,
                    from.min(receive_ts),
                    receive_ts,
                    Some(RecoveryOutcome::BookRestoredFromSnapshot),
                    Some(1),
                ));
            }
            self.ingress.report_quality_batch(reports)?;
        }
        stream.seq = seq;
        stream.gap_from_ts = None;
        stream.last_receive_ts = Some(receive_ts);
        Ok(())
    }
}

fn restore_recent(data_root: &Path, assets: &mut BTreeMap<Coin, Asset>, now: u64) -> Result<u64> {
    let reader = WalReader::open(&wal_root(data_root), SOURCE, PRODUCT)?;
    let mut latest = now;
    let cutoff = reader.durable_position();
    let mut cursor = cutoff.saturating_sub(RESTART_LOOKBACK);
    while cursor < cutoff {
        let page = reader.read_after(cursor, MAX_REPLAY_RECORDS)?;
        cursor = page
            .last()
            .context("missing committed Hyperliquid WAL page")?
            .position
            .get();
        for record in page {
            let event = record.event;
            latest = latest.max(event.receive_ts.get());
            let Some(asset) = assets
                .values_mut()
                .find(|asset| asset.instrument.instrument_id == event.instrument_id)
            else {
                continue;
            };
            let received = event.receive_ts.get();
            let channel = match (event.message, event.exchange_ts) {
                (Message::Snapshot(_), Some(time)) => {
                    asset.last_book_time = Some(time.get() / NS_PER_MS);
                    Channel::Book
                }
                (Message::Trade(_), Some(time)) => {
                    if now.saturating_sub(received) < RECORD_DEDUP_NS
                        && let Some(id) = event
                            .native_id
                            .as_ref()
                            .and_then(|id| id.as_str().rsplit_once(':'))
                        && let Ok(tid) = id.1.parse()
                    {
                        asset
                            .trade_ids
                            .insert(received, (time.get() / NS_PER_MS, tid));
                    }
                    Channel::Trades
                }
                (Message::PerpetualContext(_), _) => Channel::Context,
                _ => continue,
            };
            asset.streams[channel as usize].gap_from_ts = Some(received.saturating_add(1));
        }
    }
    Ok(latest)
}

struct Update {
    coin: Coin,
    channel: Channel,
    event: Event,
    trade_id: Option<(u64, u64)>,
}

struct Observation {
    message: Message,
    exchange_ts: Option<u64>,
    receive_ts: u64,
    native_id: Option<NonEmptyText>,
}

fn event(
    policy: &ProductPolicy,
    instrument: &Instrument,
    channel: Channel,
    epoch: u64,
    seq: u64,
    observed: Observation,
) -> Event {
    Event {
        schema_version: if matches!(&observed.message, Message::PerpetualContext(_)) {
            SchemaVersion::V2
        } else {
            SchemaVersion::V1
        },
        channel: channel.token(),
        source: policy.source.clone(),
        product: policy.product.clone(),
        instrument_id: instrument.instrument_id.clone(),
        asset_kind: instrument.asset_kind,
        venue: instrument.venue.clone(),
        exchange_ts: observed.exchange_ts.map(Into::into),
        receive_ts: observed.receive_ts.into(),
        first_available_ts: observed.receive_ts.into(),
        epoch: epoch.into(),
        seq: seq.into(),
        cursor: cursor(epoch, seq),
        revision: 0.into(),
        license: policy.license.clone(),
        native_id: observed.native_id,
        message: observed.message,
    }
}

fn cursor(epoch: u64, seq: u64) -> NonEmptyText {
    format!("{epoch}:{seq}").parse().expect("nonempty cursor")
}

fn quality(
    instrument: &Instrument,
    channel: Channel,
    from: u64,
    to: u64,
    outcome: Option<RecoveryOutcome>,
    count: Option<u64>,
) -> QualityReport {
    QualityReport {
        channel: channel.token(),
        instrument_id: instrument.instrument_id.clone(),
        from_ts: from.into(),
        to_ts: to.into(),
        cause: GapCause::Disconnected,
        outcome,
        count: count.map(Into::into),
    }
}

fn nanos(ms: u64) -> Result<u64> {
    ms.checked_mul(NS_PER_MS)
        .context("Hyperliquid timestamp exceeds nanosecond range")
}

fn decode<'a, T: Deserialize<'a>>(body: &'a str, label: &str) -> Result<T> {
    serde_json::from_str(body).map_err(|error| {
        anyhow::anyhow!(
            "invalid Hyperliquid {label} at line {}, column {}",
            error.line(),
            error.column()
        )
    })
}

#[cfg(test)]
mod top_tests {
    use super::*;

    const META: &str = r#"{"universe":[{"name":"BTC","szDecimals":5}]}"#;

    fn clock_config() -> Config {
        serde_json::from_str(
            r#"{"coins":["BTC"],"policy":{
            "source":"hyperliquid","product":"perp-public","license":"fixture",
            "display_live":true,"record_local":false,"derive_non_display":false,
            "backup_personal_drive":false}}"#,
        )
        .unwrap()
    }

    fn clock_feed(live: bool) -> Hyperliquid {
        let open = if live {
            Hyperliquid::open_live
        } else {
            Hyperliquid::open
        };
        open(Path::new("/unused"), clock_config(), META, 1).unwrap()
    }

    fn bbo(time: u64) -> String {
        serde_json::json!({"channel":"bbo","data":{"coin":"BTC","time":time,
            "bbo":[{"px":"12.1","sz":"1"},{"px":"12.3","sz":"3"}]}})
        .to_string()
    }

    #[test]
    fn live_preconnection_frame_cannot_close_a_pending_gap() {
        let mut feed = clock_feed(true);
        feed.connect(10).unwrap();
        feed.frame(&bbo(1), 20).unwrap();
        feed.disconnect(30).unwrap();
        feed.connect(100).unwrap();
        let reports = feed.ingress().quality().unwrap();
        let before = feed.ingress().display_events().count();
        assert!(feed.frame(&bbo(2), 99).unwrap_err().is::<RejectedFrame>());
        assert_eq!(feed.ingress().display_events().count(), before);
        assert_eq!(feed.ingress().quality().unwrap(), reports);
        feed.frame(&bbo(2), 101).unwrap();
        assert!(feed.ingress().quality().unwrap().iter().any(|r| r.outcome
            == Some(RecoveryOutcome::BookRestoredFromSnapshot)
            && r.to_ts.get() == 101));
    }

    #[test]
    fn live_receive_clock_regression_cannot_publish_a_book_or_backdate_reset() {
        let mut feed = clock_feed(true);
        feed.connect(10).unwrap();
        feed.frame(&bbo(1), 30).unwrap();
        let before = feed.ingress().display_events().count();
        assert!(feed.frame(&bbo(2), 20).unwrap_err().is::<RejectedFrame>());
        assert_eq!(feed.ingress().display_events().count(), before);
        feed.disconnect(20).unwrap();
        assert_eq!(feed.ingress().display_events().count(), before + 3);
        assert!(
            feed.ingress()
                .display_events()
                .skip(before)
                .all(|e| matches!(e.message, Message::Reset(_)) && e.receive_ts.get() >= 30)
        );
    }

    #[test]
    fn live_restart_cannot_backdate_the_committed_clock() {
        let temp = tempfile::tempdir().unwrap();
        let mut cfg = clock_config();
        cfg.policy.record_local = true;
        let mut feed = Hyperliquid::open_live(temp.path(), cfg.clone(), META, 1).unwrap();
        feed.connect(10).unwrap();
        feed.frame(&bbo(1), 100).unwrap();
        feed.ingress().flush().unwrap();
        drop(feed);

        let mut feed = Hyperliquid::open_live(temp.path(), cfg, META, 30).unwrap();
        feed.connect(40).unwrap();
        assert!(feed.frame(&bbo(2), 50).unwrap_err().is::<RejectedFrame>());
        feed.frame(&bbo(2), 110).unwrap();
        let reader = WalReader::open(&wal_root(temp.path()), SOURCE, PRODUCT).unwrap();
        let records = reader.read_after(0, 32).unwrap();
        assert!(
            records
                .windows(2)
                .all(|rows| rows[0].event.receive_ts <= rows[1].event.receive_ts)
        );
        assert_eq!(records.last().unwrap().event.receive_ts.get(), 110);
    }

    #[test]
    fn live_future_receipt_does_not_poison_the_next_session() {
        let mut feed = clock_feed(true);
        feed.connect(10).unwrap();
        assert!(
            feed.frame(&bbo(1), u64::MAX)
                .unwrap_err()
                .is::<RejectedFrame>()
        );
        feed.disconnect(u64::MAX).unwrap();
        feed.connect(20).unwrap();
        feed.frame(&bbo(1), 21).unwrap();
        assert!(
            feed.ingress()
                .display_events()
                .all(|e| e.receive_ts.get() <= 21)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn live_queue_age_uses_elapsed_time_and_replay_keeps_its_clock() {
        let mut feed = clock_feed(true);
        let mut replay = clock_feed(false);
        for adapter in [&mut feed, &mut replay] {
            adapter.connect(10).unwrap();
        }
        tokio::time::advance(std::time::Duration::from_secs(46)).await;
        let delayed = 1_000_000_010;
        assert!(
            feed.frame(&bbo(1), delayed)
                .unwrap_err()
                .is::<RejectedFrame>()
        );
        assert!(
            feed.ingress()
                .display_events()
                .all(|e| !matches!(e.message, Message::Snapshot(_)))
        );
        replay.frame(&bbo(1), delayed).unwrap();
        feed.frame(&bbo(1), 46_000_000_010).unwrap();
        assert!(
            feed.ingress()
                .display_events()
                .any(|e| matches!(e.message, Message::Snapshot(_)))
        );
    }

    #[test]
    fn live_bbo_replaces_missing_sides_and_limits_legacy_input_to_top() {
        let temp = tempfile::tempdir().unwrap();
        let cfg: Config = serde_json::from_str(
            r#"{"coins":["BTC"],"policy":{
            "source":"hyperliquid","product":"perp-public","license":"fixture",
            "display_live":true,"record_local":false,"derive_non_display":false,
            "backup_personal_drive":false}}"#,
        )
        .unwrap();
        let mut feed = Hyperliquid::open_live(
            temp.path(),
            cfg,
            r#"{"universe":[{"name":"BTC","szDecimals":5}]}"#,
            1,
        )
        .unwrap();
        assert_eq!(feed.capability().max_depth, 1);
        feed.connect(2).unwrap();
        feed.frame(
            r#"{"channel":"l2Book","data":{"coin":"BTC","time":1,"levels":[
            [{"px":"12.1","sz":"1"},{"px":"12.0","sz":"2"}],
            [{"px":"12.3","sz":"3"}]]}}"#,
            1_000_001,
        )
        .unwrap();
        feed.frame(
            r#"{"channel":"bbo","data":{"coin":"BTC","time":2,"bbo":[
             null,{"px":"12.2","sz":"4.00000"}]}}"#,
            2_000_001,
        )
        .unwrap();
        let books = feed
            .ingress()
            .display_events()
            .filter_map(|e| match &e.message {
                Message::Snapshot(b) => Some(b.clone()),
                _ => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(books.len(), 2);
        assert_eq!(books[0].bids.len(), 1);
        assert_eq!(books[0].bids[0].price.as_str(), "12.1");
        assert!(books[1].bids.is_empty());
        assert_eq!(books[1].asks[0].quantity.as_str(), "4.00000");
    }
}
