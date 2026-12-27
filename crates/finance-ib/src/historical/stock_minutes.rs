use super::MinuteBar;
use crate::{PaperPeer, market::MarketDataType};
use ibapi::{
    contracts::Contract,
    market_data::{
        MarketDataType as SdkDataType, TradingHours,
        historical::{self, BarTimestamp, HistoricalBarUpdate},
    },
    prelude::StreamExt,
    subscriptions::{Subscription, SubscriptionItem},
};
use rust_decimal::Decimal;
use std::sync::Arc;
use time::OffsetDateTime;

/// A US equity requested from SMART with the given primary exchange.
pub struct StockMinuteContract {
    instrument: String,
    contract: Contract,
}

impl StockMinuteContract {
    pub fn parse(instrument: &str) -> Result<Self, StockMinuteError> {
        let Some((ticker, exchange)) = instrument.rsplit_once('.') else {
            return Err(StockMinuteError::InvalidInstrument(
                "expected SYMBOL.PRIMARY_EXCHANGE",
            ));
        };
        if ticker.is_empty() || exchange.is_empty() {
            return Err(StockMinuteError::InvalidInstrument(
                "empty stock identifier",
            ));
        }
        Ok(Self {
            instrument: instrument.into(),
            contract: Contract::stock(ticker)
                .primary(exchange)
                .in_currency("USD")
                .build(),
        })
    }
}

#[derive(Debug, thiserror::Error)]
pub enum StockMinuteError {
    #[error("{0}")]
    InvalidInstrument(&'static str),
    #[error("{0}")]
    InvalidBar(&'static str),
    #[error("IB market data request failed (code {code})")]
    Notice {
        code: i32,
        pacing: bool,
        no_data: bool,
    },
    #[error("IB market data request failed")]
    Transport,
    #[error("IB_API_NOT_READ_ONLY: Gateway API must be read-only")]
    WritableApi,
}

impl StockMinuteError {
    fn from_sdk(error: ibapi::Error) -> Self {
        match error {
            ibapi::Error::Notice(notice) => {
                let message = notice.message.to_ascii_lowercase();
                Self::Notice {
                    code: notice.code,
                    pacing: matches!(notice.code, 100 | 420)
                        || (notice.code == 162 && message.contains("pac")),
                    no_data: notice.code == 162 && message.contains("no data"),
                }
            }
            ibapi::Error::WritableApi => Self::WritableApi,
            _ => Self::Transport,
        }
    }

    pub fn is_pacing(&self) -> bool {
        matches!(self, Self::Notice { pacing: true, .. })
    }

    pub fn is_no_data(&self) -> bool {
        matches!(self, Self::Notice { no_data: true, .. })
    }
}

pub enum StockMinuteUpdate {
    /// Latest minute in the historical snapshot, if one was received.
    Snapshot(Option<MinuteBar>),
    /// The initial historical snapshot is complete.
    SnapshotEnd,
    /// A revision or new minute after the snapshot.
    Update(MinuteBar),
}

/// Extended-hours, one-minute TRADES stream over a read-only session.
pub struct StockMinuteStream {
    peer: Arc<PaperPeer>,
    instrument: String,
    subscription: Subscription<HistoricalBarUpdate>,
}

impl StockMinuteStream {
    pub async fn next(&mut self) -> Option<Result<StockMinuteUpdate, StockMinuteError>> {
        while let Some(item) = self.subscription.next().await {
            if self.peer.client.writable_api_detected() {
                return Some(Err(StockMinuteError::WritableApi));
            }
            let event = match item {
                Ok(SubscriptionItem::Notice(_)) => continue,
                Ok(SubscriptionItem::Data(update)) => match update {
                    HistoricalBarUpdate::Historical(history) => history
                        .bars
                        .last()
                        .map(|bar| minute_bar(&self.instrument, *bar))
                        .transpose()
                        .map(StockMinuteUpdate::Snapshot),
                    HistoricalBarUpdate::End { .. } => Ok(StockMinuteUpdate::SnapshotEnd),
                    HistoricalBarUpdate::Update(bar) => {
                        minute_bar(&self.instrument, bar).map(StockMinuteUpdate::Update)
                    }
                },
                Err(error) => Err(StockMinuteError::from_sdk(error)),
            };
            return Some(event);
        }
        self.peer
            .client
            .writable_api_detected()
            .then_some(Err(StockMinuteError::WritableApi))
    }
}

impl PaperPeer {
    pub async fn switch_market_data_type(&self, mode: MarketDataType) -> crate::Result<()> {
        let mode = match mode {
            MarketDataType::Realtime => SdkDataType::Realtime,
            MarketDataType::Frozen => SdkDataType::Frozen,
            MarketDataType::Delayed => SdkDataType::Delayed,
            MarketDataType::DelayedFrozen => SdkDataType::DelayedFrozen,
        };
        self.checked_reply(self.client.switch_market_data_type(mode).await)
    }

    /// Request an extended-hours page of one-minute TRADES.
    pub async fn fetch_stock_minutes(
        &self,
        contract: &StockMinuteContract,
        end: OffsetDateTime,
        seconds: i32,
    ) -> Result<Vec<MinuteBar>, StockMinuteError> {
        self.ensure_stock_session()?;
        let response = self
            .historical_data(&contract.contract, historical::BarSize::Min)
            .what_to_show(historical::WhatToShow::Trades)
            .trading_hours(TradingHours::Extended)
            .ending(end)
            .duration(historical::Duration::seconds(seconds))
            .fetch()
            .await;
        self.ensure_stock_session()?;
        response
            .map_err(StockMinuteError::from_sdk)?
            .bars
            .into_iter()
            .map(|bar| minute_bar(&contract.instrument, bar))
            .collect()
    }

    /// Open an extended-hours, one-minute TRADES snapshot and update feed.
    pub async fn stream_stock_minutes(
        self: &Arc<Self>,
        contract: &StockMinuteContract,
        seconds: i32,
    ) -> Result<StockMinuteStream, StockMinuteError> {
        self.ensure_stock_session()?;
        let result = self
            .historical_data(&contract.contract, historical::BarSize::Min)
            .what_to_show(historical::WhatToShow::Trades)
            .trading_hours(TradingHours::Extended)
            .duration(historical::Duration::seconds(seconds))
            .stream()
            .await;
        self.ensure_stock_session()?;
        Ok(StockMinuteStream {
            peer: self.clone(),
            instrument: contract.instrument.clone(),
            subscription: result.map_err(StockMinuteError::from_sdk)?,
        })
    }

    fn ensure_stock_session(&self) -> Result<(), StockMinuteError> {
        if self.references_only {
            return Err(StockMinuteError::InvalidInstrument(
                "IB equity minutes disabled",
            ));
        }
        if self.client.writable_api_detected() {
            return Err(StockMinuteError::WritableApi);
        }
        if !self.is_active() {
            return Err(StockMinuteError::Transport);
        }
        Ok(())
    }
}

fn minute_bar(instrument: &str, bar: historical::Bar) -> Result<MinuteBar, StockMinuteError> {
    let BarTimestamp::DateTime(at) = bar.date else {
        return Err(StockMinuteError::InvalidBar("expected intraday bar"));
    };
    let ts_ns = i64::try_from(at.unix_timestamp_nanos())
        .ok()
        .and_then(|stamp| stamp.checked_add(60_000_000_000))
        .ok_or(StockMinuteError::InvalidBar("IB minute timestamp overflow"))?;
    Ok(MinuteBar {
        instrument: instrument.into(),
        ts_ns,
        open: decimal_text(bar.open)?,
        high: decimal_text(bar.high)?,
        low: decimal_text(bar.low)?,
        close: decimal_text(bar.close)?,
        volume: decimal_text(bar.volume)?,
    })
}

// The SDK supplies binary64 values. Convert at the boundary and verify that
// the decimal text recovers the same source value.
fn decimal_text(value: f64) -> Result<String, StockMinuteError> {
    let text = value.to_string();
    let decimal = Decimal::from_str_exact(&text)
        .map_err(|_| StockMinuteError::InvalidBar("unrepresentable IB decimal"))?;
    let text = decimal.to_string();
    if text.parse::<f64>().ok() != Some(value) {
        return Err(StockMinuteError::InvalidBar("IB decimal did not roundtrip"));
    }
    Ok(text)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{IbTransport, Session};
    use ibapi::replay::{MarketReplay, MarketWrite, ReplayHistoricalBar};
    use std::time::Duration;
    use time::macros::datetime;

    #[tokio::test]
    async fn collector_minute_adapter_preserves_extended_trades_and_snapshot() {
        fn check_request(
            write: &MarketWrite,
            expected_end: Option<&str>,
            expected_duration: &str,
            streaming: bool,
        ) -> i32 {
            let MarketWrite::Historical {
                request_id: Some(id),
                sec_type,
                exchange,
                currency,
                end,
                duration,
                bar_size,
                what_to_show,
                use_rth,
                format_date,
                keep_up_to_date,
                ..
            } = write
            else {
                panic!("expected a historical market request, got {write:?}");
            };
            assert_eq!(sec_type.as_deref(), Some("STK"));
            assert_eq!(exchange.as_deref(), Some("SMART"));
            assert_eq!(currency.as_deref(), Some("USD"));
            assert_eq!(end.as_deref(), expected_end);
            assert_eq!(duration.as_deref(), Some(expected_duration));
            assert_eq!(bar_size.as_deref(), Some("1 min"));
            assert_eq!(what_to_show.as_deref(), Some("TRADES"));
            assert_eq!(*format_date, Some(2));
            assert!(!use_rth);
            assert_eq!(*keep_up_to_date, streaming);
            *id
        }

        let (replay, client) =
            MarketReplay::open_with_builder(IbTransport::paper_client_builder()).unwrap();
        let notices = client.notice_stream().unwrap();
        let peer = Arc::new(PaperPeer::new(client, notices));
        let contract = StockMinuteContract::parse("SPY.ARCA").unwrap();
        let start = datetime!(2000-01-01 00:00 UTC);
        let end = datetime!(2000-01-01 00:02 UTC);
        let bar = ReplayHistoricalBar {
            date: Some(start.unix_timestamp().to_string()),
            open: Some(2.125),
            high: Some(2.5),
            low: Some(2.0),
            close: Some(2.25),
            volume: Some("10.125".into()),
            ..Default::default()
        };
        tokio::time::timeout(Duration::from_secs(2), async {
            let (bars, ()) = tokio::join!(peer.fetch_stock_minutes(&contract, end, 120), async {
                replay.wait_for_writes(1).await;
                let id = check_request(
                    &replay.writes()[0],
                    Some("20000101 00:02:00 UTC"),
                    "120 S",
                    false,
                );
                replay
                    .historical_bars(
                        id,
                        vec![bar.clone()],
                        "20000101 00:00:00 UTC",
                        "20000101 00:02:00 UTC",
                    )
                    .await
                    .unwrap();
            });
            let bars = bars.unwrap();
            assert_eq!(bars.len(), 1);
            assert_eq!(
                bars[0].ts_ns,
                i64::try_from(start.unix_timestamp_nanos()).unwrap() + 60_000_000_000
            );
            assert_eq!(bars[0].close, "2.25");
            assert_eq!(bars[0].volume, "10.125");

            let mut stream = peer.stream_stock_minutes(&contract, 300).await.unwrap();
            let id = check_request(&replay.writes()[1], None, "300 S", true);
            replay
                .historical_bars(
                    id,
                    vec![bar],
                    "20000101 00:00:00 UTC",
                    "20000101 00:02:00 UTC",
                )
                .await
                .unwrap();
            let StockMinuteUpdate::Snapshot(Some(snapshot)) = stream.next().await.unwrap().unwrap()
            else {
                panic!("expected the historical snapshot");
            };
            assert_eq!(snapshot, bars[0]);
            assert!(matches!(
                stream.next().await.unwrap().unwrap(),
                StockMinuteUpdate::SnapshotEnd
            ));
            peer.close().await;
        })
        .await
        .unwrap();
    }

    #[test]
    fn stock_minute_preserves_decimals_and_rejects_nonfinite_prices() {
        let mut bar = historical::Bar {
            date: OffsetDateTime::UNIX_EPOCH.into(),
            open: 123.1,
            high: 124.0,
            low: 122.88,
            close: 123.98,
            volume: 10.125,
            wap: 123.7,
            count: 3,
        };
        let decoded = minute_bar("SPY.ARCA", bar).unwrap();
        assert_eq!(
            (
                decoded.ts_ns,
                decoded.close.as_str(),
                decoded.volume.as_str()
            ),
            (60_000_000_000, "123.98", "10.125")
        );
        bar.close = f64::NAN;
        assert!(minute_bar("SPY.ARCA", bar).is_err());
    }

    #[test]
    fn stock_minute_notices_keep_retry_classification_without_raw_text() {
        for (code, message, pacing, no_data) in [
            (
                162,
                "historical pacing violation: synthetic detail",
                true,
                false,
            ),
            (162, "query returned no data: synthetic detail", false, true),
            (354, "no data permissions: synthetic detail", false, false),
            (420, "synthetic detail", true, false),
        ] {
            let error = StockMinuteError::from_sdk(ibapi::Error::Notice(ibapi::Notice {
                code,
                message: message.into(),
                error_time: None,
                advanced_order_reject_json: String::new(),
            }));
            assert_eq!(error.is_pacing(), pacing);
            assert_eq!(error.is_no_data(), no_data);
            assert_eq!(
                error.to_string(),
                format!("IB market data request failed (code {code})")
            );
        }
    }
}
