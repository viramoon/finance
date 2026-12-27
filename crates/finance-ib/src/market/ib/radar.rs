//! Session-bound handles for reference indices and individually dated futures.
//! A radar line has a distinct identity from an OPRA contract.
use super::{BarTimestamp, ExactHistoricalBar};
use super::{Contract, ContractDetails, SecurityType};
use super::{
    MarketError, PaperMarket, PaperPeer, PaperSubscription, Product, bounded_request, minute_error,
};
use crate::historical::OptionMinuteBar;
use crate::market::{index_venue, option_market_date, reference::dated_future};
use chrono::{DateTime, NaiveDate, Utc};
use finance_market_protocol::ClosedBar;
use ibapi::market_data::{
    TradingHours,
    historical::{self, BarSize, WhatToShow},
};
use std::{
    sync::{Arc, Weak},
    time::Duration,
};
use time::OffsetDateTime;

#[derive(Clone)]
pub struct RadarContract {
    peer: Weak<PaperPeer>,
    contract: Contract,
    stock_venue: Option<String>,
}
impl RadarContract {
    pub fn con_id(&self) -> i32 {
        self.contract.contract_id
    }
    pub fn is_index(&self) -> bool {
        self.contract.security_type == SecurityType::Index
    }
    /// Only a venue confirmed by the current peer can identify an equity page.
    pub fn stock_venue(&self) -> Option<&str> {
        self.stock_venue.as_deref()
    }
    /// Index and single-expiry future pages use their verified direct venue.
    pub fn history_venue(&self) -> Option<&str> {
        match self.contract.security_type {
            SecurityType::Index | SecurityType::Future => Some(self.contract.exchange.as_str()),
            _ => self.stock_venue(),
        }
    }
    fn verify(&self, session: &PaperMarket) -> Result<(), MarketError> {
        if !Weak::ptr_eq(&self.peer, &Arc::downgrade(&session.peer)) {
            return Err(MarketError::UnconfirmedContract);
        }
        if !session.peer.is_active() {
            return Err(session.peer.inactive_market_error());
        }
        Ok(())
    }
}

pub(super) fn query(name: &str, venue: Option<&str>) -> Result<Contract, MarketError> {
    if !(1..=24).contains(&name.len())
        || (!name.as_bytes()[0].is_ascii_uppercase() && !name.starts_with("6E-"))
        || !name
            .bytes()
            .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || matches!(b, b'.' | b'-'))
        || venue.is_some_and(|v| {
            v.is_empty()
                || v.len() > 16
                || !v
                    .bytes()
                    .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
        })
    {
        return Err(MarketError::InvalidRequest);
    }
    let mut contract = Contract {
        currency: "USD".into(),
        ..Default::default()
    };
    if let Some(future) = dated_future(name) {
        if venue.is_some_and(|v| v != future.exchange) {
            return Err(MarketError::InvalidRequest);
        }
        contract.symbol = future.symbol.into();
        contract.security_type = SecurityType::Future;
        contract.exchange = future.exchange.into();
        contract.last_trade_date_or_contract_month = future.expiry.format("%Y%m%d").to_string();
        contract.multiplier = future.multiplier.into();
    } else if let Some(default) = index_venue(name) {
        contract.symbol = name.into();
        contract.security_type = SecurityType::Index;
        contract.exchange = venue.unwrap_or(default).into();
    } else if name.starts_with("VX-") || name.starts_with("VXM-") || name.starts_with("6E-") {
        return Err(MarketError::InvalidRequest);
    } else {
        // IB stock class separators use a space, e.g. a US class B share.
        contract.symbol = name.replace('.', " ").into();
        contract.security_type = SecurityType::Stock;
        contract.exchange = "SMART".into();
        if let Some(v) = venue {
            contract.primary_exchange = v.into()
        }
    }
    Ok(contract)
}

fn matches_target(req: &Contract, d: &ContractDetails) -> bool {
    let got = &d.contract;
    if got.contract_id <= 0
        || got.security_type != req.security_type
        || got.symbol != req.symbol
        || got.currency.as_str() != "USD"
        || !(got.exchange == req.exchange
            || d.valid_exchanges.iter().any(|v| v == req.exchange.as_str()))
    {
        return false;
    }
    match req.security_type {
        SecurityType::Stock => {
            let primary = got.primary_exchange.as_str();
            let wanted = req.primary_exchange.as_str();
            !primary.is_empty()
                && (wanted.is_empty()
                    || wanted == primary
                    || matches!(
                        (wanted, primary),
                        ("NASDAQ", "ISLAND") | ("ISLAND", "NASDAQ")
                    ))
        }
        SecurityType::Future => {
            got.last_trade_date_or_contract_month == req.last_trade_date_or_contract_month
                && got.multiplier == req.multiplier
                && got.exchange == req.exchange
        }
        SecurityType::Index => true,
        _ => false,
    }
}

// Check before contract lookup and again immediately before requesting bars.
// The restriction follows the contract expiry, never the historical page date.
fn lifecycle(contract: &Contract, today: NaiveDate) -> Result<(), MarketError> {
    if contract.security_type == SecurityType::Future {
        let expiry =
            NaiveDate::parse_from_str(&contract.last_trade_date_or_contract_month, "%Y%m%d")
                .map_err(|_| MarketError::InvalidRequest)?;
        if (!contract.include_expired && today >= expiry)
            || expiry
                .checked_add_months(chrono::Months::new(24))
                .is_none_or(|last| today > last)
        {
            return Err(MarketError::ExpiredContract);
        }
    }
    Ok(())
}

impl PaperMarket {
    /// No fallbacks to futures of another month, ambiguous stock classes or
    /// derivative contracts with a different multiplier.
    pub async fn radar_contract(
        &self,
        name: &str,
        primary: Option<&str>,
    ) -> Result<RadarContract, MarketError> {
        self.confirm_radar(query(name, primary)?).await
    }

    /// Include expired futures only for finite historical requests. This never
    /// substitutes the active future for a historical maturity.
    pub async fn radar_history_contract(
        &self,
        name: &str,
        venue: &str,
    ) -> Result<RadarContract, MarketError> {
        let mut request = query(name, Some(venue))?;
        request.include_expired = request.security_type == SecurityType::Future;
        self.confirm_radar(request).await
    }

    async fn confirm_radar(&self, mut request: Contract) -> Result<RadarContract, MarketError> {
        if request.security_type == SecurityType::Stock {
            self.require_legacy_replay()?;
        }
        lifecycle(&request, option_market_date(Utc::now())?)?;
        let details = self
            .peer
            .while_connected(bounded_request(
                self.timeout,
                self.peer.client.contract_details(&request),
            ))
            .await?;
        let (id, stock_venue) = {
            let mut matching = details.iter().filter(|d| matches_target(&request, d));
            let confirmed = &matching
                .next()
                .ok_or(MarketError::UnconfirmedContract)?
                .contract;
            if matching.next().is_some() {
                return Err(MarketError::UnconfirmedContract);
            }
            (
                confirmed.contract_id,
                (confirmed.security_type == SecurityType::Stock)
                    .then(|| confirmed.primary_exchange.as_str().to_string()),
            )
        };
        request.contract_id = id;
        Ok(RadarContract {
            contract: request,
            stock_venue,
            peer: Arc::downgrade(&self.peer),
        })
    }

    pub async fn radar_subscribe(
        &self,
        target: &RadarContract,
    ) -> Result<PaperSubscription, MarketError> {
        target.verify(self)?;
        if target.contract.include_expired {
            return Err(MarketError::InvalidRequest);
        }
        lifecycle(&target.contract, option_market_date(Utc::now())?)?;
        self.open_l1(&target.contract, Product::EquityL1, None)
            .await
    }

    /// One finite TRADES page. Futures include the entire overnight session. The caller paces
    /// refreshes and rejects bars from other sessions and unclosed minutes.
    pub async fn radar_minutes(
        &self,
        target: &RadarContract,
        as_of: DateTime<Utc>,
    ) -> Result<Vec<OptionMinuteBar>, MarketError> {
        target.verify(self)?;
        lifecycle(&target.contract, option_market_date(Utc::now())?)?;
        let anchor = OffsetDateTime::from_unix_timestamp(as_of.timestamp())
            .map_err(|_| MarketError::InvalidRequest)?;
        let stop = u64::try_from(anchor.unix_timestamp_nanos())
            .map_err(|_| MarketError::InvalidRequest)?;
        let end = stop / 60_000_000_000 * 60_000_000_000;
        self.peer
            .while_connected(async {
                let bars = if target.contract.security_type == SecurityType::Future {
                    // The exact RTH helper cannot request extended trading.
                    // If a finite extended request times out, drop this peer
                    // rather than reusing its still outstanding capacity.
                    let request = self
                        .peer
                        .client
                        .historical_data(&target.contract, BarSize::Min)
                        .duration(historical::Duration::days(1))
                        .ending(anchor)
                        .what_to_show(WhatToShow::Trades)
                        .trading_hours(TradingHours::Extended)
                        .fetch();
                    match tokio::time::timeout(Duration::from_secs(35), request)
                        .await
                        .map_err(|_| MarketError::Disconnected)?
                    {
                        Err(e) => return minute_error(e).map_or_else(|| Ok(Vec::new()), Err),
                        Ok(page) => future_page(page)?,
                    }
                } else {
                    let result = tokio::time::timeout(
                        Duration::from_secs(40),
                        self.peer.client.trade_minute_snapshot(
                            &target.contract,
                            anchor,
                            Duration::from_secs(35),
                        ),
                    )
                    .await
                    .map_err(|_| MarketError::Disconnected)?;
                    match result {
                        Err(e) => return minute_error(e).map_or_else(|| Ok(Vec::new()), Err),
                        Ok(bars) => bars,
                    }
                };
                let mut out = Vec::new();
                for raw in bars {
                    if let Some(b) = exact_minute(raw, end, target.is_index())? {
                        out.push(b)
                    }
                }
                Ok(out)
            })
            .await
    }
}

fn future_page(page: historical::HistoricalData) -> Result<Vec<ExactHistoricalBar>, MarketError> {
    if page.start <= OffsetDateTime::UNIX_EPOCH || page.end < page.start {
        return Err(MarketError::IncompleteResponse);
    }
    page.bars
        .into_iter()
        .map(|bar| {
            // The SDK's extended builder supplies binary64 fields, including
            // default zero for malformed volume. The selected futures trade in
            // whole contracts. Reject zero, fractions and unsafe integer ranges.
            let volume = bar
                .volume
                .to_string()
                .parse::<u64>()
                .ok()
                .filter(|n| (1..=9_007_199_254_740_991).contains(n))
                .ok_or(MarketError::IncompleteResponse)?;
            Ok(ExactHistoricalBar {
                date: bar.date,
                ohlc: [bar.open, bar.high, bar.low, bar.close].map(|value| value.to_string()),
                volume: Some(volume.to_string()),
            })
        })
        .collect()
}

fn exact_minute(
    raw: ExactHistoricalBar,
    end: u64,
    index: bool,
) -> Result<Option<OptionMinuteBar>, MarketError> {
    const MINUTE: u64 = 60_000_000_000;
    let bad = MarketError::IncompleteResponse;
    let BarTimestamp::DateTime(at) = raw.date else {
        return Err(bad);
    };
    let start = u64::try_from(at.unix_timestamp_nanos()).map_err(|_| bad)?;
    if start >= end {
        return Ok(None);
    }
    if !start.is_multiple_of(MINUTE) {
        return Err(bad);
    }
    let [open, high, low, close] = raw.ohlc;
    // Cash indices carry no share volume. Equities require an explicit
    // nonnegative quantity, including when the true value is zero.
    let volume = if index {
        "0".to_owned()
    } else {
        raw.volume.ok_or(bad)?
    };
    let volume = finance_market_protocol::DecimalText::try_from(volume).map_err(|_| bad)?;
    if volume.as_str().starts_with('-') {
        return Err(bad);
    }
    Ok(Some(OptionMinuteBar {
        close_ts: (start + MINUTE).into(),
        data: ClosedBar {
            open_ts: start.into(),
            open: open.try_into().map_err(|_| bad)?,
            high: high.try_into().map_err(|_| bad)?,
            low: low.try_into().map_err(|_| bad)?,
            close: close.try_into().map_err(|_| bad)?,
            volume,
        },
    }))
}

#[cfg(test)]
mod tests;
