//! Non-trading, session-bound handles for US equities, indices and dated VX.
//! A radar line has a distinct identity from an OPRA contract.
use super::{Contract, ContractDetails, SecurityType};
use super::{
    MarketError, PaperMarket, PaperPeer, PaperSubscription, Product, bounded_request, minute_error,
    option_minutes,
};
use crate::historical::{OptionMinuteBar, read_bars, request_trade_minute_page};
use chrono::{DateTime, NaiveDate, Utc};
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
        || !name.as_bytes()[0].is_ascii_uppercase()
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
    if let Some(day) = name.strip_prefix("VX-") {
        if day.len() != 8 || NaiveDate::parse_from_str(day, "%Y%m%d").is_err() {
            return Err(MarketError::InvalidRequest);
        }
        contract.symbol = "VIX".into();
        contract.security_type = SecurityType::Future;
        contract.exchange = "CFE".into();
        contract.last_trade_date_or_contract_month = day.to_owned();
    } else if matches!(name, "SPX" | "VIX" | "RUT" | "XSP" | "NDX" | "VVIX") {
        contract.symbol = name.into();
        contract.security_type = SecurityType::Index;
        contract.exchange = venue
            .unwrap_or(if name == "NDX" { "NASDAQ" } else { "CBOE" })
            .into();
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
                && got.multiplier == "1000"
        }
        SecurityType::Index => true,
        _ => false,
    }
}

impl PaperMarket {
    /// No fallbacks to futures of another month, ambiguous stock classes or
    /// derivative contracts with a different multiplier.
    pub async fn radar_contract(
        &self,
        name: &str,
        primary: Option<&str>,
    ) -> Result<RadarContract, MarketError> {
        let mut request = query(name, primary)?;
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
        self.open_l1(&target.contract, Product::EquityL1, None)
            .await
    }

    /// One finite RTH minute snapshot, including warm-up. The caller paces
    /// refreshes and rejects bars from other sessions and unclosed minutes.
    pub async fn radar_minutes(
        &self,
        target: &RadarContract,
        as_of: DateTime<Utc>,
    ) -> Result<Vec<OptionMinuteBar>, MarketError> {
        target.verify(self)?;
        let anchor = OffsetDateTime::from_unix_timestamp(as_of.timestamp())
            .map_err(|_| MarketError::InvalidRequest)?;
        let stop = u64::try_from(anchor.unix_timestamp_nanos())
            .map_err(|_| MarketError::InvalidRequest)?;
        let end = stop / 60_000_000_000 * 60_000_000_000;
        self.peer
            .while_connected(async {
                let result = tokio::time::timeout(
                    Duration::from_secs(35),
                    request_trade_minute_page(&self.peer, &target.contract, anchor),
                )
                .await
                .map_err(|_| MarketError::Timeout)?;
                let bars = match result {
                    Err(e) => return minute_error(e).map_or_else(|| Ok(Vec::new()), Err),
                    ok => read_bars(ok).map_err(|_| MarketError::IncompleteResponse)?,
                };
                let mut out = Vec::new();
                for mut raw in bars {
                    // Cash indices carry no share volume; a missing index volume
                    // is ineligible for VWAP and volume triggers.
                    if target.is_index() {
                        raw.volume = 0.0
                    }
                    if let Some(b) = option_minutes::option_bar(raw, &(0..end))? {
                        out.push(b)
                    }
                }
                Ok(out)
            })
            .await
    }
}

#[cfg(test)]
mod tests;
