//! Read-only discovery and plan-bound contract confirmation. No order handles.
use super::*;
use crate::market::reference::{family, resident_future, resident_index};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
pub struct Binding {
    pub identity: String,
    pub version: String,
    pub con_id: i32,
    pub name: String,
    pub root: String,
    pub symbol: String,
    pub venue: String,
    pub local: String,
    pub trading_class: String,
    pub month: String,
    pub expiration: String,
    pub ends_ns: i64,
}

pub fn discovery(root: &str) -> bool {
    resident_index(root) || family(root).is_some_and(|f| f["depth"].as_u64().is_some_and(|n| n > 0))
}

fn request(root: &str) -> Result<Contract, MarketError> {
    if !discovery(root) {
        return Err(MarketError::InvalidRequest);
    }
    if resident_index(root) {
        return query(root, None);
    }
    let f = family(root).ok_or(MarketError::InvalidRequest)?;
    Ok(Contract {
        security_type: SecurityType::Future,
        symbol: f["symbol"]
            .as_str()
            .ok_or(MarketError::InvalidRequest)?
            .into(),
        exchange: f["venue"]
            .as_str()
            .ok_or(MarketError::InvalidRequest)?
            .into(),
        trading_class: f["class"]
            .as_str()
            .ok_or(MarketError::InvalidRequest)?
            .into(),
        currency: "USD".into(),
        ..Default::default()
    })
}

impl Binding {
    pub fn valid(&self, now: i64) -> bool {
        if self.con_id <= 0
            || self.identity != format!("ibkr.{}", self.con_id)
            || self.version.len() != 64
            || !self.version.bytes().all(|b| b.is_ascii_hexdigit())
            || now >= self.ends_ns
            || self.local.is_empty()
            || self.local.len() > 64
            || self.local.chars().any(|ch| ch.is_control())
        {
            return false;
        }
        if resident_index(&self.root) {
            return self.name == self.root
                && self.symbol == self.root
                && self.month.is_empty()
                && self.expiration.is_empty()
                && index_venue(&self.root) == Some(self.venue.as_str());
        }
        let Some(f) = family(&self.root) else {
            return false;
        };
        resident_future(&self.name)
            && self
                .name
                .split_once('-')
                .is_some_and(|(r, _)| r == self.root)
            && f["venue"] == self.venue
            && f["class"] == self.trading_class
            && (f["symbol"] == self.symbol
                || f["symbols"]
                    .as_array()
                    .is_some_and(|symbols| symbols.iter().any(|s| s == &self.symbol)))
            && self.month.len() == 6
            && NaiveDate::parse_from_str(&format!("{}01", self.month), "%Y%m%d").is_ok()
            && self.expiration.len() == 8
            && NaiveDate::parse_from_str(&self.expiration, "%Y%m%d").is_ok()
    }

    fn matches(&self, req: &Contract, details: &ContractDetails) -> bool {
        let got = &details.contract;
        matches_target(req, details)
            && got.contract_id == self.con_id
            && got.local_symbol == self.local
            && got.trading_class == self.trading_class
            && got.exchange == req.exchange
            && details.contract_month == self.month
            && details.real_expiration_date == self.expiration
    }
}

#[derive(Serialize)]
pub struct Details {
    pub symbol: String,
    pub exchange: String,
    pub local: String,
    pub class: String,
    pub currency: String,
    pub con_id: i32,
    pub last_date: String,
    pub month: String,
    pub expiration: String,
    pub last_time: String,
    pub zone: String,
    pub rule: String,
    pub tick_hint: String,
    pub point: String,
    pub received_ns: i64,
    #[serde(rename = "type")]
    pub kind: &'static str,
}

fn evidence(d: &ContractDetails, at: i64) -> Option<Details> {
    let c = &d.contract;
    let kind = match c.security_type {
        SecurityType::Future => "FUT",
        SecurityType::Index => "IND",
        _ => return None,
    };
    let exchange = c.exchange.as_str();
    let rule = d
        .valid_exchanges
        .iter()
        .position(|v| v == exchange)
        .and_then(|i| d.market_rule_ids.get(i))
        .cloned()
        .unwrap_or_default();
    Some(Details {
        symbol: c.symbol.as_str().to_owned(),
        exchange: exchange.into(),
        local: c.local_symbol.clone(),
        class: c.trading_class.clone(),
        currency: c.currency.as_str().to_owned(),
        con_id: c.contract_id,
        last_date: c.last_trade_date_or_contract_month.clone(),
        month: d.contract_month.clone(),
        expiration: d.real_expiration_date.clone(),
        last_time: d.last_trade_time.clone(),
        zone: d.time_zone_id.clone(),
        rule,
        // The SDK exposes only a rounded hint. Never compute money or construct a
        // tick from it. A disagreement vetoes the independent exact schedule.
        tick_hint: d.min_tick.to_string(),
        point: c.multiplier.clone(),
        received_ns: at,
        kind,
    })
}

impl PaperMarket {
    pub async fn reference_details(&self, root: &str) -> Result<Vec<Details>, MarketError> {
        let query = request(root)?;
        let details = self
            .peer
            .while_connected(bounded_request(
                self.timeout,
                self.peer.client.contract_details(&query),
            ))
            .await?;
        if details.len() > 4096 {
            return Err(MarketError::UnconfirmedContract);
        }
        let now = Utc::now()
            .timestamp_nanos_opt()
            .ok_or(MarketError::InvalidRequest)?;
        Ok(details.iter().filter_map(|d| evidence(d, now)).collect())
    }

    pub async fn selected_reference(
        &self,
        binding: &Binding,
        include_expired: bool,
    ) -> Result<RadarContract, MarketError> {
        let now = Utc::now()
            .timestamp_nanos_opt()
            .ok_or(MarketError::InvalidRequest)?;
        if !binding.valid(now) || (include_expired && !resident_future(&binding.name)) {
            return Err(MarketError::InvalidRequest);
        }
        let mut req = query(&binding.name, Some(&binding.venue))?;
        req.symbol = binding.symbol.as_str().into();
        req.contract_id = binding.con_id;
        req.local_symbol = binding.local.clone();
        req.trading_class = binding.trading_class.clone();
        req.include_expired = include_expired;
        if include_expired {
            lifecycle(&req, option_market_date(Utc::now())?)?;
        }
        let results = self
            .peer
            .while_connected(bounded_request(
                self.timeout,
                self.peer.client.contract_details(&req),
            ))
            .await?;
        if results.len() != 1 || !binding.matches(&req, &results[0]) {
            return Err(MarketError::UnconfirmedContract);
        }
        Ok(RadarContract {
            peer: Arc::downgrade(&self.peer),
            contract: req,
            stock_venue: None,
            binding: Some(binding.clone()),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn discovery_is_product_bound() {
        let query = request("SOFR").unwrap();
        assert_eq!(query.symbol.as_str(), "SOFR3");
        assert_eq!(query.trading_class, "SR3");
        assert_eq!(request("6J").unwrap().symbol.as_str(), "JPY");
        for name in ["VXM", "XSP", "TICK-NASD", "ABC", "ES-20270319", "MES"] {
            assert!(request(name).is_err());
        }
    }
    #[test]
    fn reject_reused_alias_expired_bound_and_wrong_conid() {
        let mut b = Binding {
            identity: "ibkr.42".into(),
            version: "e".repeat(64),
            con_id: 42,
            name: "ES-20270617".into(),
            root: "ES".into(),
            symbol: "ES".into(),
            venue: "CME".into(),
            local: "ESM7".into(),
            trading_class: "ES".into(),
            month: "202706".into(),
            expiration: "20270618".into(),
            ends_ns: 200,
        };
        assert!(b.valid(199));
        assert!(!b.valid(200));
        b.con_id = 43;
        assert!(!b.valid(199));
        b.con_id = 42;
        b.trading_class = "MES".into();
        assert!(!b.valid(199));
    }
}
