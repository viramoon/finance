//! US stock discovery only. A scanner result cannot open a line, produce a
//! price or bypass the separate contract confirmation on the verified peer.
use super::{
    LineWrite, MarketError, MarketNotice, PaperMarket, PaperPeer, ScannerData, ScannerSubscription,
    SdkError, SecurityType, StreamExt, Subscription, SubscriptionItem, bounded_request, radar,
    request_notice_kind, transport_error,
};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeSet, sync::Arc, time::Duration};
use utoipa::ToSchema;
use xml::reader::{EventReader, XmlEvent};

const LOCATION: &str = "STK.US.MAJOR";
macro_rules! scans {
    ($($key:ident => $wire:tt),+ $(,)?) => {
        #[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, ToSchema)]
        pub enum ScannerCode {
            $(#[serde(rename = $wire)] $key),+
        }
        impl ScannerCode {
            pub fn as_str(self) -> &'static str {
                match self { $(Self::$key => $wire),+ }
            }
        }
    }
}
scans! {
    DayGain => "TOP_PERC_GAIN",
    DayLoss => "TOP_PERC_LOSE",
    HotVolume => "HOT_BY_VOLUME",
    MostActive => "MOST_ACTIVE",
    FromOpenGain => "TOP_OPEN_PERC_GAIN",
    FromOpenLoss => "TOP_OPEN_PERC_LOSE",
    TradeRate => "TOP_TRADE_RATE",
    VolumeRate => "TOP_VOLUME_RATE",
    HotOptions => "HOT_BY_OPT_VOLUME",
    IvGain => "TOP_OPT_IMP_VOLAT_GAIN",
    Turnover => "MOST_ACTIVE_USD",
    GapUp => "HIGH_OPEN_GAP",
    GapDown => "LOW_OPEN_GAP",
    High13 => "HIGH_VS_13W_HL",
    Low13 => "LOW_VS_13W_HL",
    High26 => "HIGH_VS_26W_HL",
    Low26 => "LOW_VS_26W_HL",
    High52 => "HIGH_VS_52W_HL",
    Low52 => "LOW_VS_52W_HL",
    IvLoss => "TOP_OPT_IMP_VOLAT_LOSE",
    IvVsRealized => "HIGH_OPT_IMP_VOLAT_OVER_HIST",
    PutCallHigh => "HIGH_OPT_VOLUME_PUT_CALL_RATIO",
    PutCallLow => "LOW_OPT_VOLUME_PUT_CALL_RATIO",
    RecentVolume => "HIGH_STVOLUME_5MIN",
}
impl ScannerCode {
    pub const DEFAULTS: [Self; 10] = [
        Self::DayGain,
        Self::DayLoss,
        Self::HotVolume,
        Self::MostActive,
        Self::FromOpenGain,
        Self::FromOpenLoss,
        Self::TradeRate,
        Self::VolumeRate,
        Self::HotOptions,
        Self::IvGain,
    ];
}

#[derive(Default)]
struct Node {
    tag: String,
    text: String,
    key: String,
    stocks: bool,
    denied: bool,
}

/// Only direct children of their records apply. In particular a nested
/// LocationTree or an unrelated displayName cannot authorize a scan.
fn catalog(doc: &str) -> Result<BTreeSet<String>, MarketError> {
    let invalid = MarketError::IncompleteResponse;
    if doc.len() > 4 * 1024 * 1024 || doc.contains("<!DOCTYPE") {
        return Err(invalid);
    }
    let mut stack = Vec::<Node>::new();
    let mut codes = BTreeSet::new();
    let (mut root, mut stock, mut major) = (false, false, false);
    for event in EventReader::from_str(doc) {
        match event.map_err(|_| MarketError::IncompleteResponse)? {
            XmlEvent::StartElement { name, .. } => {
                if stack.is_empty() {
                    if root || name.local_name != "ScanParameterResponse" {
                        return Err(invalid);
                    }
                    root = true;
                }
                if stack.len() >= 64 {
                    return Err(invalid);
                }
                stack.push(Node {
                    tag: name.local_name,
                    ..Default::default()
                });
            }
            XmlEvent::Characters(text) | XmlEvent::CData(text) => {
                if let Some(n) = stack.last_mut() {
                    n.text.push_str(&text);
                }
            }
            XmlEvent::EndElement { .. } => {
                let Some(n) = stack.pop() else {
                    return Err(invalid);
                };
                let Some(p) = stack.last_mut() else { continue };
                let value = n.text.trim();
                match (p.tag.as_str(), n.tag.as_str()) {
                    ("Instrument", "type")
                    | ("Location", "locationCode")
                    | ("ScanType", "scanCode") => p.key = value.to_owned(),
                    ("Location" | "ScanType", "instruments") => {
                        p.stocks = value.split(',').any(|s| s.trim() == "STK")
                    }
                    (_, "access") => p.denied |= !matches!(value, "allowed" | "unrestricted"),
                    ("InstrumentList", "Instrument") => stock |= !n.denied && n.key == "STK",
                    ("LocationTree", "Location") => {
                        major |= !n.denied && n.stocks && n.key == LOCATION
                    }
                    ("ScanTypeList", "ScanType") if !n.denied && n.stocks => {
                        codes.insert(n.key);
                    }
                    _ => {}
                }
            }
            _ => {}
        }
    }
    if !root || !stack.is_empty() {
        return Err(invalid);
    }
    if !stock || !major {
        codes.clear();
    }
    Ok(codes)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScannerListing {
    pub symbol: String,
    pub con_id: i32,
    /// One-based, even when earlier contracts are filtered out.
    pub rank: u16,
}
fn listings(rows: Vec<ScannerData>, limit: u16) -> Result<Vec<ScannerListing>, MarketError> {
    let mut out = Vec::new();
    let mut ranks = BTreeSet::new();
    if rows.len() > 50 {
        return Err(MarketError::IncompleteResponse);
    }
    for row in rows {
        if !(0..50).contains(&row.rank) || !ranks.insert(row.rank) {
            return Err(MarketError::IncompleteResponse);
        }
        if row.rank >= i32::from(limit) {
            continue;
        }
        let contract = row.contract_details.contract;
        let raw = contract.symbol.as_str();
        let symbol = raw.replace(' ', ".");
        if contract.contract_id <= 0
            || contract.security_type != SecurityType::Stock
            || contract.currency.as_str() != "USD"
            || raw.trim() != raw
            || symbol.contains("..")
            || !radar::query(&symbol, None).is_ok_and(|q| q.security_type == SecurityType::Stock)
        {
            continue;
        }
        out.push(ScannerListing {
            symbol,
            con_id: contract.contract_id,
            rank: row.rank as u16 + 1,
        });
    }
    out.sort_unstable_by_key(|r| r.rank);
    Ok(out)
}

pub struct ScannerStream {
    subscription: Option<Subscription<Vec<ScannerData>>>,
    peer: Arc<PaperPeer>,
    timeout: Duration,
    rows: u16,
}
impl PaperMarket {
    pub async fn scanner_codes(
        &self,
        wanted: &[ScannerCode],
    ) -> Result<BTreeSet<ScannerCode>, MarketError> {
        self.require_legacy_replay()?;
        let doc = self
            .peer
            .while_connected(bounded_request(
                self.timeout,
                self.peer.client.scanner_parameters(),
            ))
            .await?;
        let codes = catalog(&doc)?;
        Ok(wanted
            .iter()
            .copied()
            .filter(|c| codes.contains(c.as_str()))
            .collect())
    }
    pub async fn radar_scanner(
        &self,
        code: ScannerCode,
        rows: u16,
    ) -> Result<ScannerStream, MarketError> {
        self.require_legacy_replay()?;
        if !(1..=50).contains(&rows) {
            return Err(MarketError::InvalidRequest);
        }
        let req = ScannerSubscription {
            number_of_rows: i32::from(rows),
            instrument: Some("STK".into()),
            location_code: Some(LOCATION.into()),
            scan_code: Some(code.as_str().into()),
            ..Default::default()
        };
        let mut write = LineWrite::new(&self.peer);
        let subscription = self
            .peer
            .while_connected(bounded_request(
                self.timeout,
                self.peer.client.scanner_subscription(&req, &[]),
            ))
            .await?;
        write.completed = true;
        Ok(ScannerStream {
            subscription: Some(subscription),
            peer: self.peer.clone(),
            timeout: self.timeout,
            rows,
        })
    }
}

impl ScannerStream {
    pub async fn batch(&mut self) -> Result<Vec<ScannerListing>, MarketError> {
        let stream = self
            .subscription
            .as_mut()
            .ok_or(MarketError::InvalidRequest)?;
        self.peer
            .while_connected(async {
                loop {
                    return match stream.next().await {
                        Some(Ok(SubscriptionItem::Data(rows))) => listings(rows, self.rows),
                        Some(Ok(SubscriptionItem::Notice(n)))
                            if !crate::invalidates_market_session(n.code)
                                && matches!(request_notice_kind(&n), MarketNotice::Other) =>
                        {
                            continue;
                        }
                        Some(Ok(SubscriptionItem::Notice(n)) | Err(SdkError::Notice(n))) => {
                            // Never log the account-scoped text. A rejected scan does
                            // not consume or shrink a Level 1 data line.
                            Err(if crate::invalidates_market_session(n.code) {
                                MarketError::Disconnected
                            } else if matches!(request_notice_kind(&n), MarketNotice::Pacing) {
                                MarketError::Pacing
                            } else {
                                MarketError::NotEntitled
                            })
                        }
                        Some(Err(e)) => Err(transport_error(e)),
                        None => Err(MarketError::IncompleteResponse),
                    };
                }
            })
            .await
    }
    pub async fn cancel(mut self) -> Result<(), MarketError> {
        let Some(stream) = self.subscription.take() else {
            return Ok(());
        };
        let mut write = LineWrite::new(&self.peer);
        self.peer
            .while_connected(bounded_request(self.timeout, stream.try_cancel()))
            .await?;
        write.completed = true;
        Ok(())
    }
}
impl Drop for ScannerStream {
    fn drop(&mut self) {
        if self.subscription.is_some() {
            self.peer.invalidate();
        }
    }
}
#[cfg(test)]
mod tests;
