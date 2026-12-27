//! Approved reference families. These names describe capabilities, never
//! permission to subscribe. Futures are always keyed by the actual last date.
use chrono::NaiveDate;

pub fn index_venue(symbol: &str) -> Option<&'static str> {
    Some(match symbol {
        "NDX" | "TICK-NASD" | "TRIN-NASD" | "AD-NASD" | "VOL-NASD" => "NASDAQ",
        "TICK-NYSE" | "TRIN-NYSE" | "AD-NYSE" | "VOL-NYSE" => "NYSE",
        "INDU" => "DJI",
        "SPX" | "VIX" | "VVIX" | "XSP" | "RUT" => "CBOE",
        _ => return None,
    })
}

pub fn signed_reference(symbol: &str) -> bool {
    matches!(symbol, "TICK-NYSE" | "TICK-NASD")
}

pub fn breadth_components(symbol: &str) -> bool {
    matches!(symbol, "AD-NYSE" | "AD-NASD" | "VOL-NYSE" | "VOL-NASD")
}

pub(super) struct DatedFuture {
    pub exchange: &'static str,
    pub symbol: &'static str,
    pub multiplier: &'static str,
    pub expiry: NaiveDate,
}

pub(super) fn dated_future(name: &str) -> Option<DatedFuture> {
    let (root, date) = name.split_once('-')?;
    if date.len() != 8 || !date.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let expiry = NaiveDate::parse_from_str(date, "%Y%m%d").ok()?;
    let (exchange, symbol, multiplier) = match root {
        "VX" => ("CFE", "VIX", "1000"),
        "VXM" => ("CFE", "VXM", "100"),
        "ES" => ("CME", "ES", "50"),
        "NQ" => ("CME", "NQ", "20"),
        "RTY" => ("CME", "RTY", "50"),
        "SOFR" => ("CME", "SOFR", "2500"),
        "6E" => ("CME", "EUR", "125000"),
        "YM" => ("CBOT", "YM", "5"),
        "ZN" => ("CBOT", "ZN", "1000"),
        "ZB" => ("CBOT", "ZB", "1000"),
        "GC" => ("COMEX", "GC", "100"),
        "CL" => ("NYMEX", "CL", "1000"),
        _ => return None,
    };
    Some(DatedFuture {
        exchange,
        symbol,
        multiplier,
        expiry,
    })
}

pub fn future_spec(symbol: &str) -> Option<(&'static str, NaiveDate)> {
    let spec = dated_future(symbol)?;
    Some((spec.exchange, spec.expiry))
}
