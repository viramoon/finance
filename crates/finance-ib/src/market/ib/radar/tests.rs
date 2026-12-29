use super::*;

#[test]
fn supported_reference_indices_resolve_without_equity_fallback() {
    for &root in crate::market::REFERENCE_INDEX_ROOTS {
        let request = query(root, None).unwrap();
        assert_eq!(request.security_type, SecurityType::Index);
        assert_eq!(request.symbol.as_str(), root);
        let exchange = if root == "NDX" { "NASDAQ" } else { "CBOE" };
        assert_eq!(request.exchange.as_str(), exchange);
    }
    assert_eq!(
        query("DEMO", None).unwrap().security_type,
        SecurityType::Stock
    );
}

#[test]
fn dated_vx_must_match_both_multiplier_and_expiry() {
    let request = query("VX-20270120", None).unwrap();
    assert_eq!(request.exchange.as_str(), "CFE");
    let mut details = ContractDetails {
        contract: request.clone(),
        ..Default::default()
    };
    details.contract.contract_id = 72;
    details.contract.multiplier = "100".into();
    assert!(!matches_target(&request, &details));
    details.contract.multiplier = "1000".into();
    assert!(matches_target(&request, &details));
    details.contract.last_trade_date_or_contract_month = "20270217".into();
    assert!(!matches_target(&request, &details));
    assert!(query("VX-20270230", None).is_err());
    assert_eq!(
        query("VIX", None).unwrap().security_type,
        SecurityType::Index
    );
    assert_eq!(query("SYNTH.B", None).unwrap().symbol.as_str(), "SYNTH B");
}

#[test]
fn share_volume_is_exact_or_rejected_while_indices_have_no_shares() {
    let bar = |volume: Option<&str>| ExactHistoricalBar {
        date: BarTimestamp::DateTime(OffsetDateTime::from_unix_timestamp(60).unwrap()),
        ohlc: ["1", "2", "1", "2"].map(String::from),
        volume: volume.map(str::to_owned),
    };
    for v in [None, Some(""), Some("bad"), Some("-1"), Some("NaN")] {
        assert!(matches!(
            exact_minute(bar(v), 120_000_000_000, false),
            Err(MarketError::IncompleteResponse)
        ));
    }
    for v in ["0", "1000000000.00000001"] {
        let result = exact_minute(bar(Some(v)), 120_000_000_000, false)
            .unwrap()
            .unwrap();
        assert_eq!(result.data.volume.as_str(), v);
    }
    assert_eq!(
        exact_minute(bar(None), 120_000_000_000, true)
            .unwrap()
            .unwrap()
            .data
            .volume
            .as_str(),
        "0"
    );
}

#[test]
fn dated_reference_contracts_require_exact_venue_expiry_and_multiplier() {
    for (root, venue, symbol, multiplier) in [
        ("VX", "CFE", "VIX", "1000"),
        ("VXM", "CFE", "VXM", "100"),
        ("ES", "CME", "ES", "50"),
        ("NQ", "CME", "NQ", "20"),
        ("RTY", "CME", "RTY", "50"),
        ("SOFR", "CME", "SOFR", "2500"),
        ("6E", "CME", "EUR", "125000"),
        ("YM", "CBOT", "YM", "5"),
        ("ZN", "CBOT", "ZN", "1000"),
        ("ZB", "CBOT", "ZB", "1000"),
        ("GC", "COMEX", "GC", "100"),
        ("CL", "NYMEX", "CL", "1000"),
    ] {
        let name = format!("{root}-20300315");
        let request = query(&name, Some(venue)).unwrap();
        assert_eq!(request.security_type, SecurityType::Future);
        assert_eq!(request.symbol.as_str(), symbol);
        assert_eq!(request.multiplier, multiplier);
        assert!(query(&name, Some("SMART")).is_err());
        let mut details = ContractDetails {
            contract: request.clone(),
            ..Default::default()
        };
        details.contract.contract_id = 45;
        assert!(matches_target(&request, &details));
        details.contract.last_trade_date_or_contract_month = "20300621".into();
        assert!(!matches_target(&request, &details));
        details.contract.last_trade_date_or_contract_month = "20300315".into();
        details.contract.multiplier = "1".into();
        assert!(!matches_target(&request, &details));
    }
    for bad in ["VX-20280230", "ES-202801", "GC", "NQ1!", "SPY-20300315"] {
        assert!(crate::market::future_spec(bad).is_none());
    }
    for index in [
        "INDU",
        "TICK-NYSE",
        "TICK-NASD",
        "TRIN-NYSE",
        "TRIN-NASD",
        "AD-NYSE",
        "AD-NASD",
        "VOL-NYSE",
        "VOL-NASD",
    ] {
        assert_eq!(
            query(index, None).unwrap().security_type,
            SecurityType::Index
        );
    }
    let mut request = query("ES-20240229", None).unwrap();
    let last = NaiveDate::from_ymd_opt(2026, 2, 28).unwrap();
    assert_eq!(lifecycle(&request, last), Err(MarketError::ExpiredContract));
    request.include_expired = true;
    assert!(lifecycle(&request, last).is_ok());
    assert_eq!(
        lifecycle(&request, last.succ_opt().unwrap()),
        Err(MarketError::ExpiredContract)
    );
}

use super::super::{MarketReplay, MarketWrite, ReplayHistoricalBar, TickType};
use crate::market::{MarketEvent, MarketSubscription, QuoteField, ScannerCode};

async fn gateway_replay() -> (MarketReplay, PaperMarket) {
    let (replay, client) =
        MarketReplay::open_with_builder(crate::IbTransport::paper_client_builder()).unwrap();
    let notices = client.notice_stream().unwrap();
    let peer = Arc::new(PaperPeer::gateway(client, notices));
    let market = PaperMarket::new(peer, Duration::from_secs(2))
        .await
        .unwrap();
    (replay, market)
}

async fn reference(replay: &MarketReplay, market: &PaperMarket, name: &str) -> RadarContract {
    let n = replay.writes().len();
    let (target, ()) = tokio::join!(market.radar_contract(name, None), async {
        replay.wait_for_writes(n + 1).await;
        let MarketWrite::Confirm(Some(id)) = replay.writes()[n] else {
            panic!("reference confirmation missing")
        };
        let mut details = ContractDetails {
            contract: query(name, None).unwrap(),
            ..Default::default()
        };
        details.contract.contract_id = 100 + n as i32;
        replay.option_contract(id, &details).await.unwrap();
        replay.contract_data_end(id).await.unwrap();
    });
    target.unwrap()
}

#[tokio::test]
async fn real_gateway_policy_rejects_retired_requests_before_io() {
    let (replay, market) = gateway_replay().await;
    let before = replay.writes();
    for symbol in ["SPY", "QQQ", "INVALID", "ES-202801", "OPT"] {
        assert!(matches!(
            market.radar_contract(symbol, None).await,
            Err(MarketError::InvalidRequest)
        ));
        assert!(
            market
                .radar_history_contract(symbol, "SMART")
                .await
                .is_err()
        );
    }
    assert!(matches!(
        market.radar_history_contract("ES-20080102", "CME").await,
        Err(MarketError::ExpiredContract)
    ));
    assert!(market.scanner_codes(&[ScannerCode::DayGain]).await.is_err());
    assert!(
        market
            .radar_scanner(ScannerCode::DayGain, 10)
            .await
            .is_err()
    );
    assert_eq!(before, replay.writes());
    market.close().await;
}

#[tokio::test]
async fn extended_future_snapshot_and_cumulative_volume_use_the_confirmed_peer() {
    tokio::time::timeout(Duration::from_secs(4), async {
        let (replay, market) = gateway_replay().await;
        let target = reference(&replay, &market, "ES-20990320").await;
        let mut line = market.radar_subscribe(&target).await.unwrap();
        let size = "9007199254740993";
        replay
            .size(line.request_id(), TickType::Volume, Some(size))
            .await
            .unwrap();
        assert!(
            matches!(line.next().await.unwrap(), Some(MarketEvent::Quote {
            field: QuoteField::CumulativeVolume,
            value: Some(n), delayed: false, ..
        }) if n.as_str() == size)
        );
        line.cancel().await.unwrap();
        let n = replay.writes().len();
        let end: DateTime<Utc> = "2026-12-16T22:00:00Z".parse().unwrap();
        let (result, ()) = tokio::join!(market.radar_minutes(&target, end), async {
            replay.wait_for_writes(n + 1).await;
            let MarketWrite::Historical {
                request_id: Some(id),
                use_rth: false,
                keep_up_to_date: false,
                ref bar_size,
                ..
            } = replay.writes()[n]
            else {
                panic!("missing extended-hours history request");
            };
            assert_eq!(bar_size.as_deref(), Some("1 min"));
            let item = ReplayHistoricalBar {
                date: Some((end.timestamp() - 23 * 3600).to_string()),
                open: Some(1.25),
                high: Some(1.75),
                low: Some(1.25),
                close: Some(1.5),
                volume: Some("42".into()),
                ..Default::default()
            };
            replay
                .historical_bars(
                    id,
                    vec![item],
                    "20261215 23:00:00 UTC",
                    "20261216 22:00:00 UTC",
                )
                .await
                .unwrap();
        });
        let bars = result.unwrap();
        assert_eq!(bars.len(), 1);
        assert_eq!(bars[0].data.volume.as_str(), "42");
        assert_eq!(bars[0].data.open.as_str(), "1.25");
        market.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn signed_tick_and_zero_breadth_do_not_relax_normal_prices() {
    tokio::time::timeout(Duration::from_secs(4), async {
        let (replay, market) = gateway_replay().await;
        for (name, field, value, expected) in [
            ("TICK-NYSE", TickType::Last, -12.0, Some("-12")),
            ("TICK-NASD", TickType::Last, 0.0, Some("0")),
            ("AD-NASD", TickType::Bid, 0.0, Some("0")),
            ("VOL-NYSE", TickType::Ask, 0.0, Some("0")),
            ("NDX", TickType::Last, -12.0, None),
            ("ES-20990320", TickType::Last, 0.0, None),
        ] {
            let target = reference(&replay, &market, name).await;
            let mut line = market.radar_subscribe(&target).await.unwrap();
            replay
                .price(line.request_id(), field, value, None)
                .await
                .unwrap();
            let Some(MarketEvent::Quote { value, .. }) = line.next().await.unwrap() else {
                panic!("expected price")
            };
            assert_eq!(value.as_ref().map(|n| n.as_str()), expected);
            line.cancel().await.unwrap();
        }
        market.close().await;
    })
    .await
    .unwrap();
}

#[test]
fn release_policy_covers_numeric_and_physical_futures_without_stock_fallback() {
    for (root, venue, symbol, multiplier) in [
        ("ZT", "CBOT", "ZT", "2000"),
        ("ZF", "CBOT", "ZF", "1000"),
        ("6J", "CME", "JPY", "12500000"),
        ("6B", "CME", "GBP", "62500"),
        ("HG", "COMEX", "HG", "25000"),
        ("SI", "COMEX", "SI", "5000"),
        ("NG", "NYMEX", "NG", "10000"),
    ] {
        let name = format!("{root}-20270319");
        let got = query(&name, Some(venue)).unwrap();
        assert_eq!(got.security_type, SecurityType::Future);
        assert_eq!(got.symbol.as_str(), symbol);
        assert_eq!(got.multiplier, multiplier);
        assert!(crate::market::resident_future(&name));
        assert!(query(&format!("{root}-202703"), None).is_err());
    }
    assert!(!crate::market::resident_future("VXM-20270319"));
    for symbol in ["TICK-NYSE", "AD-NASD", "XSP"] {
        assert!(!crate::market::resident_index(symbol));
        assert!(crate::market::index_venue(symbol).is_some());
    }
}
