use super::*;
use crate::entitlements::{ProbeOptions, probe_open_market};
use crate::market::RequestParameters;
use ibapi::replay::{MarketReplay, MarketWrite, ReplayHistoricalBar};
use tokio::time::sleep;

const WAIT: Duration = Duration::from_secs(1);
const COMBINED_SIZE: &str = "9007199254740993";
const STANDALONE_SIZE: &str = "0.01234567890123456789012345";

// All identities, quantities, and callback sequence values are synthetic constants.
// Replay replaces the socket. SDK request serialization, dispatch, and subscription
// decoding and the finance subscription are the production implementations.
async fn paper_market() -> (MarketReplay, PaperMarket) {
    let (replay, client) = MarketReplay::open().unwrap();
    let notices = client.notice_stream().unwrap();
    let peer = Arc::new(PaperPeer::new(client, notices));
    let market = PaperMarket::new(peer, WAIT).await.unwrap();
    assert_eq!(replay.writes(), [MarketWrite::SelectType(Some(3))]);
    (replay, market)
}

async fn request(market: &PaperMarket, con_id: i32, kind: ContractKind) -> MarketRequest {
    let option_open_interest = matches!(kind, ContractKind::Option(_));
    let contract = ConfirmedContract {
        con_id,
        symbol: "SYNTH".into(),
        primary_exchange: Some("NASDAQ".into()),
        kind,
        liquid_hours: Vec::new(),
    };
    market
        .confirmed
        .lock()
        .await
        .insert(con_id, contract.clone());
    MarketRequest::new(
        contract,
        RequestParameters {
            option_open_interest,
        },
    )
    .unwrap()
}

async fn next_event(line: &mut PaperSubscription) -> MarketEvent {
    timeout(WAIT, line.next())
        .await
        .expect("SDK did not deliver the frame to the market line")
        .expect("market event error")
        .expect("market stream ended")
}

#[tokio::test]
async fn protobuf_market_types_route_by_request_id() {
    let (replay, market) = paper_market().await;
    let a = request(&market, 91001, ContractKind::Equity).await;
    let b = request(&market, 91002, ContractKind::Equity).await;
    let mut a = market.subscribe(&a).await.unwrap();
    let mut b = market.subscribe(&b).await.unwrap();
    assert_ne!(a.request_id(), b.request_id());

    for (request_id, code) in [
        (b.request_id(), 4),
        (a.request_id(), 1),
        (b.request_id(), 3),
        (a.request_id(), 2),
    ] {
        replay.market_data_type(request_id, code).await.unwrap();
    }

    for (line, types) in [
        (&mut a, [MarketDataType::Realtime, MarketDataType::Frozen]),
        (
            &mut b,
            [MarketDataType::DelayedFrozen, MarketDataType::Delayed],
        ),
    ] {
        for actual in types {
            assert_eq!(next_event(line).await, MarketEvent::DataType(Some(actual)));
        }
        line.cancel().await.unwrap();
    }
    market.close().await;
}

#[tokio::test]
async fn protobuf_size_text_reaches_finance_without_binary64_rounding() {
    let (replay, market) = paper_market().await;
    let option = ContractKind::Option(OptionContract {
        expiry: NaiveDate::MAX,
        strike: "30".parse().unwrap(),
        right: OptionRight::Call,
        multiplier: "100".parse().unwrap(),
        underlying_con_id: 91001,
    });
    let request = request(&market, 91002, option).await;
    let mut line = market.subscribe(&request).await.unwrap();
    let id = line.request_id();
    assert_eq!(
        replay.writes().last(),
        Some(&MarketWrite::Subscribe {
            request_id: Some(id),
            con_id: Some(91002),
            generic_ticks: Some("101".into()),
            snapshot: false,
            regulatory_snapshot: false,
        })
    );
    replay
        .price(id, TickType::Bid, 12.25, Some(COMBINED_SIZE))
        .await
        .unwrap();
    replay
        .size(id, TickType::AskSize, Some(STANDALONE_SIZE))
        .await
        .unwrap();

    for (expected_field, expected_text) in [
        (QuoteField::BidPrice, "12.25"),
        (QuoteField::BidSize, COMBINED_SIZE),
        (QuoteField::AskSize, STANDALONE_SIZE),
    ] {
        let MarketEvent::Quote { field, value, .. } = next_event(&mut line).await else {
            panic!("expected a quote event");
        };
        assert_eq!(field, expected_field);
        assert_eq!(value.unwrap().as_str(), expected_text);
    }

    for expected in [Some(COMBINED_SIZE), Some("0"), None] {
        replay
            .size(id, TickType::OptionCallOpenInterest, expected)
            .await
            .unwrap();
        let MarketEvent::OpenInterest { right, value, .. } = next_event(&mut line).await else {
            panic!("expected an option open interest event");
        };
        assert_eq!(right, OptionRight::Call);
        assert_eq!(value.as_ref().map(DecimalText::as_str), expected);
    }
    line.cancel().await.unwrap();
    market.close().await;
}

#[tokio::test]
async fn sdk_cancel_write_failure_invalidates_session_before_another_request() {
    let (replay, market) = paper_market().await;
    let a = request(&market, 91001, ContractKind::Equity).await;
    let b = request(&market, 91002, ContractKind::Equity).await;
    let mut first = market.subscribe(&a).await.unwrap();
    first.cancel().await.unwrap();
    assert_eq!(
        replay.writes().last(),
        Some(&MarketWrite::Cancel(Some(first.request_id())))
    );

    let mut failing = market.subscribe(&a).await.unwrap();
    let before_failure = replay.writes();
    replay.fail_next_write();
    assert!(
        failing.cancel().await.is_err(),
        "cancel hid the SDK write failure"
    );
    assert!(
        market.peer.client.is_connected(),
        "fixture must leave the SDK connection flag set"
    );
    assert!(matches!(
        failing.cancel().await,
        Err(MarketError::Disconnected)
    ));
    assert!(matches!(
        market.subscribe(&b).await,
        Err(MarketError::Disconnected)
    ));
    assert_eq!(replay.writes(), before_failure);
    market.close().await;
}

#[tokio::test(start_paused = true)]
async fn entitlement_probe_reports_disconnection_during_stalled_sdk_reconnect() {
    let read_timeout = Duration::from_secs(5);
    let (replay, client) = MarketReplay::open_with_dispatcher().unwrap();
    let notices = client.notice_stream().unwrap();
    let peer = Arc::new(PaperPeer::new(client, notices));
    let market = PaperMarket::new(peer, read_timeout).await.unwrap();

    let stall_reconnect = async {
        replay.wait_for_writes(2).await;
        assert!(matches!(
            replay.writes().last(),
            Some(MarketWrite::Confirm(Some(_)))
        ));
        replay.disconnect_and_stall_reconnect();
        replay.wait_for_stalled_handshake().await;
        assert!(replay.handshake_is_pending());
    };
    let (report, ()) = timeout(WAIT, async {
        tokio::join!(
            probe_open_market(&market, ProbeOptions::default(), read_timeout),
            stall_reconnect
        )
    })
    .await
    .expect("the probe did not close its disconnected SDK session");

    let report = serde_json::to_value(report).unwrap();
    assert_eq!(report["failure"], "gateway_disconnected");
    assert_eq!(report["products"][0]["verdict"], "pending");
    assert_eq!(
        report["products"][1]["probes"][0]["reason"],
        "option_not_selected"
    );
    // Keep the market and replay alive to detect background IO surviving close.
    assert!(!replay.handshake_is_pending());
    assert_eq!(replay.reconnect_attempts(), 1);
    assert_eq!(replay.writes().len(), 2);
    assert!(!market.peer.client.is_connected());
}

#[tokio::test(start_paused = true)]
async fn immediate_sdk_close_joins_dispatcher_without_reconnect() {
    let (replay, client) = MarketReplay::open_with_dispatcher().unwrap();
    replay.disconnect_and_stall_reconnect();
    timeout(WAIT, client.disconnect())
        .await
        .expect("the SDK did not stop its newly started dispatcher");
    sleep(Duration::from_millis(1)).await;
    assert!(!client.is_connected());
    assert_eq!(replay.reconnect_attempts(), 0);
    assert!(!replay.handshake_is_pending());
}

#[tokio::test(start_paused = true)]
async fn paper_market_rejects_old_requests_without_reconnecting() {
    const REPLACEMENT_ACCOUNTS: &str = "SYNTHETIC-LIVE";

    // The same script can complete auto-reconnect with a different account
    // and leave a client connected before any caller observes its socket loss.
    let (control, client) = MarketReplay::open_with_dispatcher().unwrap();
    control.disconnect_and_answer_reconnect(REPLACEMENT_ACCOUNTS);
    assert_eq!(
        timeout(WAIT, control.reconnected_accounts()).await.unwrap(),
        REPLACEMENT_ACCOUNTS
    );
    assert!(client.is_connected());
    assert_eq!(control.reconnect_attempts(), 1);
    assert_eq!(control.writes(), [MarketWrite::StartApi(Some(91))]);
    client.disconnect().await;

    let (replay, client) =
        MarketReplay::open_with_builder(crate::IbTransport::paper_client_builder()).unwrap();
    let notices = client.notice_stream().unwrap();
    let market = PaperMarket::new(Arc::new(PaperPeer::new(client, notices)), WAIT)
        .await
        .unwrap();
    let cached = request(&market, 91001, ContractKind::Equity).await;
    let mut previous_line = market.subscribe(&cached).await.unwrap();
    let original_writes = replay.writes();
    replay.disconnect_and_answer_reconnect(REPLACEMENT_ACCOUNTS);

    // Observe SDK channel teardown without polling the finance session/watch
    // or marking the old verification invalid from an active line reader.
    let sdk_line = previous_line.subscription.as_mut().unwrap();
    let _ = timeout(WAIT, sdk_line.next())
        .await
        .expect("dispatcher did not close or reset the old line");

    let query = ContractQuery::Equity {
        symbol: "SYNTH".into(),
        primary_exchange: "NASDAQ".into(),
    };
    let (confirmed, subscribed) = tokio::join!(market.confirm(&query), market.subscribe(&cached));
    assert_eq!(replay.writes(), original_writes);
    assert_eq!(replay.reconnect_attempts(), 0);
    assert_eq!(confirmed, Err(MarketError::Disconnected));
    assert!(matches!(subscribed, Err(MarketError::Disconnected)));
    market.close().await;
}

#[tokio::test(start_paused = true)]
async fn active_probe_reports_disconnection_before_session_poll() {
    let (replay, client) =
        MarketReplay::open_with_builder(crate::IbTransport::paper_client_builder()).unwrap();
    let notices = client.notice_stream().unwrap();
    let market = PaperMarket::new(Arc::new(PaperPeer::new(client, notices)), WAIT)
        .await
        .unwrap();

    let disconnect_active_line = async {
        replay.wait_for_writes(2).await;
        let request_id = match replay.writes().last() {
            Some(MarketWrite::Confirm(Some(request_id))) => *request_id,
            _ => panic!("the probe did not start equity confirmation"),
        };
        replay
            .equity_contract(request_id, 91001, "QQQ", "NASDAQ")
            .await
            .unwrap();
        replay.wait_for_writes(3).await;
        assert!(matches!(
            replay.writes().last(),
            Some(MarketWrite::Subscribe {
                con_id: Some(91001),
                ..
            })
        ));
        replay.disconnect_and_stall_reconnect();
    };
    let started = tokio::time::Instant::now();
    let (report, ()) = timeout(WAIT, async {
        tokio::join!(
            probe_open_market(&market, ProbeOptions::default(), WAIT),
            disconnect_active_line
        )
    })
    .await
    .expect("the probe did not report loss of the active line");

    assert!(started.elapsed() < Duration::from_millis(100));
    let report = serde_json::to_value(report).unwrap();
    assert_eq!(report["failure"], "gateway_disconnected");
    assert_eq!(
        report["products"][0]["probes"][0]["contract_confirmed"],
        true
    );
    assert_eq!(
        report["products"][0]["probes"][0]["reason"],
        "gateway_disconnected"
    );
    assert_eq!(
        report["products"][0]["probes"][1]["reason"],
        "sweep_stopped"
    );
    assert_eq!(replay.reconnect_attempts(), 0);
}

#[path = "lifecycle_tests.rs"]
mod lifecycle;

#[tokio::test(start_paused = true)]
async fn global_protobuf_pacing_notices_are_latched_without_disconnecting() {
    let (replay, market) = paper_market().await;
    let mut pacing = market.pacing_notices();
    assert_eq!(*pacing.borrow(), None);
    let disconnected = market.disconnected();
    tokio::pin!(disconnected);

    for code in [100, 101, 420] {
        tokio::time::advance(Duration::from_millis(1)).await;
        let sent_at = Instant::now();
        replay.notice(-1, code).await.unwrap();
        tokio::select! {
            error = &mut disconnected => panic!("global notice {code} disconnected: {error}"),
            result = timeout(WAIT, pacing.changed()) => result.unwrap().unwrap(),
        }
        let received_at = *pacing.borrow_and_update();
        assert!(
            received_at.is_some_and(|at| at >= sent_at),
            "global notice {code}"
        );
        assert_eq!(*market.pacing_notices().borrow(), received_at);
    }

    replay.notice(-1, 1100).await.unwrap();
    assert_eq!(
        timeout(WAIT, disconnected).await.unwrap(),
        MarketError::Disconnected
    );
    market.close().await;
}

async fn radar_market() -> (MarketReplay, PaperMarket) {
    let (replay, client) =
        MarketReplay::open_with_builder(crate::IbTransport::paper_client_builder()).unwrap();
    let notices = client.notice_stream().unwrap();
    let market = PaperMarket::new(Arc::new(PaperPeer::new(client, notices)), WAIT)
        .await
        .unwrap();
    (replay, market)
}

#[tokio::test]
async fn confirmed_identity_required_for_stream_and_closed_history() {
    let (replay, peer) = radar_market().await;
    let (_, other) = radar_market().await;
    tokio::time::timeout(WAIT, async {
        let (target, ()) = tokio::join!(peer.radar_contract("SYNTH", None), async {
            replay.wait_for_writes(2).await;
            let MarketWrite::Confirm(Some(id)) = replay.writes()[1] else {
                panic!("missing confirmation")
            };
            replay
                .equity_contract(id, 91020, "SYNTH", "NASDAQ")
                .await
                .unwrap();
        });
        let target = target.unwrap();
        assert!(matches!(
            other.radar_subscribe(&target).await,
            Err(MarketError::UnconfirmedContract)
        ));
        let mut line = peer.radar_subscribe(&target).await.unwrap();
        let id = line.request_id();
        assert!(matches!(
            replay.writes()[2],
            MarketWrite::Subscribe {
                con_id: Some(91020),
                snapshot: false,
                ..
            }
        ));
        line.cancel().await.unwrap();
        assert_eq!(replay.writes()[3], MarketWrite::Cancel(Some(id)));
        let cutoff = "2026-12-16T14:31:40Z".parse::<DateTime<Utc>>().unwrap();
        let (bars, ()) = tokio::join!(peer.radar_minutes(&target, cutoff), async {
            replay.wait_for_writes(5).await;
            let MarketWrite::Historical {
                request_id: Some(id),
                use_rth: true,
                keep_up_to_date: false,
                ref bar_size,
                ..
            } = replay.writes()[4]
            else {
                panic!("expected finite RTH request")
            };
            assert_eq!(bar_size.as_deref(), Some("1 min"));
            let rows = [100, 40]
                .into_iter()
                .map(|delta| ReplayHistoricalBar {
                    date: Some((cutoff.timestamp() - delta).to_string()),
                    open: Some(2.125),
                    high: Some(2.5),
                    low: Some(2.0),
                    close: Some(2.25),
                    volume: Some("100".into()),
                    ..Default::default()
                })
                .collect();
            replay
                .historical_bars(id, rows, "20261216 14:30:00 UTC", "20261216 14:31:40 UTC")
                .await
                .unwrap();
        });
        let bars = bars.unwrap();
        assert_eq!(bars.len(), 1);
        assert_eq!(bars[0].data.close.as_str(), "2.25");
    })
    .await
    .unwrap();
    peer.close().await;
    other.close().await;
}

#[tokio::test]
async fn radar_capacity_notice_is_scoped_to_one_request() {
    let (replay, market) = paper_market().await;
    let a = request(&market, 91001, ContractKind::Equity).await;
    let b = request(&market, 91002, ContractKind::Equity).await;
    let mut first = market.subscribe(&a).await.unwrap();
    let mut second = market.subscribe(&b).await.unwrap();
    replay.notice(second.request_id(), 101).await.unwrap();
    assert_eq!(
        next_event(&mut second).await,
        MarketEvent::Notice(MarketNotice::Pacing)
    );
    assert!(second.capacity_exhausted());
    second.cancel().await.unwrap();
    replay
        .market_data_type(first.request_id(), 1)
        .await
        .unwrap();
    assert_eq!(
        next_event(&mut first).await,
        MarketEvent::DataType(Some(MarketDataType::Realtime))
    );
    assert!(!first.capacity_exhausted());
    first.cancel().await.unwrap();
    market.close().await;
}

#[tokio::test]
async fn radar_scanner_on_a_protected_session_routes_whole_batches_and_separate_cancels() {
    let (replay, market) = radar_market().await;
    replay.check_trading_header_guard().await.unwrap();
    let catalog = r#"<ScanParameterResponse><InstrumentList>
        <Instrument><type>STK</type></Instrument></InstrumentList>
        <LocationTree><Location><locationCode>STK.US.MAJOR</locationCode><instruments>STK</instruments></Location></LocationTree>
        <ScanTypeList><ScanType><scanCode>TOP_PERC_GAIN</scanCode><instruments>STK</instruments></ScanType>
        <ScanType><scanCode>TOP_VOLUME_RATE</scanCode><instruments>STK</instruments></ScanType></ScanTypeList></ScanParameterResponse>"#;
    let answer = async {
        timeout(WAIT, replay.wait_for_writes(2)).await.unwrap();
        assert_eq!(replay.writes()[1], MarketWrite::ScannerParameters);
        replay.scanner_parameters(catalog).await.unwrap();
    };
    let wanted = ScannerCode::DEFAULTS;
    let (supported, ()) = tokio::join!(market.scanner_codes(&wanted), answer);
    let codes = supported.unwrap();
    assert_eq!(codes.len(), 2);
    assert!(codes.contains(&ScannerCode::DayGain) && codes.contains(&ScannerCode::VolumeRate));
    let mut a = market
        .radar_scanner(ScannerCode::DayGain, 20)
        .await
        .unwrap();
    let mut b = market
        .radar_scanner(ScannerCode::VolumeRate, 50)
        .await
        .unwrap();
    let request = |index: usize, board: &str, n: i32| {
        let writes = replay.writes();
        let MarketWrite::Scanner {
            request_id: Some(id),
            instrument,
            location,
            code,
            rows,
            filtered,
        } = &writes[index]
        else {
            panic!("missing scanner write")
        };
        assert_eq!(instrument.as_deref(), Some("STK"));
        assert_eq!(location.as_deref(), Some("STK.US.MAJOR"));
        assert_eq!(code.as_deref(), Some(board));
        assert_eq!(*rows, Some(n));
        assert!(!filtered);
        *id
    };
    let first = request(2, "TOP_PERC_GAIN", 20);
    let second = request(3, "TOP_VOLUME_RATE", 50);
    assert_ne!(first, second);
    replay.notice(first, 2104).await.unwrap();
    replay
        .scanner_batch(second, &[(49, 52, "SYNTH")])
        .await
        .unwrap();
    replay
        .scanner_batch(first, &[(0, 51, "CL A")])
        .await
        .unwrap();
    assert_eq!(
        timeout(WAIT, a.batch()).await.unwrap().unwrap()[0],
        ScannerListing {
            symbol: "CL.A".into(),
            con_id: 51,
            rank: 1
        }
    );
    assert_eq!(timeout(WAIT, b.batch()).await.unwrap().unwrap()[0].rank, 50);
    replay.notice(second, 354).await.unwrap();
    assert!(matches!(
        timeout(WAIT, b.batch()).await.unwrap(),
        Err(MarketError::NotEntitled)
    ));
    b.cancel().await.unwrap();
    replay.scanner_batch(first, &[]).await.unwrap();
    assert!(timeout(WAIT, a.batch()).await.unwrap().unwrap().is_empty());
    a.cancel().await.unwrap();
    assert_eq!(
        &replay.writes()[4..],
        &[
            MarketWrite::CancelScanner(Some(second)),
            MarketWrite::CancelScanner(Some(first))
        ]
    );
    replay.check_trading_header_guard().await.unwrap();
    market.close_read_only().await.unwrap();
}

#[tokio::test]
async fn radar_failed_scanner_cancel_invalidates_peer() {
    let (replay, market) = radar_market().await;
    let line = market.radar_scanner(ScannerCode::IvGain, 10).await.unwrap();
    replay.fail_next_write();
    assert!(line.cancel().await.is_err());
    assert!(matches!(
        market.radar_scanner(ScannerCode::DayLoss, 10).await,
        Err(MarketError::Disconnected)
    ));
    market.close().await;
}

#[tokio::test(start_paused = true)]
async fn radar_timeout_cancels_wire_id_and_rejects_missing_decimal_volume() {
    let (replay, peer) = radar_market().await;
    let (target, ()) = tokio::join!(peer.radar_contract("SYNTH", None), async {
        replay.wait_for_writes(2).await;
        let MarketWrite::Confirm(Some(id)) = replay.writes()[1] else {
            panic!("missing confirmation")
        };
        replay
            .equity_contract(id, 91020, "SYNTH", "NASDAQ")
            .await
            .unwrap();
    });
    let target = target.unwrap();
    let end = "2026-12-16T14:31:40Z".parse::<DateTime<Utc>>().unwrap();
    let (result, id) = tokio::join!(peer.radar_minutes(&target, end), async {
        replay.wait_for_writes(3).await;
        let MarketWrite::Historical {
            request_id: Some(id),
            ..
        } = replay.writes()[2]
        else {
            panic!("missing historical request")
        };
        tokio::time::advance(Duration::from_secs(36)).await;
        id
    });
    assert!(matches!(result, Err(MarketError::Timeout)));
    assert_eq!(
        replay.writes()[3],
        MarketWrite::CancelHistoricalData(Some(id))
    );
    for quantity in [
        None,
        Some("invalid"),
        Some("0"),
        Some("1000000000.00000001"),
    ] {
        let n = replay.writes().len();
        let (result, ()) = tokio::join!(peer.radar_minutes(&target, end), async {
            replay.wait_for_writes(n + 1).await;
            let MarketWrite::Historical {
                request_id: Some(next),
                ..
            } = replay.writes()[n]
            else {
                panic!("missing historical request")
            };
            assert_ne!(id, next);
            // OHLC are the protocol's own double fields. Volume is text.
            let item = ReplayHistoricalBar {
                date: Some((end.timestamp() - 100).to_string()),
                open: Some(2.125),
                high: Some(2.5),
                low: Some(2.0),
                close: Some(2.25),
                volume: quantity.map(str::to_owned),
                ..Default::default()
            };
            replay
                .historical_bars(
                    next,
                    vec![item],
                    "20261216 14:30:00 UTC",
                    "20261216 14:31:40 UTC",
                )
                .await
                .unwrap();
        });
        match quantity {
            None | Some("invalid") => {
                assert!(matches!(result, Err(MarketError::IncompleteResponse)))
            }
            Some(text) => assert_eq!(result.unwrap()[0].data.volume.as_str(), text),
        }
    }
    peer.close().await;
}
