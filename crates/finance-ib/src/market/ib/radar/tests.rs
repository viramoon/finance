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
