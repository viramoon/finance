use super::*;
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
