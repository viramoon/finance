use super::*;

const XML: &str = r#"<ScanParameterResponse>
    <InstrumentList varName="instrumentList"><Instrument><type>STK</type></Instrument></InstrumentList>
    <LocationTree><Location><locationCode>STK.US</locationCode><instruments>STK</instruments>
        <LocationTree><Location><locationCode>STK.US.MAJOR</locationCode>
        <instruments>STK</instruments></Location></LocationTree>
    </Location></LocationTree>
    <ScanTypeList varName="scanTypeList">
        <ScanType><scanCode>TOP_PERC_GAIN</scanCode><instruments>IND.US, STK, FUT.US</instruments><access>allowed</access></ScanType>
        <ScanType><scanCode>TOP_PERC_LOSE</scanCode><instruments>STK</instruments><access>restricted</access></ScanType>
        <ScanType><scanCode>HOT_BY_VOLUME</scanCode><instruments>FUT.US,STK.HK</instruments></ScanType>
        <ScanType><scanCode>MOST_ACTIVE</scanCode><instruments>STK</instruments></ScanType>
    </ScanTypeList>
    <FilterList><scanCode>TOP_TRADE_RATE</scanCode></FilterList>
</ScanParameterResponse>"#;
#[test]
fn radar_catalog_checks_real_record_boundaries_and_market() {
    assert_eq!(
        catalog(XML).unwrap(),
        BTreeSet::from(["TOP_PERC_GAIN".to_string(), "MOST_ACTIVE".into()])
    );
    assert!(
        catalog(&XML.replace("STK.US.MAJOR", "STK.EU"))
            .unwrap()
            .is_empty()
    );
    assert!(
        catalog(&XML.replace("<type>STK", "<type>FUT"))
            .unwrap()
            .is_empty()
    );
    assert!(catalog(&XML.replace("</LocationTree>", "")).is_err());
    assert!(catalog(&format!("<!DOCTYPE x>{XML}")).is_err());
    assert!(catalog("<html/>").is_err());
    let schema = serde_json::to_value(<ScannerCode as utoipa::PartialSchema>::schema()).unwrap();
    for code in ScannerCode::DEFAULTS {
        assert!(
            schema["enum"]
                .as_array()
                .unwrap()
                .contains(&serde_json::json!(code.as_str()))
        );
        assert_eq!(serde_json::to_value(code).unwrap(), code.as_str());
    }
}
fn listing(name: &str, rank: i32) -> ScannerData {
    let mut row = ScannerData {
        rank,
        ..Default::default()
    };
    let c = &mut row.contract_details.contract;
    c.symbol = name.into();
    c.currency = "USD".into();
    c.security_type = SecurityType::Stock;
    c.contract_id = 100 + rank;
    row
}
#[test]
fn radar_scan_is_a_whole_ranked_batch_without_synthetic_prices() {
    let mut invalid = listing("NON", 2);
    invalid.contract_details.contract.currency = "CAD".into();
    let mut wrong = listing("INDEX", 3);
    wrong.contract_details.contract.security_type = SecurityType::Index;
    let mut missing = listing("NOCON", 6);
    missing.contract_details.contract.contract_id = 0;
    let rows = vec![
        listing("FIRST", 0),
        listing("VIX", 1),
        invalid,
        wrong,
        listing("CL B", 4),
        listing("VX-20270301", 5),
        missing,
        listing("INVALID/", 7),
        listing("OUT", 8),
    ];
    assert_eq!(
        listings(rows, 8).unwrap(),
        vec![
            ScannerListing {
                symbol: "FIRST".into(),
                con_id: 100,
                rank: 1
            },
            ScannerListing {
                symbol: "CL.B".into(),
                con_id: 104,
                rank: 5
            },
        ]
    );
    assert!(listings(vec![], 50).unwrap().is_empty());
    for rank in [-1, 0, 50] {
        assert!(listings(vec![listing("A", 0), listing("B", rank)], 50).is_err());
    }
}
