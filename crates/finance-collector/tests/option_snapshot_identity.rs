//! Exercise the actual collector serializer and the Python tape reader together.
use std::path::Path;
use std::process::Command;

use chrono::NaiveDate;
use finance_collector::radar::flow::capture::Print;

#[test]
fn collector_contract_and_payload_match_the_research_reader() {
    let print = Print {
        stream_start_ns: 1,
        trade_order: 2,
        root: "SPXW".into(),
        expiry: NaiveDate::from_ymd_opt(2026, 6, 10).unwrap(),
        strike_millis: 722125,
        right: 'P',
        ms_of_day: 36_000_000,
        sequence: 3,
        exchange: 4,
        condition: 0,
        price: "1.25".into(),
        size: 2,
        quote: None,
        received_ns: 0,
    };
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let status = Command::new("python3")
        .current_dir(root)
        .env("PYTHONPATH", "python")
        .args([
            "-B",
            "-S",
            "-c",
            r#"
from decimal import Decimal
import json, sys
from fertile_finance.data_layer.research_drive_snapshot import _parse_contract_metadata
contract, symbol, raw = sys.argv[1:]
assert _parse_contract_metadata(contract, symbol, json.loads(raw)) == (
    'SPXW', '2026-06-10', Decimal('722.125'), 'P')
"#,
        ])
        .arg(print.contract())
        .arg(print.symbol())
        .arg(serde_json::to_string(&print).unwrap())
        .status()
        .unwrap();
    assert!(status.success());
}
