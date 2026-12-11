use chrono::{DateTime, Duration, NaiveDate};
use finance_api::indicators::{Bar, IndicatorEngine, IndicatorSpec, ValueStatus, batch};
use rust_decimal::Decimal;
use serde_json::{Value, json};

fn number(value: &str) -> Decimal {
    Decimal::from_str_exact(value).unwrap()
}

fn bar(index: usize, ohlc: [&str; 4]) -> Bar {
    let [open, high, low, close] = ohlc.map(number);
    let open_ts = DateTime::from_timestamp(1_767_312_000 + index as i64 * 60, 0).unwrap();
    Bar {
        open_ts,
        end_ts: open_ts + Duration::minutes(1),
        trading_day: NaiveDate::from_ymd_opt(2026, 1, 2).unwrap(),
        open,
        high,
        low,
        close,
        volume: Decimal::ONE,
    }
}

fn prices(values: &[i64]) -> Vec<Bar> {
    values
        .iter()
        .enumerate()
        .map(|(index, close)| {
            let high = (close + 1).to_string();
            let low = (close - 1).to_string();
            let close = close.to_string();
            bar(index, [&close, &high, &low, &close])
        })
        .collect()
}

fn spec(name: &str, params: Value) -> IndicatorSpec {
    IndicatorSpec::new(&format!("indicator.{name}@1.0.0"), &params).unwrap()
}

#[test]
fn blau_smi_uses_independent_double_ema_and_matches_preview_and_replay() {
    let bars = prices(&[1, 2, 4, 3, 5, 8, 6, 7, 9]);
    let specs = [spec(
        "smi",
        json!({"period": 2, "fast_period": 2, "signal_period": 2}),
    )];
    let batch = batch(&specs, &bars).unwrap();
    assert!(
        batch[..4]
            .iter()
            .all(|row| row[0].status == ValueStatus::Warmup)
    );
    assert_eq!(batch[4][0].values["smi"], number("29.896907216495"));
    assert_eq!(batch[4][0].values["signal"], number("24.948453608247"));

    for restart_index in 0..bars.len() {
        let mut engine = IndicatorEngine::new(&specs);
        for bar in &bars[..restart_index] {
            engine.advance_closed(bar).unwrap();
        }
        for (bar, expected) in bars[restart_index..].iter().zip(&batch[restart_index..]) {
            let preview = engine.preview(bar).unwrap();
            assert!(preview[0].provisional);
            assert_eq!(preview[0].values, expected[0].values);
            assert_eq!(preview[0].status, expected[0].status);
            assert_eq!(engine.push_closed(bar).unwrap(), *expected);
        }
    }
}

#[test]
fn flat_smi_and_stochastic_report_undefined_after_warmup() {
    let specs = [
        spec(
            "smi",
            json!({"period": 2, "fast_period": 1, "signal_period": 1}),
        ),
        spec(
            "stochastic",
            json!({"period": 2, "fast_period": 1, "signal_period": 1}),
        ),
        spec("williams_r", json!({"period": 2})),
        spec(
            "stoch_rsi",
            json!({"period": 2, "fast_period": 2, "smooth_period": 1, "signal_period": 1}),
        ),
    ];
    let bars = (0..5)
        .map(|index| bar(index, ["10"; 4]))
        .collect::<Vec<_>>();
    let rows = batch(&specs, &bars).unwrap();
    assert!(
        rows[0]
            .iter()
            .all(|value| value.status == ValueStatus::Warmup)
    );
    assert!(
        rows[4]
            .iter()
            .all(|value| value.status == ValueStatus::Undefined)
    );
}

#[test]
fn price_averages_and_normalizations_have_expected_values() {
    let bars = prices(&[1, 2, 4, 3, 5, 8]);
    let specs = [
        spec("wma", json!({"period": 2})),
        spec("hma", json!({"period": 2})),
        spec("kama", json!({"period": 2})),
        spec("cci", json!({"period": 3})),
        spec("roc", json!({"period": 2})),
        spec("cmo", json!({"period": 2})),
    ];
    let rows = batch(&specs, &bars).unwrap();
    let expected = [
        "3.333333333333",
        "4.666666666667",
        "2.888888888889",
        "100",
        "300",
        "100",
    ];
    for (value, expected) in rows[2].iter().zip(expected) {
        assert_eq!(value.values["value"], number(expected));
    }
    let specs = [
        spec("bollinger_percent_b", json!({"period": 2})),
        spec("bollinger_bandwidth", json!({"period": 2})),
    ];
    let rows = batch(&specs, &prices(&[1, 3])).unwrap();
    assert_eq!(rows[1][0].values["value"], number("0.75"));
    assert_eq!(rows[1][1].values["value"], number("2"));
}

#[test]
fn ohlc_estimators_match_reference_and_share_replay_state() {
    let specs = [
        spec("parkinson_volatility", json!({"period": 1})),
        spec("garman_klass_volatility", json!({"period": 1})),
        spec("rogers_satchell_volatility", json!({"period": 1})),
    ];
    let bars = [bar(0, ["1.5", "2", "1", "1.5"])];
    let rows = batch(&specs, &bars).unwrap();
    for (value, expected) in
        rows[0]
            .iter()
            .zip(["0.416277305579", "0.490129071734", "0.497154833732"])
    {
        assert_eq!(value.values["value"], number(expected));
    }

    let spec = spec("yang_zhang_volatility", json!({"period": 2}));
    let bars = [
        bar(0, ["10", "12", "9", "11"]),
        bar(1, ["12", "15", "11", "14"]),
        bar(2, ["13", "16", "12", "15"]),
        bar(3, ["16", "18", "13", "14"]),
    ];
    let rows = batch(std::slice::from_ref(&spec), &bars).unwrap();
    assert_eq!(rows[1][0].status, ValueStatus::Warmup);
    assert_eq!(rows[2][0].values["value"], number("0.210131936226"));
    assert_eq!(rows[3][0].values["value"], number("0.218511418648"));

    let mut engine = IndicatorEngine::new(&[spec]);
    for bar in &bars[..3] {
        engine.advance_closed(bar).unwrap();
    }
    let nonpositive = bar(3, ["0", "18", "0", "14"]);
    assert_eq!(
        engine.preview(&nonpositive).unwrap()[0].status,
        ValueStatus::Undefined
    );
    assert_eq!(engine.push_closed(&bars[3]).unwrap(), rows[3]);
}
