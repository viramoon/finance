use chrono::{DateTime, Utc};
use finance_api::indicators::{Bar, IndicatorEngine, IndicatorSpec, ValueStatus, batch};
use rust_decimal::Decimal;
use serde_json::json;

fn bar(seconds: i64, high: i64, low: i64, close: i64) -> Bar {
    let open_ts = DateTime::<Utc>::from_timestamp(seconds, 0).unwrap();
    Bar {
        open_ts,
        end_ts: DateTime::from_timestamp(seconds + 60, 0).unwrap(),
        trading_day: open_ts.date_naive(),
        open: close.into(),
        high: high.into(),
        low: low.into(),
        close: close.into(),
        volume: Decimal::ONE,
    }
}

fn spec(name: &str, params: &serde_json::Value) -> IndicatorSpec {
    IndicatorSpec::new(&format!("indicator.{name}@1.0.0"), params).unwrap()
}

#[test]
fn directional_strength_and_vortex_use_the_previous_bar() {
    let params = json!({"period": 2});
    let mut engine = IndicatorEngine::new(&[spec("dmi_adx", &params), spec("vortex", &params)]);
    for close in 10..12 {
        let outputs = engine
            .push_closed(&bar(close * 60, close + 1, close - 1, close))
            .unwrap();
        assert_eq!(outputs[0].status, ValueStatus::Warmup);
        assert_eq!(outputs[1].status, ValueStatus::Warmup);
    }
    let outputs = engine.push_closed(&bar(720, 13, 11, 12)).unwrap();
    assert_eq!(outputs[0].status, ValueStatus::Warmup);
    assert_eq!(outputs[1].values["plus"], Decimal::new(15, 1));
    assert_eq!(outputs[1].values["minus"], Decimal::new(5, 1));

    let outputs = engine.push_closed(&bar(780, 14, 12, 13)).unwrap();
    assert_eq!(outputs[0].values["plus_di"], Decimal::from(50));
    assert_eq!(outputs[0].values["minus_di"], Decimal::ZERO);
    assert_eq!(outputs[0].values["adx"], Decimal::from(100));
}

#[test]
fn regression_channel_uses_population_residual_width() {
    let specs = [spec("linear_regression_channel", &json!({"period": 4}))];
    let bars = [
        bar(60, 11, 11, 11),
        bar(120, 11, 11, 11),
        bar(180, 13, 13, 13),
        bar(240, 17, 17, 17),
    ];
    let mut engine = IndicatorEngine::new(&specs);
    for bar in &bars[..3] {
        assert_eq!(
            engine.push_closed(bar).unwrap()[0].status,
            ValueStatus::Warmup
        );
    }
    let predicted = engine.preview(&bars[3]).unwrap();
    assert!(predicted[0].provisional);
    let outputs = engine.push_closed(&bars[3]).unwrap();
    assert_eq!(outputs[0].values, predicted[0].values);
    assert_eq!(outputs[0].values["middle"], Decimal::from(16));
    assert_eq!(outputs[0].values["upper"], Decimal::from(18));
    assert_eq!(outputs[0].values["lower"], Decimal::from(14));
}

#[test]
fn pivots_use_the_previous_trading_days_complete_aggregate() {
    let mut engine = IndicatorEngine::new(&[spec("pivot_points", &json!({}))]);
    assert_eq!(
        engine.push_closed(&bar(60, 14, 8, 12)).unwrap()[0].status,
        ValueStatus::Warmup
    );
    assert_eq!(
        engine.push_closed(&bar(120, 16, 10, 12)).unwrap()[0].status,
        ValueStatus::Warmup
    );
    let outputs = engine.push_closed(&bar(86_400, 30, 20, 24)).unwrap();
    let values = &outputs[0].values;
    assert_eq!(values["pivot"], Decimal::from(12));
    assert_eq!(values["r1"], Decimal::from(16));
    assert_eq!(values["s1"], Decimal::from(8));
    assert_eq!(values["r3"], Decimal::from(24));
    assert_eq!(values["s3"], Decimal::ZERO);
    assert_eq!(
        &engine.push_closed(&bar(86_460, 32, 12, 24)).unwrap()[0].values,
        values
    );
}

#[test]
fn choppiness_distinguishes_flat_from_repeating_ranges() {
    let specs = [spec("choppiness", &json!({"period": 2}))];
    let results = batch(&specs, &[bar(60, 15, 5, 10), bar(120, 15, 5, 10)]).unwrap();
    assert_eq!(results[1][0].values["value"], Decimal::from(100));
    let results = batch(&specs, &[bar(60, 10, 10, 10), bar(120, 10, 10, 10)]).unwrap();
    assert_eq!(results[1][0].status, ValueStatus::Undefined);
}
