use chrono::{Duration, NaiveDate};
use finance_api::indicators::{
    Bar, IndicatorEngine, IndicatorError, IndicatorSpec, IndicatorValue, ValueStatus, batch,
};
use rust_decimal::Decimal;
use serde_json::{Value, json};

fn bar(day: u32, minute: i64, high: i64, low: i64, close: i64, volume: i64) -> Bar {
    let trading_day = NaiveDate::from_ymd_opt(2026, 1, day).unwrap();
    let open_ts = trading_day.and_hms_opt(12, 0, 0).unwrap().and_utc() + Duration::minutes(minute);
    Bar {
        open_ts,
        end_ts: open_ts + Duration::minutes(1),
        trading_day,
        open: Decimal::from(close),
        high: Decimal::from(high),
        low: Decimal::from(low),
        close: Decimal::from(close),
        volume: Decimal::from(volume),
    }
}

fn spec(name: &str, parameters: Value) -> IndicatorSpec {
    IndicatorSpec::new(&format!("indicator.{name}@1.0.0"), &parameters).unwrap()
}

fn value(row: &IndicatorValue, name: &str, expected: &str) {
    assert_eq!(row.status, ValueStatus::Ready);
    assert_eq!(row.values[name], Decimal::from_str_exact(expected).unwrap());
}

#[test]
fn volume_and_price_proxies_match_independent_examples() {
    let specs = [
        spec("obv", json!({})),
        spec("adl", json!({})),
        spec("cmf", json!({"period": 2})),
        spec("mfi", json!({"period": 2})),
        spec("pvt", json!({})),
        spec("force_index", json!({"period": 1})),
        spec("ease_of_movement", json!({"period": 1})),
        spec("nvi", json!({})),
        spec("pvi", json!({})),
        spec("estimated_turnover", json!({})),
        spec("amihud", json!({"period": 1})),
        spec(
            "pvo",
            json!({"fast_period": 1, "slow_period": 2, "signal_period": 1}),
        ),
        spec(
            "chaikin_oscillator",
            json!({"fast_period": 1, "slow_period": 2}),
        ),
        spec(
            "klinger_volume_oscillator",
            json!({"fast_period": 1, "slow_period": 2, "signal_period": 1}),
        ),
        spec("up_down_volume", json!({"period": 2})),
        spec("volume_ratio", json!({"period": 2})),
    ];
    let bars = [
        bar(2, 0, 100, 100, 100, 100),
        bar(2, 1, 111, 101, 102, 1000),
        bar(2, 2, 103, 99, 101, 500),
        bar(2, 3, 101, 101, 101, 100),
    ];
    let rows = batch(&specs, &bars).unwrap();
    for (column, spec) in specs.iter().enumerate() {
        assert_eq!(
            rows.iter()
                .position(|row| row[column].status != ValueStatus::Warmup),
            Some(spec.prior_bars() as usize),
            "{}",
            spec.definition().id
        );
    }
    value(&rows[1][0], "value", "1000");
    value(&rows[1][1], "value", "-800");
    value(&rows[2][2], "value", "-0.533333333333");
    value(&rows[2][3], "value", "67.454350161117");
    value(&rows[2][4], "value", "15.098039215686");
    value(&rows[1][5], "value", "2000");
    value(&rows[1][6], "value", "0.06");
    value(&rows[2][6], "value", "-0.04");
    value(&rows[2][7], "value", "990.196078431373");
    value(&rows[2][8], "value", "1020");
    value(&rows[1][9], "value", "104666.666666666667");
    value(&rows[1][10], "value", "0.000000191083");
    value(&rows[1][11], "oscillator", "81.818181818182");
    value(&rows[1][11], "histogram", "0");
    value(&rows[1][12], "value", "-400");
    value(&rows[2][13], "oscillator", "-35714.285714285714");
    value(&rows[3][14], "up", "0");
    value(&rows[3][14], "down", "500");
    value(&rows[3][14], "flat", "100");
    value(&rows[3][15], "value", "9.090909090909");
}

#[test]
fn volume_baseline_excludes_the_evaluated_bar_and_defines_flat_baselines() {
    let specs = ["rvol", "volume_zscore", "volume_percentile", "vroc"]
        .map(|name| spec(name, json!({"period": 2})));
    let bars = [
        bar(2, 0, 1, 1, 1, 2),
        bar(2, 1, 1, 1, 1, 4),
        bar(2, 2, 1, 1, 1, 4),
        bar(2, 3, 1, 1, 1, 8),
    ];
    let rows = batch(&specs, &bars).unwrap();
    value(&rows[2][0], "value", "1.333333333333");
    value(&rows[2][1], "value", "1");
    value(&rows[2][2], "value", "0.75");
    value(&rows[2][3], "value", "100");
    assert_eq!(rows[3][1].status, ValueStatus::Undefined);
    let zero = [
        bar(2, 0, 1, 1, 1, 0),
        bar(2, 1, 1, 1, 1, 0),
        bar(2, 2, 1, 1, 1, 0),
    ];
    let zero_rows = batch(&specs, &zero).unwrap();
    assert_eq!(zero_rows[2][0].status, ValueStatus::Undefined);
    value(&zero_rows[2][2], "value", "0.5");
    assert_eq!(zero_rows[2][3].status, ValueStatus::Undefined);
}

#[test]
fn session_metrics_use_comparable_prefixes_and_confirmed_previous_days() {
    let specs = [
        "rvol_at_time",
        "rvol_cumulative_at_time",
        "average_daily_volume",
        "estimated_average_daily_turnover",
    ]
    .map(|name| spec(name, json!({"period": 1})));
    let bars = [
        bar(2, 0, 100, 100, 100, 100),
        bar(2, 1, 100, 100, 100, 150),
        bar(3, 0, 100, 100, 100, 200),
        bar(3, 1, 100, 100, 100, 200),
        bar(4, 0, 100, 100, 100, 400),
        bar(4, 1, 100, 100, 100, 0),
        bar(5, 0, 100, 100, 100, 100),
        bar(5, 2, 100, 100, 100, 80),
        bar(6, 0, 100, 100, 100, 50),
        bar(6, 1, 100, 100, 100, 25),
    ];
    let rows = batch(&specs, &bars).unwrap();
    value(&rows[2][0], "value", "2");
    assert_eq!(rows[2][1].status, ValueStatus::Warmup);
    value(&rows[4][1], "value", "2");
    value(&rows[5][1], "value", "1");
    value(&rows[4][2], "value", "400");
    value(&rows[4][3], "value", "40000");
    assert_eq!(rows[7][1].status, ValueStatus::Undefined);
    value(&rows[8][1], "value", "0.5");
    assert_eq!(rows[8][2].status, ValueStatus::Undefined);
    assert_eq!(rows[9][0].status, ValueStatus::Undefined);

    let mut replay = IndicatorEngine::new(&specs);
    for item in &bars[..8] {
        replay.advance_closed(item).unwrap();
    }
    let preview = replay.preview(&bars[8]).unwrap();
    let committed = replay.push_closed(&bars[8]).unwrap();
    for (preview, committed) in preview.iter().zip(&committed) {
        assert!(preview.provisional);
        assert_eq!(preview.values, committed.values);
        assert_eq!(preview.status, committed.status);
    }
    assert_eq!(committed, rows[8]);
    assert_eq!(replay.push_closed(&bars[9]).unwrap(), rows[9]);
}

#[test]
fn session_archive_matches_utc_slots_across_midnight_and_page_boundaries() {
    let specs =
        ["rvol_at_time", "rvol_cumulative_at_time"].map(|name| spec(name, json!({"period": 1})));
    let bars: Vec<_> = (2..=5)
        .flat_map(|day| {
            // The first three sessions start 30 minutes before UTC midnight.
            // The fourth starts one hour later relative to the trading-day label.
            let offset = if day == 5 { -690 } else { -750 };
            (0..70).map(move |slot| bar(day, offset + slot, 1, 1, 1, i64::from(day)))
        })
        .collect();
    let rows = batch(&specs, &bars).unwrap();
    value(&rows[209][0], "value", "1.333333333333");
    value(&rows[209][1], "value", "1.333333333333");
    value(&rows[210][0], "value", "1.25");
    assert_eq!(rows[210][1].status, ValueStatus::Undefined);
    assert_eq!(rows[220][0].status, ValueStatus::Undefined);
}

#[test]
fn rejected_overflow_leaves_all_volume_states_at_the_last_commit() {
    let specs = [spec("rvol", json!({"period": 1})), spec("obv", json!({}))];
    let mut engine = IndicatorEngine::new(&specs);
    engine.push_closed(&bar(2, 0, 1, 1, 1, 1)).unwrap();
    let mut largest = bar(2, 1, 2, 2, 2, 1);
    largest.volume = Decimal::MAX;
    assert_eq!(
        engine.push_closed(&largest).unwrap()[1].values["value"],
        Decimal::MAX
    );
    assert_eq!(
        engine.push_closed(&bar(2, 2, 3, 3, 3, 1)),
        Err(IndicatorError::NumericOverflow)
    );
    let retried = engine.push_closed(&bar(2, 2, 1, 1, 1, 1)).unwrap();
    value(&retried[0], "value", "0");
    assert_eq!(retried[1].values["value"], Decimal::MAX - Decimal::ONE);
}

#[test]
fn pvo_has_one_warmup_even_when_zero_volume_delays_the_signal() {
    let specs = [spec(
        "pvo",
        json!({"fast_period":1,"slow_period":2,"signal_period":3}),
    )];
    for volumes in [[0, 0, 0, 0, 1, 2, 3, 4], [5; 8]] {
        let bars: Vec<_> = volumes
            .iter()
            .enumerate()
            .map(|(n, &v)| bar(2, n as i64, 100, 100, 100, v))
            .collect();
        let rows = batch(&specs, &bars).unwrap();
        let mut engine = IndicatorEngine::new(&specs);
        for (i, b) in bars.iter().enumerate() {
            let expected = if i < 3 {
                ValueStatus::Warmup
            } else if volumes[0] == 0 && i < 6 {
                ValueStatus::Undefined
            } else {
                ValueStatus::Ready
            };
            let preview = engine.preview(b).unwrap();
            let closed = engine.push_closed(b).unwrap();
            assert_eq!(closed, rows[i]);
            assert_eq!(preview[0].status, expected);
            assert_eq!(closed[0].status, expected);
            assert_eq!(preview[0].values, closed[0].values);
        }
    }
}
