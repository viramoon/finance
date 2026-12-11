//! Suggested chart settings. The algorithm contract still requires explicit parameters.

use std::collections::BTreeMap;

use super::registry::{IndicatorDefault, IndicatorDefinition, IndicatorPane, ParameterRule};

pub(super) struct Settings {
    pub(super) label: String,
    pub(super) defaults: BTreeMap<&'static str, IndicatorDefault>,
    pub(super) pane: IndicatorPane,
}

pub(super) fn settings(definition: &IndicatorDefinition) -> Settings {
    let (name, _) = definition
        .id
        .trim_start_matches("indicator.")
        .split_once('@')
        .expect("registered indicator IDs contain a version");
    let defaults = definition
        .parameters
        .iter()
        .map(|parameter| {
            let value = match parameter.rule {
                ParameterRule::Period { min, max } => {
                    IndicatorDefault::Period(default_period(name, parameter.name).clamp(min, max))
                }
                ParameterRule::TextLiteral { value } => IndicatorDefault::Text(value),
            };
            (parameter.name, value)
        })
        .collect();
    Settings {
        label: label(name),
        defaults,
        pane: pane(name),
    }
}

fn default_period(indicator: &str, parameter: &str) -> u64 {
    match (indicator, parameter) {
        ("smi", "period") => 10,
        ("smi", "fast_period" | "slow_period" | "smooth_period" | "signal_period") => 3,
        ("chaikin_oscillator", "fast_period") => 3,
        ("chaikin_oscillator", "slow_period") => 10,
        ("klinger_volume_oscillator", "fast_period") => 34,
        ("klinger_volume_oscillator", "slow_period") => 55,
        ("klinger_volume_oscillator", "signal_period") => 13,
        ("tsi" | "smi_ergodic", "fast_period") => 13,
        ("tsi" | "smi_ergodic", "slow_period") => 25,
        ("tsi" | "smi_ergodic", "signal_period") => 7,
        ("force_index", "period") => 13,
        ("stoch_rsi" | "stochrsi", "fast_period") => 14,
        ("stochastic" | "kdj", "fast_period")
        | ("stochastic" | "stoch_rsi" | "stochrsi" | "kdj", "signal_period") => 3,
        (_, "smooth_period") => 3,
        (_, "fast_period") => 12,
        (_, "slow_period") => 26,
        (_, "signal_period") => 9,
        (
            "rsi_wilder" | "atr" | "atr_percent" | "atr_pct" | "mfi" | "ease_of_movement"
            | "stochastic" | "kdj" | "stoch_rsi" | "stochrsi" | "williams_r" | "adx" | "dmi_adx"
            | "vortex" | "choppiness",
            "period",
        ) => 14,
        _ => 20,
    }
}

fn pane(name: &str) -> IndicatorPane {
    match name {
        "sma"
        | "ema"
        | "bollinger"
        | "vwap"
        | "wma"
        | "rma"
        | "dema"
        | "tema"
        | "hma"
        | "kama"
        | "donchian"
        | "keltner"
        | "supertrend"
        | "chandelier_exit"
        | "parabolic_sar"
        | "ichimoku"
        | "pivot_points"
        | "linear_regression_channel" => IndicatorPane::Price,
        "volume_sma" => IndicatorPane::Volume,
        _ => IndicatorPane::Separate,
    }
}

fn label(name: &str) -> String {
    match name {
        "rsi_wilder" => "Wilder RSI".into(),
        "bollinger" => "Bollinger Bands".into(),
        "bollinger_percent_b" => "Bollinger %B".into(),
        "dmi_adx" => "DMI / ADX".into(),
        "williams_r" => "Williams %R".into(),
        "stoch_rsi" | "stochrsi" => "StochRSI".into(),
        "macd_v" => "MACD-V".into(),
        "atr_percent" | "atr_pct" => "ATR%".into(),
        "volume_zscore" => "Volume Z-Score".into(),
        _ => name
            .split('_')
            .map(|word| match word {
                "adl" | "atr" | "cci" | "cmf" | "cmo" | "dema" | "ema" | "hma" | "kama" | "kdj"
                | "kst" | "macd" | "mfi" | "nvi" | "obv" | "ppo" | "pvi" | "pvo" | "pvt"
                | "rma" | "roc" | "rvol" | "sar" | "sma" | "smi" | "tema" | "trix" | "tsi"
                | "vroc" | "vwap" | "wma" => word.to_ascii_uppercase(),
                _ => {
                    let (initial, rest) = word.split_at(1);
                    format!("{}{rest}", initial.to_ascii_uppercase())
                }
            })
            .collect::<Vec<_>>()
            .join(" "),
    }
}
