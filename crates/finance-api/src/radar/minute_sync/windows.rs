//! A reference future is partitioned by expiry and the trade date of its close.
//! The minute map uses OPEN + elapsed minutes, never a wrapped time-of-day.
use super::{Clock, Config, OPEN, cutoff, session};
use anyhow::{Context, Result, ensure};
use chrono::{DateTime, Duration, Months, NaiveDate, Timelike, Utc};
use finance_ib::market::{future_spec, option_market_time};

pub(super) fn too_old(symbol: &str, today: NaiveDate) -> bool {
    future_spec(symbol)
        .and_then(|(_, expiry)| expiry.checked_add_months(Months::new(24)))
        .is_some_and(|boundary| today > boundary)
}

pub(super) fn first_due(end: Clock) -> i64 {
    (end.utc - Duration::minutes(i64::from(end.close - OPEN - 1))).timestamp_millis()
}

pub(super) fn day_limit(now: Clock) -> NaiveDate {
    if now.minute() >= 18 * 60 {
        now.day.succ_opt().unwrap_or(now.day)
    } else {
        now.day
    }
}

pub(super) fn close(day: NaiveDate, symbol: &str, cfg: &Config) -> u16 {
    if future_spec(symbol).is_some() {
        session::futures_close(day)
    } else {
        session::close(day, cfg)
    }
}

pub(super) fn end(day: NaiveDate, symbol: &str, cfg: &Config) -> Result<Clock> {
    if future_spec(symbol).is_none() {
        return cutoff(day, cfg);
    }
    let close = session::futures_close(day);
    ensure!(close > OPEN, "closed futures date");
    let local = day
        .pred_opt()
        .context("invalid trade date")?
        .and_hms_opt(18, 0, 3)
        .context("invalid reference open")?
        + Duration::minutes(i64::from(close - OPEN));
    // Noon and afternoon New York times are unambiguous, including the
    // trading day following a Sunday DST transition.
    let utc = local.and_utc() + (local - option_market_time(local.and_utc())?);
    ensure!(option_market_time(utc)? == local, "invalid futures clock");
    Ok(Clock {
        day,
        close,
        ms: u32::from(close) * 60_000 + 3_000,
        utc,
    })
}

pub(super) fn at(now: Clock, end: Clock) -> Result<Clock> {
    if now.utc >= end.utc {
        return Ok(end);
    }
    if end.close <= 960 {
        return Ok(now);
    }
    let elapsed = i64::from(end.ms) - (end.utc - now.utc).num_milliseconds();
    Ok(Clock {
        day: end.day,
        close: end.close,
        ms: elapsed.try_into().context("before futures open")?,
        utc: now.utc,
    })
}

pub(in crate::radar) fn minute_at(symbol: &str, clock: Clock, close: DateTime<Utc>) -> Option<u16> {
    let local = option_market_time(close).ok()?;
    if local.second() != 0 || local.nanosecond() != 0 {
        return None;
    }
    let origin = if future_spec(symbol).is_some() {
        clock.day.pred_opt()?.and_hms_opt(18, 0, 0)?
    } else {
        clock.day.and_hms_opt(9, 30, 0)?
    };
    let end = OPEN.checked_add(u16::try_from((local - origin).num_minutes()).ok()?)?;
    (end > OPEN && end <= clock.settled()).then_some(end)
}
