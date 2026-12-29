//! US equity RTH clock. Holiday exceptions, emergency closures and changed
//! closes are configurable. AM-settled options are keyed by last tradable day.
use super::Config;
use chrono::{DateTime, Datelike, Days, NaiveDate, Timelike, Utc, Weekday};
use finance_collector::radar::bars::{CLOSE, OPEN};
use finance_ib::market::option_market_time;

#[derive(Clone, Copy, Debug)]
pub(super) struct Clock {
    pub day: NaiveDate,
    pub ms: u32,
    pub close: u16,
    pub utc: DateTime<Utc>,
}
impl Clock {
    pub fn at(utc: DateTime<Utc>, cfg: &Config) -> Self {
        let local = option_market_time(utc).expect("current NY time");
        Self {
            day: local.date(),
            ms: local.num_seconds_from_midnight() * 1000 + local.nanosecond() / 1_000_000,
            close: close(local.date(), cfg),
            utc,
        }
    }
    pub fn minute(self) -> u16 {
        (self.ms / 60000) as u16
    }
    /// First calendar day ahead is visible only during a live CMES overnight session.
    pub fn trade_date_limit(self, future: bool) -> NaiveDate {
        if future
            && self.minute() >= 18 * 60
            && let Some(next) = self.day.succ_opt()
            && futures_close(next) > OPEN
        {
            return next;
        }
        self.day
    }
    pub fn regular(self) -> bool {
        (OPEN..self.close).contains(&self.minute())
    }
    pub fn monitor(self) -> bool {
        (OPEN - 15..self.close + 2).contains(&self.minute()) && self.close > 0
    }
    pub fn after(self) -> bool {
        self.close > 0 && self.minute() >= self.close
    }
    pub fn settled(self) -> u16 {
        ((self.ms.saturating_sub(2000) / 60000) as u16).min(self.close)
    }
}
fn observed(day: NaiveDate, month: u32, date: u32) -> bool {
    let actual = NaiveDate::from_ymd_opt(day.year(), month, date).unwrap();
    day == match actual.weekday() {
        Weekday::Sun => actual.succ_opt().unwrap(),
        Weekday::Sat if month != 1 => actual.pred_opt().unwrap(),
        _ => actual,
    }
}
fn good_friday(day: NaiveDate) -> bool {
    // Gregorian Easter, Meeus/Jones/Butcher.
    let y = day.year();
    let (a, b, c) = (y % 19, y / 100, y % 100);
    let h = (19 * a + b - b / 4 - (b - (b + 8) / 25 + 1) / 3 + 15) % 30;
    let l = (32 + 2 * (b % 4) + 2 * (c / 4) - h - c % 4) % 7;
    let n = h + l - 7 * ((a + 11 * h + 22 * l) / 451) + 114;
    NaiveDate::from_ymd_opt(y, (n / 31) as u32, (n % 31 + 1) as u32)
        .is_some_and(|easter| day.checked_add_days(Days::new(2)) == Some(easter))
}
/// Conservative CMES schedule mirrored by exchange_calendars in Python.
/// The ledger origin remains 570, but each slot represents a minute since
/// 18:00 New York on the previous date. Weekends never include a DST jump.
pub(super) fn futures_close(day: NaiveDate) -> u16 {
    let (m, d, w) = (day.month(), day.day(), day.weekday());
    let mon = w == Weekday::Mon;
    if matches!(w, Weekday::Sat | Weekday::Sun)
        || observed(day, 1, 1)
        || good_friday(day)
        || observed(day, 12, 25)
        || matches!(
            (day.year(), m, d),
            (2007, 1, 2) | (2018, 12, 5) | (2025, 1, 9)
        )
    {
        return 0;
    }
    let early = (mon && matches!(m, 1 | 2) && (15..=21).contains(&d))
        || (mon && m == 5 && d >= 25)
        || (day.year() >= 2022 && observed(day, 6, 19))
        || observed(day, 7, 4)
        || (mon && m == 9 && d <= 7)
        || (m == 11 && w == Weekday::Thu && (22..=28).contains(&d))
        || (m == 11 && w == Weekday::Fri && (23..=29).contains(&d))
        || (m == 12 && d == 24);
    OPEN + if early { 19 * 60 } else { 23 * 60 }
}

pub(super) fn close(day: NaiveDate, cfg: &Config) -> u16 {
    if let Some(m) = cfg.sessions.get(&day) {
        return *m;
    }
    let (m, d, w) = (day.month(), day.day(), day.weekday());
    let mon = w == Weekday::Mon;
    // Exceptional XNYS closures since the first supported handoff. Overrides
    // above also let operators handle an unscheduled future closure.
    if matches!(
        (day.year(), m, d),
        (2007, 1, 2) | (2012, 10, 29 | 30) | (2018, 12, 5) | (2025, 1, 9)
    ) {
        return 0;
    }
    if matches!(w, Weekday::Sat | Weekday::Sun)
        || observed(day, 1, 1)
        || (mon && matches!(m, 1 | 2) && (15..=21).contains(&d))
        || good_friday(day)
        || (mon && m == 5 && d >= 25)
        || (day.year() >= 2022 && observed(day, 6, 19))
        || observed(day, 7, 4)
        || (mon && m == 9 && d <= 7)
        || (m == 11 && w == Weekday::Thu && (22..=28).contains(&d))
        || observed(day, 12, 25)
    {
        return 0;
    }
    if matches!((m, d), (7, 3) | (12, 24))
        || (m == 11 && w == Weekday::Fri && (23..=29).contains(&d))
    {
        780
    } else {
        CLOSE
    }
}
pub(super) fn next(day: NaiveDate, cfg: &Config) -> Option<NaiveDate> {
    if close(day, cfg) == 0 {
        return None;
    }
    (1..=30)
        .filter_map(|n| day.checked_add_days(Days::new(n)))
        .find(|d| close(*d, cfg) > 0)
}
pub(super) fn prior(day: NaiveDate, cfg: &Config) -> Option<NaiveDate> {
    (1..=30)
        .filter_map(|n| day.checked_sub_days(Days::new(n)))
        .find(|d| close(*d, cfg) > 0)
}
pub(super) fn expires(root: &str, expiry: NaiveDate, day: NaiveDate, cfg: &Config) -> bool {
    if close(day, cfg) == 0 {
        return false;
    }
    if finance_collector::radar::morning_settlement(root) {
        expiry > day && prior(expiry, cfg) == Some(day)
    } else {
        expiry == day
    }
}
