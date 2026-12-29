//! Project only evidenced gaps. Never classify future slots, unlisted symbols,
//! unsupported contracts, provisional bars, or a missing source as no trade.
use super::*;
use crate::radar::watermarks::eastern_minute_utc;
use crate::read_values::{GapReason, GapSpan};
use chrono::DateTime;
use finance_collector::radar::bars::CLOSE;

impl Day {
    pub(super) fn append_gaps(
        &self,
        out: &mut Vec<GapSpan>,
        is_option: bool,
        extra: u16,
        now: DateTime<Utc>,
    ) -> Result<()> {
        let overnight = self.start == 0 && !is_option;
        let instant = |offset: u16| {
            if overnight && offset < 360 {
                eastern_minute_utc(self.date.pred_opt().context("session date")?, 1080 + offset)
            } else {
                eastern_minute_utc(
                    self.date,
                    if overnight {
                        offset - 360
                    } else {
                        self.start + offset
                    },
                )
            }
        };
        let mut append = |a, b, reason| -> Result<()> {
            let start = instant(a)?;
            let end = instant(b)?.min(now);
            if start < end {
                if let Some(last) = out.last_mut()
                    && last.end == start
                    && last.reason == reason
                {
                    last.end = end;
                } else {
                    out.push(GapSpan { start, end, reason });
                }
            }
            Ok(())
        };
        let reason = |i: usize| {
            let code = self.mask[i];
            if is_option {
                return match code {
                    b'n' | b'x' | b'r' => self.option_gaps.get(i).copied().flatten(),
                    b'l' | b'w' => Some(GapReason::PendingBackfill),
                    _ => None,
                };
            }
            if code == b'o' && overnight {
                return Some(GapReason::MarketClosed);
            }
            if matches!(code, b'f' | b'u') {
                return None;
            }
            match classify_minute_code(code, self.state, self.reason.as_deref())? {
                GapClass::SettledSparse => Some(GapReason::SettledSparse),
                GapClass::Unauthorized => Some(GapReason::NotSubscribed),
                GapClass::RetryableMissing | GapClass::Unreported => {
                    Some(GapReason::PendingBackfill)
                }
                _ => None,
            }
        };
        let mut start = 0;
        while start < self.mask.len() {
            let cause = reason(start);
            let mut end = start + 1;
            while end < self.mask.len() && reason(end) == cause {
                end += 1;
            }
            if let Some(cause) = cause {
                append(u16::try_from(start)?, u16::try_from(end)?, cause)?;
            }
            start = end;
        }
        // Show only the regular session lost to a holiday/early close.
        // Never bridge sessions using elapsed UTC time (weekends may cross DST).
        let full = if overnight {
            23 * 60
        } else {
            CLOSE + extra - self.start
        };
        let actual = u16::try_from(self.mask.len())?;
        if self.state == "closed" || (actual > 0 && actual < full) {
            append(actual, full, GapReason::MarketClosed)?;
        }
        Ok(())
    }
}
