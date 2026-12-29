//! Aggregate each real attribution event once. A page limit applies to UTC
//! date/child groups, never to individual fills within one of those groups.
use super::*;
use chrono::NaiveDate;

const MAX_DAYS: u16 = 1500;
type DayKey = (NaiveDate, Option<String>);
type Totals = BTreeMap<String, Bucket>;

#[derive(Deserialize, IntoParams)]
#[serde(deny_unknown_fields)]
#[into_params(parameter_in=Query)]
pub struct AttributionQuery {
    /// Optional exact alias filtering the daily series only.
    daily_sub_account_id: Option<String>,
    /// Opaque boundary from the previous response, for older daily rows.
    daily_after: Option<String>,
    #[param(minimum = 1, maximum = 1500)]
    daily_limit: Option<u16>,
}

pub(super) struct Page {
    after: Option<DayKey>,
    child: Option<String>,
    limit: usize,
}

impl AttributionQuery {
    pub(super) fn page(self) -> Result<Page, ApiError> {
        let invalid = || {
            bad_request(
                "invalid_daily_attribution",
                "Invalid daily attribution query",
            )
        };
        let limit = self.daily_limit.unwrap_or(MAX_DAYS);
        if !(1..=MAX_DAYS).contains(&limit)
            || self
                .daily_sub_account_id
                .as_deref()
                .is_some_and(|s| !validate::alias(s))
        {
            return Err(invalid());
        }
        let mut after = None;
        if let Some(key) = self.daily_after {
            let (day, child) = key.split_once('@').ok_or_else(invalid)?;
            let date: NaiveDate = day.parse().map_err(|_| invalid())?;
            if date.to_string() != day
                || (!child.is_empty() && !validate::alias(child))
                || self
                    .daily_sub_account_id
                    .as_deref()
                    .is_some_and(|s| s != child)
            {
                return Err(invalid());
            }
            after = Some((date, (!child.is_empty()).then(|| child.to_owned())));
        }
        Ok(Page {
            after,
            child: self.daily_sub_account_id,
            limit: usize::from(limit),
        })
    }
}

#[derive(Default)]
struct Bucket {
    events: u64,
    filled_events: u64,
    shares_abs: u64,
    fee_missing: bool,
    quote_missing: bool,
    pnl_missing: bool,
    fees_sum: ScaledDec,
    pnl_sum: ScaledDec,
}

struct Event {
    shares: i64,
    fee: Option<ScaledDec>,
    fee_known: bool,
    quote_known: bool,
    pnl: Option<ScaledDec>,
}

impl Bucket {
    fn add(&mut self, event: &Event) -> Result<(), ApiError> {
        self.events += 1;
        if event.shares != 0 {
            self.filled_events += 1;
            self.shares_abs = self
                .shares_abs
                .checked_add(event.shares.unsigned_abs())
                .filter(|n| *n < 1 << 53)
                .ok_or_else(unavailable)?;
        }
        if !event.fee_known || event.fee.is_none() && event.shares != 0 {
            self.fee_missing = true;
        } else if let Some(fee) = &event.fee {
            self.fees_sum = self.fees_sum.add(fee);
        }
        self.quote_missing |= !event.quote_known;
        if let Some(pnl) = &event.pnl {
            self.pnl_sum = self.pnl_sum.add(pnl);
        } else if event.shares != 0 {
            self.pnl_missing = true;
        }
        Ok(())
    }
}

fn view(
    mut totals: Totals,
    entity: &EntityAccountView,
    daily: bool,
) -> Result<AttributionBreakdownView, ApiError> {
    let active_bucket = if entity.environment == "simulate" {
        "simulation"
    } else {
        &entity.environment
    };
    let is_reconciled = entity.reconciliation.clean && !entity.reconciliation.external_quarantined;
    let mut build_bucket = |bucket: &str| -> Result<AttributionBucketView, ApiError> {
        let Bucket {
            events,
            filled_events,
            shares_abs,
            fee_missing,
            mut quote_missing,
            pnl_missing,
            fees_sum,
            pnl_sum,
        } = totals.remove(bucket).unwrap_or_default();
        if bucket == "signal_hypothetical" {
            let mut reasons = Vec::new();
            if quote_missing {
                reasons.push("missing_quote".to_owned());
            }
            return Ok(AttributionBucketView {
                venue_bucket: bucket.to_owned(),
                counts_toward_realized_pnl: false,
                completeness_status: if reasons.is_empty() {
                    "hypothetical_unfilled".to_owned()
                } else {
                    "unknown".to_owned()
                },
                unknown_reasons: reasons,
                event_count: events,
                filled_event_count: 0,
                total_filled_shares_abs: 0,
                known_fees: None,
                net_realized_pnl: None,
                unrealized_pnl: None,
            });
        }

        if !daily && bucket == active_bucket && entity.equity.is_none() {
            quote_missing = true;
        }
        let mut reasons = Vec::new();
        if fee_missing {
            reasons.push("missing_fee".to_owned());
        }
        if quote_missing {
            reasons.push("missing_quote".to_owned());
        }
        if pnl_missing {
            reasons.push("missing_realized_pnl".to_owned());
        }
        if bucket == active_bucket && !is_reconciled && (!daily || events != 0) {
            reasons.push("unreconciled_state".to_owned());
        }

        let status = if !reasons.is_empty() {
            "unknown".to_owned()
        } else if events > 0 || (!daily && bucket == active_bucket) {
            "complete".to_owned()
        } else {
            "empty".to_owned()
        };

        let known_fees = if fee_missing || (daily && events == 0) {
            None
        } else if events == 0 && bucket == active_bucket {
            Some(
                ScaledDec::from_money(&entity.fees_paid)
                    .map_err(|_| unavailable())?
                    .to_money_text()?,
            )
        } else {
            Some(fees_sum.to_money_text()?)
        };

        let net_realized = if !reasons.is_empty() || (daily && events == 0) {
            None
        } else if events == 0 && bucket == active_bucket {
            Some(
                ScaledDec::from_money(&entity.realized_pnl)
                    .map_err(|_| unavailable())?
                    .to_money_text()?,
            )
        } else {
            Some(pnl_sum.to_money_text()?)
        };

        // A current mark is never evidence for historical unrealized PnL.
        let unrealized = if daily {
            None
        } else if bucket == active_bucket {
            if quote_missing || !is_reconciled {
                None
            } else {
                entity
                    .unrealized_pnl
                    .as_ref()
                    .map(|u| {
                        ScaledDec::from_money(u)
                            .map_err(|_| unavailable())?
                            .to_money_text()
                    })
                    .transpose()?
            }
        } else if quote_missing {
            None
        } else {
            Some(ScaledDec::zero().to_money_text()?)
        };

        Ok(AttributionBucketView {
            venue_bucket: bucket.to_owned(),
            counts_toward_realized_pnl: true,
            completeness_status: status,
            unknown_reasons: reasons,
            event_count: events,
            filled_event_count: filled_events,
            total_filled_shares_abs: shares_abs,
            known_fees,
            net_realized_pnl: net_realized,
            unrealized_pnl: unrealized,
        })
    };

    Ok(AttributionBreakdownView {
        signal_hypothetical: build_bucket("signal_hypothetical")?,
        backtest: build_bucket("backtest")?,
        simulation: build_bucket("simulation")?,
        paper: build_bucket("paper")?,
        live: build_bucket("live")?,
    })
}

type Projection = (
    AttributionBreakdownView,
    Vec<DailyAttribution>,
    Option<String>,
);

pub(super) fn load(
    db: &Connection,
    entity: &EntityAccountView,
    current_ns: i64,
    page: Page,
) -> Result<Projection, ApiError> {
    let mut total = Totals::new();
    let mut days = BTreeMap::<DayKey, Totals>::new();
    let mut more = false;
    if read_store::has_table(db, "attribution_snapshots").map_err(|_| unavailable())? {
        // Older account stores may contain only the aggregate columns.
        let dated: bool = db.query_row(
            "SELECT count(*)=2 FROM pragma_table_info('attribution_snapshots') WHERE name IN ('at_ns','sub_account_id')",
            [], |r| r.get(0),
        ).map_err(|_| unavailable())?;
        let extra = if dated {
            "at_ns, sub_account_id"
        } else {
            "NULL, NULL"
        };
        let mut stmt = db
            .prepare(&format!(
            "SELECT venue_bucket, filled_shares, fee, fee_known, quote_known, realized_pnl, {extra}
             FROM attribution_snapshots WHERE account_id=?1"
        ))
            .map_err(|_| unavailable())?;
        let mut rows = stmt
            .query([&entity.account_id])
            .map_err(|_| unavailable())?;
        while let Some(r) = rows.next().map_err(|_| unavailable())? {
            let bucket = r.get::<_, String>(0).map_err(|_| unavailable())?;
            if !matches!(
                bucket.as_str(),
                "signal_hypothetical" | "backtest" | "simulation" | "paper" | "live"
            ) {
                return Err(unavailable());
            }
            let stamp = r.get::<_, Option<i64>>(6).map_err(|_| unavailable())?;
            if stamp.is_some_and(|ts| ts > current_ns) {
                continue;
            }
            let flag = |column: usize| match r.get::<_, i64>(column) {
                Ok(0) => Ok(false),
                Ok(1) => Ok(true),
                _ => Err(unavailable()),
            };
            let amount = |column: usize| {
                r.get::<_, Option<String>>(column)
                    .map_err(|_| unavailable())?
                    .as_deref()
                    .map(ScaledDec::parse)
                    .transpose()
                    .map_err(|_| unavailable())
            };
            let event = Event {
                shares: r.get(1).map_err(|_| unavailable())?,
                fee: amount(2)?,
                fee_known: flag(3)?,
                quote_known: flag(4)?,
                pnl: amount(5)?,
            };
            total.entry(bucket.clone()).or_default().add(&event)?;
            let Some(at) = stamp.filter(|ts| *ts > 0) else {
                continue;
            };
            let child = r.get::<_, Option<String>>(7).map_err(|_| unavailable())?;
            if child.as_deref().is_some_and(|v| !validate::alias(v)) {
                return Err(unavailable());
            }
            if page.child.is_some() && page.child != child {
                continue;
            }
            let key = (
                chrono::DateTime::from_timestamp_nanos(at).date_naive(),
                child,
            );
            if page.after.as_ref().is_some_and(|after| &key >= after) {
                continue;
            }
            days.entry(key)
                .or_default()
                .entry(bucket)
                .or_default()
                .add(&event)?;
            // Once discarded, a key can never re-enter the top page. This
            // also works for historical corrections arriving out of order.
            if days.len() > page.limit {
                days.pop_first();
                more = true;
            }
        }
    }
    let next = more.then(|| {
        let ((date, child), _) = days.first_key_value().expect("bounded nonempty page");
        format!("{date}@{}", child.as_deref().unwrap_or(""))
    });
    let mut series = Vec::with_capacity(days.len());
    for ((date, sub_account_id), group) in days {
        series.push(DailyAttribution {
            date,
            sub_account_id,
            attribution: view(group, entity, true)?,
        });
    }
    Ok((view(total, entity, false)?, series, next))
}
