//! Aggregate only days on disk up to the selected date. Missing history
//! never becomes zero, and observed flow is never rolled into actual OI.
use super::*;

#[derive(Default)]
pub(super) struct Observed {
    first: Option<NaiveDate>,
    last: Option<NaiveDate>,
    days: u32,
    flow_days: u32,
    pending_days: u32,
    volume: u128,
    unknown: u128,
    dealer: Option<Decimal>,
}
impl Observed {
    pub(super) fn include(
        &mut self,
        date: NaiveDate,
        cell: &OptionCell,
        pending: bool,
    ) -> Result<()> {
        // A previous-only row marks a gap in the daily timeline.
        if cell.oi.is_none() && cell.greek_source.is_none() && cell.tape_volume.is_none() {
            return Ok(());
        }
        ensure!(self.days < 10_000 && self.last.is_none_or(|d| d < date));
        self.first.get_or_insert(date);
        self.last = Some(date);
        self.days += 1;
        self.pending_days += u32::from(pending);
        if let Some(volume) = &cell.tape_volume {
            self.flow_days += 1;
            let quantity = volume.parse::<u128>()?;
            let unknown = cell
                .unknown
                .as_ref()
                .context("missing quantity")?
                .parse::<u128>()?;
            ensure!(unknown <= quantity);
            self.volume = self
                .volume
                .checked_add(quantity)
                .context("quantity overflow")?;
            self.unknown = self
                .unknown
                .checked_add(unknown)
                .context("unknown overflow")?;
            if let Some(value) = &cell.dealer {
                let n = Decimal::from_str_exact(value)?;
                ensure!(
                    n.scale() <= 6
                        && n.abs() <= Decimal::from_str_exact(&(quantity - unknown).to_string())?
                );
                self.dealer = Some(
                    self.dealer
                        .unwrap_or_default()
                        .checked_add(n)
                        .context("estimate overflow")?,
                );
            }
        }
        Ok(())
    }
    pub(super) fn finish(self) -> Option<ContractCoverage> {
        Some(ContractCoverage {
            first: self.first?,
            last: self.last?,
            days: self.days,
            flow_days: self.flow_days,
            pending_days: self.pending_days,
            volume: (self.flow_days > 0).then(|| self.volume.to_string()),
            unknown: (self.flow_days > 0).then(|| self.unknown.to_string()),
            dealer: self.dealer.map(exact),
        })
    }
}
