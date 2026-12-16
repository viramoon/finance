//! Display-only inputs for the existing GEX evaluator. Never label historical
//! receipts with a current model or invent a valuation at a requested time.
use finance_market_protocol::InstrumentId;

use super::{InterestRight, LineHandle, SchedulerPhase};
use crate::option_exposure::{
    OpenInterestObservation, OptionChainSnapshot, OptionContractSnapshot, OptionRight,
};
use finance_ib::market::{ContractKind, option_market_date};

impl LineHandle {
    pub fn live_exposure(&self, instrument: &InstrumentId) -> Option<OptionChainSnapshot> {
        let state = self.0.state.lock().expect("line state");
        if state.phase != SchedulerPhase::Online {
            return None;
        }
        let as_of = self.0.now();
        let session_date = option_market_date(as_of).ok()?;
        let book = &state.interest;
        let id = book
            .underlyings
            .values()
            .find(|stock| stock.instrument_id.as_ref() == Some(instrument))?
            .con_id;
        let spot = state.live_quotes.get(&id)?.clone();
        if option_market_date(spot.observed_at).ok()? != session_date {
            return None;
        }
        let ledger = book.days.get(&session_date)?;
        let mut universe_complete =
            state.discovery_complete && ledger.discovery_complete && !ledger.truncated;
        // Copy the selected expiry groups only. Keep contract ID formatting,
        // decimal conversions and the evaluator off the subscription lock.
        let mut groups = Vec::new();
        let mut active = std::collections::BTreeMap::new();
        for (&(_, expiry), series) in ledger
            .series
            .range((id, session_date)..=(id, chrono::NaiveDate::MAX))
        {
            groups.push((expiry, series.clone()));
            for (&con_id, observed) in series.iter() {
                if !matches!(state.options.get(&con_id).map(|row| &row.kind),
                    Some(ContractKind::Option(option)) if option.underlying_con_id == id
                        && option.expiry == expiry && observed.agrees_with(option))
                {
                    universe_complete = false;
                    continue;
                }
                active.insert((expiry, con_id), state.model_gamma.get(&con_id).cloned());
            }
        }
        drop(state);
        let mut contracts = Vec::with_capacity(active.len());
        for (expiry, series) in groups {
            for (&con_id, row) in series.iter() {
                let Some(gamma) = active.remove(&(expiry, con_id)) else {
                    continue;
                };
                let open_interest = match row.samples.last() {
                    Some(sample) => Some(OpenInterestObservation {
                        value: sample.value.to_string().parse().ok()?,
                        observed_at: sample.at,
                        business_date: None,
                    }),
                    None => None,
                };
                contracts.push(OptionContractSnapshot {
                    instrument_id: format!("IBKR-{con_id}.OPRA").parse().ok()?,
                    expiry,
                    strike: row.strike.clone(),
                    multiplier: row.multiplier.clone(),
                    right: match row.right {
                        InterestRight::Call => OptionRight::Call,
                        InterestRight::Put => OptionRight::Put,
                    },
                    open_interest,
                    gamma: gamma.filter(|value| {
                        option_market_date(value.observed_at).ok() == Some(session_date)
                    }),
                });
            }
        }
        Some(OptionChainSnapshot {
            underlying_id: instrument.clone(),
            as_of,
            session_date,
            spot,
            universe_complete,
            contracts,
        })
    }
}
