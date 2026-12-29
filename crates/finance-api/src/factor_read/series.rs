//! Aggregate observations only. No peer positions or unreleased OOS series.
use super::*;
use crate::research_index::ResearchObjectRef;
use sha2::{Digest, Sha256};

#[derive(Debug, Deserialize, Serialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(super) struct FactorIcPoint {
    date: NaiveDate,
    horizon: u32,
    ic: FactorDecimal,
}

#[derive(Debug, Deserialize, Serialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(super) struct FactorEquityPoint {
    date: NaiveDate,
    quantile: u32,
    equity: FactorDecimal,
}

fn bound_to(
    reference: &ResearchObjectRef,
    kind: &str,
    id: &str,
    version: &str,
    material: serde_json::Value,
) -> bool {
    reference.valid()
        && reference.kind == kind
        && reference.id == id
        && reference.version == version
        && serde_json::to_vec(&material)
            .is_ok_and(|bytes| reference.digest == format!("sha256:{:x}", Sha256::digest(bytes)))
}

impl FactorReadItem {
    pub(super) fn valid_reference(&self) -> bool {
        self.object_ref.as_ref().is_none_or(|reference| {
            let mut details = serde_json::json!(self.details);
            if let Some(map) = details.as_object_mut() {
                map.remove("history");
            }
            bound_to(
                reference,
                "factor_definition",
                &self.factor_id,
                &self.version,
                serde_json::json!({
                    "factor_id": self.factor_id, "version": self.version, "details": details
                }),
            )
        })
    }
}

impl FactorEvaluationItem {
    pub(super) fn valid_projection(&self) -> bool {
        self.windows
            .iter()
            .all(|w| w.valid_series(self.quantile_count))
            && self.object_ref.as_ref().is_none_or(|reference| {
                let mut material = serde_json::json!(self);
                if let Some(map) = material.as_object_mut() {
                    map.remove("object_ref");
                }
                bound_to(
                    reference,
                    "study_run",
                    &format!("{}/{}", self.factor_id, self.evaluation_id),
                    &self.version,
                    material,
                )
            })
    }
}

impl FactorWindowSummary {
    fn valid_series(&self, count: u32) -> bool {
        let valid_date = |date| self.window.start <= date && date <= self.window.end;
        let ic = &self.rolling_ic_series;
        let equity = &self.quantile_equity_series;
        if ic.is_empty() && equity.is_empty() {
            return true;
        }
        if matches!(self.window.phase, EvaluationPhase::OutOfSample)
            || self.window.start >= self.window.end
            || self.quantiles.len() != count as usize
            || ic.len() > 1500 * self.ic.len()
            || equity.len() > 1500 * self.quantiles.len()
        {
            return false;
        }
        let mut dates = BTreeSet::new();
        let mut prior = None;
        for point in ic {
            let key = (point.date, point.horizon);
            if !valid_date(point.date)
                || point.horizon == 0
                || !self.ic.contains_key(&point.horizon.to_string())
                || !crate::read_values::within_unit(&point.ic.0)
                || prior.is_some_and(|last| last >= key)
            {
                return false;
            }
            dates.insert(point.date);
            prior = Some(key);
        }
        let mut prior = None;
        for point in equity {
            let key = (point.date, point.quantile);
            if !valid_date(point.date)
                || !(1..=count).contains(&point.quantile)
                || point.equity.0.starts_with('-')
                || prior.is_some_and(|last| last >= key)
            {
                return false;
            }
            dates.insert(point.date);
            prior = Some(key);
        }
        dates.len() <= 1500
    }
}
