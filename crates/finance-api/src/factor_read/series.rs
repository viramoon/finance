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
        if let Some(key) = &self.series_sha256 {
            return key.len() == 64
                && key
                    .bytes()
                    .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
                && self.windows.iter().all(|w| {
                    w.rolling_ic_series.is_empty()
                        && w.quantile_equity_series.is_empty()
                        && w.series_truncated.is_none()
                })
                && self.object_ref.as_ref().is_none_or(|r| {
                    r.valid()
                        && r.kind == "study_run"
                        && r.version == self.version
                        && r.id == format!("{}/{}", self.factor_id, self.evaluation_id)
                });
        }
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
        if self
            .ic
            .keys()
            .any(|key| !unsigned_text(key) || !key.parse::<u32>().is_ok_and(|n| n > 0))
        {
            return false;
        }
        if ic.is_empty() && equity.is_empty() {
            return self.series_truncated.is_none();
        }
        if matches!(self.window.phase, EvaluationPhase::OutOfSample)
            || self.window.start >= self.window.end
            || self.quantiles.len() != count as usize
            || ic.len() > 1500 * self.ic.len()
            || equity.len() > 1500 * self.quantiles.len()
        {
            return false;
        }
        let mut samples = BTreeMap::<(bool, u32), usize>::new();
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
            *samples.entry((true, point.horizon)).or_default() += 1;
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
            *samples.entry((false, point.quantile)).or_default() += 1;
            prior = Some(key);
        }
        samples.values().all(|n| *n <= 1500)
            && (!self.series_truncated.unwrap_or(false) || samples.values().any(|n| *n == 1500))
    }
}

const MAX_EVALUATION_BYTES: u64 = 16 * 1024 * 1024;
const PAGE_TARGET_BYTES: usize = 8 * 1024 * 1024;

impl FactorEvaluationItem {
    fn restore(self, root: &FsPath) -> Result<(Self, usize), ApiError> {
        let Some(key) = &self.series_sha256 else {
            let size = serde_json::to_vec(&self)
                .map_err(|_| snapshot_invalid())?
                .len();
            return Ok((self, size));
        };
        // The v1 index has already passed all factor and peer checks. The page
        // cannot select a new path or change even one reviewed summary field.
        let path = FsPath::new(SNAPSHOT_PATH)
            .with_file_name("evaluations")
            .join(format!("{key}.json"));
        let file = read_store::open_file(root, &path)
            .map_err(|_| snapshot_invalid())?
            .ok_or_else(snapshot_invalid)?;
        let mut bytes = Vec::new();
        file.take(MAX_EVALUATION_BYTES + 1)
            .read_to_end(&mut bytes)
            .map_err(|_| snapshot_unreadable())?;
        if bytes.len() as u64 > MAX_EVALUATION_BYTES
            || format!("{:x}", Sha256::digest(&bytes)) != *key
        {
            return Err(snapshot_invalid());
        }
        let full: Self = serde_json::from_slice(&bytes).map_err(|_| snapshot_invalid())?;
        if full.series_sha256.is_some() || !full.valid_projection() {
            return Err(snapshot_invalid());
        }
        let mut checked = serde_json::json!(&full);
        for window in checked["windows"]
            .as_array_mut()
            .ok_or_else(snapshot_invalid)?
        {
            let fields = window.as_object_mut().ok_or_else(snapshot_invalid)?;
            fields.remove("rolling_ic_series");
            fields.remove("quantile_equity_series");
            fields.remove("series_truncated");
        }
        if checked != serde_json::json!(&self) {
            return Err(snapshot_invalid());
        }
        Ok((full, bytes.len()))
    }
}

pub(super) async fn load_page(
    root: std::path::PathBuf,
    items: Vec<FactorEvaluationItem>,
    mut next_cursor: Option<String>,
) -> Result<(Vec<FactorEvaluationItem>, Option<String>), ApiError> {
    if !items.iter().any(|i| i.series_sha256.is_some()) {
        return Ok((items, next_cursor));
    }
    tokio::task::spawn_blocking(move || {
        let mut loaded: Vec<FactorEvaluationItem> = Vec::new();
        let mut size = 0;
        for item in items {
            let (full, bytes) = item.restore(&root)?;
            if let Some(last) = loaded.last()
                && size + bytes > PAGE_TARGET_BYTES
            {
                next_cursor = Some(format!("{}@{}", last.version, last.evaluation_id));
                break;
            }
            size += bytes;
            loaded.push(full);
        }
        Ok((loaded, next_cursor))
    })
    .await
    .map_err(|_| snapshot_unreadable())?
}
