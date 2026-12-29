//! Aggregate observations only. No peer positions or unreleased OOS series.
use super::*;
use crate::research_index::ResearchObjectRef;
use serde_json::Value;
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
    material: impl Serialize,
) -> bool {
    reference.valid()
        && reference.kind == kind
        && reference.id == id
        && reference.version == version
        && {
            let mut hash = io::BufWriter::new(Sha256::new());
            serde_json::to_writer(&mut hash, &material).is_ok()
                && hash
                    .into_inner()
                    .is_ok_and(|h| reference.digest == format!("sha256:{:x}", h.finalize()))
        }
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
    pub(super) fn valid_projection(&mut self) -> bool {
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
        self.valid_contents(None)
    }

    fn valid_contents(&mut self, index: Option<&Self>) -> bool {
        if self.series_sha256.is_some()
            || !self
                .windows
                .iter()
                .all(|w| w.valid_series(self.quantile_count))
        {
            return false;
        }
        if self.object_ref.is_none() && index.is_none() {
            return true;
        }
        let summary = self.summary();
        if index.is_some_and(|row| summary != serde_json::json!(row)) {
            return false;
        }
        self.object_ref.as_ref().is_none_or(|reference| {
            self.material(&summary).is_some_and(|material| {
                bound_to(
                    reference,
                    "study_run",
                    &format!("{}/{}", self.factor_id, self.evaluation_id),
                    &self.version,
                    material,
                )
            })
        })
    }

    // Move only the vector headers while serializing the reviewed fields.
    // A new summary field is automatically included in both checks.
    fn summary(&mut self) -> Value {
        let series: Vec<_> = self
            .windows
            .iter_mut()
            .map(|window| {
                (
                    std::mem::take(&mut window.rolling_ic_series),
                    std::mem::take(&mut window.quantile_equity_series),
                    window.series_truncated.take(),
                )
            })
            .collect();
        let summary = serde_json::json!(&*self);
        for (window, saved) in self.windows.iter_mut().zip(series) {
            (
                window.rolling_ic_series,
                window.quantile_equity_series,
                window.series_truncated,
            ) = saved;
        }
        summary
    }

    // Python binds sorted, compact JSON without object_ref. Stream the checked
    // points in place, never hash raw input in lieu of the typed projection.
    fn material<'a>(&'a self, summary: &'a Value) -> Option<Fields<'a>> {
        let mut material = fields(summary)?;
        material.remove("object_ref");
        let windows = summary.get("windows")?.as_array()?;
        let mut records = Vec::with_capacity(windows.len());
        for (window, values) in self.windows.iter().zip(windows) {
            let mut row = fields(values)?;
            if !window.rolling_ic_series.is_empty() {
                row.insert("rolling_ic_series", Field::Ic(&window.rolling_ic_series));
            }
            if !window.quantile_equity_series.is_empty() {
                row.insert(
                    "quantile_equity_series",
                    Field::Equity(&window.quantile_equity_series),
                );
            }
            if let Some(truncated) = window.series_truncated {
                row.insert("series_truncated", Field::Truncated(truncated));
            }
            records.push(row);
        }
        material.insert("windows", Field::Windows(records));
        Some(material)
    }
}

type Fields<'a> = BTreeMap<&'a str, Field<'a>>;

#[derive(Serialize)]
#[serde(untagged)]
enum Field<'a> {
    Summary(&'a Value),
    Windows(Vec<Fields<'a>>),
    Ic(&'a [FactorIcPoint]),
    Equity(#[serde(serialize_with = "canonical_equity")] &'a [FactorEquityPoint]),
    Truncated(bool),
}

fn fields(summary: &Value) -> Option<Fields<'_>> {
    Some(
        summary
            .as_object()?
            .iter()
            .map(|(name, value)| (name.as_str(), Field::Summary(value)))
            .collect(),
    )
}

// The public equity point declares quantile before equity. Only the digest
// requires lexicographic field order. IC points are already in that order.
fn canonical_equity<S: serde::Serializer>(
    points: &[FactorEquityPoint],
    serializer: S,
) -> Result<S::Ok, S::Error> {
    #[derive(Serialize)]
    struct OrderedPoint<'a> {
        date: NaiveDate,
        equity: &'a FactorDecimal,
        quantile: u32,
    }
    serializer.collect_seq(points.iter().map(
        |FactorEquityPoint {
             date,
             equity,
             quantile,
         }| OrderedPoint {
            date: *date,
            equity,
            quantile: *quantile,
        },
    ))
}

impl FactorWindowSummary {
    fn valid_series(&self, count: u32) -> bool {
        let valid_date = |date| self.window.start <= date && date <= self.window.end;
        let ic = &self.rolling_ic_series;
        let equity = &self.quantile_equity_series;
        // Parse each approved axis once. Validate its canonical spelling before
        // looking up integer keys so aliases can never share a counter.
        let mut horizons = BTreeMap::new();
        for key in self.ic.keys() {
            let Ok(horizon) = key.parse::<u32>() else {
                return false;
            };
            if !unsigned_text(key) || horizon == 0 {
                return false;
            }
            horizons.insert(horizon, 0_usize);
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
        let mut prior = None;
        for point in ic {
            let Some(samples) = horizons.get_mut(&point.horizon) else {
                return false;
            };
            let key = (point.date, point.horizon);
            if !valid_date(point.date)
                || *samples >= 1500
                || !crate::read_values::within_unit(&point.ic.0)
                || prior.is_some_and(|last| last >= key)
            {
                return false;
            }
            *samples += 1;
            prior = Some(key);
        }
        let mut prior = None;
        let mut groups = vec![0_usize; self.quantiles.len()];
        for point in equity {
            let key = (point.date, point.quantile);
            if !valid_date(point.date)
                || !(1..=count).contains(&point.quantile)
                || point.equity.0.starts_with('-')
                || prior.is_some_and(|last| last >= key)
            {
                return false;
            }
            let samples = &mut groups[point.quantile as usize - 1];
            if *samples >= 1500 {
                return false;
            }
            *samples += 1;
            prior = Some(key);
        }
        !self.series_truncated.unwrap_or(false)
            || horizons.values().chain(&groups).any(|n| *n == 1500)
    }
}

const MAX_EVALUATION_BYTES: u64 = 16 * 1024 * 1024;
const PAGE_TARGET_BYTES: u64 = 8 * 1024 * 1024;

// A mixed page can include legacy inline records. Count their actual wire
// bytes without allocating a second copy of an inline series.
#[derive(Default)]
struct ByteCount(u64);

impl io::Write for ByteCount {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0 += buf.len() as u64;
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl FactorEvaluationItem {
    // None defers the entire record to the next page. Only the first record
    // may exceed the page target, and the hard object limit always applies.
    fn restore(self, root: &FsPath, remaining: u64) -> Result<Option<(Self, u64)>, ApiError> {
        if remaining == 0 {
            return Ok(None);
        }
        let Some(key) = &self.series_sha256 else {
            let mut size = ByteCount::default();
            serde_json::to_writer(&mut size, &self).map_err(|_| snapshot_invalid())?;
            return Ok((size.0 <= remaining).then_some((self, size.0)));
        };
        // The v1 index has already passed all factor and peer checks. Check
        // length and read from the same no-follow descriptor, never a new path.
        let path = FsPath::new(SNAPSHOT_PATH)
            .with_file_name("evaluations")
            .join(format!("{key}.json"));
        let file = read_store::open_file(root, &path)
            .map_err(|_| snapshot_invalid())?
            .ok_or_else(snapshot_invalid)?;
        let size = file.metadata().map_err(|_| snapshot_unreadable())?.len();
        if size == 0 || size > MAX_EVALUATION_BYTES {
            return Err(snapshot_invalid());
        }
        if size > remaining {
            return Ok(None);
        }
        let mut bytes = Vec::with_capacity(size as usize + 1);
        file.take(size + 1)
            .read_to_end(&mut bytes)
            .map_err(|_| snapshot_unreadable())?;
        if bytes.len() as u64 != size || format!("{:x}", Sha256::digest(&bytes)) != *key {
            return Err(snapshot_invalid());
        }
        let mut full: Self = serde_json::from_slice(&bytes).map_err(|_| snapshot_invalid())?;
        if !full.valid_contents(Some(&self)) {
            return Err(snapshot_invalid());
        }
        Ok(Some((full, size)))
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
        let mut remaining = PAGE_TARGET_BYTES;
        for item in items {
            let budget = if loaded.is_empty() {
                MAX_EVALUATION_BYTES
            } else {
                remaining
            };
            let Some((full, bytes)) = item.restore(&root, budget)? else {
                let last = loaded.last().ok_or_else(snapshot_invalid)?;
                next_cursor = Some(format!("{}@{}", last.version, last.evaluation_id));
                break;
            };
            remaining = remaining.saturating_sub(bytes);
            loaded.push(full);
        }
        Ok((loaded, next_cursor))
    })
    .await
    .map_err(|_| snapshot_unreadable())?
}
