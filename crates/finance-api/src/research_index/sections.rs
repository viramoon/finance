//! The ranking has no per-instrument data in a new publication. A section is
//! accessible only via its currently authorised, content-addressed parent.
use super::*;
use crate::read_values::{compare, display_text};
use sha2::{Digest, Sha256};

#[derive(Clone, Debug, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct HistogramBin {
    pub lower: ResearchDecimalText,
    pub upper: ResearchDecimalText,
    pub count: u32,
}

pub(crate) fn valid_histogram(bins: &[HistogramBin]) -> Option<u64> {
    if bins.is_empty() || bins.len() > 16 {
        return None;
    }
    let mut count = 0u64;
    let mut previous: Option<&str> = None;
    for bin in bins {
        let order = compare(bin.lower.as_str(), bin.upper.as_str());
        if order.is_gt()
            || (order.is_eq() && bins.len() > 1)
            || previous.is_some_and(|last| !compare(last, bin.lower.as_str()).is_eq())
        {
            return None;
        }
        previous = Some(bin.upper.as_str());
        count += u64::from(bin.count);
    }
    (count != 0).then_some(count)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Section {
    object_ref: ResearchObjectRef,
    universe: String,
    as_of: DateTime<Utc>,
    rows: Vec<FactorInstrumentRankRow>,
}

impl FactorUniverseScreener {
    pub(super) fn valid_section(&self) -> bool {
        let bins = &self.histogram_bins;
        if !display_text(&self.label, 160)
            || self.rows.len() > 512
            || self
                .section_sha256
                .as_deref()
                .is_some_and(|key| !verified_key(key))
            || (!bins.is_empty() && valid_histogram(bins).is_none())
        {
            return false;
        }
        if self.section_sha256.is_some() {
            let expected = valid_histogram(bins).unwrap_or_default();
            let mut prior = None;
            let mut counts = vec![0; bins.len()];
            for (offset, row) in self.rows.iter().enumerate() {
                let Some(value) = row.value.as_ref().map(ResearchDecimalText::as_str) else {
                    return false;
                };
                if row.rank as usize != offset + 1
                    || prior.is_some_and(|v| compare(v, value).is_lt())
                {
                    return false;
                }
                prior = Some(value);
                let Some(idx) = bins.iter().enumerate().position(|(i, bin)| {
                    !compare(value, bin.lower.as_str()).is_lt()
                        && (compare(value, bin.upper.as_str()).is_lt()
                            || (i + 1 == bins.len() && compare(value, bin.upper.as_str()).is_eq()))
                }) else {
                    return false;
                };
                counts[idx] += 1;
                if counts[idx] > bins[idx].count {
                    return false;
                }
            }
            if !self.rows.is_empty() && self.rows.len() as u64 != expected.min(512) {
                return false;
            }
        }
        true
    }
}

fn verified_key(key: &str) -> bool {
    key.len() == 64
        && key
            .bytes()
            .all(|ch| ch.is_ascii_digit() || (b'a'..=b'f').contains(&ch))
}

pub(super) fn resolve(
    snap: &mut ScreenerSnapshotFile,
    query: &FactorScreenerQuery,
    data_root: &Path,
    research_root: &Path,
    source: (&Path, &Path),
) -> Result<(), ApiError> {
    let invalid = || {
        error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "factor_screener_invalid",
            "Invalid factor screener snapshot",
        )
    };
    let now = Utc::now().timestamp_nanos_opt().ok_or_else(invalid)?;
    let mut graph = None;
    for item in &mut snap.items {
        let mut seen = BTreeSet::new();
        if !item.access.is_active(now) || !item.universes.iter().all(|u| seen.insert(&u.id)) {
            return Err(invalid());
        }
        if !item.universes.iter().any(|u| u.section_sha256.is_some()) {
            continue; // Old snapshots retain their original bounded, embedded rows.
        }
        if graph.is_none() {
            graph = Some(load_research_graph(data_root, research_root)?);
        }
        let current = graph.as_ref().ok_or_else(invalid)?;
        if !current.may_display(&item.object_ref, now)
            || !current
                .by_slot
                .get(&item.object_ref.slot())
                .is_some_and(|(env, _, _)| {
                    env.license == item.access
                        && env.as_of_ns <= snap.as_of.timestamp_nanos_opt().unwrap_or_default()
                })
        {
            return Err(error(
                StatusCode::FORBIDDEN,
                "factor_display_denied",
                "Factor display is not authorised",
            ));
        }
        for section in &mut item.universes {
            let Some(sha) = section.section_sha256.as_deref() else {
                return Err(invalid());
            };
            if !section.rows.is_empty() || !verified_key(sha) {
                return Err(invalid());
            }
            if query.factor_id.as_ref() != Some(&item.object_ref.id)
                || query.version.as_ref() != Some(&item.object_ref.version)
                || query.universe.as_ref() != Some(&section.id)
                || query.review_state.is_some_and(|r| r != item.review_state)
            {
                continue;
            }
            let path = source
                .1
                .parent()
                .ok_or_else(invalid)?
                .join(format!("sections/{sha}.json"));
            let bytes = read_bounded_file(source.0, &path, MAX_INDEX_BYTES)
                .map_err(|_| invalid())?
                .ok_or_else(invalid)?;
            if format!("{:x}", Sha256::digest(&bytes)) != sha {
                return Err(invalid());
            }
            let detail: Section = serde_json::from_slice(&bytes).map_err(|_| invalid())?;
            if detail.object_ref != item.object_ref
                || detail.universe != section.id
                || detail.as_of != snap.as_of
                || detail.rows.len() as u64
                    != valid_histogram(&section.histogram_bins)
                        .unwrap_or_default()
                        .min(512)
            {
                return Err(invalid());
            }
            section.rows = detail.rows;
        }
    }
    Ok(())
}
