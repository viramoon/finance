//! Verify the live catalog before opening content-addressed matrix commitments.
//! The HTTP query never selects a file path or triggers a new calculation.
use super::*;
use sha2::{Digest, Sha256};

impl LoadedResearchGraph {
    pub(super) fn may_display(&self, reference: &ResearchObjectRef, now: i64) -> bool {
        let mut stack = vec![(reference, false)];
        let mut visiting = BTreeSet::new();
        let mut verified = BTreeSet::new();
        while let Some((item, finished)) = stack.pop() {
            if finished {
                visiting.remove(item);
                verified.insert(item);
                continue;
            }
            if verified.contains(item) {
                continue;
            }
            let Some((env, deps, _)) = self.by_slot.get(&item.slot()) else {
                return false;
            };
            if !visiting.insert(item)
                || &env.object_ref != item
                || env.visibility_partition != "dev"
                || !matches!(env.quality_status.as_str(), "verified" | "synthetic")
                || !matches!(
                    env.review_state.as_str(),
                    "draft"
                        | "research_only"
                        | "candidate"
                        | "approved"
                        | "rejected"
                        | "archived"
                        | "awaiting_data"
                )
                || env.as_of_ns > now
                || !env.license.display_allowed
                || !env.license.is_active(now)
            {
                return false;
            }
            stack.push((item, true));
            for dep in deps {
                if !self.by_slot.get(&dep.slot()).is_some_and(|(parent, _, _)| {
                    env.license.compatible_downstream(&parent.license)
                }) {
                    return false;
                }
                stack.push((dep, false));
            }
        }
        true
    }
}

#[derive(Deserialize, IntoParams)]
#[serde(deny_unknown_fields)]
#[into_params(parameter_in=Query)]
pub struct CorrelationQuery {
    /// URL-encoded canonical fertile://factor_corr_matrix/id@version#sha256:… URI.
    pub corr_matrix_ref: String,
    pub row_start: Option<u32>,
    pub column_start: Option<u32>,
    #[param(minimum = 1, maximum = 64)]
    pub limit: Option<u16>,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct CorrelationCell {
    /// Global zero-based indices, with row <= column.
    pub row: u32,
    pub column: u32,
    pub correlation: ResearchDecimalText,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct FactorCorrelations {
    pub corr_matrix_ref: ResearchObjectRef,
    pub factor_count: u32,
    pub row_start: u32,
    pub column_start: u32,
    pub rows: Vec<ResearchObjectRef>,
    pub columns: Vec<ResearchObjectRef>,
    /// Unavailable pairs are omitted. No implied zeros.
    pub cells: Vec<CorrelationCell>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Matrix {
    observations: Vec<String>,
    matrix_id: String,
    matrix_version: String,
    factor_refs: Vec<ResearchObjectRef>,
    universe_ref: ResearchObjectRef,
    window_start_ns: i64,
    window_end_ns: i64,
    frequency: String,
    target: String,
    method: String,
    missing_pair_rule: String,
    min_valid_pairs: u32,
    dataset_snapshot_refs: Vec<ResearchObjectRef>,
    block_size: usize,
    tiles: Vec<Descriptor>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Descriptor {
    row_block: usize,
    col_block: usize,
    sha256: String,
    shape: [usize; 2],
    min_pairs: u32,
    max_abs_diff: ResearchDecimalText,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Tile {
    shape: [usize; 2],
    pair_counts: Vec<Vec<u32>>,
    values: Vec<Vec<Option<ResearchDecimalText>>>,
}

fn invalid() -> ApiError {
    error(
        StatusCode::INTERNAL_SERVER_ERROR,
        "invalid_correlation_snapshot",
        "Inconsistent matrix publication",
    )
}
fn bad_query() -> ApiError {
    error(
        StatusCode::BAD_REQUEST,
        "invalid_correlation_query",
        "Expected a pinned correlation matrix reference and bounded offsets",
    )
}
fn missing() -> ApiError {
    error(
        StatusCode::NOT_FOUND,
        "correlation_not_published",
        "Matrix version has not been published",
    )
}

impl Matrix {
    fn valid(&self, env: &ResearchEnvelopeView, dependencies: &[ResearchObjectRef]) -> bool {
        let n = self.factor_refs.len();
        let mut unique = BTreeSet::new();
        if n == 0
            || self.observations.len() != n + 1 + usize::from(self.target == "factor_return")
            || !self
                .observations
                .iter()
                .all(|v| PREFIXED_SHA256_RE.is_match(v))
            || self.matrix_id != env.object_ref.id
            || self.matrix_version != env.object_ref.version
            || !(1..=4096).contains(&self.block_size)
            || self.window_start_ns < 0
            || self.window_start_ns >= self.window_end_ns
            || self.window_end_ns > env.as_of_ns
            || self.frequency.is_empty()
            || self.missing_pair_rule.is_empty()
            || !matches!(self.target.as_str(), "factor_value" | "factor_return")
            || !matches!(self.method.as_str(), "pearson" | "spearman")
            || !(2..=1_000_000_000).contains(&self.min_valid_pairs)
            || !dependencies.contains(&self.universe_ref)
            || self.dataset_snapshot_refs.is_empty()
            || !self
                .dataset_snapshot_refs
                .iter()
                .all(|d| dependencies.contains(d))
            || !self.factor_refs.iter().all(|axis| {
                matches!(axis.kind.as_str(), "factor_definition" | "factor_panel")
                    && unique.insert(axis.slot())
                    && dependencies.contains(axis)
            })
        {
            return false;
        }
        let blocks = n.div_ceil(self.block_size);
        let mut coords = BTreeSet::new();
        let size = |i: usize| (n - i * self.block_size).min(self.block_size);
        self.tiles.len() == blocks * (blocks + 1) / 2
            && self.tiles.iter().all(|d| {
                d.row_block <= d.col_block
                    && d.col_block < blocks
                    && coords.insert((d.row_block, d.col_block))
                    && d.shape == [size(d.row_block), size(d.col_block)]
                    && !d.max_abs_diff.negative()
                    && PREFIXED_SHA256_RE.is_match(&d.sha256)
            })
    }
}

impl Tile {
    fn valid(&self, d: &Descriptor, min_valid: u32) -> bool {
        let [height, width] = d.shape;
        let diagonal = d.row_block == d.col_block;
        if self.shape != d.shape
            || self.values.len() != height
            || self.pair_counts.len() != height
            || self.values.iter().any(|row| row.len() != width)
            || self.pair_counts.iter().any(|row| row.len() != width)
            || self.pair_counts.iter().flatten().min() != Some(&d.min_pairs)
        {
            return false;
        }
        for (i, row) in self.values.iter().enumerate() {
            for (j, value) in row.iter().enumerate() {
                let count = self.pair_counts[i][j];
                if count > 1_000_000_000
                    || value
                        .as_ref()
                        .is_some_and(|x| count < min_valid || x.magnitude_exceeds(1))
                    || (diagonal
                        && (count != self.pair_counts[j][i] || value != &self.values[j][i]))
                    || (diagonal
                        && i == j
                        && count >= min_valid
                        && !value
                            .as_ref()
                            .is_some_and(|x| crate::read_values::compare(x.as_str(), "1").is_eq()))
                {
                    return false;
                }
            }
        }
        true
    }
}

fn parse_ref(uri: &str) -> Option<ResearchObjectRef> {
    let (prefix, digest) = uri
        .strip_prefix("fertile://factor_corr_matrix/")?
        .split_once('#')?;
    let (id, version) = prefix.rsplit_once('@')?;
    let reference = ResearchObjectRef {
        kind: "factor_corr_matrix".to_owned(),
        id: id.to_owned(),
        version: version.to_owned(),
        digest: digest.to_owned(),
    };
    reference.valid().then_some(reference)
}

fn read(app: &AppState, q: CorrelationQuery) -> Result<FactorCorrelations, ApiError> {
    let reference = parse_ref(&q.corr_matrix_ref).ok_or_else(bad_query)?;
    let row = q.row_start.unwrap_or_default() as usize;
    let col = q.column_start.unwrap_or_default() as usize;
    let limit = usize::from(q.limit.unwrap_or(32));
    if !(1..=64).contains(&limit) {
        return Err(bad_query());
    }
    let graph = load_research_graph(&app.data_root, &app.research_root)?;
    let (env, deps, _) = graph
        .by_slot
        .get(&reference.slot())
        .filter(|(e, _, _)| e.object_ref == reference)
        .ok_or_else(missing)?;
    if !graph.may_display(
        &reference,
        Utc::now().timestamp_nanos_opt().ok_or_else(invalid)?,
    ) {
        return Err(error(
            StatusCode::FORBIDDEN,
            "factor_display_denied",
            "Matrix display is not authorised",
        ));
    }
    let directory =
        Path::new("finance-state/factor-research/correlations").join(&reference.digest[7..]);
    let manifest = read_bounded_file(
        &app.data_root,
        &directory.join("matrix.json"),
        MAX_INDEX_BYTES,
    )
    .map_err(|_| invalid())?
    .ok_or_else(missing)?;
    if format!("sha256:{:x}", Sha256::digest(&manifest)) != reference.digest {
        return Err(invalid());
    }
    let matrix: Matrix = serde_json::from_slice(&manifest).map_err(|_| invalid())?;
    if !matrix.valid(env, deps) {
        return Err(invalid());
    }
    let n = matrix.factor_refs.len();
    if row >= n || col >= n {
        return Err(bad_query());
    }
    let row_end = n.min(row + limit);
    let col_end = n.min(col + limit);
    let mut cells = Vec::new();
    for d in &matrix.tiles {
        let r = d.row_block * matrix.block_size;
        let c = d.col_block * matrix.block_size;
        if row_end <= r || col_end <= c || row >= r + d.shape[0] || col >= c + d.shape[1] {
            continue;
        }
        let path = directory.join(format!("{}-{}.json", d.row_block, d.col_block));
        let bytes = read_bounded_file(&app.data_root, &path, 32 * 1024 * 1024)
            .map_err(|_| invalid())?
            .ok_or_else(invalid)?;
        if format!("sha256:{:x}", Sha256::digest(&bytes)) != d.sha256 {
            return Err(invalid());
        }
        let tile: Tile = serde_json::from_slice(&bytes).map_err(|_| invalid())?;
        if !tile.valid(d, matrix.min_valid_pairs) {
            return Err(invalid());
        }
        for i in row.max(r)..row_end.min(r + d.shape[0]) {
            for j in i.max(col).max(c)..col_end.min(c + d.shape[1]) {
                if let Some(value) = &tile.values[i - r][j - c] {
                    cells.push(CorrelationCell {
                        row: i as u32,
                        column: j as u32,
                        correlation: value.clone(),
                    });
                }
            }
        }
    }
    cells.sort_by_key(|value| (value.row, value.column));
    Ok(FactorCorrelations {
        corr_matrix_ref: reference,
        factor_count: n as u32,
        row_start: row as u32,
        column_start: col as u32,
        rows: matrix.factor_refs[row..row_end].to_vec(),
        columns: matrix.factor_refs[col..col_end].to_vec(),
        cells,
    })
}

#[utoipa::path(get,path="/api/v1/factors/correlations",operation_id="factor_correlations",
 params(CorrelationQuery),
 responses((status=200,body=FactorCorrelations),(status=400,body=ErrorBody),(status=403,body=ErrorBody),(status=404,body=ErrorBody),(status=500,body=ErrorBody)))]
pub(crate) async fn factor_correlations(
    State(app): State<AppState>,
    query: Result<Query<CorrelationQuery>, QueryRejection>,
) -> Result<Json<FactorCorrelations>, ApiError> {
    let Query(q) = query.map_err(|_| bad_query())?;
    tokio::task::spawn_blocking(move || read(&app, q))
        .await
        .map_err(|_| invalid())?
        .map(Json)
}
