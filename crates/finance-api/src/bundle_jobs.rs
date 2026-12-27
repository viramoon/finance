//! StrategyBundle job admission, version registration and replay pinning.

use crate::{
    ApiError, AppState, ErrorBody, error,
    jobs::{QUEUE_PATH, db, invalid, storage_error},
    read_store,
    strategy_bundle::{
        Bars, Catalog, CompiledPlan, Diagnostic, InputFormat, MAX_BYTES, MemoryBindings,
        ResolvedInputs, Universe, compile, diagnose_version_conflict, example_catalog,
        valid_strategy_id, valid_strategy_version,
    },
};
use axum::{
    Json, Router,
    extract::{
        Path as RoutePath, Query, State,
        rejection::{JsonRejection, QueryRejection},
    },
    http::StatusCode,
    routing::{get, post},
};
use chrono::{DateTime, Utc};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeSet,
    io::{self, Read},
    path::Path,
};
use utoipa::{IntoParams, ToSchema};

const INPUT_DIR: &str = "finance-state/backtests/strategy-inputs";
const MAX_REPLAY_BYTES: usize = 32 * 1024 * 1024;

#[derive(Clone, Copy, Debug, Deserialize, Serialize, ToSchema)]
#[serde(rename_all = "lowercase")]
pub enum StrategyFormat {
    Yaml,
    Json,
}

impl StrategyFormat {
    fn name(self) -> &'static str {
        match self {
            Self::Yaml => "yaml",
            Self::Json => "json",
        }
    }

    pub(crate) fn compiler_format(self) -> InputFormat {
        match self {
            Self::Yaml => InputFormat::Yaml,
            Self::Json => InputFormat::Json,
        }
    }
}

#[derive(Debug, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct StrategyDocument {
    pub(crate) format: StrategyFormat,
    /// UTF-8 document. StrategyBundle accepts 256 KiB and PaperStrategy accepts 32 KiB.
    pub(crate) content: String,
}

#[derive(Debug, Deserialize, Serialize, ToSchema)]
pub enum BundleStrategy {
    StrategyBundle,
}

#[derive(Debug, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct BundleSubmission {
    pub strategy: BundleStrategy,
    pub start: DateTime<Utc>,
    pub end: DateTime<Utc>,
    pub source: StrategySource,
}

#[derive(Debug, Deserialize, ToSchema)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum StrategySource {
    Inline {
        format: StrategyFormat,
        /// UTF-8 StrategyBundle source, at most 256 KiB before JSON escaping.
        content: String,
    },
    Registered {
        id: String,
        version: String,
    },
}

#[derive(Debug, Serialize, ToSchema)]
pub struct RegisteredStrategy {
    id: String,
    version: String,
    /// SHA-256 of the compiled, canonical bundle.
    #[schema(pattern = r"^[0-9a-f]{64}$")]
    content_sha256: String,
}

#[derive(Debug, Serialize, ToSchema)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum AcceptedSource {
    Registered { id: String, version: String },
}

#[derive(Debug, Serialize, ToSchema)]
pub struct BundleRequestView {
    strategy: BundleStrategy,
    start: DateTime<Utc>,
    end: DateTime<Utc>,
    source: AcceptedSource,
    #[schema(pattern = r"^[0-9a-f]{64}$")]
    content_sha256: String,
}

/// Internal queue format. Public responses use BundleRequestView.
#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct QueuedBundle {
    pub strategy: BundleStrategy,
    pub start: DateTime<Utc>,
    pub end: DateTime<Utc>,
    pub plan: Value,
    pub snapshot_sha256: String,
    // The worker validates the stored clock before execution. A legacy or
    // malformed clock must not hide that job or the rest of the history.
    #[serde(default)]
    frozen_ns: Value,
}

impl QueuedBundle {
    pub fn view(self) -> Result<BundleRequestView, serde_json::Error> {
        let registered = serde_json::from_value::<PlanIdentity>(self.plan)?;
        Ok(BundleRequestView {
            strategy: self.strategy,
            start: self.start,
            end: self.end,
            source: AcceptedSource::Registered {
                id: registered.bundle.metadata.id,
                version: registered.bundle.metadata.version,
            },
            content_sha256: registered.content_sha256,
        })
    }
}

#[derive(Deserialize)]
struct PlanIdentity {
    content_sha256: String,
    bundle: BundleIdentity,
}

#[derive(Deserialize)]
struct BundleIdentity {
    metadata: Identity,
}

#[derive(Deserialize)]
struct Identity {
    id: String,
    version: String,
}

struct PreparedBundle {
    registered: RegisteredStrategy,
    document: StrategyDocument,
    inputs: String,
    plan: Value,
}

impl PreparedBundle {
    fn new(plan: CompiledPlan<'_>, document: StrategyDocument) -> Result<Self, ApiError> {
        let value = serde_json::to_value(&plan).map_err(storage_error)?;
        let metadata = &plan.bundle["metadata"];
        Ok(Self {
            registered: RegisteredStrategy {
                id: metadata["id"].as_str().expect("compiled metadata").into(),
                version: metadata["version"]
                    .as_str()
                    .expect("compiled metadata")
                    .into(),
                content_sha256: plan.content_sha256,
            },
            document,
            inputs: serde_json::to_string(&plan.inputs).map_err(storage_error)?,
            plan: value,
        })
    }

    fn bind(&self, tx: &Connection) -> Result<(), ApiError> {
        let RegisteredStrategy {
            id,
            version,
            content_sha256,
        } = &self.registered;
        tx.execute(
            "INSERT INTO strategy_backtest_versions(id,version,content_sha256,format,source,inputs)
             VALUES (?1,?2,?3,?4,?5,?6) ON CONFLICT(id,version) DO NOTHING",
            params![
                id,
                version,
                content_sha256,
                self.document.format.name(),
                self.document.content.as_bytes(),
                self.inputs
            ],
        )
        .map_err(storage_error)?;
        let binding: (String, String) = tx
            .query_row(
                "SELECT content_sha256,inputs FROM strategy_backtest_versions WHERE id=?1 AND version=?2",
                params![id, version],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .map_err(storage_error)?;
        if binding.0 != *content_sha256 {
            let diagnostic = diagnose_version_conflict(
                self.document.content.as_bytes(),
                self.document.format.compiler_format(),
            )
            .map_err(storage_error)?;
            return Err(diagnostic_error(StatusCode::CONFLICT, diagnostic));
        }
        if binding.1 != self.inputs {
            return Err(error(
                StatusCode::CONFLICT,
                "strategy_input_conflict",
                "Input metadata is already pinned for this strategy version",
            ));
        }
        Ok(())
    }

    fn using_pins(document: StrategyDocument, inputs: &str) -> Result<Self, ApiError> {
        let inputs: ResolvedInputs<'_> = serde_json::from_str(inputs).map_err(storage_error)?;
        Self::using_catalog(
            document,
            &Catalog {
                calendars: &[inputs.universe.calendar],
                universes: &[inputs.universe],
                bars: &[inputs.bars],
            },
        )
    }

    fn compile(root: &Path, document: StrategyDocument) -> Result<Self, ApiError> {
        let examples = example_catalog();
        let path = Path::new(INPUT_DIR).join("catalog.json");
        let Some(bytes) = read_bounded(root, &path, MAX_BYTES).map_err(input_error)? else {
            return Self::using_catalog(document, &examples);
        };
        let configured: ConfiguredCatalog<'_> =
            serde_json::from_slice(&bytes).map_err(|_| input_error("invalid local catalog"))?;
        let universes: Vec<_> = examples
            .universes
            .iter()
            .chain(&configured.universes)
            .copied()
            .collect();
        let bars: Vec<_> = examples
            .bars
            .iter()
            .chain(&configured.bars)
            .copied()
            .collect();
        if !unique_ids(universes.iter().map(|universe| universe.id))
            || !unique_ids(bars.iter().map(|series| series.id))
        {
            return Err(input_error("duplicate versioned input in local catalog"));
        }
        Self::using_catalog(
            document,
            &Catalog {
                calendars: examples.calendars,
                universes: &universes,
                bars: &bars,
            },
        )
    }

    fn using_catalog(document: StrategyDocument, catalog: &Catalog<'_>) -> Result<Self, ApiError> {
        let plan = compile(
            document.content.as_bytes(),
            document.format.compiler_format(),
            catalog,
            &mut MemoryBindings::default(),
        )
        .map_err(|diagnostic| diagnostic_error(StatusCode::UNPROCESSABLE_ENTITY, diagnostic))?;
        Self::new(plan, document)
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ConfiguredCatalog<'a> {
    #[serde(borrow)]
    universes: Vec<Universe<'a>>,
    #[serde(borrow)]
    bars: Vec<Bars<'a>>,
}

fn unique_ids<'a>(mut ids: impl Iterator<Item = &'a str>) -> bool {
    let mut seen = BTreeSet::new();
    ids.all(|id| seen.insert(id))
}

pub(crate) fn diagnostic_error(status: StatusCode, diagnostic: Diagnostic) -> ApiError {
    let mut response = error(status, diagnostic.code, &diagnostic.message);
    response.1.error.path = Some(diagnostic.path);
    response.1.error.location = Some(diagnostic.location);
    response
}

fn input_error(err: impl std::fmt::Display) -> ApiError {
    eprintln!("strategy backtest input: {err}");
    error(
        StatusCode::INTERNAL_SERVER_ERROR,
        "strategy_input_error",
        "Cannot read the local strategy input catalog",
    )
}

fn version_missing() -> ApiError {
    error(
        StatusCode::NOT_FOUND,
        "strategy_version_not_found",
        "No registered strategy version",
    )
}

fn read_version(tx: &Connection, id: &str, version: &str) -> Result<PreparedBundle, ApiError> {
    if !valid_strategy_version(id, version) {
        return Err(invalid("Invalid strategy version reference"));
    }
    let (format, bytes, hash, inputs): (String, Vec<u8>, String, String) = tx
        .query_row(
            "SELECT format,source,content_sha256,inputs FROM strategy_backtest_versions WHERE id=?1 AND version=?2",
            params![id, version],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )
        .optional()
        .map_err(storage_error)?
        .ok_or_else(version_missing)?;
    let document = StrategyDocument {
        format: match format.as_str() {
            "yaml" => StrategyFormat::Yaml,
            "json" => StrategyFormat::Json,
            _ => return Err(storage_error("invalid stored strategy format")),
        },
        content: String::from_utf8(bytes).map_err(storage_error)?,
    };
    let prepared = PreparedBundle::using_pins(document, &inputs)?;
    if prepared.registered.id != id
        || prepared.registered.version != version
        || prepared.registered.content_sha256 != hash
    {
        return Err(storage_error(
            "stored strategy version binding does not match its content",
        ));
    }
    Ok(prepared)
}

fn read_bounded(root: &Path, relative: &Path, limit: usize) -> io::Result<Option<Vec<u8>>> {
    let Some(file) = read_store::open_file(root, relative)? else {
        return Ok(None);
    };
    let mut bytes = Vec::new();
    file.take(limit as u64 + 1).read_to_end(&mut bytes)?;
    if bytes.len() > limit {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "input file exceeds the size limit",
        ));
    }
    Ok(Some(bytes))
}

fn replay_component(id: &str, suffix: &str) -> String {
    if id.len() + suffix.len() <= 255 {
        return format!("{id}{suffix}");
    }
    // F2 accepts an identifier up to 256 ASCII bytes, larger than NAME_MAX.
    // '~' cannot start a literal F2 identifier, so the two namespaces stay disjoint.
    format!("~{:x}{suffix}", Sha256::digest(id.as_bytes()))
}

#[derive(Deserialize)]
struct ReplayHeader {
    schema: String,
    bars_ref: String,
    universe_ref: String,
    calendar: String,
    currency: String,
    timeframe: String,
    price_basis: String,
}

fn pin_replay(tx: &Connection, root: &Path, inputs: &str) -> Result<String, ApiError> {
    let inputs: ResolvedInputs<'_> = serde_json::from_str(inputs).map_err(storage_error)?;
    // F2 validates the references before resolving inputs. Do not use caller-supplied paths.
    let path = Path::new(INPUT_DIR)
        .join(replay_component(inputs.bars.id, ""))
        .join(replay_component(inputs.universe.id, ".json"));
    let bytes = read_bounded(root, &path, MAX_REPLAY_BYTES)
        .map_err(input_error)?
        .ok_or_else(|| {
            error(
                StatusCode::UNPROCESSABLE_ENTITY,
                "no_data",
                "No local replay snapshot is published for the strategy inputs",
            )
        })?;
    let header = serde_json::from_slice::<ReplayHeader>(&bytes)
        .map_err(|_| input_error("invalid replay header"))?;
    if !crate::research::immutable_lineage(&header.bars_ref)
        || !crate::research::immutable_lineage(&header.universe_ref)
        || header.schema != "fertile.finance/strategy-replay/v1"
        || header.bars_ref != inputs.bars.id
        || header.universe_ref != inputs.universe.id
        || header.calendar != inputs.bars.calendar
        || header.currency != inputs.bars.currency
        || header.timeframe != inputs.bars.timeframe
        || header.price_basis != inputs.bars.price_basis
    {
        return Err(error(
            StatusCode::UNPROCESSABLE_ENTITY,
            "strategy_snapshot_invalid",
            "Published replay snapshot metadata does not match the compiled strategy inputs",
        ));
    }
    let digest = format!("{:x}", Sha256::digest(&bytes));
    let revoked = Path::new("finance-state/backtests/revoked").join(&digest);
    if read_store::open_file(root, &revoked)
        .map_err(input_error)?
        .is_some()
    {
        return Err(error(
            StatusCode::UNPROCESSABLE_ENTITY,
            "license_denied",
            "Local replay permission revoked",
        ));
    }
    tx.execute(
        "INSERT INTO strategy_backtest_snapshots(snapshot_sha256,content) VALUES (?1,?2)
         ON CONFLICT(snapshot_sha256) DO NOTHING",
        params![digest, bytes],
    )
    .map_err(storage_error)?;
    Ok(digest)
}

fn prepare_source(
    conn: &Connection,
    root: &Path,
    source: StrategySource,
    existing: Option<&QueuedBundle>,
) -> Result<PreparedBundle, ApiError> {
    match source {
        StrategySource::Inline { format, content } => {
            let document = StrategyDocument { format, content };
            if let Some(previous) = existing {
                let inputs =
                    serde_json::to_string(&previous.plan["inputs"]).map_err(storage_error)?;
                let ephemeral = StrategyDocument {
                    format,
                    content: document.content.clone(),
                };
                match PreparedBundle::using_pins(ephemeral, &inputs) {
                    Err((_, body)) if body.error.code == "UNKNOWN_CATALOG_REF" => {
                        PreparedBundle::compile(root, document)
                    }
                    result => result,
                }
            } else {
                PreparedBundle::compile(root, document)
            }
        }
        StrategySource::Registered { id, version } => read_version(conn, &id, &version),
    }
}

pub(super) fn check_retry(
    conn: &Connection,
    root: &Path,
    submission: BundleSubmission,
    previous: &QueuedBundle,
) -> Result<(), ApiError> {
    let prepared = prepare_source(conn, root, submission.source, Some(previous))?;
    if previous.start == submission.start
        && previous.end == submission.end
        && previous.plan["content_sha256"].as_str() == Some(&prepared.registered.content_sha256)
    {
        return Ok(());
    }
    Err(super::jobs::key_conflict())
}

pub(super) fn admit(
    tx: &Connection,
    root: &Path,
    submission: BundleSubmission,
    check_capacity: impl FnOnce(&Connection) -> Result<(), ApiError>,
) -> Result<QueuedBundle, ApiError> {
    let prepared = prepare_source(tx, root, submission.source, None)?;
    check_capacity(tx)?;
    prepared.bind(tx)?;
    let snapshot_sha256 = pin_replay(tx, root, &prepared.inputs)?;
    let frozen_ns = Utc::now()
        .timestamp_nanos_opt()
        .filter(|&ns| ns > 0)
        .ok_or_else(|| storage_error("invalid replay clock"))?;
    Ok(QueuedBundle {
        strategy: submission.strategy,
        start: submission.start,
        end: submission.end,
        plan: prepared.plan,
        snapshot_sha256,
        frozen_ns: frozen_ns.into(),
    })
}

#[utoipa::path(post, path = "/api/v1/strategies", request_body = StrategyDocument, responses(
    (status=200,body=RegisteredStrategy),(status=409,body=ErrorBody),
    (status=422,body=ErrorBody),(status=500,body=ErrorBody)))]
pub async fn register(
    State(state): State<AppState>,
    request: Result<Json<StrategyDocument>, JsonRejection>,
) -> Result<Json<RegisteredStrategy>, ApiError> {
    let document = request
        .map_err(|_| invalid("Invalid strategy registration request"))?
        .0;
    let root = state.data_root.clone();
    db(state, move |conn| {
        let prepared = PreparedBundle::compile(&root, document)?;
        let tx = conn
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .map_err(storage_error)?;
        prepared.bind(&tx)?;
        tx.commit().map_err(storage_error)?;
        Ok(Json(prepared.registered))
    })
    .await
}

#[derive(Serialize, ToSchema)]
pub(crate) struct StrategyPreview {
    strategy: RegisteredStrategy,
    #[schema(value_type = CompiledPlan<'static>)]
    plan: Value,
}

impl From<PreparedBundle> for StrategyPreview {
    fn from(bundle: PreparedBundle) -> Self {
        Self {
            strategy: bundle.registered,
            plan: bundle.plan,
        }
    }
}

#[derive(Deserialize, IntoParams)]
#[serde(deny_unknown_fields)]
#[into_params(parameter_in = Query)]
pub(crate) struct VersionQuery {
    /// Show versions for this strategy ID only.
    id: Option<String>,
    /// Exclusive cursor ordered lexicographically by ID and then by version text.
    after: Option<String>,
    #[param(minimum = 1, maximum = 100)]
    limit: Option<u16>,
}

#[derive(Serialize, ToSchema)]
pub(crate) struct StrategyVersionPage {
    items: Vec<RegisteredStrategy>,
    next_cursor: Option<String>,
}

/// Compile an upload for preview without registering it or accessing replay data.
#[utoipa::path(post, path = "/api/v1/strategies/validate", operation_id = "validate_strategy",
    request_body = StrategyDocument, responses((status=200,body=StrategyPreview),
    (status=422,body=ErrorBody),(status=500,body=ErrorBody)))]
pub(crate) async fn validate(
    State(state): State<AppState>,
    request: Result<Json<StrategyDocument>, JsonRejection>,
) -> Result<Json<StrategyPreview>, ApiError> {
    let Json(document) = request.map_err(|_| invalid("Invalid strategy validation request"))?;
    tokio::task::spawn_blocking(move || {
        PreparedBundle::compile(&state.data_root, document).map(|bundle| Json(bundle.into()))
    })
    .await
    .map_err(storage_error)?
}

#[utoipa::path(get, path = "/api/v1/strategies", operation_id = "strategy_versions",
    params(VersionQuery), responses(
    (status=200,body=StrategyVersionPage),(status=422,body=ErrorBody),(status=500,body=ErrorBody)))]
pub(crate) async fn versions(
    State(state): State<AppState>,
    query: Result<Query<VersionQuery>, QueryRejection>,
) -> Result<Json<StrategyVersionPage>, ApiError> {
    let bad_query = || invalid("Invalid strategy version query");
    let Query(query) = query.map_err(|_| bad_query())?;
    let limit = query.limit.unwrap_or(20);
    if !(1..=100).contains(&limit) || query.id.as_deref().is_some_and(|id| !valid_strategy_id(id)) {
        return Err(bad_query());
    }
    let (after_id, after_version) = match query.after.as_deref() {
        None => ("", ""),
        Some(after) => after
            .split_once('@')
            .filter(|(id, version)| {
                valid_strategy_version(id, version)
                    && query.id.as_deref().is_none_or(|filter| filter == *id)
            })
            .ok_or_else(bad_query)?,
    };
    let cursor = (after_id.to_owned(), after_version.to_owned());
    read_registry(state, move |conn| {
        let mut items = Vec::new();
        if let Some(conn) = conn {
            let mut stmt = conn
                .prepare(
                    "SELECT id,version,content_sha256 FROM strategy_backtest_versions
                 WHERE (?1 IS NULL OR id=?1) AND (id, version) > (?2, ?3)
                 ORDER BY id,version LIMIT ?4",
                )
                .map_err(storage_error)?;
            items = stmt
                .query_map(params![query.id, cursor.0, cursor.1, limit + 1], |row| {
                    Ok(RegisteredStrategy {
                        id: row.get(0)?,
                        version: row.get(1)?,
                        content_sha256: row.get(2)?,
                    })
                })
                .map_err(storage_error)?
                .collect::<rusqlite::Result<Vec<_>>>()
                .map_err(storage_error)?;
        }
        let next_cursor = if items.len() > usize::from(limit) {
            items.pop();
            items
                .last()
                .map(|item| format!("{}@{}", item.id, item.version))
        } else {
            None
        };
        Ok(Json(StrategyVersionPage { items, next_cursor }))
    })
    .await
}

/// Resolve a registered version using its pinned input metadata.
#[utoipa::path(get, path = "/api/v1/strategies/{id}/versions/{version}", operation_id = "strategy_version",
    params(("id"=String,Path),("version"=String,Path)), responses(
    (status=200,body=StrategyPreview),(status=404,body=ErrorBody),
    (status=422,body=ErrorBody),(status=500,body=ErrorBody)))]
pub(crate) async fn version(
    State(state): State<AppState>,
    RoutePath((id, version)): RoutePath<(String, String)>,
) -> Result<Json<StrategyPreview>, ApiError> {
    if !valid_strategy_version(&id, &version) {
        return Err(invalid("Invalid strategy version reference"));
    }
    read_registry(state, move |conn| {
        read_version(conn.ok_or_else(version_missing)?, &id, &version)
            .map(|bundle| Json(bundle.into()))
    })
    .await
}

async fn read_registry<T: Send + 'static>(
    state: AppState,
    read: impl FnOnce(Option<&Connection>) -> Result<T, ApiError> + Send + 'static,
) -> Result<T, ApiError> {
    tokio::task::spawn_blocking(move || {
        let conn =
            read_store::open(&state.data_root, Path::new(QUEUE_PATH)).map_err(storage_error)?;
        if let Some(conn) = &conn
            && read_store::has_table(conn, "strategy_backtest_versions").map_err(storage_error)?
        {
            return read(Some(conn));
        }
        read(None)
    })
    .await
    .map_err(storage_error)?
}

pub(crate) fn routes() -> Router<AppState> {
    Router::new()
        .route("/api/v1/strategies", get(versions))
        .route("/api/v1/strategies/validate", post(validate))
        .route("/api/v1/strategies/{id}/versions/{version}", get(version))
}
