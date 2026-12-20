//! Local cache of immutable, canonical PaperStrategy objects. Only a separate
//! sync process has access to Drive. Neither registration nor sync activates a plan.
use crate::{
    ApiError, AppState, ErrorBody,
    bundle_jobs::{StrategyDocument, diagnostic_error},
    error, read_store,
    strategy_bundle::{
        InputFormat, PAPER_MAX_BYTES, PaperStrategyPreview, PaperStrategyVersion, compile_paper,
        valid_strategy_version,
    },
};
use axum::{
    Json, Router,
    extract::{Path as RoutePath, State, rejection::JsonRejection},
    http::StatusCode,
    routing::{get, post},
};
use rustix::fs::{AtFlags, Dir, Mode, OFlags, RenameFlags, openat, renameat_with, unlinkat};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::File,
    io::{Read, Write},
    os::unix::fs::MetadataExt,
    path::Path,
};
use utoipa::ToSchema;

const DIRECTORY: &str = "private-strategies";
pub const CAPACITY: usize = 512;

#[derive(Debug, PartialEq)]
pub enum LibraryError {
    Storage,
    Conflict,
    Full,
    Missing,
}

impl LibraryError {
    pub fn code(self) -> &'static str {
        match self {
            Self::Conflict => "paper_version_conflict",
            Self::Missing => "paper_version_missing",
            Self::Full => "paper_library_full",
            Self::Storage => "paper_storage",
        }
    }

    fn api(self) -> ApiError {
        match self {
            Self::Storage => error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "paper_storage",
                "Cannot verify the private strategy library",
            ),
            Self::Conflict => error(
                StatusCode::CONFLICT,
                "paper_version_conflict",
                "This paper strategy version already has different content",
            ),
            Self::Full => error(
                StatusCode::CONFLICT,
                "paper_library_full",
                "Private strategy library is full",
            ),
            Self::Missing => error(
                StatusCode::NOT_FOUND,
                "paper_version_missing",
                "No registered paper strategy version",
            ),
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Receipt {
    verified_at_ms: i64,
    objects: BTreeSet<String>,
}

#[derive(Serialize, ToSchema)]
pub struct PaperStrategyIndex {
    pub items: Vec<PaperStrategyVersion>,
}

fn read_private(dir: &File, name: &str, max_bytes: usize) -> Result<Option<Vec<u8>>, LibraryError> {
    let file = match openat(
        dir,
        name,
        OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NONBLOCK | OFlags::NOFOLLOW,
        Mode::empty(),
    ) {
        Ok(fd) => File::from(fd),
        Err(rustix::io::Errno::NOENT) => return Ok(None),
        Err(_) => return Err(LibraryError::Storage),
    };
    let meta = file.metadata().map_err(|_| LibraryError::Storage)?;
    if !meta.is_file()
        || meta.uid() != rustix::process::geteuid().as_raw()
        || meta.nlink() != 1
        || meta.mode() & 0o777 != 0o600
        || meta.len() > max_bytes as u64
    {
        return Err(LibraryError::Storage);
    }
    let mut bytes = Vec::new();
    file.take(max_bytes as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| LibraryError::Storage)?;
    if bytes.len() as u64 != meta.len() {
        return Err(LibraryError::Storage);
    }
    Ok(Some(bytes))
}

fn read_receipt(dir: &File) -> Option<Receipt> {
    // A missing or interrupted receipt cannot grant a verification timestamp.
    let bytes = read_private(dir, ".verified", 65536).ok()??;
    let receipt: Receipt = serde_json::from_slice(&bytes).ok()?;
    (receipt.verified_at_ms > 0
        && receipt.verified_at_ms <= chrono::Utc::now().timestamp_millis()
        && receipt.objects.len() <= CAPACITY)
        .then_some(receipt)
}

type Index = BTreeMap<(String, String), PaperStrategyPreview>;

fn catalog(dir: &File) -> Result<Index, LibraryError> {
    let mut all = Index::new();
    let receipt = read_receipt(dir);
    for row in Dir::read_from(dir).map_err(|_| LibraryError::Storage)? {
        let entry = row.map_err(|_| LibraryError::Storage)?;
        let name = entry
            .file_name()
            .to_str()
            .map_err(|_| LibraryError::Storage)?;
        if name.starts_with('.') {
            continue;
        }
        let hash = name.strip_suffix(".json").ok_or(LibraryError::Storage)?;
        if hash.len() != 64 || all.len() >= CAPACITY {
            return Err(LibraryError::Storage);
        }
        let bytes = read_private(dir, name, PAPER_MAX_BYTES)?.ok_or(LibraryError::Storage)?;
        let mut item =
            compile_paper(&bytes, InputFormat::Json).map_err(|_| LibraryError::Storage)?;
        if item.canonical.as_bytes() != bytes || item.strategy.content_sha256 != hash {
            return Err(LibraryError::Storage);
        }
        item.strategy.verified_at_ms = receipt
            .as_ref()
            .filter(|r| r.objects.contains(hash))
            .map(|r| r.verified_at_ms);
        let key = (item.strategy.id.clone(), item.strategy.version.clone());
        if all.insert(key, item).is_some() {
            return Err(LibraryError::Conflict);
        }
    }
    Ok(all)
}

fn load(root: &Path) -> Result<Index, LibraryError> {
    let Some(dir) = read_store::private_directory(root, Path::new(DIRECTORY), false)
        .map_err(|_| LibraryError::Storage)?
    else {
        return Ok(Index::new());
    };
    dir.lock_shared().map_err(|_| LibraryError::Storage)?;
    catalog(&dir)
}

pub fn index(root: &Path) -> Result<PaperStrategyIndex, LibraryError> {
    Ok(PaperStrategyIndex {
        items: load(root)?.into_values().map(|p| p.strategy).collect(),
    })
}

pub fn get_version(
    root: &Path,
    id: &str,
    version: &str,
) -> Result<PaperStrategyPreview, LibraryError> {
    load(root)?
        .remove(&(id.to_owned(), version.to_owned()))
        .ok_or(LibraryError::Missing)
}

pub fn store(
    root: &Path,
    document: PaperStrategyPreview,
) -> Result<PaperStrategyVersion, LibraryError> {
    let dir = read_store::private_directory(root, Path::new(DIRECTORY), true)
        .map_err(|_| LibraryError::Storage)?
        .ok_or(LibraryError::Storage)?;
    // Check the version key under the same cross-process lock as the rename.
    dir.lock().map_err(|_| LibraryError::Storage)?;
    let mut all = catalog(&dir)?;
    let item = document.strategy;
    if let Some(existing) = all.remove(&(item.id.clone(), item.version.clone())) {
        return if existing.canonical == document.canonical {
            dir.sync_all().map_err(|_| LibraryError::Storage)?;
            Ok(existing.strategy)
        } else {
            Err(LibraryError::Conflict)
        };
    }
    if all.len() == CAPACITY {
        return Err(LibraryError::Full);
    }
    let name = format!("{}.json", item.content_sha256);
    let mut nonce = [0; 16];
    getrandom::fill(&mut nonce).map_err(|_| LibraryError::Storage)?;
    let tmp = format!(".incoming-{:032x}", u128::from_le_bytes(nonce));
    let fd = openat(
        &dir,
        &tmp,
        OFlags::CREATE | OFlags::EXCL | OFlags::WRONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::RUSR | Mode::WUSR,
    )
    .map_err(|_| LibraryError::Storage)?;
    let mut file = File::from(fd);
    if file
        .write_all(document.canonical.as_bytes())
        .and_then(|_| file.sync_all())
        .is_err()
        || renameat_with(&dir, &tmp, &dir, &name, RenameFlags::NOREPLACE).is_err()
    {
        let _ = unlinkat(&dir, &tmp, AtFlags::empty());
        return Err(LibraryError::Storage);
    }
    dir.sync_all().map_err(|_| LibraryError::Storage)?;
    Ok(item)
}

// A derived struct also accepts positional arrays, and a unit enum accepts
// externally tagged objects. Require the exact HTTP envelope before compiling.
// Read the raw JSON directly so duplicate fields cannot collapse into a map.
type Body = Result<Json<Box<RawValue>>, JsonRejection>;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PaperRequest {
    format: String,
    content: String,
}

async fn prepare(body: Body) -> Result<PaperStrategyPreview, ApiError> {
    let invalid = || crate::jobs::invalid("Invalid paper strategy document");
    let Json(raw) = body.map_err(|_| invalid())?;
    if !raw.get().trim_start().starts_with('{') {
        return Err(invalid());
    }
    let doc: PaperRequest = serde_json::from_str(raw.get()).map_err(|_| invalid())?;
    let format = match doc.format.as_str() {
        "yaml" => InputFormat::Yaml,
        "json" => InputFormat::Json,
        _ => return Err(invalid()),
    };
    tokio::task::spawn_blocking(move || {
        compile_paper(doc.content.as_bytes(), format)
            .map_err(|d| diagnostic_error(StatusCode::UNPROCESSABLE_ENTITY, d))
    })
    .await
    .map_err(|_| LibraryError::Storage.api())?
}

async fn run<T: Send + 'static>(
    op: impl FnOnce() -> Result<T, LibraryError> + Send + 'static,
) -> Result<Json<T>, ApiError> {
    tokio::task::spawn_blocking(op)
        .await
        .map_err(|_| LibraryError::Storage.api())?
        .map(Json)
        .map_err(LibraryError::api)
}

/// Validate without storing, activating, or connecting to a broker.
#[utoipa::path(post, path="/api/v1/paper-strategies/validate", operation_id="validate_paper_strategy",
    request_body=StrategyDocument, responses((status=200,body=PaperStrategyPreview),
    (status=422,body=ErrorBody),(status=500,body=ErrorBody)))]
pub(crate) async fn validate(body: Body) -> Result<Json<PaperStrategyPreview>, ApiError> {
    prepare(body).await.map(Json)
}

/// Register a version locally. Repeating the same canonical content is idempotent.
#[utoipa::path(post, path="/api/v1/paper-strategies", operation_id="register_paper_strategy",
    request_body=StrategyDocument, responses((status=200,body=PaperStrategyVersion),
    (status=409,body=ErrorBody),(status=422,body=ErrorBody),(status=500,body=ErrorBody)))]
pub(crate) async fn register(
    State(s): State<AppState>,
    body: Body,
) -> Result<Json<PaperStrategyVersion>, ApiError> {
    let plan = prepare(body).await?;
    run(move || store(&s.data_root, plan)).await
}

#[utoipa::path(get, path="/api/v1/paper-strategies", operation_id="paper_strategy_versions",
    responses((status=200,body=PaperStrategyIndex),(status=409,body=ErrorBody),(status=500,body=ErrorBody)))]
pub(crate) async fn versions(
    State(s): State<AppState>,
) -> Result<Json<PaperStrategyIndex>, ApiError> {
    run(move || index(&s.data_root)).await
}

#[utoipa::path(get, path="/api/v1/paper-strategies/{id}/versions/{version}", operation_id="paper_strategy_version",
    params(("id"=String,Path),("version"=String,Path)), responses((status=200,body=PaperStrategyPreview),
    (status=404,body=ErrorBody),(status=409,body=ErrorBody),(status=422,body=ErrorBody),(status=500,body=ErrorBody)))]
pub(crate) async fn version(
    State(s): State<AppState>,
    RoutePath((id, version)): RoutePath<(String, String)>,
) -> Result<Json<PaperStrategyPreview>, ApiError> {
    if !valid_strategy_version(&id, &version) || id.len() > 96 {
        return Err(crate::jobs::invalid("Invalid paper strategy reference"));
    }
    run(move || get_version(&s.data_root, &id, &version)).await
}

pub(crate) fn routes() -> Router<AppState> {
    Router::new()
        .route("/api/v1/paper-strategies", get(versions).post(register))
        .route("/api/v1/paper-strategies/validate", post(validate))
        .route(
            "/api/v1/paper-strategies/{id}/versions/{version}",
            get(version),
        )
}
