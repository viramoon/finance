//! Offline builders for pre-Drive ledgers, compiled only into unit tests.
//! No fixture route or writer is linked into the API or CLI.
use super::*;
use axum::extract::{DefaultBodyLimit, rejection::JsonRejection};
use axum::routing::post;
use rusqlite::TransactionBehavior;
use serde_json::value::RawValue;

#[path = "fixtures/legacy.rs"]
mod legacy;
#[path = "fixtures/matrix.rs"]
mod matrix;

const MAX_DOC_BYTES: usize = v4::MAX_V4_BYTES + 4096;

#[derive(Deserialize, Serialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct StudyDocument {
    /// Strict JSON, never a program or an executable archive.
    pub content: String,
}

#[derive(Deserialize, Serialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct StudyControl {
    pub digest: String,
    pub expected_revision: u32,
    /// pause, resume, cancel, priority or lower_budget
    pub action: String,
    /// Zero for state changes. A budget change can only reduce total attempts.
    pub value: u32,
}

fn preview_inner(body: &str) -> Result<StudyPreview> {
    let doc: StudyDocument = object_bounded(body, MAX_DOC_BYTES)?;
    let (r, p) = compile_any(&doc.content)?;
    if r.expires_at() <= chrono::Utc::now().timestamp() {
        return Err(Problem::Invalid);
    }
    Ok(p)
}

type Body = std::result::Result<Json<Box<RawValue>>, JsonRejection>;
fn raw(body: Body) -> std::result::Result<String, ApiError> {
    body.map(|Json(b)| b.get().to_owned())
        .map_err(|_| Problem::Invalid.api())
}
pub(crate) async fn preview(body: Body) -> std::result::Result<Json<StudyPreview>, ApiError> {
    preview_inner(&raw(body)?).map(Json).map_err(Problem::api)
}
pub(crate) async fn register(
    State(s): State<AppState>,
    body: Body,
) -> std::result::Result<Json<StudyEntry>, ApiError> {
    let data = raw(body)?;
    blocking(move || register_record(&s.research_root, &data)).await
}
pub(crate) async fn control(
    State(s): State<AppState>,
    body: Body,
) -> std::result::Result<Json<StudyEntry>, ApiError> {
    let data = raw(body)?;
    blocking(move || control_record(&s.research_root, object(&data)?)).await
}

fn router(state: AppState) -> Router {
    Router::new()
        .route("/api/v1/research/plans", get(index).post(register))
        .route("/api/v1/research/plans/preview", post(preview))
        .route("/api/v1/research/plans/control", post(control))
        .layer(DefaultBodyLimit::max(MAX_DOC_BYTES))
        .layer(axum::middleware::from_fn(crate::private_read))
        .with_state(state)
}

fn database(root: &Path) -> Result<Connection> {
    if !root.is_absolute() {
        return Err(Problem::Unavailable);
    }
    let _dir = read_store::private_directory(root, Path::new(DIR), true)
        .map_err(|_| Problem::Unavailable)?
        .ok_or(Problem::Unavailable)?;
    let db = read_store::open_queue(root, Path::new(DB)).map_err(|_| Problem::Unavailable)?;
    db.execute_batch(include_str!("../../../../sql/research-requests.sql"))?;
    Ok(db)
}

fn fixture(root: &Path, op: &str, bytes: &str) -> serde_json::Value {
    match op {
        "preview" => serde_json::to_value(preview_inner(bytes).unwrap()),
        "register" => serde_json::to_value(register_record(root, bytes).unwrap()),
        "list" => serde_json::to_value(super::super::list(root).unwrap()),
        "control" => serde_json::to_value(control_record(root, object(bytes).unwrap()).unwrap()),
        _ => panic!("invalid fixture operation"),
    }
    .unwrap()
}
fn register_record(root: &Path, body: &str) -> Result<StudyEntry> {
    let doc: StudyDocument = object_bounded(body, MAX_DOC_BYTES)?;
    let (r, plan) = compile_any(&doc.content)?;
    if r.expires_at() <= chrono::Utc::now().timestamp() {
        // Allow reconciliation of a lost receipt, never create an expired inbox.
        return match open(root)? {
            Some(db) => match load(&db, &plan.digest) {
                Err(Problem::Missing) => Err(Problem::Invalid),
                other => other,
            },
            None => Err(Problem::Invalid),
        };
    }
    let mut db = database(root)?;
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let existing: Option<String> = tx
        .query_row(
            "SELECT digest FROM requests WHERE research_id=?1 AND version=?2",
            params![plan.research_id, plan.version],
            |row| row.get(0),
        )
        .optional()?;
    match existing {
        Some(key) if key != plan.digest => return Err(Problem::Conflict),
        Some(_) => {}
        None => {
            let now = chrono::Utc::now().timestamp();
            if r.expires_at() <= now {
                return Err(Problem::Invalid);
            }
            if tx.query_row("SELECT count(*) FROM requests", [], |row| {
                row.get::<_, i64>(0)
            })? >= CAPACITY
            {
                return Err(Problem::Conflict);
            }
            tx.execute("INSERT INTO requests(digest,research_id,version,canonical,created) VALUES(?1,?2,?3,?4,?5)",params![plan.digest,plan.research_id,plan.version,plan.canonical,now])?;
        }
    }
    let entry = load(&tx, &plan.digest)?;
    tx.commit()?;
    Ok(entry)
}

fn control_record(root: &Path, c: StudyControl) -> Result<StudyEntry> {
    if !hash_ok(&c.digest)
        || c.expected_revision >= MAX_CHANGES
        || !matches!(
            c.action.as_str(),
            "pause" | "resume" | "cancel" | "lower_budget" | "priority"
        )
    {
        return Err(Problem::Invalid);
    }
    let mut db = database(root)?;
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let mut entry = load(&tx, &c.digest)?;
    if let Some(old) = entry.actions.get(c.expected_revision as usize) {
        if (old.action.as_str(), old.value) == (c.action.as_str(), c.value) {
            return Ok(entry);
        }
        return Err(Problem::Conflict);
    }
    let now = chrono::Utc::now().timestamp();
    if now >= compile_any(&entry.plan.canonical)?.0.expires_at()
        && !matches!(c.action.as_str(), "cancel" | "pause" | "lower_budget")
    {
        return Err(Problem::Conflict);
    }
    entry.apply(StudyAction {
        revision: c.expected_revision + 1,
        action: c.action.clone(),
        value: c.value,
        created: now,
    })?;
    tx.execute(
        "INSERT INTO controls(digest,revision,action,value,created) VALUES(?1,?2,?3,?4,?5)",
        params![c.digest, entry.revision, c.action, c.value, now],
    )?;
    tx.commit()?;
    Ok(entry)
}
