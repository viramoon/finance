//! Filter and page the three existing read sources. Descriptive sidecars
//! can enrich a visible plan but never create one or affect its signature.
use super::*;
use crate::{read_store, read_values::display_text, research_index::ResearchObjectRef};
use std::{collections::BTreeSet, io::Read, os::unix::fs::MetadataExt};

#[derive(Default, Deserialize, utoipa::IntoParams)]
#[serde(deny_unknown_fields)]
#[into_params(parameter_in=Query)]
pub struct StudyQuery {
    pub schema: Option<String>,
    pub state: Option<String>,
    pub study_id: Option<String>,
    #[param(minimum = 1, maximum = 64)]
    pub limit: Option<u16>,
    /// Opaque cursor tied to the same schema, state and study filters.
    pub after: Option<String>,
}

fn study_id(value: &str) -> bool {
    display_text(value, 64)
        && value.as_bytes()[0].is_ascii_alphanumeric()
        && value
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'_' | b'-'))
}

impl StudyQuery {
    fn valid(&self) -> bool {
        self.limit.is_none_or(|n| (1..=64).contains(&n))
            && self.after.as_deref().is_none_or(hash_ok)
            && self.study_id.as_deref().is_none_or(study_id)
            && self.schema.as_deref().is_none_or(|s| {
                matches!(
                    s,
                    "research.v2" | "research.v3" | "research.v4" | "colab-task.v1"
                )
            })
            && self.state.as_deref().is_none_or(|s| {
                matches!(s, "active" | "paused" | "cancelled") || drive::valid_state(s)
            })
    }
    fn cursor(&self, digest: &str) -> String {
        let mut hash = Sha256::new();
        for value in [&self.schema, &self.state, &self.study_id] {
            hash.update(value.as_deref().unwrap_or(""));
            hash.update([0]);
        }
        hash.update(digest);
        format!("{:x}", hash.finalize())
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Metadata {
    schema: String,
    plan_digest: String,
    study_id: Option<String>,
    round_number: Option<u32>,
    parent_plan_digest: Option<String>,
    title: Option<String>,
    hypothesis_summary: Option<String>,
}

impl Metadata {
    fn valid(&self, key: &str) -> bool {
        self.schema == "study-metadata.v1"
            && self.plan_digest == key
            && self.study_id.is_some() == self.round_number.is_some()
            && self.study_id.as_deref().is_none_or(study_id)
            && self.round_number.is_none_or(|n| (1..=999_999).contains(&n))
            && self
                .parent_plan_digest
                .as_deref()
                .is_none_or(|s| s != key && hash_ok(s))
            && self.title.as_deref().is_none_or(|s| display_text(s, 160))
            && self
                .hypothesis_summary
                .as_deref()
                .is_none_or(|s| display_text(s, 512))
    }
}

/// Only fixed, private publication directories and digest keys. Optional,
/// corrupt or inaccessible evidence is isolated from other valid requests.
pub(super) fn read(root: &Path, directory: &str, key: &str, max: usize) -> Option<String> {
    if !hash_ok(key) {
        return None;
    }
    let dir = Path::new(directory);
    let _lock = read_store::private_directory(root, dir, false).ok()??;
    let path = dir.join(format!("{key}.json"));
    let file = read_store::open_file(root, &path).ok()??;
    let meta = file.metadata().ok()?;
    if meta.uid() != rustix::process::geteuid().as_raw()
        || meta.mode() & 0o077 != 0
        || meta.nlink() != 1
        || meta.len() > max as u64
    {
        return None;
    }
    let mut text = String::new();
    file.take(max as u64 + 1).read_to_string(&mut text).ok()?;
    (text.len() <= max).then_some(text)
}

pub(super) fn keys(root: &Path, directory: &str) -> Result<BTreeSet<String>> {
    let Ok(Some(dir)) = read_store::private_directory(root, Path::new(directory), false) else {
        return Ok(BTreeSet::new());
    };
    let entries = rustix::fs::Dir::read_from(&dir).map_err(|_| Problem::Unavailable)?;
    let mut keys = BTreeSet::new();
    for entry in entries {
        let entry = entry.map_err(|_| Problem::Unavailable)?;
        if let Ok(name) = entry.file_name().to_str()
            && let Some(key) = name.strip_suffix(".json")
            && hash_ok(key)
        {
            keys.insert(key.to_owned());
        }
    }
    Ok(keys)
}

impl StudyEntry {
    pub(super) fn bind_reference(&mut self) {
        let key = &self.plan.digest;
        let mut reference = ResearchObjectRef {
            kind: "study_plan".to_owned(),
            id: self.plan.request_id.as_ref().map_or_else(
                || self.plan.research_id.clone(),
                |id| format!("plans/{}/{id}", self.plan.research_id),
            ),
            version: self.plan.version.to_string(),
            digest: format!("sha256:{key}"),
        };
        // Legacy Drive names may contain capitals. Never coalesce names by
        // lowercasing them; keep the original public task name in the preview.
        if !reference.valid() {
            reference.id = format!("drive/{key}");
        }
        self.object_ref = reference.valid().then_some(reference);
    }
    fn decorate(&mut self, root: &Path) {
        let key = &self.plan.digest;
        if let Some(text) = read(root, "plan-metadata", key, MAX_BYTES)
            && let Ok(meta) = object::<Metadata>(&text)
            && meta.valid(key)
        {
            self.study_id = meta.study_id;
            self.round_number = meta.round_number;
            self.parent_plan_digest = meta.parent_plan_digest;
            self.title = meta.title;
            self.hypothesis_summary = meta.hypothesis_summary;
        }
    }
}

pub(super) fn page(root: &Path, query: StudyQuery) -> Result<StudyIndex> {
    if !query.valid() {
        return Err(Problem::Query);
    }
    let limit = usize::from(query.limit.unwrap_or(64));
    let mut page = StudyIndex::default();
    let mut seeking = query.after.is_some();
    let mut seen = std::collections::BTreeSet::new();
    let reports = reports::Reports::new(root);
    let mut bytes = 0;
    let mut accept = |mut item: StudyEntry| -> Result<bool> {
        if !seen.insert(item.plan.digest.clone()) {
            return Ok(true);
        }
        if seeking {
            if query.after.as_ref() == Some(&query.cursor(&item.plan.digest)) {
                seeking = false;
            }
            return Ok(true);
        }
        if query.state.as_ref().is_some_and(|s| s != &item.state) {
            return Ok(true);
        }
        if let Some(schema) = &query.schema {
            #[derive(Deserialize)]
            struct Schema {
                schema: String,
            }
            let body: Schema =
                serde_json::from_str(&item.plan.canonical).map_err(|_| Problem::Unavailable)?;
            if *schema != body.schema {
                return Ok(true);
            }
        }
        item.decorate(root);
        if query.study_id.is_some() && query.study_id != item.study_id {
            return Ok(true);
        }
        reports.enrich(&mut item);
        bytes += serde_json::to_vec(&item)
            .map_err(|_| Problem::Unavailable)?
            .len()
            + 1;
        if page.items.len() == limit || (!page.items.is_empty() && bytes > 8 * 1024 * 1024 - 256) {
            page.next_cursor = page.items.last().map(|row| query.cursor(&row.plan.digest));
            return Ok(false);
        }
        page.items.push(item);
        Ok(true)
    };
    if drive::visit(root, &mut accept)?
        && registry::visit(root, &mut accept)?
        && runtime::visit(root, &mut accept)?
    {
        reports.visit(&mut accept)?;
    }
    if seeking {
        return Err(Problem::Query);
    }
    Ok(page)
}
