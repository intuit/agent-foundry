//! In-memory projects, editable drafts and verification results.
//!
//! [`WorkspaceStore`] tracks file revisions for the optional project API.
//! Workflow staging and live preview bundles have separate stores.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::{Arc, RwLock};

use chrono::{DateTime, Utc};
use foundry_core::registry::sha256_hex;
use foundry_core::{FoundryError, Result};
use regex::Regex;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RevisionStatus {
    Candidate,
    CompileFailed,
    Previewable,
    DeepVerified,
    Published,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Project {
    pub id: String,
    pub owner_id: String,
    pub catalog_id: String,
    pub head: String,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Draft {
    pub id: String,
    pub project_id: String,
    pub owner_id: String,
    pub catalog_id: String,
    pub base_revision: String,
    pub head: String,
    pub last_good_revision: String,
    pub created_at: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub published: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Revision {
    pub id: String,
    pub project_id: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub draft_id: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub parent: String,
    pub catalog_id: String,
    pub status: RevisionStatus,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub diagnostics: Vec<Diagnostic>,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Diagnostic {
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub path: String,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub line: usize,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub column: usize,
    pub severity: String, // error | warning | info
    pub message: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub source: String, // compile | typecheck | lint | browser
}

fn is_zero(v: &usize) -> bool {
    *v == 0
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PatchSet {
    #[serde(default)]
    pub draft: String,
    #[serde(default)]
    pub owner_id: String,
    pub base_revision: String,
    #[serde(default)]
    pub idempotency_key: String,
    pub operations: Vec<PatchOp>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PatchOp {
    pub op: String, // create | patch | replace | delete
    pub path: String,
    #[serde(default)]
    pub expected_sha256: String,
    #[serde(default)]
    pub content: String,
    #[serde(default)]
    pub unified_diff: String,
    /// When `true`, `unified_diff` added lines preserve the exact `\r\n` vs `\n`
    /// line endings encoded in the diff bytes instead of normalizing to the
    /// source file's line endings.
    #[serde(default)]
    pub preserve_line_endings: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RevisionResult {
    pub previous_revision: String,
    pub revision: String,
    pub changed_files: Vec<String>,
    pub status: RevisionStatus,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub diagnostics: Vec<Diagnostic>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FileMeta {
    pub path: String,
    pub sha256: String,
    pub bytes: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FilePage {
    pub files: Vec<FileMeta>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub next_cursor: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FileContent {
    pub path: String,
    pub sha256: String,
    pub content: String,
    pub revision: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SearchMatch {
    pub path: String,
    pub line: usize,
    pub snippet: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SearchResults {
    pub matches: Vec<SearchMatch>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VerificationJob {
    pub id: String,
    pub draft_id: String,
    pub revision: String,
    pub status: String, // queued | running | passed | failed
    pub diagnostics: Vec<Diagnostic>,
    pub created_at: DateTime<Utc>,
    pub completed_at: Option<DateTime<Utc>>,
}

/// Soft cap on unpinned historical revisions retained per draft. Pinned
/// revisions (project heads and every draft's `head`, `last_good_revision`, and
/// `base_revision`) are never evicted and are bounded separately by
/// `MAX_DRAFTS_PER_PROJECT`.
const MAX_REVISIONS_PER_DRAFT: usize = 100;

/// Hard cap on active drafts per project, bounding the maximum number of pinned
/// base/head/last-good snapshots that can accumulate across drafts.
const MAX_DRAFTS_PER_PROJECT: usize = 100;

/// Hard cap on retained closed (published) draft records per project.
const MAX_CLOSED_DRAFTS_PER_PROJECT: usize = 64;

/// Hard cap on unpinned historical published project revisions retained per project.
const MAX_PUBLISHED_REVISIONS_PER_PROJECT: usize = 64;

/// Hard cap on retained verification jobs per project.
const MAX_VERIFICATIONS_PER_PROJECT: usize = 128;

/// Hard cap on retained evicted idempotency tombstones (FIFO-bounded).
/// Note: patches that specify a non-empty `base_revision` are additionally
/// rejected by optimistic concurrency once `draft.head` advances.
const MAX_EVICTED_IDEM_KEYS: usize = 4096;

struct IdempotencyEntry {
    payload_hash: String,
    result: RevisionResult,
}

/// Prepared, validated project whose ID is reserved in `pending_projects` but
/// not yet visible to dependent operations until companion ACL sharing succeeds.
pub struct PendingProject {
    project: Project,
    revision: Revision,
    files: BTreeMap<String, Arc<String>>,
}

impl PendingProject {
    pub fn id(&self) -> &str {
        &self.project.id
    }
}

/// Prepared, validated draft whose quota slot and `base_revision` are reserved
/// in `pending_drafts` but not yet visible until companion ACL sharing succeeds.
pub struct PendingDraft {
    draft: Draft,
}

impl PendingDraft {
    pub fn id(&self) -> &str {
        &self.draft.id
    }
}

struct PendingDraftPin {
    project_id: String,
    base_revision: String,
}

#[derive(Default)]
struct StoreState {
    projects: HashMap<String, Project>,
    /// Project IDs reserved while companion owner-grant creation is in flight.
    pending_projects: std::collections::HashSet<String>,
    /// Project IDs whose owner-grant creation failed without confirmed cleanup;
    /// blocked from reuse so a leftover grant can never authorize another owner.
    tainted_project_ids: std::collections::HashSet<String>,
    drafts: HashMap<String, Draft>,
    /// Drafts reserved while companion owner-grant creation is in flight.
    pending_drafts: HashMap<String, PendingDraftPin>,
    /// Chronological closed (published) draft IDs per project (FIFO-bounded).
    closed_draft_order: HashMap<String, VecDeque<String>>,
    /// Chronological published project head revisions per project (FIFO-bounded).
    project_published_history: HashMap<String, VecDeque<String>>,
    revisions: HashMap<String, Revision>,
    /// Compressed ancestry (`revision_id -> nearest retained/pinned ancestor`)
    /// updated via path splicing on eviction so metadata stays bounded while
    /// preserving exact ancestor reachability for publish/stale checks.
    parent_map: HashMap<String, Option<String>>,
    /// Reverse adjacency (`parent_id -> direct child revision_ids`) enabling
    /// O(out-degree) ancestry splicing on eviction.
    children_map: HashMap<String, Vec<String>>,
    /// Project ownership (`revision_id -> project_id`) for retained/pinned revisions.
    revision_projects: HashMap<String, String>,
    files: HashMap<String, BTreeMap<String, Arc<String>>>, // revision_id -> path -> shared content
    draft_revision_order: HashMap<String, VecDeque<String>>, // draft_id -> chronological revision IDs
    verifications: HashMap<String, VerificationJob>,
    /// Chronological verification job IDs per project (FIFO-bounded).
    project_verifications: HashMap<String, VecDeque<String>>,
    idempotency_results: HashMap<String, IdempotencyEntry>,
    /// Reverse index (`revision_id -> idempotency keys`) for O(1) eviction lookup.
    revision_idem_keys: HashMap<String, Vec<String>>,
    evicted_idempotency_keys: std::collections::HashSet<String>,
    evicted_idempotency_order: VecDeque<String>,
}

fn protected_revisions(s: &StoreState) -> std::collections::HashSet<String> {
    let mut protected: std::collections::HashSet<String> =
        s.projects.values().map(|p| p.head.clone()).collect();
    for other in s.drafts.values().filter(|d| !d.published) {
        protected.insert(other.head.clone());
        protected.insert(other.last_good_revision.clone());
        protected.insert(other.base_revision.clone());
    }
    for pending in s.pending_drafts.values() {
        protected.insert(pending.base_revision.clone());
    }
    protected
}

fn evict_revision_idem_keys(s: &mut StoreState, rev_id: &str) {
    if let Some(evicted_keys) = s.revision_idem_keys.remove(rev_id) {
        for k in evicted_keys {
            s.idempotency_results.remove(&k);
            if s.evicted_idempotency_keys.insert(k.clone()) {
                s.evicted_idempotency_order.push_back(k);
                while s.evicted_idempotency_order.len() > MAX_EVICTED_IDEM_KEYS {
                    if let Some(oldest) = s.evicted_idempotency_order.pop_front() {
                        s.evicted_idempotency_keys.remove(&oldest);
                    }
                }
            }
        }
    }
}

fn evict_revision(s: &mut StoreState, old_id: &str) {
    s.revisions.remove(old_id);
    s.files.remove(old_id);
    s.revision_projects.remove(old_id);
    // Splice `old_id` out of the ancestry graph so `parent_map` stays
    // bounded to retained/pinned revisions while preserving exact reachability.
    let parent_opt = s.parent_map.remove(old_id).flatten();
    if let Some(ref p) = parent_opt
        && let Some(siblings) = s.children_map.get_mut(p)
    {
        siblings.retain(|c| c != old_id);
        if siblings.is_empty() {
            s.children_map.remove(p);
        }
    }
    if let Some(children) = s.children_map.remove(old_id) {
        for child in children {
            if s.parent_map.contains_key(&child) {
                s.parent_map.insert(child.clone(), parent_opt.clone());
                if let Some(ref p) = parent_opt {
                    s.children_map.entry(p.clone()).or_default().push(child);
                }
            }
        }
    }
    evict_revision_idem_keys(s, old_id);
}

fn is_ancestor(
    parent_map: &HashMap<String, Option<String>>,
    descendant: &str,
    ancestor: &str,
) -> bool {
    let mut cur = Some(descendant);
    let mut visited = 0usize;
    while let Some(id) = cur {
        if id == ancestor {
            return true;
        }
        visited += 1;
        if visited > parent_map.len() + 1 {
            break;
        }
        cur = parent_map.get(id).and_then(|p| p.as_deref());
    }
    false
}

fn resolve_draft_revision<'a>(
    s: &'a StoreState,
    draft: &'a Draft,
    requested: Option<&'a str>,
) -> Result<&'a str> {
    let Some(rev_id) = requested.filter(|r| !r.is_empty()) else {
        return Ok(&draft.head);
    };
    if rev_id == draft.head {
        return Ok(rev_id);
    }
    let same_project = s
        .revision_projects
        .get(rev_id)
        .is_some_and(|p| p == &draft.project_id);
    if !same_project || !is_ancestor(&s.parent_map, &draft.head, rev_id) {
        return Err(FoundryError::NotFound(format!(
            "revision {rev_id:?} not found"
        )));
    }
    Ok(rev_id)
}

/// Thread-safe versioned Workspace API store (`/v1/projects`, `/v1/drafts`, `/v1/verifications`).
pub struct WorkspaceStore {
    state: RwLock<StoreState>,
}

impl Default for WorkspaceStore {
    fn default() -> Self {
        Self::new()
    }
}

impl WorkspaceStore {
    pub fn new() -> Self {
        Self {
            state: RwLock::new(StoreState::default()),
        }
    }

    /// Validates inputs and reserves a project ID without exposing the project
    /// to dependent operations until `commit_pending_project` is called.
    pub fn prepare_project(
        &self,
        id: Option<String>,
        owner_id: String,
        catalog_id: String,
        files: HashMap<String, String>,
    ) -> Result<PendingProject> {
        let project_id = id
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| format!("prj_{}", &Uuid::new_v4().simple().to_string()[..16]));
        let rev_id = format!("rev_{}", &Uuid::new_v4().simple().to_string()[..16]);
        let now = Utc::now();

        let mut clean_files: BTreeMap<String, Arc<String>> = BTreeMap::new();
        for (p, c) in files {
            let norm = sanitize_path(&p)?;
            if clean_files.contains_key(&norm) {
                return Err(FoundryError::BadRequest(format!(
                    "duplicate file path after normalization: {norm:?}"
                )));
            }
            clean_files.insert(norm, Arc::new(c));
        }
        let diags = compile_check_shared(&clean_files);
        let status = if diags.iter().any(|d| d.severity == "error") {
            RevisionStatus::CompileFailed
        } else {
            RevisionStatus::Previewable
        };

        let rev = Revision {
            id: rev_id.clone(),
            project_id: project_id.clone(),
            draft_id: String::new(),
            parent: String::new(),
            catalog_id: catalog_id.clone(),
            status,
            diagnostics: diags,
            created_at: now,
        };
        let proj = Project {
            id: project_id.clone(),
            owner_id,
            catalog_id,
            head: rev_id,
            created_at: now,
        };

        let mut s = self.state.write().unwrap();
        if s.projects.contains_key(&project_id)
            || s.pending_projects.contains(&project_id)
            || s.tainted_project_ids.contains(&project_id)
        {
            return Err(FoundryError::Conflict(format!(
                "project {project_id:?} already exists"
            )));
        }
        s.pending_projects.insert(project_id);
        Ok(PendingProject {
            project: proj,
            revision: rev,
            files: clean_files,
        })
    }

    /// Makes a previously prepared project visible atomically after companion
    /// ACL sharing succeeds.
    pub fn commit_pending_project(&self, pending: PendingProject) -> Project {
        let mut s = self.state.write().unwrap();
        let pid = pending.project.id.clone();
        let rev_id = pending.revision.id.clone();
        s.pending_projects.remove(&pid);
        s.projects.insert(pid.clone(), pending.project.clone());
        s.revisions.insert(rev_id.clone(), pending.revision);
        s.parent_map.insert(rev_id.clone(), None);
        s.revision_projects.insert(rev_id.clone(), pid.clone());
        s.files.insert(rev_id.clone(), pending.files);
        s.project_published_history
            .entry(pid)
            .or_default()
            .push_back(rev_id);
        pending.project
    }

    /// Aborts a pending project reservation. When `release_id` is `false`
    /// (e.g. owner-grant cleanup could not be confirmed), the ID is marked
    /// tainted so another owner cannot reuse it while a leftover grant may exist.
    pub fn abort_pending_project(&self, project_id: &str, release_id: bool) {
        let mut s = self.state.write().unwrap();
        s.pending_projects.remove(project_id);
        if !release_id {
            s.tainted_project_ids.insert(project_id.to_string());
        }
    }

    pub fn create_project(
        &self,
        id: Option<String>,
        owner_id: String,
        catalog_id: String,
        files: HashMap<String, String>,
    ) -> Result<Project> {
        let pending = self.prepare_project(id, owner_id, catalog_id, files)?;
        Ok(self.commit_pending_project(pending))
    }

    pub fn get_project(&self, project_id: &str) -> Result<Project> {
        self.state
            .read()
            .unwrap()
            .projects
            .get(project_id)
            .cloned()
            .ok_or_else(|| FoundryError::NotFound(format!("project {project_id:?} not found")))
    }

    /// Validates quota and `base_revision` and reserves a draft slot without
    /// exposing the draft until companion ACL sharing succeeds.
    pub fn prepare_draft(
        &self,
        project_id: &str,
        owner_id: String,
        base_revision: Option<String>,
    ) -> Result<PendingDraft> {
        let mut s = self.state.write().unwrap();
        let proj =
            s.projects.get(project_id).cloned().ok_or_else(|| {
                FoundryError::NotFound(format!("project {project_id:?} not found"))
            })?;
        let open_draft_count = s
            .drafts
            .values()
            .filter(|d| d.project_id == proj.id && !d.published)
            .count();
        let pending_draft_count = s
            .pending_drafts
            .values()
            .filter(|p| p.project_id == proj.id)
            .count();
        if open_draft_count + pending_draft_count >= MAX_DRAFTS_PER_PROJECT {
            return Err(FoundryError::QuotaExceeded(format!(
                "project {:?} reached maximum active draft limit ({MAX_DRAFTS_PER_PROJECT})",
                proj.id
            )));
        }
        let base = base_revision
            .filter(|r| !r.is_empty())
            .unwrap_or_else(|| proj.head.clone());
        let same_project = s
            .revision_projects
            .get(&base)
            .is_some_and(|p| p == &proj.id);
        if !same_project
            || !s.revisions.contains_key(&base)
            || !s.files.contains_key(&base)
            || !is_ancestor(&s.parent_map, &proj.head, &base)
        {
            return Err(FoundryError::NotFound(format!(
                "base revision {base:?} not found"
            )));
        }
        let draft = Draft {
            id: format!("dft_{}", &Uuid::new_v4().simple().to_string()[..16]),
            project_id: proj.id.clone(),
            owner_id,
            catalog_id: proj.catalog_id,
            base_revision: base.clone(),
            head: base.clone(),
            last_good_revision: base.clone(),
            created_at: Utc::now(),
            published: false,
        };
        s.pending_drafts.insert(
            draft.id.clone(),
            PendingDraftPin {
                project_id: proj.id,
                base_revision: base,
            },
        );
        Ok(PendingDraft { draft })
    }

    /// Makes a previously prepared draft visible atomically after companion
    /// ACL sharing succeeds.
    pub fn commit_pending_draft(&self, pending: PendingDraft) -> Draft {
        let mut s = self.state.write().unwrap();
        s.pending_drafts.remove(&pending.draft.id);
        s.drafts
            .insert(pending.draft.id.clone(), pending.draft.clone());
        pending.draft
    }

    /// Aborts a pending draft reservation and frees its quota slot.
    pub fn abort_pending_draft(&self, draft_id: &str) {
        let mut s = self.state.write().unwrap();
        s.pending_drafts.remove(draft_id);
    }

    pub fn create_draft(
        &self,
        project_id: &str,
        owner_id: String,
        base_revision: Option<String>,
    ) -> Result<Draft> {
        let pending = self.prepare_draft(project_id, owner_id, base_revision)?;
        Ok(self.commit_pending_draft(pending))
    }

    pub fn get_draft(&self, draft_id: &str) -> Result<Draft> {
        self.state
            .read()
            .unwrap()
            .drafts
            .get(draft_id)
            .cloned()
            .ok_or_else(|| FoundryError::NotFound(format!("draft {draft_id:?} not found")))
    }

    pub fn list_files(
        &self,
        draft_id: &str,
        revision: Option<&str>,
        prefix: &str,
        cursor: &str,
        limit: usize,
    ) -> Result<FilePage> {
        let s = self.state.read().unwrap();
        let draft = s
            .drafts
            .get(draft_id)
            .ok_or_else(|| FoundryError::NotFound(format!("draft {draft_id:?} not found")))?;
        let rev_id = resolve_draft_revision(&s, draft, revision)?;
        let tree = s
            .files
            .get(rev_id)
            .ok_or_else(|| FoundryError::NotFound(format!("revision {rev_id:?} not found")))?;
        let limit = if limit == 0 { 200 } else { limit.min(1000) };

        let mut files = Vec::new();
        let mut next_cursor = String::new();
        for (path, content) in tree {
            if !prefix.is_empty() && !path.starts_with(prefix) {
                continue;
            }
            if !cursor.is_empty() && path.as_str() <= cursor {
                continue;
            }
            if files.len() == limit {
                next_cursor = files
                    .last()
                    .map(|f: &FileMeta| f.path.clone())
                    .unwrap_or_default();
                break;
            }
            files.push(FileMeta {
                path: path.clone(),
                sha256: sha256_hex(content.as_bytes()),
                bytes: content.len(),
            });
        }
        Ok(FilePage { files, next_cursor })
    }

    pub fn read_file(
        &self,
        draft_id: &str,
        revision: Option<&str>,
        path: &str,
    ) -> Result<FileContent> {
        let norm = sanitize_path(path)?;
        let s = self.state.read().unwrap();
        let draft = s
            .drafts
            .get(draft_id)
            .ok_or_else(|| FoundryError::NotFound(format!("draft {draft_id:?} not found")))?;
        let rev_id = resolve_draft_revision(&s, draft, revision)?;
        let tree = s
            .files
            .get(rev_id)
            .ok_or_else(|| FoundryError::NotFound(format!("revision {rev_id:?} not found")))?;
        let content = tree
            .get(&norm)
            .ok_or_else(|| FoundryError::NotFound(format!("file {norm:?} not found")))?;
        Ok(FileContent {
            path: norm,
            sha256: sha256_hex(content.as_bytes()),
            content: (**content).clone(),
            revision: rev_id.to_string(),
        })
    }

    pub fn snapshot_files(&self, draft_id: &str) -> Result<BTreeMap<String, String>> {
        let s = self.state.read().unwrap();
        let draft = s
            .drafts
            .get(draft_id)
            .ok_or_else(|| FoundryError::NotFound(format!("draft {draft_id:?} not found")))?;
        let tree = s
            .files
            .get(&draft.head)
            .ok_or_else(|| FoundryError::NotFound("head revision missing".into()))?;
        Ok(tree
            .iter()
            .map(|(k, v)| (k.clone(), (**v).clone()))
            .collect())
    }

    pub fn search(
        &self,
        draft_id: &str,
        revision: Option<&str>,
        query: &str,
        limit: usize,
    ) -> Result<SearchResults> {
        let s = self.state.read().unwrap();
        let draft = s
            .drafts
            .get(draft_id)
            .ok_or_else(|| FoundryError::NotFound(format!("draft {draft_id:?} not found")))?;
        let rev_id = resolve_draft_revision(&s, draft, revision)?;
        let tree = s
            .files
            .get(rev_id)
            .ok_or_else(|| FoundryError::NotFound(format!("revision {rev_id:?} not found")))?;
        let limit = if limit == 0 { 50 } else { limit.min(500) };
        let needle = query.to_ascii_lowercase();
        let mut matches = Vec::new();
        for (path, content) in tree {
            for (idx, line) in content.lines().enumerate() {
                if line.to_ascii_lowercase().contains(&needle) {
                    matches.push(SearchMatch {
                        path: path.clone(),
                        line: idx + 1,
                        snippet: line.chars().take(200).collect(),
                    });
                    if matches.len() >= limit {
                        return Ok(SearchResults { matches });
                    }
                }
            }
        }
        Ok(SearchResults { matches })
    }

    /// Atomically applies a multi-file `PatchSet` against `base_revision` with
    /// optimistic concurrency + per-file `expected_sha256` CAS + idempotency key.
    pub fn apply_patch(&self, patch: PatchSet) -> Result<RevisionResult> {
        if !patch.idempotency_key.is_empty() && patch.base_revision.trim().is_empty() {
            return Err(FoundryError::BadRequest(
                "idempotency_key requires a non-empty base_revision so expired retries cannot overwrite newer edits".into(),
            ));
        }
        let mut s = self.state.write().unwrap();
        let payload_hash = sha256_hex(
            &serde_json::to_vec(&(&patch.base_revision, &patch.operations)).unwrap_or_default(),
        );
        let idem_key = if patch.idempotency_key.is_empty() {
            None
        } else {
            Some(format!("{}:{}", patch.draft, patch.idempotency_key))
        };
        if let Some(ref key) = idem_key {
            if let Some(prev) = s.idempotency_results.get(key) {
                if prev.payload_hash != payload_hash {
                    return Err(FoundryError::Conflict(format!(
                        "idempotency_key {:?} was already used with a different patch payload",
                        patch.idempotency_key
                    )));
                }
                return Ok(prev.result.clone());
            }
            if s.evicted_idempotency_keys.contains(key) {
                return Err(FoundryError::Conflict(format!(
                    "idempotency_key {:?} was already committed and its replay entry has been evicted",
                    patch.idempotency_key
                )));
            }
        }
        let draft =
            s.drafts.get(&patch.draft).cloned().ok_or_else(|| {
                FoundryError::NotFound(format!("draft {:?} not found", patch.draft))
            })?;
        if draft.published {
            return Err(FoundryError::Conflict(format!(
                "draft {:?} is already published and closed; create a new draft to make further edits",
                patch.draft
            )));
        }
        if !patch.base_revision.is_empty() && patch.base_revision != draft.head {
            return Err(FoundryError::Conflict(format!(
                "base_revision {:?} does not match current head {:?}",
                patch.base_revision, draft.head
            )));
        }
        // Shallow clone of BTreeMap<String, Arc<String>> shares unchanged file contents.
        // Distinguish a missing head tree from a genuinely stored empty tree.
        let mut next_files = s.files.get(&draft.head).cloned().ok_or_else(|| {
            FoundryError::NotFound(format!(
                "head revision {:?} file tree not found",
                draft.head
            ))
        })?;

        let mut changed = Vec::new();
        for op in &patch.operations {
            let norm = sanitize_path(&op.path)?;
            if !op.expected_sha256.is_empty() {
                let actual = next_files
                    .get(&norm)
                    .map(|c| sha256_hex(c.as_bytes()))
                    .unwrap_or_default();
                if actual != op.expected_sha256 {
                    return Err(FoundryError::Conflict(format!(
                        "sha256 mismatch for {norm:?}: expected {}, got {actual}",
                        op.expected_sha256
                    )));
                }
            }
            match op.op.as_str() {
                "create" => {
                    if next_files.contains_key(&norm) {
                        return Err(FoundryError::Conflict(format!(
                            "file {norm:?} already exists"
                        )));
                    }
                    next_files.insert(norm.clone(), Arc::new(op.content.clone()));
                }
                "replace" => {
                    next_files.insert(norm.clone(), Arc::new(op.content.clone()));
                }
                "patch" => {
                    let cur = next_files.get(&norm).cloned().ok_or_else(|| {
                        FoundryError::NotFound(format!("file {norm:?} not found for patch"))
                    })?;
                    let patched = if !op.unified_diff.is_empty() {
                        apply_unified_diff_with_mode(
                            &cur,
                            &op.unified_diff,
                            op.preserve_line_endings,
                        )?
                    } else {
                        op.content.clone()
                    };
                    next_files.insert(norm.clone(), Arc::new(patched));
                }
                "delete" => {
                    if next_files.remove(&norm).is_none() {
                        return Err(FoundryError::NotFound(format!(
                            "file {norm:?} not found for delete"
                        )));
                    }
                }
                other => {
                    return Err(FoundryError::BadRequest(format!(
                        "unknown patch op {other:?}"
                    )));
                }
            }
            changed.push(norm);
        }

        let diags = compile_check_shared(&next_files);
        let has_err = diags.iter().any(|d| d.severity == "error");
        let status = if has_err {
            RevisionStatus::CompileFailed
        } else {
            RevisionStatus::Previewable
        };
        let new_rev_id = format!("rev_{}", &Uuid::new_v4().simple().to_string()[..16]);
        let rev = Revision {
            id: new_rev_id.clone(),
            project_id: draft.project_id.clone(),
            draft_id: draft.id.clone(),
            parent: draft.head.clone(),
            catalog_id: draft.catalog_id.clone(),
            status,
            diagnostics: diags.clone(),
            created_at: Utc::now(),
        };
        s.revisions.insert(new_rev_id.clone(), rev);
        s.parent_map
            .insert(new_rev_id.clone(), Some(draft.head.clone()));
        s.children_map
            .entry(draft.head.clone())
            .or_default()
            .push(new_rev_id.clone());
        s.revision_projects
            .insert(new_rev_id.clone(), draft.project_id.clone());
        s.files.insert(new_rev_id.clone(), next_files);

        let d = s.drafts.get_mut(&draft.id).unwrap();
        let prev = d.head.clone();
        d.head = new_rev_id.clone();
        if !has_err {
            d.last_good_revision = new_rev_id.clone();
        }

        // Build global pin set covering every project head, every open draft's
        // head/last_good_revision/base_revision, and every pending draft's base.
        let protected = protected_revisions(&s);

        // Enforce per-draft unpinned revision retention cap (`MAX_REVISIONS_PER_DRAFT`).
        // Pinned revisions are kept in the queue so they are reconsidered once
        // unpinned (and bounded globally via `MAX_DRAFTS_PER_PROJECT`).
        // Evicted revisions are spliced out of `parent_map`/`revision_projects`
        // so ancestry metadata stays bounded while preserving reachability.
        let mut evicted_ids = Vec::new();
        {
            let order = s.draft_revision_order.entry(draft.id.clone()).or_default();
            order.push_back(new_rev_id.clone());
            let mut unpinned_count = order.iter().filter(|id| !protected.contains(*id)).count();
            let mut kept_pinned = VecDeque::new();
            while unpinned_count > MAX_REVISIONS_PER_DRAFT {
                let Some(old_id) = order.pop_front() else {
                    break;
                };
                if protected.contains(&old_id) {
                    kept_pinned.push_back(old_id);
                } else {
                    unpinned_count -= 1;
                    evicted_ids.push(old_id);
                }
            }
            while let Some(pinned) = kept_pinned.pop_back() {
                order.push_front(pinned);
            }
        }
        for old_id in evicted_ids {
            evict_revision(&mut s, &old_id);
        }

        let res = RevisionResult {
            previous_revision: prev,
            revision: new_rev_id.clone(),
            changed_files: changed,
            status,
            diagnostics: diags,
        };
        if let Some(key) = idem_key {
            s.revision_idem_keys
                .entry(new_rev_id.clone())
                .or_default()
                .push(key.clone());
            s.idempotency_results.insert(
                key,
                IdempotencyEntry {
                    payload_hash,
                    result: res.clone(),
                },
            );
        }
        Ok(res)
    }

    pub fn verify_draft(&self, draft_id: &str) -> Result<VerificationJob> {
        let mut s = self.state.write().unwrap();
        let draft = s
            .drafts
            .get(draft_id)
            .cloned()
            .ok_or_else(|| FoundryError::NotFound(format!("draft {draft_id:?} not found")))?;
        let tree = s.files.get(&draft.head).cloned().ok_or_else(|| {
            FoundryError::NotFound(format!(
                "head revision {:?} file tree not found",
                draft.head
            ))
        })?;
        let diags = compile_check_shared(&tree);
        let failed = diags.iter().any(|d| d.severity == "error");
        let now = Utc::now();
        let job = VerificationJob {
            id: format!("job_{}", &Uuid::new_v4().simple().to_string()[..16]),
            draft_id: draft.id,
            revision: draft.head.clone(),
            status: if failed {
                "failed".into()
            } else {
                "passed".into()
            },
            diagnostics: diags,
            created_at: now,
            completed_at: Some(now),
        };
        if !failed
            && let Some(rev) = s.revisions.get_mut(&draft.head)
            && matches!(
                rev.status,
                RevisionStatus::Candidate | RevisionStatus::Previewable
            )
        {
            rev.status = RevisionStatus::DeepVerified;
        }
        s.verifications.insert(job.id.clone(), job.clone());
        let mut evicted_jobs = Vec::new();
        {
            let order = s.project_verifications.entry(draft.project_id).or_default();
            order.push_back(job.id.clone());
            while order.len() > MAX_VERIFICATIONS_PER_PROJECT {
                if let Some(old_job) = order.pop_front() {
                    evicted_jobs.push(old_job);
                }
            }
        }
        for old_job in evicted_jobs {
            s.verifications.remove(&old_job);
        }
        Ok(job)
    }

    pub fn get_verification(&self, job_id: &str) -> Result<VerificationJob> {
        self.state
            .read()
            .unwrap()
            .verifications
            .get(job_id)
            .cloned()
            .ok_or_else(|| FoundryError::NotFound(format!("verification {job_id:?} not found")))
    }

    pub fn publish_draft(&self, draft_id: &str) -> Result<Project> {
        let mut s = self.state.write().unwrap();
        let draft = s
            .drafts
            .get(draft_id)
            .cloned()
            .ok_or_else(|| FoundryError::NotFound(format!("draft {draft_id:?} not found")))?;
        let proj = s
            .projects
            .get(&draft.project_id)
            .cloned()
            .ok_or_else(|| FoundryError::NotFound("project not found".into()))?;
        let proj_head = proj.head.clone();

        if draft.published {
            if draft.head == proj_head {
                return Ok(proj);
            }
            return Err(FoundryError::Conflict(format!(
                "draft {draft_id:?} is already published and superseded by project head {proj_head:?}"
            )));
        }

        if let Some(rev) = s.revisions.get(&draft.head)
            && rev.status == RevisionStatus::CompileFailed
        {
            return Err(FoundryError::BadRequest(
                "cannot publish compile_failed revision".into(),
            ));
        }

        // Verify the current project head is an ancestor of draft.head using the
        // non-evicted `parent_map` so long drafts remain publishable while stale
        // divergent drafts are rejected with Conflict.
        if !is_ancestor(&s.parent_map, &draft.head, &proj_head) {
            return Err(FoundryError::Conflict(format!(
                "draft head {:?} is stale: project head {:?} is not in its ancestry",
                draft.head, proj_head
            )));
        }

        if let Some(rev) = s.revisions.get_mut(&draft.head) {
            rev.status = RevisionStatus::Published;
        }
        if let Some(d) = s.drafts.get_mut(draft_id) {
            d.published = true;
        }
        let updated_proj = {
            let p = s
                .projects
                .get_mut(&draft.project_id)
                .ok_or_else(|| FoundryError::NotFound("project not found".into()))?;
            p.head = draft.head.clone();
            p.clone()
        };

        // Record the published head in project history and bound closed-draft
        // metadata, intermediate snapshots, and replay entries so repeated
        // edit-and-publish cycles never grow unboundedly.
        {
            let hist = s
                .project_published_history
                .entry(draft.project_id.clone())
                .or_default();
            if hist.back().map(String::as_str) != Some(draft.head.as_str()) {
                hist.push_back(draft.head.clone());
            }
        }
        let mut evicted_closed_drafts = Vec::new();
        {
            let closed = s
                .closed_draft_order
                .entry(draft.project_id.clone())
                .or_default();
            closed.push_back(draft.id.clone());
            while closed.len() > MAX_CLOSED_DRAFTS_PER_PROJECT {
                if let Some(old_draft) = closed.pop_front() {
                    evicted_closed_drafts.push(old_draft);
                }
            }
        }
        for old_draft in evicted_closed_drafts {
            s.drafts.remove(&old_draft);
        }

        // Release replay entries on the closed draft's published head too.
        evict_revision_idem_keys(&mut s, &draft.head);

        let protected = protected_revisions(&s);
        let retained_published: std::collections::HashSet<String> = s
            .project_published_history
            .get(&draft.project_id)
            .into_iter()
            .flatten()
            .cloned()
            .collect();

        // Compact all intermediate revisions of the now-closed draft immediately.
        if let Some(order) = s.draft_revision_order.remove(draft_id) {
            for old_id in order {
                if !protected.contains(&old_id) && !retained_published.contains(&old_id) {
                    evict_revision(&mut s, &old_id);
                }
            }
        }

        // Bound retained historical published project heads per project while
        // keeping any revision still pinned by open/pending drafts or proj.head.
        let mut evicted_published = Vec::new();
        if let Some(hist) = s.project_published_history.get_mut(&draft.project_id) {
            let mut unpinned_count = hist.iter().filter(|id| !protected.contains(*id)).count();
            let mut kept_pinned = VecDeque::new();
            while unpinned_count > MAX_PUBLISHED_REVISIONS_PER_PROJECT {
                let Some(old_id) = hist.pop_front() else {
                    break;
                };
                if protected.contains(&old_id) {
                    kept_pinned.push_back(old_id);
                } else {
                    unpinned_count -= 1;
                    evicted_published.push(old_id);
                }
            }
            while let Some(pinned) = kept_pinned.pop_back() {
                hist.push_front(pinned);
            }
        }
        for old_id in evicted_published {
            evict_revision(&mut s, &old_id);
        }

        Ok(updated_proj)
    }
}

fn sanitize_path(p: &str) -> Result<String> {
    let trimmed = p.trim().trim_start_matches('/');
    if trimmed.is_empty() || trimmed.contains('\\') || trimmed.contains('\0') {
        return Err(FoundryError::BadRequest(format!("invalid file path {p:?}")));
    }
    for seg in trimmed.split('/') {
        if seg == ".." || seg == "." || seg.is_empty() {
            return Err(FoundryError::BadRequest(format!(
                "path traversal not allowed in {p:?}"
            )));
        }
    }
    Ok(trimmed.to_string())
}

struct LineWithEnding<'a> {
    text: &'a str,
    ending: &'a str,
}

fn split_lines_preserving_endings(s: &str) -> Vec<LineWithEnding<'_>> {
    if s.is_empty() {
        return Vec::new();
    }
    let bytes = s.as_bytes();
    let mut lines = Vec::new();
    let mut start = 0usize;
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i] == b'\n' {
            if i > start && bytes[i - 1] == b'\r' {
                lines.push(LineWithEnding {
                    text: &s[start..i - 1],
                    ending: "\r\n",
                });
            } else {
                lines.push(LineWithEnding {
                    text: &s[start..i],
                    ending: "\n",
                });
            }
            start = i + 1;
        }
        i += 1;
    }
    if start < bytes.len() {
        lines.push(LineWithEnding {
            text: &s[start..],
            ending: "",
        });
    }
    lines
}

#[cfg(test)]
fn apply_unified_diff(original: &str, diff: &str) -> Result<String> {
    apply_unified_diff_with_mode(original, diff, false)
}

fn apply_unified_diff_with_mode(
    original: &str,
    diff: &str,
    preserve_line_endings: bool,
) -> Result<String> {
    let orig_lines = split_lines_preserving_endings(original);
    let default_ending = orig_lines
        .iter()
        .find(|l| !l.ending.is_empty())
        .map(|l| l.ending)
        .unwrap_or("\n");
    let diff_lines = split_lines_preserving_endings(diff);

    let mut out: Vec<(String, &'static str)> = Vec::new();
    let mut orig_idx = 0usize;
    let mut in_hunk = false;
    let mut saw_any_hunk = false;
    let mut old_remaining = 0usize;
    let mut new_remaining = 0usize;
    let mut last_line_kind: Option<char> = None;
    let mut last_orig_ending: Option<&str> = None;
    let mut hunk_removed_ending: Option<&'static str> = None;
    let mut target_no_newline = false;
    let hunk_re = Regex::new(r"^@@ -(\d+)(?:,(\d+))? \+(\d+)(?:,(\d+))? @@").unwrap();

    let parse_coord = |raw: &str| -> Result<usize> {
        raw.parse::<usize>().map_err(|_| {
            FoundryError::BadRequest(format!("unified diff coordinate overflow: {raw:?}"))
        })
    };

    for dl in diff_lines {
        let line = dl.text;
        if line == r"\ No newline at end of file" {
            // Validate which side(s) this marker applies to.
            match last_line_kind {
                Some('-') => {
                    if last_orig_ending != Some("") {
                        return Err(FoundryError::Conflict(
                            "unified diff old-side no-newline marker mismatches terminated source line".into(),
                        ));
                    }
                }
                Some(' ') => {
                    if last_orig_ending != Some("") {
                        return Err(FoundryError::Conflict(
                            "unified diff context no-newline marker mismatches terminated source line".into(),
                        ));
                    }
                    if let Some(last) = out.last_mut() {
                        last.1 = "";
                    }
                    target_no_newline = true;
                }
                Some('+') => {
                    if let Some(last) = out.last_mut() {
                        last.1 = "";
                    }
                    target_no_newline = true;
                }
                _ => {
                    return Err(FoundryError::BadRequest(
                        "unexpected no-newline marker in unified diff".into(),
                    ));
                }
            }
            last_line_kind = None;
            last_orig_ending = None;
            continue;
        }
        if !in_hunk {
            if !saw_any_hunk && (line.starts_with("--- ") || line.starts_with("+++ ")) {
                continue;
            }
            if let Some(caps) = hunk_re.captures(line) {
                let start = parse_coord(&caps[1])?;
                old_remaining = match caps.get(2) {
                    Some(m) => parse_coord(m.as_str())?,
                    None => 1,
                };
                let new_start = parse_coord(&caps[3])?;
                new_remaining = match caps.get(4) {
                    Some(m) => parse_coord(m.as_str())?,
                    None => 1,
                };
                // Insertion-only hunks (`old_count == 0`) insert AFTER `start`.
                let target_idx = if old_remaining == 0 {
                    start
                } else {
                    start.saturating_sub(1)
                };
                if target_idx < orig_idx || target_idx > orig_lines.len() {
                    return Err(FoundryError::Conflict(format!(
                        "unified diff hunk target line {start} out of range"
                    )));
                }
                while orig_idx < target_idx {
                    if target_no_newline || out.last().is_some_and(|(_, end)| end.is_empty()) {
                        return Err(FoundryError::BadRequest(
                            "cannot append output line after unterminated line".into(),
                        ));
                    }
                    let ol = &orig_lines[orig_idx];
                    let ending = match ol.ending {
                        "\r\n" => "\r\n",
                        "\n" => "\n",
                        _ => "",
                    };
                    out.push((ol.text.to_string(), ending));
                    orig_idx += 1;
                }
                // Validate target start against output position per unified-diff
                // convention: empty target range (`new_count == 0`) uses `out.len()`,
                // non-empty target range uses 1-based `out.len() + 1`.
                let valid_new_start = if new_remaining == 0 {
                    new_start == out.len()
                } else {
                    new_start == out.len() + 1
                };
                if !valid_new_start {
                    return Err(FoundryError::Conflict(format!(
                        "unified diff target start +{new_start} does not match output position {}",
                        out.len() + 1
                    )));
                }
                saw_any_hunk = true;
                in_hunk = old_remaining > 0 || new_remaining > 0;
                last_line_kind = None;
                last_orig_ending = None;
                hunk_removed_ending = None;
                continue;
            }
            if saw_any_hunk {
                return Err(FoundryError::BadRequest(format!(
                    "unexpected trailing line after completed unified diff hunk: {line:?}"
                )));
            }
            continue;
        }
        if hunk_re.is_match(line) {
            return Err(FoundryError::BadRequest(
                "incomplete unified diff hunk before next hunk header".into(),
            ));
        }
        if let Some(rest) = line.strip_prefix(' ') {
            if old_remaining == 0 || new_remaining == 0 {
                return Err(FoundryError::BadRequest(
                    "unified diff hunk exceeds declared line counts".into(),
                ));
            }
            if target_no_newline || out.last().is_some_and(|(_, end)| end.is_empty()) {
                return Err(FoundryError::BadRequest(
                    "cannot append output line after unterminated line".into(),
                ));
            }
            if orig_idx >= orig_lines.len() || orig_lines[orig_idx].text != rest {
                return Err(FoundryError::Conflict(
                    "unified diff context mismatch".into(),
                ));
            }
            let orig_end = orig_lines[orig_idx].ending;
            let ending = match orig_end {
                "\r\n" => "\r\n",
                "\n" => "\n",
                _ => "",
            };
            out.push((orig_lines[orig_idx].text.to_string(), ending));
            orig_idx += 1;
            old_remaining -= 1;
            new_remaining -= 1;
            last_line_kind = Some(' ');
            last_orig_ending = Some(orig_end);
        } else if let Some(rest) = line.strip_prefix('-') {
            if old_remaining == 0 {
                return Err(FoundryError::BadRequest(
                    "unified diff hunk exceeds declared old line count".into(),
                ));
            }
            if orig_idx >= orig_lines.len() || orig_lines[orig_idx].text != rest {
                return Err(FoundryError::Conflict(
                    "unified diff removal mismatch".into(),
                ));
            }
            let orig_end = orig_lines[orig_idx].ending;
            hunk_removed_ending = match orig_end {
                "\r\n" => Some("\r\n"),
                "\n" => Some("\n"),
                _ => hunk_removed_ending,
            };
            orig_idx += 1;
            old_remaining -= 1;
            last_line_kind = Some('-');
            last_orig_ending = Some(orig_end);
        } else if let Some(rest) = line.strip_prefix('+') {
            if new_remaining == 0 {
                return Err(FoundryError::BadRequest(
                    "unified diff hunk exceeds declared new line count".into(),
                ));
            }
            if target_no_newline || out.last().is_some_and(|(_, end)| end.is_empty()) {
                return Err(FoundryError::Conflict(
                    "cannot insert line after unterminated preceding line".into(),
                ));
            }
            let ending = if preserve_line_endings {
                match dl.ending {
                    "\r\n" => "\r\n",
                    _ => "\n",
                }
            } else {
                match hunk_removed_ending.unwrap_or(default_ending) {
                    "\r\n" => "\r\n",
                    _ => "\n",
                }
            };
            out.push((rest.to_string(), ending));
            new_remaining -= 1;
            last_line_kind = Some('+');
            last_orig_ending = None;
        } else {
            return Err(FoundryError::BadRequest(format!(
                "unexpected line inside unified diff hunk: {line:?}"
            )));
        }
        if old_remaining == 0 && new_remaining == 0 {
            in_hunk = false;
        }
    }
    if in_hunk || old_remaining > 0 || new_remaining > 0 {
        return Err(FoundryError::BadRequest(
            "truncated unified diff hunk: remaining lines not supplied".into(),
        ));
    }
    while orig_idx < orig_lines.len() {
        if target_no_newline || out.last().is_some_and(|(_, end)| end.is_empty()) {
            return Err(FoundryError::BadRequest(
                "cannot append untouched suffix lines after unterminated line".into(),
            ));
        }
        let ol = &orig_lines[orig_idx];
        let ending = match ol.ending {
            "\r\n" => "\r\n",
            "\n" => "\n",
            _ => "",
        };
        out.push((ol.text.to_string(), ending));
        orig_idx += 1;
    }
    let mut result = String::new();
    for (text, ending) in out {
        result.push_str(&text);
        result.push_str(ending);
    }
    Ok(result)
}

/// Lightweight structural / import / JSON compile diagnostic check.
pub fn compile_check(files: &BTreeMap<String, String>) -> Vec<Diagnostic> {
    compile_check_iter(files.iter().map(|(k, v)| (k.as_str(), v.as_str())))
}

fn compile_check_shared(files: &BTreeMap<String, Arc<String>>) -> Vec<Diagnostic> {
    compile_check_iter(files.iter().map(|(k, v)| (k.as_str(), v.as_str())))
}

fn compile_check_iter<'a>(files: impl Iterator<Item = (&'a str, &'a str)>) -> Vec<Diagnostic> {
    let mut diags = Vec::new();
    for (path, content) in files {
        if path.ends_with(".json")
            && let Err(e) = serde_json::from_str::<serde_json::Value>(content)
        {
            diags.push(Diagnostic {
                path: path.to_string(),
                line: e.line(),
                column: e.column(),
                severity: "error".into(),
                message: format!("invalid JSON: {e}"),
                source: "compile".into(),
            });
        }
        if (path.ends_with(".ts")
            || path.ends_with(".tsx")
            || path.ends_with(".js")
            || path.ends_with(".jsx"))
            && content.contains("eval(")
        {
            diags.push(Diagnostic {
                path: path.to_string(),
                line: 1,
                column: 1,
                severity: "warning".into(),
                message: "avoid eval() in workspace modules".into(),
                source: "lint".into(),
            });
        }
    }
    diags
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn project_draft_patch_verify_publish() {
        let store = WorkspaceStore::new();
        let mut init = HashMap::new();
        init.insert("src/App.tsx".into(), "export default () => 'v1'\n".into());
        let proj = store
            .create_project(None, "alice".into(), "cat-1".into(), init)
            .unwrap();
        let draft = store.create_draft(&proj.id, "alice".into(), None).unwrap();
        let res = store
            .apply_patch(PatchSet {
                draft: draft.id.clone(),
                owner_id: "alice".into(),
                base_revision: draft.head.clone(),
                idempotency_key: "k1".into(),
                operations: vec![PatchOp {
                    op: "replace".into(),
                    path: "src/App.tsx".into(),
                    expected_sha256: String::new(),
                    content: "export default () => 'v2'\n".into(),
                    unified_diff: String::new(),
                    preserve_line_endings: false,
                }],
            })
            .unwrap();
        assert_eq!(res.status, RevisionStatus::Previewable);
        let job = store.verify_draft(&draft.id).unwrap();
        assert_eq!(job.status, "passed");
        let published = store.publish_draft(&draft.id).unwrap();
        assert_eq!(published.head, res.revision);
    }

    #[test]
    fn scope_checks_reject_cross_project_and_unrelated_draft_revisions() {
        let store = WorkspaceStore::new();
        let mut init_a = HashMap::new();
        init_a.insert("secret.txt".into(), "private-a\n".into());
        let proj_a = store
            .create_project(None, "alice".into(), "cat".into(), init_a)
            .unwrap();
        let draft_a = store
            .create_draft(&proj_a.id, "alice".into(), None)
            .unwrap();
        let priv_rev = store
            .apply_patch(PatchSet {
                draft: draft_a.id.clone(),
                owner_id: "alice".into(),
                base_revision: draft_a.head.clone(),
                idempotency_key: String::new(),
                operations: vec![PatchOp {
                    op: "replace".into(),
                    path: "secret.txt".into(),
                    expected_sha256: String::new(),
                    content: "unpublished-secret\n".into(),
                    unified_diff: String::new(),
                    preserve_line_endings: false,
                }],
            })
            .unwrap();

        let mut init_b = HashMap::new();
        init_b.insert("public.txt".into(), "hello\n".into());
        let proj_b = store
            .create_project(None, "bob".into(), "cat".into(), init_b)
            .unwrap();

        // Cross-project base_revision rejected (#87)
        assert!(
            store
                .create_draft(&proj_b.id, "bob".into(), Some(proj_a.head.clone()))
                .is_err()
        );
        // Unpublished private draft revision rejected as base (#87)
        assert!(
            store
                .create_draft(&proj_a.id, "bob".into(), Some(priv_rev.revision.clone()))
                .is_err()
        );

        // Cross-project and unrelated-draft revision lookups rejected (#88)
        let draft_b = store.create_draft(&proj_b.id, "bob".into(), None).unwrap();
        assert!(
            store
                .read_file(&draft_b.id, Some(&proj_a.head), "secret.txt")
                .is_err()
        );
        assert!(
            store
                .list_files(&draft_b.id, Some(&priv_rev.revision), "", "", 10)
                .is_err()
        );
        assert!(
            store
                .search(&draft_b.id, Some(&proj_a.head), "private", 10)
                .is_err()
        );
    }

    #[test]
    fn unified_diff_edge_cases_and_duplicate_paths() {
        // #97 duplicate path after normalization
        let store = WorkspaceStore::new();
        let mut dup = HashMap::new();
        dup.insert("a.txt".into(), "one".into());
        dup.insert("/a.txt".into(), "two".into());
        assert!(
            store
                .create_project(None, "alice".into(), "cat".into(), dup)
                .is_err()
        );

        // #89 CRLF preserved on untouched lines
        let crlf = "first\r\nsecond\r\nthird\r\n";
        let diff = "@@ -1,1 +1,1 @@\n-first\n+FIRST\n";
        assert_eq!(
            apply_unified_diff(crlf, diff).unwrap(),
            "FIRST\r\nsecond\r\nthird\r\n"
        );

        // #91 insertion-only hunk placed AFTER start
        let base = "a\nb\n";
        let ins = "@@ -1,0 +2,1 @@\n+inserted\n";
        assert_eq!(apply_unified_diff(base, ins).unwrap(), "a\ninserted\nb\n");

        // #95 truncated hunk rejected
        let bad = "@@ -1,2 +1,2 @@\n-a\n+A\n";
        assert!(apply_unified_diff(base, bad).is_err());

        // #98 target-side no-newline marker applied
        let no_nl = "@@ -1,1 +1,1 @@\n-a\n+A\n\\ No newline at end of file\n";
        assert_eq!(apply_unified_diff("a\n", no_nl).unwrap(), "A");

        // Extra body lines after completed hunk rejected
        let extra = "@@ -1 +1 @@\n-a\n+A\n+B\n";
        assert!(apply_unified_diff("a\n", extra).is_err());

        // Invalid target start rejected
        let bad_target = "@@ -1 +99 @@\n-a\n+A\n";
        assert!(apply_unified_diff("a\n", bad_target).is_err());

        // Old-side no-newline marker validated against source line
        let old_no_nl = "@@ -1 +1 @@\n-a\n\\ No newline at end of file\n+A\n";
        assert!(apply_unified_diff("a\n", old_no_nl).is_err());
        assert_eq!(apply_unified_diff("a", old_no_nl).unwrap(), "A\n");

        // Target-side no-newline marker before untouched suffix rejected
        let mid_no_nl = "@@ -1,1 +1,1 @@\n-a\n+A\n\\ No newline at end of file\n";
        assert!(apply_unified_diff("a\nb\n", mid_no_nl).is_err());

        // Explicit byte-preserving mode preserves CRLF -> LF line-ending change
        let crlf_to_lf = "@@ -1,1 +1,1 @@\n-a\r\n+A\n";
        assert_eq!(
            apply_unified_diff_with_mode("a\r\n", crlf_to_lf, true).unwrap(),
            "A\n"
        );

        // Mixed line endings: replacing LF line after CRLF line preserves LF
        let mixed_diff = "@@ -2,1 +2,1 @@\n-last\n+LAST\n";
        assert_eq!(
            apply_unified_diff("keep\r\nlast\n", mixed_diff).unwrap(),
            "keep\r\nLAST\n"
        );

        // Overflowing hunk coordinate rejected
        let overflow_coord = "@@ -1 +9999999999999999999999999999999999999999 @@\n-a\n+A\n";
        assert!(matches!(
            apply_unified_diff("a\n", overflow_coord),
            Err(FoundryError::BadRequest(_))
        ));

        // Insertion after unterminated line rejected, while after terminated line succeeds
        let ins_after_unterm = "@@ -1,0 +2 @@\n+b\n";
        assert!(apply_unified_diff("a", ins_after_unterm).is_err());
        assert_eq!(
            apply_unified_diff("a\n", ins_after_unterm).unwrap(),
            "a\nb\n"
        );
    }

    #[test]
    fn long_draft_eviction_preserves_ancestry_and_rejects_evicted_idempotency_replay() {
        let store = WorkspaceStore::new();
        let mut init = HashMap::new();
        init.insert("a.txt".into(), "0\n".into());
        let proj = store
            .create_project(None, "alice".into(), "cat".into(), init)
            .unwrap();
        let draft = store.create_draft(&proj.id, "alice".into(), None).unwrap();

        // Keyed patch without base_revision is rejected so expired retries cannot overwrite newer edits
        let missing_base = store.apply_patch(PatchSet {
            draft: draft.id.clone(),
            owner_id: "alice".into(),
            base_revision: String::new(),
            idempotency_key: "key-no-base".into(),
            operations: vec![PatchOp {
                op: "replace".into(),
                path: "a.txt".into(),
                expected_sha256: String::new(),
                content: "x\n".into(),
                unified_diff: String::new(),
                preserve_line_endings: false,
            }],
        });
        assert!(matches!(missing_base, Err(FoundryError::BadRequest(_))));

        let mut head = draft.head.clone();
        let mut first_patch: Option<PatchSet> = None;
        let mut first_rev = String::new();
        let mut last_patch: Option<PatchSet> = None;
        let mut last_rev = String::new();
        let total = MAX_REVISIONS_PER_DRAFT + 5;
        for i in 1..=total {
            let patch = PatchSet {
                draft: draft.id.clone(),
                owner_id: "alice".into(),
                base_revision: head,
                idempotency_key: format!("idem-{i}"),
                operations: vec![PatchOp {
                    op: "replace".into(),
                    path: "a.txt".into(),
                    expected_sha256: String::new(),
                    content: format!("{i}\n"),
                    unified_diff: String::new(),
                    preserve_line_endings: false,
                }],
            };
            if i == 1 {
                first_patch = Some(patch.clone());
            }
            if i == total {
                last_patch = Some(patch.clone());
            }
            let res = store.apply_patch(patch).unwrap();
            if i == 1 {
                first_rev = res.revision.clone();
            }
            head = res.revision.clone();
            last_rev = res.revision;
        }
        // Retained entry replays cleanly with exact original payload (checked before head match)
        let retained_replay = store.apply_patch(last_patch.unwrap()).unwrap();
        assert_eq!(retained_replay.revision, last_rev);

        // First revision's snapshot was evicted (no longer readable)
        assert!(matches!(
            store.read_file(&draft.id, Some(&first_rev), "a.txt"),
            Err(FoundryError::NotFound(_))
        ));

        // Evicted idempotency key hits the tombstone check specifically (distinct from stale-base)
        let evicted_replay = store.apply_patch(first_patch.unwrap());
        match evicted_replay {
            Err(FoundryError::Conflict(msg)) => {
                assert!(
                    msg.contains("evicted"),
                    "expected tombstone eviction conflict, got: {msg}"
                );
            }
            other => panic!("expected Conflict(evicted), got {other:?}"),
        }

        // Ancestry preserved (and parent_map bounded) so long draft can still publish
        let published = store.publish_draft(&draft.id).unwrap();
        assert_eq!(published.head, store.get_draft(&draft.id).unwrap().head);
        assert!(store.get_draft(&draft.id).unwrap().published);
    }

    #[test]
    fn pending_project_isolation_and_bounded_closed_draft_retention() {
        let store = WorkspaceStore::new();
        let mut init = HashMap::new();
        init.insert("a.txt".into(), "init\n".into());

        // Pending project is invisible until committed; tainted abort blocks reuse
        let pending = store
            .prepare_project(
                Some("proj-1".into()),
                "alice".into(),
                "cat".into(),
                init.clone(),
            )
            .unwrap();
        assert!(matches!(
            store.get_project("proj-1"),
            Err(FoundryError::NotFound(_))
        ));
        assert!(matches!(
            store.create_draft("proj-1", "alice".into(), None),
            Err(FoundryError::NotFound(_))
        ));
        store.abort_pending_project(pending.id(), false);
        assert!(matches!(
            store.prepare_project(
                Some("proj-1".into()),
                "bob".into(),
                "cat".into(),
                init.clone()
            ),
            Err(FoundryError::Conflict(_))
        ));

        // Clean abort releases ID for reuse
        let pending2 = store
            .prepare_project(
                Some("proj-2".into()),
                "alice".into(),
                "cat".into(),
                init.clone(),
            )
            .unwrap();
        store.abort_pending_project(pending2.id(), true);
        let proj = store
            .create_project(Some("proj-2".into()), "alice".into(), "cat".into(), init)
            .unwrap();

        // Repeated edit-and-publish cycles keep closed drafts, snapshots, replay
        // entries, and verifications strictly bounded.
        let cycles = MAX_CLOSED_DRAFTS_PER_PROJECT + 15;
        for c in 0..cycles {
            let draft = store.create_draft(&proj.id, "alice".into(), None).unwrap();
            let mut head = draft.head.clone();
            for step in 0..3 {
                let res = store
                    .apply_patch(PatchSet {
                        draft: draft.id.clone(),
                        owner_id: "alice".into(),
                        base_revision: head,
                        idempotency_key: format!("c{c}-s{step}"),
                        operations: vec![PatchOp {
                            op: "replace".into(),
                            path: "a.txt".into(),
                            expected_sha256: String::new(),
                            content: format!("c{c}-s{step}\n"),
                            unified_diff: String::new(),
                            preserve_line_endings: false,
                        }],
                    })
                    .unwrap();
                head = res.revision;
            }
            let _ = store.verify_draft(&draft.id).unwrap();
            let _ = store.publish_draft(&draft.id).unwrap();
        }
        let s = store.state.read().unwrap();
        assert!(s.drafts.len() <= MAX_CLOSED_DRAFTS_PER_PROJECT);
        assert!(s.draft_revision_order.is_empty());
        assert!(s.idempotency_results.is_empty());
        assert!(s.revisions.len() <= MAX_PUBLISHED_REVISIONS_PER_PROJECT + 1);
        assert!(s.files.len() <= MAX_PUBLISHED_REVISIONS_PER_PROJECT + 1);
        assert!(s.verifications.len() <= MAX_VERIFICATIONS_PER_PROJECT);
    }

    fn op(kind: &str, path: &str, content: &str) -> PatchOp {
        PatchOp {
            op: kind.into(),
            path: path.into(),
            expected_sha256: String::new(),
            content: content.into(),
            unified_diff: String::new(),
            preserve_line_endings: false,
        }
    }
    fn patch(draft: &str, base: &str, key: &str, ops: Vec<PatchOp>) -> PatchSet {
        PatchSet {
            draft: draft.into(),
            owner_id: "alice".into(),
            base_revision: base.into(),
            idempotency_key: key.into(),
            operations: ops,
        }
    }
    fn store_with(files: &[(&str, &str)]) -> (WorkspaceStore, Project) {
        let store = WorkspaceStore::new();
        let mut init = HashMap::new();
        for (k, v) in files {
            init.insert(k.to_string(), v.to_string());
        }
        let proj = store
            .create_project(None, "alice".into(), "cat".into(), init)
            .unwrap();
        (store, proj)
    }

    #[test]
    fn project_creation_defaults_conflicts_and_pending_draft() {
        let store = WorkspaceStore::default();
        let mut init = HashMap::new();
        init.insert("a.txt".into(), "hi\n".into());
        let p1 = store
            .create_project(
                Some(String::new()),
                "alice".into(),
                "cat".into(),
                init.clone(),
            )
            .unwrap();
        assert!(p1.id.starts_with("prj_"));
        let p2 = store
            .create_project(
                Some("explicit".into()),
                "bob".into(),
                "cat2".into(),
                init.clone(),
            )
            .unwrap();
        assert_eq!(p2.id, "explicit");
        assert_eq!(store.get_project("explicit").unwrap().owner_id, "bob");
        assert!(matches!(
            store.get_project("nope"),
            Err(FoundryError::NotFound(_))
        ));
        assert!(matches!(
            store.create_project(
                Some("explicit".into()),
                "x".into(),
                "c".into(),
                init.clone()
            ),
            Err(FoundryError::Conflict(_))
        ));
        // Pending duplicate also conflicts while uncommitted.
        let pend = store
            .prepare_project(Some("pend1".into()), "a".into(), "c".into(), init.clone())
            .unwrap();
        assert_eq!(pend.id(), "pend1");
        assert!(matches!(
            store.prepare_project(Some("pend1".into()), "a".into(), "c".into(), init.clone()),
            Err(FoundryError::Conflict(_))
        ));
        let committed = store.commit_pending_project(pend);
        assert_eq!(committed.id, "pend1");
        assert!(store.get_project("pend1").is_ok());
        // Pending draft invisible, then visible after commit; abort discards.
        let pd = store
            .prepare_draft("explicit", "bob".into(), Some(String::new()))
            .unwrap();
        assert!(store.get_draft(pd.id()).is_err());
        let d = store.commit_pending_draft(pd);
        assert_eq!(store.get_draft(&d.id).unwrap().project_id, "explicit");
        assert_eq!(d.base_revision, store.get_project("explicit").unwrap().head);
        let pd2 = store.prepare_draft("explicit", "bob".into(), None).unwrap();
        let pd2_id = pd2.id().to_string();
        store.abort_pending_draft(&pd2_id);
        assert!(store.get_draft(&pd2_id).is_err());
        assert!(matches!(
            store.prepare_draft("nope", "x".into(), None),
            Err(FoundryError::NotFound(_))
        ));
        assert!(matches!(
            store.prepare_draft("explicit", "x".into(), Some("rev_nope".into())),
            Err(FoundryError::NotFound(_))
        ));
        assert!(matches!(
            store.get_draft("nope"),
            Err(FoundryError::NotFound(_))
        ));
        // Invalid JSON at creation -> CompileFailed head revision with diagnostics.
        let mut bad = HashMap::new();
        bad.insert("data.json".into(), "{not json".into());
        let pb = store
            .create_project(Some("badjson".into()), "a".into(), "c".into(), bad)
            .unwrap();
        let s = store.state.read().unwrap();
        let rev = &s.revisions[&pb.head];
        assert_eq!(rev.status, RevisionStatus::CompileFailed);
        assert!(
            rev.diagnostics
                .iter()
                .any(|d| d.severity == "error" && d.path == "data.json")
        );
        assert!(is_zero(&0) && !is_zero(&3));
    }

    #[test]
    fn draft_quota_enforced_including_pending() {
        let (store, proj) = store_with(&[("a.txt", "0\n")]);
        assert!(matches!(
            store
                .create_draft(&proj.id, "a".into(), Some("".into()))
                .map(|_| ()),
            Ok(())
        ));
        for _ in 1..MAX_DRAFTS_PER_PROJECT {
            store.create_draft(&proj.id, "a".into(), None).unwrap();
        }
        assert!(matches!(
            store.create_draft(&proj.id, "a".into(), None),
            Err(FoundryError::QuotaExceeded(_))
        ));
        // Aborting a pending draft on a fresh project leaves creation working.
        let (store2, proj2) = store_with(&[("a.txt", "0\n")]);
        let pd = store2.prepare_draft(&proj2.id, "a".into(), None).unwrap();
        store2.abort_pending_draft(pd.id());
        assert!(store2.create_draft(&proj2.id, "a".into(), None).is_ok());
    }

    #[test]
    fn list_read_search_snapshot_pagination_and_sanitize() {
        let long = format!("{}NeedleHere\nsecond needle line\n", "x".repeat(250));
        let (store, proj) = store_with(&[
            ("a.txt", "alpha\n"),
            ("b.txt", "beta\n"),
            ("src/c.txt", &long),
        ]);
        let draft = store.create_draft(&proj.id, "alice".into(), None).unwrap();
        // Pagination: page1 limit2 -> cursor at 2nd path; page2 remainder.
        let page1 = store.list_files(&draft.id, None, "", "", 2).unwrap();
        assert_eq!(page1.files.len(), 2);
        assert_eq!(page1.next_cursor, "b.txt");
        assert_eq!(page1.files[0].bytes, 6);
        assert_eq!(page1.files[0].sha256, sha256_hex(b"alpha\n"));
        let page2 = store
            .list_files(&draft.id, None, "", &page1.next_cursor, 2)
            .unwrap();
        assert_eq!(page2.files.len(), 1);
        assert!(page2.next_cursor.is_empty());
        // limit 0 defaults, huge limit caps without error; prefix filters.
        assert_eq!(
            store
                .list_files(&draft.id, Some(""), "", "", 0)
                .unwrap()
                .files
                .len(),
            3
        );
        assert_eq!(
            store
                .list_files(&draft.id, None, "", "", 5000)
                .unwrap()
                .files
                .len(),
            3
        );
        let pref = store.list_files(&draft.id, None, "src/", "", 10).unwrap();
        assert_eq!(pref.files.len(), 1);
        assert_eq!(pref.files[0].path, "src/c.txt");
        assert!(store.list_files("nope", None, "", "", 10).is_err());
        assert!(
            store
                .list_files(&draft.id, Some("rev_nope"), "", "", 10)
                .is_err()
        );
        // read_file: leading slash normalized; missing file/draft errors.
        assert_eq!(
            store.read_file(&draft.id, None, "/a.txt").unwrap().content,
            "alpha\n"
        );
        assert_eq!(
            store
                .read_file(&draft.id, Some(&draft.head), "a.txt")
                .unwrap()
                .revision,
            draft.head
        );
        assert!(matches!(
            store.read_file(&draft.id, None, "missing.txt"),
            Err(FoundryError::NotFound(_))
        ));
        assert!(matches!(
            store.read_file("nope", None, "a.txt"),
            Err(FoundryError::NotFound(_))
        ));
        for bad in [
            "", "/", "../x", "a/../b", "./x", "a/./b", "a//b", "a\\b", "a/", "a\u{0}b",
        ] {
            assert!(
                matches!(
                    store.read_file(&draft.id, None, bad),
                    Err(FoundryError::BadRequest(_))
                ),
                "bad path {bad:?}"
            );
        }
        // snapshot reflects head.
        let snap = store.snapshot_files(&draft.id).unwrap();
        assert_eq!(snap["b.txt"], "beta\n");
        assert!(matches!(
            store.snapshot_files("nope"),
            Err(FoundryError::NotFound(_))
        ));
        // search: case-insensitive, snippet capped at 200 chars, limit honoured.
        let res = store.search(&draft.id, None, "NEEDLEHERE", 10).unwrap();
        assert_eq!(res.matches.len(), 1);
        assert_eq!(res.matches[0].snippet.chars().count(), 200);
        assert_eq!(res.matches[0].line, 1);
        let res2 = store.search(&draft.id, None, "needle", 10).unwrap();
        assert_eq!(res2.matches.len(), 2);
        assert_eq!(res2.matches[1].line, 2);
        let lim = store.search(&draft.id, None, "needle", 1).unwrap();
        assert_eq!(lim.matches.len(), 1);
        assert!(store.search("nope", None, "x", 10).is_err());
        assert!(store.search(&draft.id, Some("rev_nope"), "x", 10).is_err());
        // Older ancestor revision readable after patch; snapshot follows head.
        let r = store
            .apply_patch(patch(
                &draft.id,
                &draft.head,
                "",
                vec![op("replace", "a.txt", "alpha2\n")],
            ))
            .unwrap();
        assert_eq!(
            store
                .read_file(&draft.id, Some(&draft.head), "a.txt")
                .unwrap()
                .content,
            "alpha\n"
        );
        assert_eq!(
            store.read_file(&draft.id, None, "a.txt").unwrap().content,
            "alpha2\n"
        );
        assert_eq!(
            store.snapshot_files(&draft.id).unwrap()["a.txt"],
            "alpha2\n"
        );
        let _ = r;
    }

    #[test]
    fn search_default_limit_is_50() {
        let body = "hit\n".repeat(60);
        let (store, proj) = store_with(&[("a.txt", &body)]);
        let draft = store.create_draft(&proj.id, "alice".into(), None).unwrap();
        assert_eq!(
            store
                .search(&draft.id, None, "hit", 0)
                .unwrap()
                .matches
                .len(),
            50
        );
        assert_eq!(
            store
                .search(&draft.id, None, "hit", 9999)
                .unwrap()
                .matches
                .len(),
            60
        );
        assert!(
            store
                .search(&draft.id, None, "absent", 10)
                .unwrap()
                .matches
                .is_empty()
        );
    }

    #[test]
    fn patch_ops_sha_cas_idempotency_and_error_branches() {
        let (store, proj) = store_with(&[("a.txt", "one\n"), ("b.txt", "two\n")]);
        let draft = store.create_draft(&proj.id, "alice".into(), None).unwrap();
        let head = draft.head.clone();
        // Unknown draft / stale base.
        assert!(matches!(
            store.apply_patch(patch("nope", &head, "", vec![op("replace", "a.txt", "x")])),
            Err(FoundryError::NotFound(_))
        ));
        assert!(matches!(
            store.apply_patch(patch(
                &draft.id,
                "rev_old",
                "",
                vec![op("replace", "a.txt", "x")]
            )),
            Err(FoundryError::Conflict(_))
        ));
        // Bad path and unknown op.
        assert!(matches!(
            store.apply_patch(patch(
                &draft.id,
                &head,
                "",
                vec![op("replace", "../x", "x")]
            )),
            Err(FoundryError::BadRequest(_))
        ));
        assert!(matches!(
            store.apply_patch(patch(
                &draft.id,
                &head,
                "",
                vec![op("frobnicate", "a.txt", "x")]
            )),
            Err(FoundryError::BadRequest(_))
        ));
        // create existing / patch missing / delete missing.
        assert!(matches!(
            store.apply_patch(patch(
                &draft.id,
                &head,
                "",
                vec![op("create", "a.txt", "x")]
            )),
            Err(FoundryError::Conflict(_))
        ));
        assert!(matches!(
            store.apply_patch(patch(
                &draft.id,
                &head,
                "",
                vec![op("patch", "nope.txt", "x")]
            )),
            Err(FoundryError::NotFound(_))
        ));
        assert!(matches!(
            store.apply_patch(patch(
                &draft.id,
                &head,
                "",
                vec![op("delete", "nope.txt", "")]
            )),
            Err(FoundryError::NotFound(_))
        ));
        // expected_sha256 CAS: mismatch on existing and on missing file.
        let mut bad_sha = op("replace", "a.txt", "x");
        bad_sha.expected_sha256 = "deadbeef".into();
        assert!(matches!(
            store.apply_patch(patch(&draft.id, &head, "", vec![bad_sha])),
            Err(FoundryError::Conflict(_))
        ));
        let mut missing_sha = op("create", "new.txt", "x");
        missing_sha.expected_sha256 = "deadbeef".into();
        assert!(matches!(
            store.apply_patch(patch(&draft.id, &head, "", vec![missing_sha])),
            Err(FoundryError::Conflict(_))
        ));
        // Successful multi-op: create (sha of empty), replace with correct sha.
        let mut create_op = op("create", "new.txt", "new\n");
        create_op.expected_sha256 = String::new();
        let mut replace_op = op("replace", "a.txt", "ONE\n");
        replace_op.expected_sha256 = sha256_hex(b"one\n");
        let res = store
            .apply_patch(patch(
                &draft.id,
                &head,
                "op-key",
                vec![create_op, replace_op],
            ))
            .unwrap();
        assert_eq!(
            res.changed_files,
            vec!["new.txt".to_string(), "a.txt".to_string()]
        );
        assert_eq!(res.previous_revision, head);
        // Idempotent replay (same payload) returns same revision despite stale base check order.
        let replay = store
            .apply_patch(patch(
                &draft.id,
                &head,
                "op-key",
                vec![op("create", "new.txt", "new\n"), {
                    let mut o = op("replace", "a.txt", "ONE\n");
                    o.expected_sha256 = sha256_hex(b"one\n");
                    o
                }],
            ))
            .unwrap();
        assert_eq!(replay.revision, res.revision);
        // Same key, different payload -> Conflict.
        let conflict = store.apply_patch(patch(
            &draft.id,
            &head,
            "op-key",
            vec![op("replace", "b.txt", "changed\n")],
        ));
        assert!(
            matches!(conflict, Err(FoundryError::Conflict(m)) if m.contains("different patch payload"))
        );
        // patch op with content, delete success, replace-creates-missing, diff patch.
        let res2 = store
            .apply_patch(patch(
                &draft.id,
                &res.revision,
                "",
                vec![
                    op("patch", "b.txt", "TWO\n"),
                    op("delete", "new.txt", ""),
                    op("replace", "made.txt", "made\n"),
                ],
            ))
            .unwrap();
        assert_eq!(
            store.read_file(&draft.id, None, "b.txt").unwrap().content,
            "TWO\n"
        );
        assert!(store.read_file(&draft.id, None, "new.txt").is_err());
        assert_eq!(
            store
                .read_file(&draft.id, None, "made.txt")
                .unwrap()
                .content,
            "made\n"
        );
        let mut diff_op = op("patch", "b.txt", "");
        diff_op.unified_diff = "@@ -1 +1 @@\n-TWO\n+two!\n".into();
        let res3 = store
            .apply_patch(patch(&draft.id, &res2.revision, "", vec![diff_op]))
            .unwrap();
        assert_eq!(
            store.read_file(&draft.id, None, "b.txt").unwrap().content,
            "two!\n"
        );
        let _ = res3;
        // Empty base_revision without idem key applies against current head.
        let cur = store.get_draft(&draft.id).unwrap().head;
        assert!(
            store
                .apply_patch(patch(
                    &draft.id,
                    "",
                    "",
                    vec![op("replace", "a.txt", "z\n")]
                ))
                .is_ok()
        );
        let _ = cur;
    }

    #[test]
    fn compile_failed_patch_verify_and_publish_gates_deep_verified() {
        let (store, proj) = store_with(&[("data.json", "{}\n")]);
        let draft = store.create_draft(&proj.id, "alice".into(), None).unwrap();
        let bad = store
            .apply_patch(patch(
                &draft.id,
                &draft.head,
                "",
                vec![op("replace", "data.json", "{broken")],
            ))
            .unwrap();
        assert_eq!(bad.status, RevisionStatus::CompileFailed);
        assert!(!bad.diagnostics.is_empty());
        // last_good unchanged on failure.
        assert_eq!(
            store.get_draft(&draft.id).unwrap().last_good_revision,
            draft.head
        );
        assert_eq!(store.get_draft(&draft.id).unwrap().head, bad.revision);
        let job = store.verify_draft(&draft.id).unwrap();
        assert_eq!(job.status, "failed");
        assert!(job.completed_at.is_some());
        assert_eq!(store.get_verification(&job.id).unwrap().status, "failed");
        assert!(matches!(
            store.publish_draft(&draft.id),
            Err(FoundryError::BadRequest(_))
        ));
        assert!(matches!(
            store.verify_draft("nope"),
            Err(FoundryError::NotFound(_))
        ));
        assert!(matches!(
            store.get_verification("nope"),
            Err(FoundryError::NotFound(_))
        ));
        // Fix it -> Previewable, verify upgrades to DeepVerified, publish works.
        let fixed = store
            .apply_patch(patch(
                &draft.id,
                &bad.revision,
                "",
                vec![op("replace", "data.json", "{\"ok\":true}\n")],
            ))
            .unwrap();
        assert_eq!(fixed.status, RevisionStatus::Previewable);
        assert_eq!(
            store.get_draft(&draft.id).unwrap().last_good_revision,
            fixed.revision
        );
        let job2 = store.verify_draft(&draft.id).unwrap();
        assert_eq!(job2.status, "passed");
        {
            let s = store.state.read().unwrap();
            assert_eq!(
                s.revisions[&fixed.revision].status,
                RevisionStatus::DeepVerified
            );
        }
        // Second verify stays passed (revision no longer Candidate/Previewable).
        assert_eq!(store.verify_draft(&draft.id).unwrap().status, "passed");
        let published = store.publish_draft(&draft.id).unwrap();
        assert_eq!(published.head, fixed.revision);
        // Published draft is closed to further patches.
        assert!(matches!(
            store.apply_patch(patch(
                &draft.id,
                &fixed.revision,
                "",
                vec![op("replace", "data.json", "{}\n")]
            )),
            Err(FoundryError::Conflict(_))
        ));
    }

    #[test]
    fn publish_stale_idempotent_and_superseded() {
        let (store, proj) = store_with(&[("a.txt", "0\n")]);
        let d1 = store.create_draft(&proj.id, "alice".into(), None).unwrap();
        let d2 = store.create_draft(&proj.id, "alice".into(), None).unwrap();
        let r1 = store
            .apply_patch(patch(
                &d1.id,
                &d1.head,
                "",
                vec![op("replace", "a.txt", "1\n")],
            ))
            .unwrap();
        store.publish_draft(&d1.id).unwrap();
        // Idempotent re-publish while head matches.
        assert_eq!(store.publish_draft(&d1.id).unwrap().head, r1.revision);
        // d2 still bases on old head -> stale Conflict.
        assert!(
            matches!(store.publish_draft(&d2.id), Err(FoundryError::Conflict(m)) if m.contains("stale"))
        );
        // Advance project via d3, then d1 (published, superseded) -> Conflict.
        let d3 = store.create_draft(&proj.id, "alice".into(), None).unwrap();
        let r3 = store
            .apply_patch(patch(
                &d3.id,
                &d3.head,
                "",
                vec![op("replace", "a.txt", "3\n")],
            ))
            .unwrap();
        store.publish_draft(&d3.id).unwrap();
        assert!(
            matches!(store.publish_draft(&d1.id), Err(FoundryError::Conflict(m)) if m.contains("superseded"))
        );
        assert!(matches!(
            store.publish_draft("nope"),
            Err(FoundryError::NotFound(_))
        ));
        let _ = r3;
    }

    #[test]
    fn verification_jobs_bounded_per_project() {
        let (store, proj) = store_with(&[("a.txt", "0\n")]);
        let draft = store.create_draft(&proj.id, "alice".into(), None).unwrap();
        let mut first = String::new();
        let mut last = String::new();
        for i in 0..(MAX_VERIFICATIONS_PER_PROJECT + 5) {
            let job = store.verify_draft(&draft.id).unwrap();
            if i == 0 {
                first = job.id.clone();
            }
            last = job.id.clone();
        }
        assert!(store.get_verification(&first).is_err());
        assert!(store.get_verification(&last).is_ok());
        assert!(store.state.read().unwrap().verifications.len() <= MAX_VERIFICATIONS_PER_PROJECT);
    }

    #[test]
    fn sanitize_resolve_and_ancestor_helpers() {
        assert_eq!(sanitize_path("a/b.txt").unwrap(), "a/b.txt");
        assert_eq!(sanitize_path("/a/b.txt").unwrap(), "a/b.txt");
        assert_eq!(sanitize_path("  a.txt  ").unwrap(), "a.txt");
        for bad in [
            "", "   ", "/", "///", "a\\b", "a\u{0}b", "..", ".", "../x", "a/../b", "./x", "a/./b",
            "a//b", "//a//b", "a/",
        ] {
            assert!(
                matches!(sanitize_path(bad), Err(FoundryError::BadRequest(_))),
                "{bad:?}"
            );
        }
        // is_ancestor: self, chain, miss, and cycle guard terminates.
        let mut m: HashMap<String, Option<String>> = HashMap::new();
        m.insert("a".into(), None);
        m.insert("b".into(), Some("a".into()));
        m.insert("c".into(), Some("b".into()));
        assert!(is_ancestor(&m, "c", "a") && is_ancestor(&m, "c", "c"));
        assert!(!is_ancestor(&m, "a", "c") && !is_ancestor(&m, "c", "zzz"));
        let mut cyc: HashMap<String, Option<String>> = HashMap::new();
        cyc.insert("x".into(), Some("y".into()));
        cyc.insert("y".into(), Some("x".into()));
        assert!(!is_ancestor(&cyc, "x", "zzz"));
        // resolve_draft_revision: none/empty/head/ancestor/non-ancestor.
        let (store, proj) = store_with(&[("a.txt", "0\n")]);
        let draft = store.create_draft(&proj.id, "alice".into(), None).unwrap();
        let base = draft.head.clone();
        let r = store
            .apply_patch(patch(
                &draft.id,
                &base,
                "",
                vec![op("replace", "a.txt", "1\n")],
            ))
            .unwrap();
        let draft_now = store.get_draft(&draft.id).unwrap();
        let s = store.state.read().unwrap();
        assert_eq!(
            resolve_draft_revision(&s, &draft_now, None).unwrap(),
            r.revision.as_str()
        );
        assert_eq!(
            resolve_draft_revision(&s, &draft_now, Some("")).unwrap(),
            r.revision.as_str()
        );
        assert_eq!(
            resolve_draft_revision(&s, &draft_now, Some(&r.revision)).unwrap(),
            r.revision.as_str()
        );
        assert_eq!(
            resolve_draft_revision(&s, &draft_now, Some(&base)).unwrap(),
            base.as_str()
        );
        assert!(resolve_draft_revision(&s, &draft_now, Some("rev_nope")).is_err());
    }

    #[test]
    fn compile_check_and_serde_defaults() {
        let mut files = BTreeMap::new();
        files.insert("bad.json".to_string(), "{oops".to_string());
        files.insert("good.json".to_string(), "{}".to_string());
        files.insert("a.ts".to_string(), "eval(x)".to_string());
        files.insert("b.tsx".to_string(), "eval(x)".to_string());
        files.insert("c.js".to_string(), "eval(x)".to_string());
        files.insert("d.jsx".to_string(), "eval(x)".to_string());
        files.insert("e.txt".to_string(), "eval(x)".to_string());
        files.insert("f.mts".to_string(), "eval(x)".to_string());
        let diags = compile_check(&files);
        let errors: Vec<_> = diags.iter().filter(|d| d.severity == "error").collect();
        assert_eq!(errors.len(), 1);
        assert_eq!(
            (errors[0].path.as_str(), errors[0].source.as_str()),
            ("bad.json", "compile")
        );
        assert!(errors[0].line >= 1 && errors[0].column >= 1);
        assert_eq!(
            diags.iter().filter(|d| d.message.contains("eval")).count(),
            4
        );
        assert!(
            diags
                .iter()
                .filter(|d| d.severity == "warning")
                .all(|d| d.source == "lint" && d.line == 1)
        );
        // RevisionStatus snake_case round-trip for every variant.
        for (st, name) in [
            (RevisionStatus::Candidate, "candidate"),
            (RevisionStatus::CompileFailed, "compile_failed"),
            (RevisionStatus::Previewable, "previewable"),
            (RevisionStatus::DeepVerified, "deep_verified"),
            (RevisionStatus::Published, "published"),
        ] {
            assert_eq!(serde_json::to_string(&st).unwrap(), format!("\"{name}\""));
            assert_eq!(
                serde_json::from_str::<RevisionStatus>(&format!("\"{name}\"")).unwrap(),
                st
            );
        }
        // Defaults / skip-serialisation.
        let d: Draft = serde_json::from_value(serde_json::json!({"id":"d","project_id":"p","owner_id":"o","catalog_id":"c","base_revision":"r","head":"r","last_good_revision":"r","created_at":"2024-01-01T00:00:00Z"})).unwrap();
        assert!(!d.published);
        assert!(serde_json::to_value(&d).unwrap().get("published").is_none());
        let rev: Revision = serde_json::from_value(serde_json::json!({"id":"r","project_id":"p","catalog_id":"c","status":"candidate","created_at":"2024-01-01T00:00:00Z"})).unwrap();
        assert!(rev.draft_id.is_empty() && rev.parent.is_empty() && rev.diagnostics.is_empty());
        let diag = Diagnostic {
            path: String::new(),
            line: 0,
            column: 0,
            severity: "info".into(),
            message: "m".into(),
            source: String::new(),
        };
        let dj = serde_json::to_value(&diag).unwrap();
        assert!(
            dj.get("path").is_none()
                && dj.get("line").is_none()
                && dj.get("column").is_none()
                && dj.get("source").is_none()
        );
        let ps: PatchSet =
            serde_json::from_value(serde_json::json!({"base_revision":"r","operations":[]}))
                .unwrap();
        assert!(ps.draft.is_empty() && ps.owner_id.is_empty() && ps.idempotency_key.is_empty());
        let po: PatchOp =
            serde_json::from_value(serde_json::json!({"op":"create","path":"a"})).unwrap();
        assert!(
            po.expected_sha256.is_empty()
                && po.content.is_empty()
                && po.unified_diff.is_empty()
                && !po.preserve_line_endings
        );
        let fp: FilePage = serde_json::from_value(serde_json::json!({"files":[]})).unwrap();
        assert!(fp.next_cursor.is_empty());
        let fc = FileContent {
            path: "a".into(),
            sha256: "s".into(),
            content: "c".into(),
            revision: "r".into(),
        };
        assert_eq!(
            serde_json::from_value::<FileContent>(serde_json::to_value(&fc).unwrap())
                .unwrap()
                .content,
            "c"
        );
        let vr = VerificationJob {
            id: "j".into(),
            draft_id: "d".into(),
            revision: "r".into(),
            status: "queued".into(),
            diagnostics: vec![],
            created_at: Utc::now(),
            completed_at: None,
        };
        assert!(serde_json::to_value(&vr).unwrap()["completed_at"].is_null());
    }

    #[test]
    fn unified_diff_context_multihunk_and_structural_errors() {
        // Context lines + file headers skipped before first hunk.
        let diff = "--- a/f\n+++ b/f\n@@ -1,2 +1,2 @@\n a\n-b\n+B\n";
        assert_eq!(apply_unified_diff("a\nb\nc\n", diff).unwrap(), "a\nB\nc\n");
        // Multiple hunks.
        let multi = "@@ -1 +1 @@\n-a\n+A\n@@ -3 +3 @@\n-c\n+C\n";
        assert_eq!(apply_unified_diff("a\nb\nc\n", multi).unwrap(), "A\nb\nC\n");
        // Deletion-only hunk (new_count 0) and insertion into empty original.
        assert_eq!(
            apply_unified_diff("a\nb\nc\n", "@@ -2,1 +1,0 @@\n-b\n").unwrap(),
            "a\nc\n"
        );
        assert_eq!(
            apply_unified_diff("", "@@ -0,0 +1 @@\n+x\n").unwrap(),
            "x\n"
        );
        // Empty diff returns original unchanged.
        assert_eq!(apply_unified_diff("a\nb\n", "").unwrap(), "a\nb\n");
        // Mismatches.
        assert!(apply_unified_diff("a\nb\n", "@@ -1,2 +1,2 @@\n a\n-x\n+X\n").is_err());
        assert!(apply_unified_diff("a\nb\n", "@@ -1,2 +1,2 @@\n z\n-b\n+B\n").is_err());
        // Exceeding declared counts: context / removal / addition.
        assert!(matches!(
            apply_unified_diff("a\nb\n", "@@ -1,2 +1,1 @@\n a\n b\n"),
            Err(FoundryError::BadRequest(_))
        ));
        assert!(matches!(
            apply_unified_diff("a\nb\n", "@@ -1,1 +1,2 @@\n-a\n-b\n+B\n+C\n"),
            Err(FoundryError::BadRequest(_))
        ));
        assert!(matches!(
            apply_unified_diff("a\nb\n", "@@ -1,2 +1,1 @@\n-a\n-b\n+B\n+C\n"),
            Err(FoundryError::BadRequest(_))
        ));
        // Unexpected line kind inside hunk; garbage after completed hunk.
        assert!(apply_unified_diff("a\nb\n", "@@ -1,2 +1,2 @@\n-a\n?x\n").is_err());
        assert!(apply_unified_diff("a\n", "@@ -1 +1 @@\n-a\n+A\ngarbage\n").is_err());
        // Next hunk header before current hunk completes.
        assert!(matches!(
            apply_unified_diff("a\nb\n", "@@ -1,2 +1,2 @@\n-a\n@@ -2 +2 @@\n-b\n+B\n"),
            Err(FoundryError::BadRequest(_))
        ));
        // Hunk target out of range (beyond EOF) and backwards second hunk.
        assert!(matches!(
            apply_unified_diff("a\n", "@@ -99 +99 @@\n-a\n+A\n"),
            Err(FoundryError::Conflict(_))
        ));
        assert!(
            apply_unified_diff("a\nb\n", "@@ -2 +2 @@\n-b\n+B\n@@ -1 +1 @@\n-a\n+A\n").is_err()
        );
        // Overflow in old-count coordinate.
        assert!(matches!(
            apply_unified_diff(
                "a\n",
                "@@ -1,99999999999999999999999999999999 +1 @@\n-a\n+A\n"
            ),
            Err(FoundryError::BadRequest(_))
        ));
        // Context line after unterminated first line rejected.
        assert!(apply_unified_diff("a", "@@ -1,2 +1,2 @@\n a\n b\n").is_err());
    }

    #[test]
    fn unified_diff_no_newline_markers_and_line_endings() {
        // Marker with no preceding line kind.
        assert!(matches!(
            apply_unified_diff("a\n", "\\ No newline at end of file\n"),
            Err(FoundryError::BadRequest(_))
        ));
        // Context-side marker: success on unterminated source, conflict on terminated.
        let ctx = "@@ -1 +1 @@\n a\n\\ No newline at end of file\n";
        assert_eq!(apply_unified_diff("a", ctx).unwrap(), "a");
        assert!(matches!(
            apply_unified_diff("a\n", ctx),
            Err(FoundryError::Conflict(_))
        ));
        // '+' line after target no-newline marker rejected.
        let plus_after = "@@ -1,1 +1,2 @@\n-a\n+A\n\\ No newline at end of file\n+B\n";
        assert!(apply_unified_diff("a\n", plus_after).is_err());
        // preserve=true keeps CRLF of added diff lines; false adopts removed line ending.
        let crlf_diff = "@@ -1 +1 @@\r\n-a\r\n+A\r\n";
        assert_eq!(
            apply_unified_diff_with_mode("a\n", crlf_diff, true).unwrap(),
            "A\r\n"
        );
        assert_eq!(
            apply_unified_diff_with_mode("a\n", crlf_diff, false).unwrap(),
            "A\n"
        );
        assert_eq!(
            apply_unified_diff_with_mode("a\r\n", crlf_diff, false).unwrap(),
            "A\r\n"
        );
        // Untouched CRLF suffix preserved; final unterminated line preserved.
        assert_eq!(
            apply_unified_diff("a\r\nb", "@@ -1 +1 @@\n-a\n+A\n").unwrap(),
            "A\r\nb"
        );
        // split_lines edge: empty and single unterminated line via identity diff.
        assert_eq!(apply_unified_diff("", "").unwrap(), "");
        assert_eq!(apply_unified_diff("only", "").unwrap(), "only");
    }
}
