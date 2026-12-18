use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use async_trait::async_trait;
use axum::extract::{Extension, Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use foundry_auth::{Action, Identity, ResourceRef};
use foundry_core::FoundryError;
use foundry_mcp::{McpServer, RpcRequest, ServerInfo, Tool, ToolHandler};
use foundry_snapshot::{GranteeType, ResourceType, Stage};
use foundry_workspace::{PatchSet, WorkspaceStore};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::{ApiResult, GatewayState};

pub fn routes() -> Router<GatewayState> {
    Router::new()
        .route("/v1/projects", post(create_project))
        .route("/v1/projects/{project}/drafts", post(create_draft))
        .route("/v1/drafts/{draft}/files", get(list_files))
        .route("/v1/drafts/{draft}/files/", get(list_files))
        .route("/v1/drafts/{draft}/files/{*path}", get(read_file))
        .route("/v1/drafts/{draft}/search", post(search_draft))
        .route("/v1/drafts/{draft}/patches", post(apply_patch))
        .route("/v1/drafts/{draft}/verifications", post(verify_draft))
        .route("/v1/verifications/{job}", get(get_verification))
        .route("/v1/drafts/{draft}/previews", post(create_preview))
        .route("/v1/drafts/{draft}/publish", post(publish_draft))
        .route("/v1/workspace/mcp", post(handle_workspace_mcp))
}

fn require_ws(state: &GatewayState) -> ApiResult<Arc<WorkspaceStore>> {
    state.workspace.clone().ok_or_else(|| {
        FoundryError::NotImplemented("workspace API disabled (set FOUNDRY_WORKSPACE_API=1)".into())
            .into()
    })
}

async fn authorize_project(
    state: &GatewayState,
    ws: &WorkspaceStore,
    id: &Identity,
    project_id: &str,
    action: Action,
) -> ApiResult<()> {
    let proj = ws.get_project(project_id)?;
    if id.is_system || proj.owner_id == id.subject {
        return Ok(());
    }
    match state
        .authorizer
        .check(
            id,
            &ResourceRef::prod(ResourceType::Workspace, project_id),
            action,
        )
        .await
    {
        Ok(()) => Ok(()),
        Err(FoundryError::NotFound(_)) => {
            Err(FoundryError::NotFound(format!("project {project_id:?} not found")).into())
        }
        Err(FoundryError::Forbidden(_)) => {
            Err(FoundryError::Forbidden(format!("forbidden on project {project_id:?}")).into())
        }
        Err(e) => Err(e.into()),
    }
}

pub(crate) async fn authorize_draft(
    state: &GatewayState,
    ws: &WorkspaceStore,
    id: &Identity,
    draft_id: &str,
    action: Action,
) -> ApiResult<()> {
    let draft = ws.get_draft(draft_id)?;
    if id.is_system || draft.owner_id == id.subject {
        return Ok(());
    }
    if let Ok(proj) = ws.get_project(&draft.project_id)
        && proj.owner_id == id.subject
    {
        return Ok(());
    }
    let mut has_view = false;
    for scope in [draft_id, draft.project_id.as_str()] {
        match state
            .authorizer
            .check(
                id,
                &ResourceRef::prod(ResourceType::Workspace, scope),
                action,
            )
            .await
        {
            Ok(()) => return Ok(()),
            Err(FoundryError::Forbidden(_)) => has_view = true,
            Err(FoundryError::NotFound(_)) => {}
            Err(e) => return Err(e.into()),
        }
    }
    if has_view {
        return Err(FoundryError::Forbidden(format!("forbidden on draft {draft_id:?}")).into());
    }
    Err(FoundryError::NotFound(format!("draft {draft_id:?} not found")).into())
}

#[derive(Deserialize)]
struct CreateProjectBody {
    #[serde(default)]
    id: Option<String>,
    #[serde(default)]
    catalog_id: String,
    #[serde(default)]
    files: HashMap<String, String>,
}

#[derive(Deserialize)]
struct CreateDraftBody {
    #[serde(default)]
    base_revision: Option<String>,
}

#[derive(Deserialize)]
struct SearchBody {
    query: String,
    #[serde(default)]
    revision: Option<String>,
    #[serde(default)]
    limit: usize,
}

struct PendingProjectGuard {
    ws: Arc<WorkspaceStore>,
    id: Option<String>,
    taint_on_drop: bool,
}

impl PendingProjectGuard {
    fn disarm(&mut self) {
        self.id = None;
    }
}

impl Drop for PendingProjectGuard {
    fn drop(&mut self) {
        if let Some(id) = self.id.take() {
            self.ws.abort_pending_project(&id, !self.taint_on_drop);
        }
    }
}

struct PendingDraftGuard {
    ws: Arc<WorkspaceStore>,
    id: Option<String>,
}

impl PendingDraftGuard {
    fn disarm(&mut self) {
        self.id = None;
    }
}

impl Drop for PendingDraftGuard {
    fn drop(&mut self) {
        if let Some(id) = self.id.take() {
            self.ws.abort_pending_draft(&id);
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum CleanupOutcome {
    RevokedAll,
    NoneFound,
    Failed,
}

async fn cleanup_new_owner_grants(
    state: &GatewayState,
    resource_name: &str,
    subject: &str,
    before_grant_ids: &HashSet<String>,
) -> CleanupOutcome {
    let Ok(after_grants) = state
        .store
        .list_grants_for_resource(ResourceType::Workspace, Stage::Prod, resource_name)
        .await
    else {
        return CleanupOutcome::Failed;
    };
    let mut found_any = false;
    let mut all_revoked = true;
    for g in after_grants {
        if !before_grant_ids.contains(&g.id)
            && g.grantee_type == GranteeType::User
            && g.grantee_id == subject
        {
            found_any = true;
            if let Err(rev_err) = state.store.revoke_grant(&g.id, subject).await {
                tracing::error!(
                    resource = %resource_name,
                    grant_id = %g.id,
                    error = %rev_err,
                    "failed to revoke leftover owner grant after creation error"
                );
                all_revoked = false;
            }
        }
    }
    if !all_revoked {
        CleanupOutcome::Failed
    } else if found_any {
        CleanupOutcome::RevokedAll
    } else {
        CleanupOutcome::NoneFound
    }
}

async fn create_project(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Json(body): Json<CreateProjectBody>,
) -> ApiResult<(StatusCode, Json<Value>)> {
    let ws = require_ws(&state)?;
    if let Some(ref pid) = body.id
        && (pid.starts_with("dft_") || pid.starts_with("draft-") || pid.contains(':'))
    {
        return Err(FoundryError::BadRequest(
            "project id cannot start with reserved prefix or contain ':'".into(),
        )
        .into());
    }
    // Reserve the project ID without exposing the project until companion ACL
    // sharing succeeds so no concurrent request can create a draft under an
    // uncommitted project.
    let pending = ws.prepare_project(body.id, id.subject.clone(), body.catalog_id, body.files)?;
    let pid = pending.id().to_string();
    let mut guard = PendingProjectGuard {
        ws: ws.clone(),
        id: Some(pid.clone()),
        taint_on_drop: false,
    };
    let before_grant_ids: HashSet<String> = state
        .store
        .list_grants_for_resource(ResourceType::Workspace, Stage::Prod, &pid)
        .await?
        .into_iter()
        .map(|g| g.id)
        .collect();

    // Once `on_create` begins, cancellation or an unconfirmed rollback must
    // block reuse of `pid` so a leftover grant can never authorize another owner.
    guard.taint_on_drop = true;
    if let Err(e) = state
        .sharer
        .on_create(
            &id.subject,
            &ResourceRef::prod(ResourceType::Workspace, &pid),
        )
        .await
    {
        let release_id =
            match cleanup_new_owner_grants(&state, &pid, &id.subject, &before_grant_ids).await {
                CleanupOutcome::RevokedAll => true,
                // Only release when no grant was found AND the error wasn't an
                // ambiguous storage/transport failure whose server tx may still commit.
                CleanupOutcome::NoneFound => !matches!(e, FoundryError::Storage(_)),
                CleanupOutcome::Failed => false,
            };
        guard.disarm();
        ws.abort_pending_project(&pid, release_id);
        return Err(e.into());
    }
    guard.disarm();
    let proj = ws.commit_pending_project(pending);
    Ok((
        StatusCode::CREATED,
        Json(serde_json::to_value(proj).unwrap()),
    ))
}

async fn create_draft(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Path(project): Path<String>,
    body: Option<Json<CreateDraftBody>>,
) -> ApiResult<(StatusCode, Json<Value>)> {
    let ws = require_ws(&state)?;
    authorize_project(&state, &ws, &id, &project, Action::Edit).await?;
    let base = body.and_then(|Json(b)| b.base_revision);
    let pending = ws.prepare_draft(&project, id.subject.clone(), base)?;
    let did = pending.id().to_string();
    let mut guard = PendingDraftGuard {
        ws: ws.clone(),
        id: Some(did.clone()),
    };
    let before_grant_ids: HashSet<String> = state
        .store
        .list_grants_for_resource(ResourceType::Workspace, Stage::Prod, &did)
        .await?
        .into_iter()
        .map(|g| g.id)
        .collect();
    if let Err(e) = state
        .sharer
        .on_create(
            &id.subject,
            &ResourceRef::prod(ResourceType::Workspace, &did),
        )
        .await
    {
        let _ = cleanup_new_owner_grants(&state, &did, &id.subject, &before_grant_ids).await;
        guard.disarm();
        ws.abort_pending_draft(&did);
        return Err(e.into());
    }
    guard.disarm();
    let draft = ws.commit_pending_draft(pending);
    Ok((
        StatusCode::CREATED,
        Json(serde_json::to_value(draft).unwrap()),
    ))
}

async fn list_files(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Path(draft): Path<String>,
    Query(q): Query<HashMap<String, String>>,
) -> ApiResult<Json<Value>> {
    let ws = require_ws(&state)?;
    authorize_draft(&state, &ws, &id, &draft, Action::View).await?;
    let page = ws.list_files(
        &draft,
        q.get("revision").map(String::as_str),
        q.get("path").map(String::as_str).unwrap_or(""),
        q.get("cursor").map(String::as_str).unwrap_or(""),
        q.get("limit").and_then(|v| v.parse().ok()).unwrap_or(200),
    )?;
    Ok(Json(serde_json::to_value(page).unwrap()))
}

async fn read_file(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Path((draft, path)): Path<(String, String)>,
    Query(q): Query<HashMap<String, String>>,
) -> ApiResult<Json<Value>> {
    let ws = require_ws(&state)?;
    authorize_draft(&state, &ws, &id, &draft, Action::View).await?;
    let fc = ws.read_file(&draft, q.get("revision").map(String::as_str), &path)?;
    Ok(Json(serde_json::to_value(fc).unwrap()))
}

async fn search_draft(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Path(draft): Path<String>,
    Json(body): Json<SearchBody>,
) -> ApiResult<Json<Value>> {
    let ws = require_ws(&state)?;
    authorize_draft(&state, &ws, &id, &draft, Action::View).await?;
    let res = ws.search(&draft, body.revision.as_deref(), &body.query, body.limit)?;
    Ok(Json(serde_json::to_value(res).unwrap()))
}

async fn apply_patch(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Path(draft): Path<String>,
    Json(mut patch): Json<PatchSet>,
) -> ApiResult<Json<Value>> {
    let ws = require_ws(&state)?;
    authorize_draft(&state, &ws, &id, &draft, Action::Edit).await?;
    patch.draft = draft;
    patch.owner_id = id.subject;
    let res = ws.apply_patch(patch)?;
    Ok(Json(serde_json::to_value(res).unwrap()))
}

async fn verify_draft(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Path(draft): Path<String>,
) -> ApiResult<(StatusCode, Json<Value>)> {
    let ws = require_ws(&state)?;
    authorize_draft(&state, &ws, &id, &draft, Action::Edit).await?;
    let job = ws.verify_draft(&draft)?;
    Ok((
        StatusCode::CREATED,
        Json(serde_json::to_value(job).unwrap()),
    ))
}

async fn get_verification(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Path(job): Path<String>,
) -> ApiResult<Json<Value>> {
    let ws = require_ws(&state)?;
    let rec = ws.get_verification(&job)?;
    authorize_draft(&state, &ws, &id, &rec.draft_id, Action::View).await?;
    Ok(Json(serde_json::to_value(rec).unwrap()))
}

async fn create_preview(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Path(draft_id): Path<String>,
) -> ApiResult<Json<Value>> {
    let ws = require_ws(&state)?;
    authorize_draft(&state, &ws, &id, &draft_id, Action::Edit).await?;
    let files: Vec<(String, String)> = ws.snapshot_files(&draft_id)?.into_iter().collect();
    let app_name = format!("draft-{draft_id}");
    state
        .preview
        .replace_sources(&app_name, &files, None)
        .await?;
    Ok(Json(json!({
        "draft": draft_id,
        "app": app_name,
        "preview_url": format!("/preview/{app_name}/")
    })))
}

async fn publish_draft(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Path(draft_id): Path<String>,
) -> ApiResult<Json<Value>> {
    let ws = require_ws(&state)?;
    authorize_draft(&state, &ws, &id, &draft_id, Action::Edit).await?;
    let proj = ws.publish_draft(&draft_id)?;
    Ok(Json(serde_json::to_value(proj).unwrap()))
}

struct WsToolHandler {
    state: GatewayState,
    identity: Identity,
    ws: Arc<WorkspaceStore>,
    op: &'static str,
}

#[async_trait]
impl ToolHandler for WsToolHandler {
    async fn call(&self, args: Value) -> Result<Value, String> {
        let draft = args.get("draft").and_then(|v| v.as_str()).unwrap_or("");
        match self.op {
            "workspace_list_files" => {
                authorize_draft(&self.state, &self.ws, &self.identity, draft, Action::View)
                    .await
                    .map_err(|e| e.0.to_string())?;
                let revision = args.get("revision").and_then(|v| v.as_str());
                let path = args.get("path").and_then(|v| v.as_str()).unwrap_or("");
                let cursor = args.get("cursor").and_then(|v| v.as_str()).unwrap_or("");
                let limit = args
                    .get("limit")
                    .and_then(|v| v.as_u64())
                    .map(|n| n as usize)
                    .unwrap_or(200);
                self.ws
                    .list_files(draft, revision, path, cursor, limit)
                    .map(|p| serde_json::to_value(p).unwrap())
                    .map_err(|e| e.to_string())
            }
            "workspace_read_file" => {
                authorize_draft(&self.state, &self.ws, &self.identity, draft, Action::View)
                    .await
                    .map_err(|e| e.0.to_string())?;
                let revision = args.get("revision").and_then(|v| v.as_str());
                let path = args.get("path").and_then(|v| v.as_str()).unwrap_or("");
                self.ws
                    .read_file(draft, revision, path)
                    .map(|f| serde_json::to_value(f).unwrap())
                    .map_err(|e| e.to_string())
            }
            "workspace_search" => {
                authorize_draft(&self.state, &self.ws, &self.identity, draft, Action::View)
                    .await
                    .map_err(|e| e.0.to_string())?;
                let revision = args.get("revision").and_then(|v| v.as_str());
                let query = args.get("query").and_then(|v| v.as_str()).unwrap_or("");
                let limit = args
                    .get("limit")
                    .and_then(|v| v.as_u64())
                    .map(|n| n as usize)
                    .unwrap_or(50);
                self.ws
                    .search(draft, revision, query, limit)
                    .map(|r| serde_json::to_value(r).unwrap())
                    .map_err(|e| e.to_string())
            }
            "workspace_apply_patch" => {
                let mut patch: PatchSet =
                    serde_json::from_value(args).map_err(|e| format!("bad patch: {e}"))?;
                authorize_draft(
                    &self.state,
                    &self.ws,
                    &self.identity,
                    &patch.draft,
                    Action::Edit,
                )
                .await
                .map_err(|e| e.0.to_string())?;
                patch.owner_id = self.identity.subject.clone();
                self.ws
                    .apply_patch(patch)
                    .map(|r| serde_json::to_value(r).unwrap())
                    .map_err(|e| e.to_string())
            }
            "workspace_verify" => {
                authorize_draft(&self.state, &self.ws, &self.identity, draft, Action::Edit)
                    .await
                    .map_err(|e| e.0.to_string())?;
                self.ws
                    .verify_draft(draft)
                    .map(|j| serde_json::to_value(j).unwrap())
                    .map_err(|e| e.to_string())
            }
            _ => Err("unknown workspace tool".into()),
        }
    }
}

async fn handle_workspace_mcp(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Json(req): Json<RpcRequest>,
) -> ApiResult<Response> {
    let ws = require_ws(&state)?;
    let mut srv = McpServer::new(ServerInfo {
        name: "foundry-workspace".into(),
        version: "0.1.0".into(),
    })
    .with_plain_tool_errors(true);

    for (name, desc, schema) in [
        (
            "workspace_list_files",
            "List files in a draft revision",
            json!({
                "type": "object",
                "properties": {
                    "draft": { "type": "string" },
                    "revision": { "type": "string" },
                    "path": { "type": "string" },
                    "cursor": { "type": "string" },
                    "limit": { "type": "integer", "default": 200 }
                },
                "required": ["draft"]
            }),
        ),
        (
            "workspace_read_file",
            "Read a file from a draft revision",
            json!({
                "type": "object",
                "properties": {
                    "draft": { "type": "string" },
                    "path": { "type": "string" },
                    "revision": { "type": "string" }
                },
                "required": ["draft", "path"]
            }),
        ),
        (
            "workspace_search",
            "Search text across a draft revision",
            json!({
                "type": "object",
                "properties": {
                    "draft": { "type": "string" },
                    "query": { "type": "string" },
                    "revision": { "type": "string" },
                    "limit": { "type": "integer", "default": 50 }
                },
                "required": ["draft", "query"]
            }),
        ),
        (
            "workspace_apply_patch",
            "Apply an atomic PatchSet to a draft",
            json!({
                "type": "object",
                "properties": {
                    "draft": { "type": "string" },
                    "base_revision": { "type": "string" },
                    "idempotency_key": { "type": "string" },
                    "operations": { "type": "array", "items": { "type": "object" } }
                },
                "required": ["draft", "base_revision", "operations"]
            }),
        ),
        (
            "workspace_verify",
            "Run verification diagnostics on a draft",
            json!({
                "type": "object",
                "properties": {
                    "draft": { "type": "string" }
                },
                "required": ["draft"]
            }),
        ),
    ] {
        srv.register_tool(
            Tool {
                name: name.into(),
                description: desc.into(),
                input_schema: schema,
            },
            Arc::new(WsToolHandler {
                state: state.clone(),
                identity: id.clone(),
                ws: ws.clone(),
                op: name,
            }),
        );
    }

    match srv.handle_rpc(req).await {
        Some(resp) => Ok(Json(serde_json::to_value(resp).unwrap()).into_response()),
        None => Ok(StatusCode::ACCEPTED.into_response()),
    }
}
