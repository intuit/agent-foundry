use std::collections::HashMap;

use axum::body::Bytes;
use axum::extract::{Extension, Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use base64::Engine as _;
use foundry_auth::{Action, Identity, ResourceRef};
use foundry_core::FoundryError;
use foundry_core::registry::{CreateIngotRequest, Ingot, ResourceLimits};
use foundry_engine::ExecuteOptions;
use foundry_snapshot::{
    AclRole, Grant, GranteeType, IngotChange, PublishManifest, PublishRecord, ResourceType, Stage,
    StagePolicy, StagingWorkspace, WorkspacePolicy,
};
use foundry_workflow::Workflow;
use serde::Deserialize;
use serde_json::{Value, json};

use crate::{ApiResult, GatewayState};

pub fn routes() -> Router<GatewayState> {
    Router::new()
        .route(
            "/v1/workspaces",
            post(create_workspace).get(list_workspaces),
        )
        .route(
            "/v1/workspaces/{id}",
            get(get_workspace)
                .put(update_workspace)
                .delete(delete_workspace),
        )
        .route(
            "/v1/stages/{stage}",
            get(get_stage_policy).put(put_stage_policy),
        )
        .route("/v1/ingots", post(v1_create_ingot).get(v1_list_ingots))
        .route(
            "/v1/ingots/{name}",
            get(v1_get_ingot)
                .put(v1_update_ingot)
                .delete(v1_delete_ingot),
        )
        .route(
            "/v1/ingots/{name}/invoke",
            post(v1_invoke_ingot).get(v1_invoke_ingot),
        )
        .route(
            "/v1/workflows",
            post(v1_create_workflow).get(v1_list_workflows),
        )
        .route(
            "/v1/workflows/{name}",
            get(v1_get_workflow)
                .put(v1_update_workflow)
                .delete(v1_delete_workflow),
        )
        .route("/v1/workflows/{name}/run", post(v1_run_workflow))
        .route("/v1/publish/preview", post(publish_preview))
        .route("/v1/publish", post(publish))
        .route("/v1/rollback", post(rollback))
        .route("/v1/publishes", get(list_publishes))
}

#[derive(Deserialize)]
struct CreateWorkspaceReq {
    display: String,
    #[serde(default)]
    policy: WorkspacePolicy,
}

#[derive(Deserialize)]
struct UpdateWorkspaceReq {
    display: Option<String>,
    policy: Option<WorkspacePolicy>,
}

#[derive(Deserialize)]
struct StageQuery {
    #[serde(default)]
    stage: String,
    #[serde(default)]
    workspace: String,
}

#[derive(Deserialize)]
struct PublishReqBody {
    workspace: String,
    workflow: String,
    #[serde(default)]
    expect_target_version: Option<i32>,
}

#[derive(Deserialize)]
struct RollbackReqBody {
    workflow: String,
    to_version: i32,
}

/// Validates `StageQuery`:
/// - omitted / `stage=prod` with empty `workspace` -> `Ok(None)` (production)
/// - `stage=draft` with non-empty `workspace` -> `Ok(Some(ws))` (draft)
/// - incomplete draft selector (`stage=draft` without workspace, `workspace` without `stage=draft`,
///   or any unknown stage) -> `Err(BadRequest)`.
fn parse_stage_query(q: &StageQuery) -> ApiResult<Option<&str>> {
    let stage = q.stage.trim();
    let ws = q.workspace.trim();
    match stage {
        "" | "prod" => {
            if !ws.is_empty() {
                return Err(FoundryError::BadRequest(
                    "workspace parameter requires stage=draft".into(),
                )
                .into());
            }
            Ok(None)
        }
        "draft" => {
            if ws.is_empty() {
                return Err(FoundryError::BadRequest(
                    "workspace is required when stage=draft".into(),
                )
                .into());
            }
            Ok(Some(ws))
        }
        other => Err(FoundryError::BadRequest(format!(
            "unknown stage {other:?}; expected 'prod' or 'draft'"
        ))
        .into()),
    }
}

async fn create_workspace(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Json(req): Json<CreateWorkspaceReq>,
) -> ApiResult<(StatusCode, Json<StagingWorkspace>)> {
    let ws = state
        .staging
        .create_workspace(req.display, id.subject.clone(), req.policy)
        .await?;
    if let Err(e) = state
        .sharer
        .on_create(
            &id.subject,
            &ResourceRef::prod(ResourceType::Workspace, &ws.id),
        )
        .await
    {
        let _ = state.staging.delete_workspace(&ws.id).await;
        return Err(e.into());
    }
    Ok((StatusCode::CREATED, Json(ws)))
}

async fn list_workspaces(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
) -> ApiResult<Json<Vec<StagingWorkspace>>> {
    let mut out = Vec::new();
    for ws in state.staging.list_workspaces().await? {
        if state
            .authorizer
            .check(
                &id,
                &ResourceRef::prod(ResourceType::Workspace, &ws.id),
                Action::View,
            )
            .await
            .is_ok()
        {
            out.push(ws);
        }
    }
    Ok(Json(out))
}

async fn get_workspace(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Path(ws_id): Path<String>,
) -> ApiResult<Json<StagingWorkspace>> {
    state
        .authorizer
        .check(
            &id,
            &ResourceRef::prod(ResourceType::Workspace, &ws_id),
            Action::View,
        )
        .await?;
    Ok(Json(state.staging.get_workspace(&ws_id).await?))
}

async fn update_workspace(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Path(ws_id): Path<String>,
    Json(req): Json<UpdateWorkspaceReq>,
) -> ApiResult<Json<StagingWorkspace>> {
    state
        .authorizer
        .check(
            &id,
            &ResourceRef::prod(ResourceType::Workspace, &ws_id),
            Action::Edit,
        )
        .await?;
    Ok(Json(
        state
            .staging
            .update_workspace(&ws_id, req.display, req.policy)
            .await?,
    ))
}

async fn delete_workspace(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Path(ws_id): Path<String>,
) -> ApiResult<StatusCode> {
    state
        .authorizer
        .check(
            &id,
            &ResourceRef::prod(ResourceType::Workspace, &ws_id),
            Action::Delete,
        )
        .await?;
    state.staging.delete_workspace(&ws_id).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn get_stage_policy(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Path(stage): Path<String>,
) -> ApiResult<Json<StagePolicy>> {
    state
        .authorizer
        .check(
            &id,
            &ResourceRef::prod(ResourceType::StagePolicy, &stage),
            Action::View,
        )
        .await?;
    Ok(Json(state.staging.get_stage_policy(&stage).await?))
}

async fn put_stage_policy(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Path(stage): Path<String>,
    Json(mut policy): Json<StagePolicy>,
) -> ApiResult<Json<StagePolicy>> {
    state
        .authorizer
        .check(
            &id,
            &ResourceRef::prod(ResourceType::StagePolicy, &stage),
            Action::Edit,
        )
        .await?;
    policy.stage = stage;
    Ok(Json(state.staging.save_stage_policy(policy).await?))
}

async fn v1_create_ingot(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Query(q): Query<StageQuery>,
    Json(req): Json<CreateIngotRequest>,
) -> ApiResult<(StatusCode, Json<Value>)> {
    let Some(ws) = parse_stage_query(&q)? else {
        return Err(FoundryError::BadRequest(
            "use ?stage=draft&workspace=<id> for draft ingots".into(),
        )
        .into());
    };
    state
        .authorizer
        .check(
            &id,
            &ResourceRef::prod(ResourceType::Workspace, ws),
            Action::Edit,
        )
        .await?;
    if req.name.trim().is_empty() {
        return Err(FoundryError::BadRequest("name is required".into()).into());
    }
    let wasm_bytes = base64::engine::general_purpose::STANDARD
        .decode(req.wasm_base64.trim())
        .map_err(|e| FoundryError::BadRequest(format!("invalid wasm_base64: {e}")))?;
    let _ = state.engine.compile(&wasm_bytes)?;
    let mut limits = req.resource_limits.unwrap_or_default();
    limits.resolve_defaults();
    limits.validate()?;
    let now = chrono::Utc::now();
    // Store full `Ingot`-compatible metadata JSON so resolver decodes `resource_limits` cleanly.
    let ingot_meta = Ingot {
        name: req.name.clone(),
        version: 1,
        language: req.language,
        owner: id.subject.clone(),
        status: "active".into(),
        created_at: now,
        updated_at: now,
        resource_limits: limits,
        wasm_bytes: Vec::new(),
    };
    let body = serde_json::to_value(&ingot_meta)
        .map_err(|e| FoundryError::Storage(format!("serialize draft ingot: {e}")))?;
    let rec = state
        .staging
        .save_draft_ingot(ws, &req.name, &wasm_bytes, body)
        .await?;
    Ok((
        StatusCode::CREATED,
        Json(serde_json::to_value(rec).unwrap()),
    ))
}

async fn v1_list_ingots(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Query(q): Query<StageQuery>,
) -> ApiResult<Json<Value>> {
    if let Some(ws) = parse_stage_query(&q)? {
        state
            .authorizer
            .check(
                &id,
                &ResourceRef::prod(ResourceType::Workspace, ws),
                Action::View,
            )
            .await?;
        let list = state.store.list_workspace_ingots(ws).await?;
        return Ok(Json(serde_json::to_value(list).unwrap()));
    }
    let mut visible = Vec::new();
    for ing in state.registry.list_metadata() {
        if state
            .authorizer
            .check(
                &id,
                &ResourceRef::prod(ResourceType::Ingot, &ing.name),
                Action::View,
            )
            .await
            .is_ok()
        {
            visible.push(ing);
        }
    }
    Ok(Json(serde_json::to_value(visible).unwrap()))
}

async fn v1_get_ingot(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Path(name): Path<String>,
    Query(q): Query<StageQuery>,
) -> ApiResult<Json<Value>> {
    if let Some(ws) = parse_stage_query(&q)? {
        state
            .authorizer
            .check(
                &id,
                &ResourceRef::prod(ResourceType::Workspace, ws),
                Action::View,
            )
            .await?;
        let rec = state.store.load_workspace_ingot(ws, &name).await?;
        return Ok(Json(serde_json::to_value(rec).unwrap()));
    }
    state
        .authorizer
        .check(
            &id,
            &ResourceRef::prod(ResourceType::Ingot, &name),
            Action::View,
        )
        .await?;
    Ok(Json(
        serde_json::to_value(state.registry.get(&name)?).unwrap(),
    ))
}

async fn v1_update_ingot(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Path(name): Path<String>,
    Query(q): Query<StageQuery>,
    Json(mut req): Json<CreateIngotRequest>,
) -> ApiResult<Json<Value>> {
    req.name = name;
    let (_, Json(val)) = v1_create_ingot(State(state), Extension(id), Query(q), Json(req)).await?;
    Ok(Json(val))
}

async fn v1_delete_ingot(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Path(name): Path<String>,
    Query(q): Query<StageQuery>,
) -> ApiResult<StatusCode> {
    if let Some(ws) = parse_stage_query(&q)? {
        state
            .authorizer
            .check(
                &id,
                &ResourceRef::prod(ResourceType::Workspace, ws),
                Action::Edit,
            )
            .await?;
        state.store.delete_workspace_ingot(ws, &name).await?;
        return Ok(StatusCode::NO_CONTENT);
    }
    state
        .authorizer
        .check(
            &id,
            &ResourceRef::prod(ResourceType::Ingot, &name),
            Action::Delete,
        )
        .await?;
    let _ = state.registry.get(&name)?;
    state.store.delete_ingot(&name).await?;
    state.registry.delete(&name)?;
    state.engine.invalidate_cache(&name);
    state.engine.hostfns().delete_ingot_data(&name);
    Ok(StatusCode::NO_CONTENT)
}

async fn v1_invoke_ingot(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Path(name): Path<String>,
    Query(q): Query<StageQuery>,
    body: Bytes,
) -> ApiResult<Response> {
    if let Some(ws_id) = parse_stage_query(&q)? {
        state
            .authorizer
            .check(
                &id,
                &ResourceRef::prod(ResourceType::Workspace, ws_id),
                Action::Invoke,
            )
            .await?;
        let ws = state.staging.get_workspace(ws_id).await?;
        let rec = state.store.load_workspace_ingot(ws_id, &name).await?;
        let wasm_bytes = state.store.load_blob(&rec.blob_hash).await?;
        let limits: ResourceLimits = rec
            .body
            .get("resource_limits")
            .and_then(|v| serde_json::from_value(v.clone()).ok())
            .unwrap_or_default();
        let ingot = Ingot {
            name: format!("_draft.{ws_id}.{name}"),
            version: rec.version,
            language: String::new(),
            owner: ws.owner,
            status: "active".into(),
            created_at: rec.updated_at,
            updated_at: rec.updated_at,
            resource_limits: limits,
            wasm_bytes,
        };
        let opts = ExecuteOptions {
            disable_bindings: true,
            allowed_hosts_floor: if ws.policy.draft_allowed_hosts.is_empty() {
                None
            } else {
                Some(ws.policy.draft_allowed_hosts)
            },
            ..Default::default()
        };
        let out = state
            .engine
            .execute_resolved(&rec.blob_hash, &ingot, &body, opts)
            .await?;
        return Ok(out.into_response());
    }
    state
        .authorizer
        .check(
            &id,
            &ResourceRef::prod(ResourceType::Ingot, &name),
            Action::Invoke,
        )
        .await?;
    let ingot = state.registry.get(&name)?;
    let out = state.engine.execute(&ingot, &body).await?;
    Ok(out.into_response())
}

async fn v1_create_workflow(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Query(q): Query<StageQuery>,
    Json(mut wf): Json<Workflow>,
) -> ApiResult<(StatusCode, Json<Value>)> {
    if let Some(ws) = parse_stage_query(&q)? {
        state
            .authorizer
            .check(
                &id,
                &ResourceRef::prod(ResourceType::Workspace, ws),
                Action::Edit,
            )
            .await?;
        if wf.owner.is_empty() {
            wf.owner = id.subject.clone();
        }
        let rec = state.staging.save_draft_workflow(ws, wf).await?;
        return Ok((
            StatusCode::CREATED,
            Json(serde_json::to_value(rec).unwrap()),
        ));
    }
    if wf.owner.is_empty() {
        wf.owner = id.subject.clone();
    }
    let mut probe = wf.clone();
    probe.normalize_and_validate()?;
    for ing in probe.referenced_ingots() {
        let exists = if state.registry.get(&ing).is_ok() {
            true
        } else {
            match state.store.load_ingot(&ing).await {
                Ok(r) => r.status != "deleted",
                Err(FoundryError::NotFound(_)) => false,
                Err(e) => return Err(e.into()),
            }
        };
        if exists {
            state
                .authorizer
                .check(
                    &id,
                    &ResourceRef::prod(ResourceType::Ingot, &ing),
                    Action::Invoke,
                )
                .await?;
        }
    }
    let created = state.workflows.register(wf).await?;
    if let Err(e) = state
        .sharer
        .on_create(
            &id.subject,
            &ResourceRef::prod(ResourceType::Workflow, &created.name),
        )
        .await
    {
        let _ = state.workflows.delete(&created.name).await;
        return Err(e.into());
    }
    Ok((
        StatusCode::CREATED,
        Json(serde_json::to_value(created).unwrap()),
    ))
}

async fn v1_list_workflows(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Query(q): Query<StageQuery>,
) -> ApiResult<Json<Value>> {
    if let Some(ws) = parse_stage_query(&q)? {
        state
            .authorizer
            .check(
                &id,
                &ResourceRef::prod(ResourceType::Workspace, ws),
                Action::View,
            )
            .await?;
        let list = state.store.list_workspace_workflows(ws).await?;
        return Ok(Json(serde_json::to_value(list).unwrap()));
    }
    let mut visible = Vec::new();
    for wf in state.workflows.list() {
        if state
            .authorizer
            .check(
                &id,
                &ResourceRef::prod(ResourceType::Workflow, &wf.name),
                Action::View,
            )
            .await
            .is_ok()
        {
            visible.push(wf);
        }
    }
    Ok(Json(serde_json::to_value(visible).unwrap()))
}

async fn v1_get_workflow(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Path(name): Path<String>,
    Query(q): Query<StageQuery>,
) -> ApiResult<Json<Value>> {
    if let Some(ws) = parse_stage_query(&q)? {
        state
            .authorizer
            .check(
                &id,
                &ResourceRef::prod(ResourceType::Workspace, ws),
                Action::View,
            )
            .await?;
        let rec = state.store.load_workspace_workflow(ws, &name).await?;
        return Ok(Json(serde_json::to_value(rec).unwrap()));
    }
    state
        .authorizer
        .check(
            &id,
            &ResourceRef::prod(ResourceType::Workflow, &name),
            Action::View,
        )
        .await?;
    Ok(Json(
        serde_json::to_value(state.workflows.get(&name)?).unwrap(),
    ))
}

async fn v1_update_workflow(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Path(name): Path<String>,
    Query(q): Query<StageQuery>,
    Json(mut wf): Json<Workflow>,
) -> ApiResult<Json<Value>> {
    wf.name = name.clone();
    if let Some(ws) = parse_stage_query(&q)? {
        state
            .authorizer
            .check(
                &id,
                &ResourceRef::prod(ResourceType::Workspace, ws),
                Action::Edit,
            )
            .await?;
        let rec = state.staging.save_draft_workflow(ws, wf).await?;
        return Ok(Json(serde_json::to_value(rec).unwrap()));
    }
    state
        .authorizer
        .check(
            &id,
            &ResourceRef::prod(ResourceType::Workflow, &name),
            Action::Edit,
        )
        .await?;
    let mut probe = wf.clone();
    probe.normalize_and_validate()?;
    for ing in probe.referenced_ingots() {
        let exists = if state.registry.get(&ing).is_ok() {
            true
        } else {
            match state.store.load_ingot(&ing).await {
                Ok(r) => r.status != "deleted",
                Err(FoundryError::NotFound(_)) => false,
                Err(e) => return Err(e.into()),
            }
        };
        if exists {
            state
                .authorizer
                .check(
                    &id,
                    &ResourceRef::prod(ResourceType::Ingot, &ing),
                    Action::Invoke,
                )
                .await?;
        }
    }
    Ok(Json(
        serde_json::to_value(state.workflows.update(&name, wf).await?).unwrap(),
    ))
}

async fn v1_delete_workflow(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Path(name): Path<String>,
    Query(q): Query<StageQuery>,
) -> ApiResult<StatusCode> {
    if let Some(ws) = parse_stage_query(&q)? {
        state
            .authorizer
            .check(
                &id,
                &ResourceRef::prod(ResourceType::Workspace, ws),
                Action::Edit,
            )
            .await?;
        state.store.delete_workspace_workflow(ws, &name).await?;
        return Ok(StatusCode::NO_CONTENT);
    }
    state
        .authorizer
        .check(
            &id,
            &ResourceRef::prod(ResourceType::Workflow, &name),
            Action::Delete,
        )
        .await?;
    state.workflows.delete(&name).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn v1_run_workflow(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Path(name): Path<String>,
    Query(q): Query<StageQuery>,
    body: Option<Json<Value>>,
) -> ApiResult<(StatusCode, Json<Value>)> {
    if parse_stage_query(&q)?.is_some() {
        return Err(FoundryError::BadRequest(
            "draft workflow execution is not supported; omit stage and workspace to run production"
                .into(),
        )
        .into());
    }
    state
        .authorizer
        .check(
            &id,
            &ResourceRef::prod(ResourceType::Workflow, &name),
            Action::Invoke,
        )
        .await?;
    let input = body.map(|Json(v)| v).unwrap_or(json!({}));
    let run = if state.distributed {
        state
            .workflows
            .enqueue_run(&name, input, id.subject)
            .await?
    } else {
        state.workflows.start_run(&name, input, id.subject).await?
    };
    Ok((
        StatusCode::ACCEPTED,
        Json(serde_json::to_value(run).unwrap()),
    ))
}

async fn publish_preview(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Json(req): Json<PublishReqBody>,
) -> ApiResult<Json<PublishManifest>> {
    state
        .authorizer
        .check(
            &id,
            &ResourceRef::prod(ResourceType::Workspace, &req.workspace),
            Action::View,
        )
        .await?;
    Ok(Json(
        state
            .staging
            .preview_publish(&req.workspace, &req.workflow)
            .await?,
    ))
}

struct PreparedIngot {
    ingot: Ingot,
    blob_hash: String,
    body: Value,
}

/// Validates and prepares all ingots and workflow definitions from a
/// `PublishManifest` before committing to durable storage so blob, naming,
/// WASM compilation, resource-limit, or workflow validation errors fail cleanly
/// without touching production state.
async fn prepare_manifest_live(
    state: &GatewayState,
    manifest: &PublishManifest,
    workflow_name: &str,
    actor: &str,
) -> ApiResult<(Vec<PreparedIngot>, Workflow)> {
    if workflow_name.starts_with("wf_") {
        return Err(FoundryError::BadRequest(
            "workflow name cannot use reserved catalog prefix \"wf_\"".into(),
        )
        .into());
    }
    let mut prepared_ingots: Vec<PreparedIngot> = Vec::with_capacity(manifest.ingots.len());
    for ing_rec in &manifest.ingots {
        foundry_core::registry::validate_ingot_name(&ing_rec.name, "publish")?;
        if ing_rec.name.starts_with("mod_") {
            return Err(FoundryError::BadRequest(format!(
                "invalid ingot name {:?} in publish manifest",
                ing_rec.name
            ))
            .into());
        }
        let bytes = state.store.load_blob(&ing_rec.blob_hash).await?;
        let _ = state.engine.compile(&bytes)?;
        let mut limits: ResourceLimits = ing_rec
            .body
            .get("resource_limits")
            .and_then(|v| serde_json::from_value(v.clone()).ok())
            .unwrap_or_default();
        limits.resolve_defaults();
        limits.validate()?;
        let lang = ing_rec
            .body
            .get("language")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        prepared_ingots.push(PreparedIngot {
            ingot: Ingot {
                name: ing_rec.name.clone(),
                version: ing_rec.version,
                language: lang,
                owner: actor.to_string(),
                status: "active".into(),
                created_at: ing_rec.updated_at,
                updated_at: ing_rec.updated_at,
                resource_limits: limits,
                wasm_bytes: bytes,
            },
            blob_hash: ing_rec.blob_hash.clone(),
            body: ing_rec.body.clone(),
        });
    }
    let mut prepared_wf: Workflow = serde_json::from_value(manifest.workflow.body.clone())
        .map_err(|e| FoundryError::BadRequest(format!("invalid workflow manifest body: {e}")))?;
    prepared_wf.name = workflow_name.to_string();
    prepared_wf.normalize_and_validate()?;
    Ok((prepared_ingots, prepared_wf))
}

/// Reconciles local in-memory ingots against authoritative durable storage
/// after a committed publish or rollback (caller holds sorted per-ingot locks).
/// Never downgrades live state if another replica superseded or deleted a
/// shared ingot, and never mutates durable storage on transient read errors.
async fn reconcile_live_ingots_after_commit(
    state: &GatewayState,
    prepared_ingots: Vec<PreparedIngot>,
    actor: &str,
) {
    let now = chrono::Utc::now();
    for mut pi in prepared_ingots {
        let name = pi.ingot.name.clone();
        match state.store.load_ingot(&name).await {
            Ok(durable) if durable.status == "deleted" => {
                tracing::info!(
                    ingot = %name,
                    "skipping local ingot activation; ingot was deleted after commit"
                );
                let _ = state.registry.delete(&name);
                state.engine.invalidate_cache(&name);
                state.engine.hostfns().delete_ingot_data(&name);
            }
            Ok(durable) if durable.blob_hash == pi.blob_hash && durable.body == pi.body => {
                pi.ingot.version = durable.version;
                pi.ingot.updated_at = durable.updated_at;
                let cfg = pi.ingot.resource_limits.config.clone();
                state.registry.install_validated(pi.ingot);
                state.engine.invalidate_cache(&name);
                state.engine.hostfns().replace_config(&name, &cfg);
                let _ = state
                    .store
                    .publish_ingot_change(IngotChange {
                        name,
                        op: "update".into(),
                        at: now,
                    })
                    .await;
            }
            Ok(durable) => {
                // Another replica already committed a newer version of this shared
                // ingot; converge forward to the durable version instead of
                // installing our older bytes.
                tracing::info!(
                    ingot = %name,
                    durable_version = durable.version,
                    "shared ingot superseded in durable store; refreshing live registry forward"
                );
                match state.store.load_blob(&durable.blob_hash).await {
                    Ok(bytes) => {
                        let mut limits: ResourceLimits = durable
                            .body
                            .get("resource_limits")
                            .and_then(|v| serde_json::from_value(v.clone()).ok())
                            .unwrap_or_default();
                        limits.resolve_defaults();
                        if foundry_core::registry::validate_ingot_name(&durable.name, "reconcile")
                            .is_ok()
                            && limits.validate().is_ok()
                            && state.engine.compile(&bytes).is_ok()
                        {
                            let cfg = limits.config.clone();
                            let lang = durable
                                .body
                                .get("language")
                                .and_then(|v| v.as_str())
                                .unwrap_or("")
                                .to_string();
                            let owner = durable
                                .body
                                .get("owner")
                                .and_then(|v| v.as_str())
                                .unwrap_or(actor)
                                .to_string();
                            state.registry.install_validated(Ingot {
                                name: durable.name.clone(),
                                version: durable.version,
                                language: lang,
                                owner,
                                status: "active".into(),
                                created_at: durable.updated_at,
                                updated_at: durable.updated_at,
                                resource_limits: limits,
                                wasm_bytes: bytes,
                            });
                            state.engine.invalidate_cache(&name);
                            state.engine.hostfns().replace_config(&name, &cfg);
                        } else {
                            tracing::warn!(
                                ingot = %name,
                                durable_version = durable.version,
                                "failed to validate newer durable ingot; skipping stale local install"
                            );
                        }
                    }
                    Err(e) => {
                        tracing::warn!(
                            ingot = %name,
                            durable_version = durable.version,
                            error = %e,
                            "failed to load newer durable ingot blob; skipping stale local install"
                        );
                    }
                }
            }
            Err(FoundryError::NotFound(_)) => {
                tracing::info!(
                    ingot = %name,
                    "skipping local ingot activation; ingot absent in durable store"
                );
                let _ = state.registry.delete(&name);
                state.engine.invalidate_cache(&name);
                state.engine.hostfns().delete_ingot_data(&name);
            }
            Err(e) => {
                tracing::warn!(
                    ingot = %name,
                    error = %e,
                    "skipping local ingot activation due to durable store read error; durable commit preserved"
                );
            }
        }
    }
}

async fn publish(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Json(req): Json<PublishReqBody>,
) -> ApiResult<Json<PublishRecord>> {
    // Check workspace access before resolving draft workflows so callers
    // without workspace access cannot enumerate draft workflow names.
    state
        .authorizer
        .check_publish(&id, &req.workspace, &[])
        .await?;

    // Serialize per-workflow publish/rollback across commit and live cache
    // reconciliation so delayed activation cannot overwrite newer live state.
    let wf_mutex = state.workflow_lock(&req.workflow);
    let _wf_guard = wf_mutex.lock().await;

    let manifest = state
        .staging
        .preview_publish(&req.workspace, &req.workflow)
        .await?;
    let prev_prod_version = manifest.current_prod_version;
    let expect_target_version = req.expect_target_version.unwrap_or(prev_prod_version);

    // Acquire sorted per-ingot locks across authorization, commit, and live reconciliation.
    let mut sorted_ingots: Vec<String> = manifest.ingots.iter().map(|i| i.name.clone()).collect();
    sorted_ingots.sort();
    sorted_ingots.dedup();
    let ingot_mutexes: Vec<std::sync::Arc<tokio::sync::Mutex<()>>> =
        sorted_ingots.iter().map(|n| state.ingot_lock(n)).collect();
    let mut _ingot_guards = Vec::with_capacity(ingot_mutexes.len());
    for m in &ingot_mutexes {
        _ingot_guards.push(m.lock().await);
    }

    // Determine production existence from the durable store (not pod-local cache)
    // and bind the exact observed existence for workflows, ingots, and schedules
    // into the publish transaction.
    let now = chrono::Utc::now();
    let prepared_schedules = manifest.prepare_unique_schedules(&id.subject, now)?;
    let mut existing = Vec::new();
    let wf_existed = match state.store.load_def_by_name(&req.workflow).await {
        Ok(_) => true,
        Err(FoundryError::NotFound(_)) => false,
        Err(e) => return Err(e.into()),
    };
    if wf_existed {
        existing.push(ResourceRef::prod(ResourceType::Workflow, &req.workflow));
    }
    let mut existed_ingots = std::collections::HashSet::new();
    let mut expected_ingot_existence: HashMap<String, bool> = HashMap::new();
    for ing in &manifest.ingots {
        match state.store.load_ingot(&ing.name).await {
            Ok(r) if r.status != "deleted" => {
                existing.push(ResourceRef::prod(ResourceType::Ingot, &ing.name));
                existed_ingots.insert(ing.name.clone());
                expected_ingot_existence.insert(ing.name.clone(), true);
            }
            Ok(_) | Err(FoundryError::NotFound(_)) => {
                expected_ingot_existence.insert(ing.name.clone(), false);
            }
            Err(e) => return Err(e.into()),
        }
    }
    let mut existed_schedules = std::collections::HashSet::new();
    let mut expected_schedule_existence: HashMap<String, bool> = HashMap::new();
    for sched in &prepared_schedules {
        match state.store.load_schedule(&sched.id).await {
            Ok(_) => {
                existing.push(ResourceRef::prod(ResourceType::Schedule, &sched.id));
                existed_schedules.insert(sched.id.clone());
                expected_schedule_existence.insert(sched.id.clone(), true);
            }
            Err(FoundryError::NotFound(_)) => {
                expected_schedule_existence.insert(sched.id.clone(), false);
            }
            Err(e) => return Err(e.into()),
        }
    }
    state
        .authorizer
        .check_publish(&id, &req.workspace, &existing)
        .await?;

    // Prepare and validate all activation inputs before committing so blob,
    // naming, compilation, resource-limit, or workflow validation errors fail
    // cleanly before touching durable prod state.
    let (prepared_ingots, prepared_wf) =
        prepare_manifest_live(&state, &manifest, &req.workflow, &id.subject).await?;

    // Build creator Owner grants to commit atomically inside the publish transaction.
    let mut creator_grants = Vec::new();
    if !wf_existed {
        creator_grants.push(Grant {
            id: String::new(),
            resource_type: ResourceType::Workflow,
            stage: Stage::Prod,
            resource_name: req.workflow.clone(),
            grantee_type: GranteeType::User,
            grantee_id: id.subject.clone(),
            role: AclRole::Owner,
            granted_by: id.subject.clone(),
            granted_at: now,
            derived_from: String::new(),
        });
    }
    for ing_name in &sorted_ingots {
        if !existed_ingots.contains(ing_name) {
            creator_grants.push(Grant {
                id: String::new(),
                resource_type: ResourceType::Ingot,
                stage: Stage::Prod,
                resource_name: ing_name.clone(),
                grantee_type: GranteeType::User,
                grantee_id: id.subject.clone(),
                role: AclRole::Owner,
                granted_by: id.subject.clone(),
                granted_at: now,
                derived_from: String::new(),
            });
        }
    }
    for sched in &prepared_schedules {
        if !existed_schedules.contains(&sched.id) {
            creator_grants.push(Grant {
                id: String::new(),
                resource_type: ResourceType::Schedule,
                stage: Stage::Prod,
                resource_name: sched.id.clone(),
                grantee_type: GranteeType::User,
                grantee_id: id.subject.clone(),
                role: AclRole::Owner,
                granted_by: id.subject.clone(),
                granted_at: now,
                derived_from: String::new(),
            });
        }
    }

    // Commit the exact authorized manifest + existence guards + creator grants atomically.
    let rec = state
        .staging
        .publish_manifest_checked(
            manifest,
            &id.subject,
            expect_target_version,
            expected_ingot_existence,
            expected_schedule_existence,
            creator_grants,
        )
        .await?;

    // Reconcile local live caches against the authoritative durable store
    // (fenced for both shared ingots and the workflow head).
    reconcile_live_ingots_after_commit(&state, prepared_ingots, &id.subject).await;
    state
        .workflows
        .reconcile_live_def(&req.workflow, rec.target_version, prepared_wf)
        .await;

    Ok(Json(rec))
}

async fn rollback(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Json(req): Json<RollbackReqBody>,
) -> ApiResult<Json<PublishRecord>> {
    state
        .authorizer
        .check(
            &id,
            &ResourceRef::prod(ResourceType::Workflow, &req.workflow),
            Action::Edit,
        )
        .await?;

    // Serialize per-workflow across target inspection, commit, and live cache reconciliation.
    let wf_mutex = state.workflow_lock(&req.workflow);
    let _wf_guard = wf_mutex.lock().await;

    // Load and validate the exact target rollback manifest before changing the stored production version.
    let history = state.staging.list_publishes(&req.workflow).await?;
    let target_pub = history
        .iter()
        .find(|p| p.target_version == req.to_version)
        .cloned()
        .ok_or_else(|| {
            FoundryError::NotFound(format!(
                "publish version {} for workflow {:?} not found",
                req.to_version, req.workflow
            ))
        })?;
    let manifest: PublishManifest = serde_json::from_value(target_pub.manifest.clone())
        .map_err(|e| FoundryError::Storage(format!("corrupt rollback manifest: {e}")))?;

    // Acquire sorted per-ingot locks across authorization, commit, and live reconciliation.
    let mut sorted_ingots: Vec<String> = manifest.ingots.iter().map(|i| i.name.clone()).collect();
    sorted_ingots.sort();
    sorted_ingots.dedup();
    let ingot_mutexes: Vec<std::sync::Arc<tokio::sync::Mutex<()>>> =
        sorted_ingots.iter().map(|n| state.ingot_lock(n)).collect();
    let mut _ingot_guards = Vec::with_capacity(ingot_mutexes.len());
    for m in &ingot_mutexes {
        _ingot_guards.push(m.lock().await);
    }

    // Authorize Edit on every shared/touched Ingot AND existing production Schedule
    // in the target manifest, and bind observed schedule existence into the commit.
    for ing_name in &sorted_ingots {
        state
            .authorizer
            .check(
                &id,
                &ResourceRef::prod(ResourceType::Ingot, ing_name),
                Action::Edit,
            )
            .await?;
    }
    let now = chrono::Utc::now();
    let prepared_schedules = manifest.prepare_unique_schedules(&id.subject, now)?;
    let mut expected_schedule_existence: HashMap<String, bool> = HashMap::new();
    let mut creator_grants: Vec<Grant> = Vec::new();
    for sched in &prepared_schedules {
        match state.store.load_schedule(&sched.id).await {
            Ok(_) => {
                state
                    .authorizer
                    .check(
                        &id,
                        &ResourceRef::prod(ResourceType::Schedule, &sched.id),
                        Action::Edit,
                    )
                    .await?;
                expected_schedule_existence.insert(sched.id.clone(), true);
            }
            Err(FoundryError::NotFound(_)) => {
                expected_schedule_existence.insert(sched.id.clone(), false);
                creator_grants.push(Grant {
                    id: String::new(),
                    resource_type: ResourceType::Schedule,
                    stage: Stage::Prod,
                    resource_name: sched.id.clone(),
                    grantee_type: GranteeType::User,
                    grantee_id: id.subject.clone(),
                    role: AclRole::Owner,
                    granted_by: id.subject.clone(),
                    granted_at: now,
                    derived_from: String::new(),
                });
            }
            Err(e) => return Err(e.into()),
        }
    }

    // Prepare and validate target ingots and workflow before committing the rollback.
    let (prepared_ingots, prepared_wf) =
        prepare_manifest_live(&state, &manifest, &req.workflow, &id.subject).await?;

    let prev_prod_version = match state.store.load_def_by_name(&req.workflow).await {
        Ok(d) => d.version,
        Err(FoundryError::NotFound(_)) => 0,
        Err(e) => return Err(e.into()),
    };

    // Always bind the rollback commit to `prev_prod_version` (including 0 when
    // the workflow is currently deleted) and `expected_schedule_existence`.
    let rec = state
        .staging
        .rollback_checked(
            &req.workflow,
            req.to_version,
            &id.subject,
            prev_prod_version,
            expected_schedule_existence,
            creator_grants,
        )
        .await?;

    // Reconcile local live caches against the authoritative durable store
    // (fenced for both shared ingots and the workflow head).
    reconcile_live_ingots_after_commit(&state, prepared_ingots, &id.subject).await;
    state
        .workflows
        .reconcile_live_def(&req.workflow, rec.target_version, prepared_wf)
        .await;

    Ok(Json(rec))
}

async fn list_publishes(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Query(q): Query<HashMap<String, String>>,
) -> ApiResult<Json<Vec<PublishRecord>>> {
    let wf = q.get("workflow").map(String::as_str).unwrap_or("");
    if !wf.is_empty() {
        state
            .authorizer
            .check(
                &id,
                &ResourceRef::prod(ResourceType::Workflow, wf),
                Action::View,
            )
            .await?;
        return Ok(Json(state.staging.list_publishes(wf).await?));
    }
    let all = state.staging.list_publishes("").await?;
    let mut visible = Vec::new();
    let mut auth_cache: HashMap<String, bool> = HashMap::new();
    for rec in all {
        let allowed = match auth_cache.get(&rec.workflow_name) {
            Some(&ok) => ok,
            None => {
                let ok = match state
                    .authorizer
                    .check(
                        &id,
                        &ResourceRef::prod(ResourceType::Workflow, &rec.workflow_name),
                        Action::View,
                    )
                    .await
                {
                    Ok(()) => true,
                    Err(FoundryError::NotFound(_)) | Err(FoundryError::Forbidden(_)) => false,
                    Err(e) => return Err(e.into()),
                };
                auth_cache.insert(rec.workflow_name.clone(), ok);
                ok
            }
        };
        if allowed {
            visible.push(rec);
        }
    }
    Ok(Json(visible))
}

#[allow(dead_code)]
fn _stage_ref(ws: &str) -> ResourceRef {
    ResourceRef {
        resource_type: ResourceType::Workspace,
        stage: Stage::Prod,
        workspace: None,
        name: ws.to_string(),
    }
}
