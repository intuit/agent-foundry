use std::collections::HashMap;
use std::time::{Duration, Instant};

use axum::extract::{Extension, Path, Query, State};
use axum::http::StatusCode;
use axum::routing::{get, post};
use axum::{Json, Router};
use chrono::Utc;
use foundry_auth::{Action, Identity, ResourceRef};
use foundry_core::FoundryError;
use foundry_snapshot::{ResourceType, Snapshot, SnapshotMeta, Stage};
use foundry_workflow::{ForkOptions, Workflow, WorkflowRun};
use serde_json::{Value, json};
use uuid::Uuid;

use crate::{ApiResult, GatewayState};

pub fn routes() -> Router<GatewayState> {
    Router::new()
        .route("/workflows", post(create_workflow).get(list_workflows))
        .route(
            "/workflows/{name}",
            get(get_workflow)
                .put(update_workflow)
                .delete(delete_workflow),
        )
        .route("/workflows/{name}/run", post(run_workflow))
        .route("/workflows/{name}/runs", get(list_runs))
        .route("/workflows/{name}/runs/{run_id}", get(get_run))
        .route("/workflows/{name}/runs/{run_id}/cancel", post(cancel_run))
        .route("/workflows/{name}/runs/{run_id}/pause", post(pause_run))
        .route("/workflows/{name}/runs/{run_id}/resume", post(resume_run))
        .route("/workflows/{name}/runs/{run_id}/fork", post(fork_run))
        .route(
            "/workflows/{name}/runs/{run_id}/snapshots",
            get(list_snapshots),
        )
        .route(
            "/workflows/{name}/runs/{run_id}/snapshots/{snapshot_id}",
            get(get_snapshot),
        )
        // /v1/foundry/* versioned catalog endpoints
        .route(
            "/v1/foundry/workflows",
            post(v1_create_workflow).get(v1_list_workflows),
        )
        .route("/v1/foundry/workflows/{id}", get(v1_get_workflow))
        .route(
            "/v1/foundry/workflows/{id}/versions",
            post(v1_create_workflow_version).get(v1_list_workflow_versions),
        )
        .route(
            "/v1/foundry/workflow-versions/{id}",
            get(v1_get_workflow_version),
        )
        .route(
            "/v1/foundry/modules",
            post(v1_create_module).get(v1_list_modules),
        )
        .route("/v1/foundry/modules/{id}", get(v1_get_module))
        .route(
            "/v1/foundry/modules/{id}/versions",
            post(v1_create_module_version).get(v1_list_module_versions),
        )
        .route(
            "/v1/foundry/module-versions/{id}",
            get(v1_get_module_version),
        )
        .route(
            "/v1/foundry/workflow-versions/{id}/runs",
            post(v1_create_run),
        )
        .route("/v1/foundry/runs/{id}", get(v1_get_run))
}

/// Verifies the caller holds `Action::Invoke` on every currently-existing
/// ingot referenced by `wf`. References to not-yet-registered ingots are
/// allowed without failing solely for being absent.
async fn check_referenced_ingots_invoker(
    state: &GatewayState,
    id: &Identity,
    wf: &Workflow,
) -> ApiResult<()> {
    for ing in wf.referenced_ingots() {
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
                    id,
                    &ResourceRef::prod(ResourceType::Ingot, &ing),
                    Action::Invoke,
                )
                .await?;
        }
    }
    Ok(())
}

async fn create_workflow(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Json(mut wf): Json<Workflow>,
) -> ApiResult<(StatusCode, Json<Value>)> {
    if wf.name.starts_with("wf_") {
        return Err(FoundryError::BadRequest(
            "workflow name cannot use reserved catalog prefix \"wf_\"".into(),
        )
        .into());
    }
    // Normalize temporarily to inspect all referenced ingots (steps & nodes).
    let mut probe = wf.clone();
    probe.normalize_and_validate()?;
    check_referenced_ingots_invoker(&state, &id, &probe).await?;

    if wf.owner.is_empty() {
        wf.owner = id.subject.clone();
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
        Json(json!({
            "name": created.name,
            "version": created.version,
            "steps": created.nodes.len(),
            "nodes": created.nodes.len(),
            "status": "active"
        })),
    ))
}

async fn list_workflows(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
) -> ApiResult<Json<Vec<Workflow>>> {
    let mut out = Vec::new();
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
            out.push(wf);
        }
    }
    Ok(Json(out))
}

async fn get_workflow(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Path(name): Path<String>,
) -> ApiResult<Json<Workflow>> {
    state
        .authorizer
        .check(
            &id,
            &ResourceRef::prod(ResourceType::Workflow, &name),
            Action::View,
        )
        .await?;
    Ok(Json(state.workflows.get(&name)?))
}

async fn update_workflow(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Path(name): Path<String>,
    Json(wf): Json<Workflow>,
) -> ApiResult<Json<Workflow>> {
    if name.starts_with("wf_") {
        return Err(FoundryError::BadRequest(
            "workflow name cannot use reserved catalog prefix \"wf_\"".into(),
        )
        .into());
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
    probe.name = name.clone();
    probe.normalize_and_validate()?;
    check_referenced_ingots_invoker(&state, &id, &probe).await?;
    Ok(Json(state.workflows.update(&name, wf).await?))
}

async fn delete_workflow(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Path(name): Path<String>,
) -> ApiResult<StatusCode> {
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

async fn run_workflow(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Path(name): Path<String>,
    Query(q): Query<HashMap<String, String>>,
    body: Option<Json<Value>>,
) -> ApiResult<(StatusCode, Json<Value>)> {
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
            .enqueue_run(&name, input, id.subject.clone())
            .await?
    } else {
        state
            .workflows
            .start_run(&name, input, id.subject.clone())
            .await?
    };

    let wait = q
        .get("wait")
        .map(|v| v == "true" || v == "1")
        .unwrap_or(false);
    if wait {
        let start = Instant::now();
        loop {
            let cur = state.workflows.get_run(&run.id).await?;
            if matches!(
                cur.status.as_str(),
                "completed" | "failed" | "cancelled" | "paused"
            ) {
                return Ok((StatusCode::OK, Json(serde_json::to_value(cur).unwrap())));
            }
            if start.elapsed() >= state.wait_timeout {
                return Err(FoundryError::Timeout("workflow wait timed out".into()).into());
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    Ok((
        StatusCode::ACCEPTED,
        Json(json!({
            "run_id": run.id,
            "id": run.id,
            "workflow": run.workflow,
            "status": run.status,
            "started_at": run.started_at
        })),
    ))
}

async fn list_runs(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Path(name): Path<String>,
) -> ApiResult<Json<Vec<WorkflowRun>>> {
    state
        .authorizer
        .check(
            &id,
            &ResourceRef::prod(ResourceType::Workflow, &name),
            Action::View,
        )
        .await?;
    let is_owner = state
        .authorizer
        .check(
            &id,
            &ResourceRef::prod(ResourceType::Workflow, &name),
            Action::Delete,
        )
        .await
        .is_ok();
    let runs = state
        .workflows
        .list_runs(&name)
        .await?
        .into_iter()
        .filter(|r| is_owner || r.started_by.is_empty() || r.started_by == id.subject)
        .collect();
    Ok(Json(runs))
}

async fn ensure_run_belongs_to_workflow(
    state: &GatewayState,
    name: &str,
    run_id: &str,
) -> ApiResult<WorkflowRun> {
    let run = state.workflows.get_run(run_id).await?;
    if run.workflow != name {
        return Err(FoundryError::NotFound(format!("run {run_id:?} not found")).into());
    }
    Ok(run)
}

async fn get_run(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Path((name, run_id)): Path<(String, String)>,
) -> ApiResult<Json<WorkflowRun>> {
    state
        .authorizer
        .check(
            &id,
            &ResourceRef::prod(ResourceType::Workflow, &name),
            Action::View,
        )
        .await?;
    let run = ensure_run_belongs_to_workflow(&state, &name, &run_id).await?;
    Ok(Json(run))
}

async fn cancel_run(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Path((name, run_id)): Path<(String, String)>,
) -> ApiResult<Json<WorkflowRun>> {
    state
        .authorizer
        .check(
            &id,
            &ResourceRef::prod(ResourceType::Workflow, &name),
            Action::Invoke,
        )
        .await?;
    ensure_run_belongs_to_workflow(&state, &name, &run_id).await?;
    Ok(Json(state.workflows.cancel_run(&run_id).await?))
}

async fn pause_run(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Path((name, run_id)): Path<(String, String)>,
) -> ApiResult<Json<WorkflowRun>> {
    state
        .authorizer
        .check(
            &id,
            &ResourceRef::prod(ResourceType::Workflow, &name),
            Action::Invoke,
        )
        .await?;
    ensure_run_belongs_to_workflow(&state, &name, &run_id).await?;
    Ok(Json(state.workflows.pause_run(&run_id).await?))
}

async fn resume_run(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Path((name, run_id)): Path<(String, String)>,
) -> ApiResult<Json<WorkflowRun>> {
    state
        .authorizer
        .check(
            &id,
            &ResourceRef::prod(ResourceType::Workflow, &name),
            Action::Invoke,
        )
        .await?;
    ensure_run_belongs_to_workflow(&state, &name, &run_id).await?;
    Ok(Json(state.workflows.resume_run(&run_id).await?))
}

async fn fork_run(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Path((name, run_id)): Path<(String, String)>,
    body: Option<Json<ForkOptions>>,
) -> ApiResult<(StatusCode, Json<WorkflowRun>)> {
    state
        .authorizer
        .check(
            &id,
            &ResourceRef::prod(ResourceType::Workflow, &name),
            Action::Invoke,
        )
        .await?;
    ensure_run_belongs_to_workflow(&state, &name, &run_id).await?;
    let opts = body.map(|Json(v)| v).unwrap_or_default();
    let forked = state
        .workflows
        .fork_run(&run_id, opts, id.subject.clone())
        .await?;
    Ok((StatusCode::ACCEPTED, Json(forked)))
}

async fn list_snapshots(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Path((name, run_id)): Path<(String, String)>,
) -> ApiResult<Json<Vec<SnapshotMeta>>> {
    state
        .authorizer
        .check(
            &id,
            &ResourceRef::prod(ResourceType::Workflow, &name),
            Action::View,
        )
        .await?;
    ensure_run_belongs_to_workflow(&state, &name, &run_id).await?;
    Ok(Json(state.workflows.list_snapshots(&run_id).await?))
}

async fn get_snapshot(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Path((name, run_id, snapshot_id)): Path<(String, String, String)>,
) -> ApiResult<Json<Snapshot>> {
    state
        .authorizer
        .check(
            &id,
            &ResourceRef::prod(ResourceType::Workflow, &name),
            Action::View,
        )
        .await?;
    ensure_run_belongs_to_workflow(&state, &name, &run_id).await?;
    let snap = state.workflows.load_snapshot(&snapshot_id).await?;
    if snap.run.id != run_id || snap.run.workflow_name != name {
        return Err(FoundryError::NotFound(format!("snapshot {snapshot_id:?} not found")).into());
    }
    Ok(Json(snap))
}

// --- /v1/foundry/* versioned catalog endpoints ---

pub(crate) const CAT_WORKFLOWS: &str = "v1_workflows";
const CAT_WORKFLOW_VERSIONS: &str = "v1_workflow_versions";
const CAT_MODULES: &str = "v1_modules";
const CAT_MODULE_VERSIONS: &str = "v1_module_versions";

async fn v1_create_workflow(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Json(mut body): Json<Value>,
) -> ApiResult<(StatusCode, Json<Value>)> {
    let wf_id = format!("wf_{}", &Uuid::new_v4().simple().to_string()[..12]);
    let obj = body
        .as_object_mut()
        .ok_or_else(|| FoundryError::BadRequest("request body must be a JSON object".into()))?;
    obj.insert("id".into(), json!(wf_id));
    obj.insert("owner".into(), json!(id.subject));
    obj.insert("created_at".into(), json!(Utc::now()));

    let res = ResourceRef::prod(ResourceType::Workflow, &wf_id);
    state.sharer.on_create(&id.subject, &res).await?;
    if let Err(e) = state
        .store
        .put_catalog_item(CAT_WORKFLOWS, &wf_id, body.clone())
        .await
    {
        let _ = state
            .store
            .delete_grants_for_resource(ResourceType::Workflow, Stage::Prod, &wf_id)
            .await;
        return Err(e.into());
    }
    Ok((StatusCode::CREATED, Json(body)))
}

async fn v1_list_workflows(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
) -> ApiResult<Json<Vec<Value>>> {
    let all = state.store.list_catalog_items(CAT_WORKFLOWS).await?;
    let mut visible = Vec::new();
    for val in all {
        let Some(wf_id) = val.get("id").and_then(|v| v.as_str()) else {
            continue;
        };
        if state
            .authorizer
            .check(
                &id,
                &ResourceRef::prod(ResourceType::Workflow, wf_id),
                Action::View,
            )
            .await
            .is_ok()
        {
            visible.push(val);
        }
    }
    Ok(Json(visible))
}

async fn v1_get_workflow(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Path(wf_id): Path<String>,
) -> ApiResult<Json<Value>> {
    state
        .authorizer
        .check(
            &id,
            &ResourceRef::prod(ResourceType::Workflow, &wf_id),
            Action::View,
        )
        .await?;
    let val = state.store.get_catalog_item(CAT_WORKFLOWS, &wf_id).await?;
    Ok(Json(val))
}

async fn v1_create_workflow_version(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Path(wf_id): Path<String>,
    Json(mut body): Json<Value>,
) -> ApiResult<(StatusCode, Json<Value>)> {
    state
        .authorizer
        .check(
            &id,
            &ResourceRef::prod(ResourceType::Workflow, &wf_id),
            Action::Edit,
        )
        .await?;
    let parent = state.store.get_catalog_item(CAT_WORKFLOWS, &wf_id).await?;
    let obj = body
        .as_object_mut()
        .ok_or_else(|| FoundryError::BadRequest("request body must be a JSON object".into()))?;

    let wf_name = obj
        .get("workflow_name")
        .and_then(|v| v.as_str())
        .or_else(|| parent.get("name").and_then(|v| v.as_str()))
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from)
        .ok_or_else(|| {
            FoundryError::BadRequest("workflow_name must be a non-empty string".into())
        })?;

    // Verify the caller is authorized to invoke the target runtime workflow
    // and that it exists before binding a catalog version to it.
    state
        .authorizer
        .check(
            &id,
            &ResourceRef::prod(ResourceType::Workflow, &wf_name),
            Action::Invoke,
        )
        .await?;
    let _ = state.workflows.get(&wf_name)?;

    let vid = format!("wfv_{}", &Uuid::new_v4().simple().to_string()[..12]);
    obj.insert("id".into(), json!(vid));
    obj.insert("workflow_id".into(), json!(wf_id));
    obj.insert("workflow_name".into(), json!(wf_name));
    obj.insert("created_at".into(), json!(Utc::now()));

    state
        .store
        .put_catalog_item(CAT_WORKFLOW_VERSIONS, &vid, body.clone())
        .await?;
    Ok((StatusCode::CREATED, Json(body)))
}

async fn v1_list_workflow_versions(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Path(wf_id): Path<String>,
) -> ApiResult<Json<Vec<Value>>> {
    state
        .authorizer
        .check(
            &id,
            &ResourceRef::prod(ResourceType::Workflow, &wf_id),
            Action::View,
        )
        .await?;
    let items = state
        .store
        .list_catalog_items_by_field(CAT_WORKFLOW_VERSIONS, "workflow_id", &wf_id)
        .await?;
    Ok(Json(items))
}

async fn v1_get_workflow_version(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Path(ver_id): Path<String>,
) -> ApiResult<Json<Value>> {
    let not_found = || FoundryError::NotFound(format!("workflow version {ver_id:?} not found"));
    let val = match state
        .store
        .get_catalog_item(CAT_WORKFLOW_VERSIONS, &ver_id)
        .await
    {
        Ok(v) => v,
        Err(FoundryError::NotFound(_)) => return Err(not_found().into()),
        Err(e) => return Err(e.into()),
    };
    let wf_id = val
        .get("workflow_id")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            FoundryError::Storage(format!("workflow version {ver_id:?} missing workflow_id"))
        })?;
    match state
        .authorizer
        .check(
            &id,
            &ResourceRef::prod(ResourceType::Workflow, wf_id),
            Action::View,
        )
        .await
    {
        Ok(()) => Ok(Json(val)),
        Err(FoundryError::NotFound(_)) => Err(not_found().into()),
        Err(e) => Err(e.into()),
    }
}

async fn v1_create_module(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Json(mut body): Json<Value>,
) -> ApiResult<(StatusCode, Json<Value>)> {
    let mod_id = format!("mod_{}", &Uuid::new_v4().simple().to_string()[..12]);
    let obj = body
        .as_object_mut()
        .ok_or_else(|| FoundryError::BadRequest("request body must be a JSON object".into()))?;
    obj.insert("id".into(), json!(mod_id));
    obj.insert("owner".into(), json!(id.subject));
    obj.insert("created_at".into(), json!(Utc::now()));

    let res = ResourceRef::prod(ResourceType::Ingot, &mod_id);
    state.sharer.on_create(&id.subject, &res).await?;
    if let Err(e) = state
        .store
        .put_catalog_item(CAT_MODULES, &mod_id, body.clone())
        .await
    {
        let _ = state
            .store
            .delete_grants_for_resource(ResourceType::Ingot, Stage::Prod, &mod_id)
            .await;
        return Err(e.into());
    }
    Ok((StatusCode::CREATED, Json(body)))
}

async fn v1_list_modules(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
) -> ApiResult<Json<Vec<Value>>> {
    let all = state.store.list_catalog_items(CAT_MODULES).await?;
    let mut visible = Vec::new();
    for val in all {
        let Some(mod_id) = val.get("id").and_then(|v| v.as_str()) else {
            continue;
        };
        if state
            .authorizer
            .check(
                &id,
                &ResourceRef::prod(ResourceType::Ingot, mod_id),
                Action::View,
            )
            .await
            .is_ok()
        {
            visible.push(val);
        }
    }
    Ok(Json(visible))
}

async fn v1_get_module(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Path(mod_id): Path<String>,
) -> ApiResult<Json<Value>> {
    state
        .authorizer
        .check(
            &id,
            &ResourceRef::prod(ResourceType::Ingot, &mod_id),
            Action::View,
        )
        .await?;
    let val = state.store.get_catalog_item(CAT_MODULES, &mod_id).await?;
    Ok(Json(val))
}

async fn v1_create_module_version(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Path(mod_id): Path<String>,
    Json(mut body): Json<Value>,
) -> ApiResult<(StatusCode, Json<Value>)> {
    state
        .authorizer
        .check(
            &id,
            &ResourceRef::prod(ResourceType::Ingot, &mod_id),
            Action::Edit,
        )
        .await?;
    let _ = state.store.get_catalog_item(CAT_MODULES, &mod_id).await?;
    let obj = body
        .as_object_mut()
        .ok_or_else(|| FoundryError::BadRequest("request body must be a JSON object".into()))?;
    let vid = format!("modv_{}", &Uuid::new_v4().simple().to_string()[..12]);
    obj.insert("id".into(), json!(vid));
    obj.insert("module_id".into(), json!(mod_id));
    obj.insert("created_at".into(), json!(Utc::now()));

    state
        .store
        .put_catalog_item(CAT_MODULE_VERSIONS, &vid, body.clone())
        .await?;
    Ok((StatusCode::CREATED, Json(body)))
}

async fn v1_list_module_versions(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Path(mod_id): Path<String>,
) -> ApiResult<Json<Vec<Value>>> {
    state
        .authorizer
        .check(
            &id,
            &ResourceRef::prod(ResourceType::Ingot, &mod_id),
            Action::View,
        )
        .await?;
    let items = state
        .store
        .list_catalog_items_by_field(CAT_MODULE_VERSIONS, "module_id", &mod_id)
        .await?;
    Ok(Json(items))
}

async fn v1_get_module_version(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Path(ver_id): Path<String>,
) -> ApiResult<Json<Value>> {
    let not_found = || FoundryError::NotFound(format!("module version {ver_id:?} not found"));
    let val = match state
        .store
        .get_catalog_item(CAT_MODULE_VERSIONS, &ver_id)
        .await
    {
        Ok(v) => v,
        Err(FoundryError::NotFound(_)) => return Err(not_found().into()),
        Err(e) => return Err(e.into()),
    };
    let mod_id = val
        .get("module_id")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            FoundryError::Storage(format!("module version {ver_id:?} missing module_id"))
        })?;
    match state
        .authorizer
        .check(
            &id,
            &ResourceRef::prod(ResourceType::Ingot, mod_id),
            Action::View,
        )
        .await
    {
        Ok(()) => Ok(Json(val)),
        Err(FoundryError::NotFound(_)) => Err(not_found().into()),
        Err(e) => Err(e.into()),
    }
}

async fn v1_create_run(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Path(wf_ver_id): Path<String>,
    body: Option<Json<Value>>,
) -> ApiResult<(StatusCode, Json<WorkflowRun>)> {
    let not_found = || FoundryError::NotFound(format!("workflow version {wf_ver_id:?} not found"));
    let ver = match state
        .store
        .get_catalog_item(CAT_WORKFLOW_VERSIONS, &wf_ver_id)
        .await
    {
        Ok(v) => v,
        Err(FoundryError::NotFound(_)) => return Err(not_found().into()),
        Err(e) => return Err(e.into()),
    };
    let catalog_wf_id = ver
        .get("workflow_id")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            FoundryError::Storage(format!(
                "workflow version {wf_ver_id:?} missing workflow_id"
            ))
        })?;
    let wf_name = ver
        .get("workflow_name")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            FoundryError::BadRequest(format!(
                "workflow version {wf_ver_id:?} missing workflow_name"
            ))
        })?;

    match state
        .authorizer
        .check(
            &id,
            &ResourceRef::prod(ResourceType::Workflow, catalog_wf_id),
            Action::Invoke,
        )
        .await
    {
        Ok(()) => {}
        Err(FoundryError::NotFound(_)) => return Err(not_found().into()),
        Err(e) => return Err(e.into()),
    }
    match state
        .authorizer
        .check(
            &id,
            &ResourceRef::prod(ResourceType::Workflow, wf_name),
            Action::Invoke,
        )
        .await
    {
        Ok(()) => {}
        Err(FoundryError::NotFound(_)) => return Err(not_found().into()),
        Err(e) => return Err(e.into()),
    }
    let input = body.map(|Json(v)| v).unwrap_or(json!({}));
    let run = if state.distributed {
        state
            .workflows
            .enqueue_run(wf_name, input, id.subject)
            .await?
    } else {
        state
            .workflows
            .start_run(wf_name, input, id.subject)
            .await?
    };
    Ok((StatusCode::ACCEPTED, Json(run)))
}

async fn v1_get_run(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Path(run_id): Path<String>,
) -> ApiResult<Json<WorkflowRun>> {
    let run = state.workflows.get_run(&run_id).await?;
    state
        .authorizer
        .check(
            &id,
            &ResourceRef::prod(ResourceType::Workflow, &run.workflow),
            Action::View,
        )
        .await?;
    Ok(Json(run))
}
