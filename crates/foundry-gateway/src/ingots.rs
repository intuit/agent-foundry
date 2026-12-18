use std::collections::HashMap;

use axum::body::Bytes;
use axum::extract::{Extension, Path, Query, State};
use axum::http::{HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use base64::Engine as _;
use chrono::Utc;
use foundry_auth::{Action, Identity, ResourceRef};
use foundry_core::FoundryError;
use foundry_core::binding::BindingCaller;
use foundry_core::registry::{CreateIngotRequest, Ingot, UpdateIngotRequest};
use foundry_engine::ExecuteOptions;
use foundry_snapshot::{IngotChange, IngotRecord, ResourceType, Stage};
use serde_json::{Value, json};

use crate::{ApiResult, GatewayState};

pub fn routes() -> Router<GatewayState> {
    Router::new()
        .route("/ingots", post(create_ingot).get(list_ingots))
        .route(
            "/ingots/{name}",
            get(get_ingot).put(update_ingot).delete(delete_ingot),
        )
        .route(
            "/ingots/{name}/invoke",
            post(invoke_ingot_post).get(invoke_ingot_get),
        )
}

async fn create_ingot(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Json(req): Json<CreateIngotRequest>,
) -> ApiResult<(StatusCode, Json<Value>)> {
    if req.name.trim().is_empty() {
        return Err(FoundryError::BadRequest("name is required".into()).into());
    }
    if req.name.contains('\0') {
        return Err(
            FoundryError::BadRequest("ingot name must not contain NUL (U+0000)".into()).into(),
        );
    }
    if req.name.len() > foundry_core::registry::MAX_INGOT_NAME_LEN {
        return Err(FoundryError::BadRequest(format!(
            "ingot name exceeds maximum length of {} bytes",
            foundry_core::registry::MAX_INGOT_NAME_LEN
        ))
        .into());
    }
    if req.name.starts_with("mod_") {
        return Err(FoundryError::BadRequest(
            "ingot name cannot use reserved catalog prefix \"mod_\"".into(),
        )
        .into());
    }
    if req.wasm_base64.trim().is_empty() {
        return Err(FoundryError::BadRequest("wasm_base64 is required".into()).into());
    }
    let wasm_bytes = base64::engine::general_purpose::STANDARD
        .decode(req.wasm_base64.trim())
        .map_err(|e| FoundryError::BadRequest(format!("invalid wasm_base64: {e}")))?;
    // Fail fast on malformed WASM
    let _ = state.engine.compile(&wasm_bytes)?;

    let mut limits = req.resource_limits.unwrap_or_default();
    limits.resolve_defaults();
    limits.validate()?;

    let now = Utc::now();
    let ingot = Ingot {
        name: req.name,
        version: 1,
        language: req.language,
        owner: if req.owner.is_empty() {
            id.subject.clone()
        } else {
            req.owner
        },
        status: "active".into(),
        created_at: now,
        updated_at: now,
        resource_limits: limits.clone(),
        wasm_bytes: wasm_bytes.clone(),
    };

    let ingot_mutex = state.ingot_lock(&ingot.name);
    let _ingot_guard = ingot_mutex.lock().await;

    // Fail fast if name already exists in live registry before writing to store.
    if state.registry.get(&ingot.name).is_ok() {
        return Err(
            FoundryError::Conflict(format!("ingot {:?} already exists", ingot.name)).into(),
        );
    }

    // Atomically create the ingot record in durable storage (rejecting concurrent
    // duplicates so a losing create can never overwrite or delete a winner).
    let hash = state.store.save_blob(&wasm_bytes).await?;
    let body = serde_json::to_value(&ingot).unwrap_or(Value::Null);
    state
        .store
        .create_ingot_if_absent(IngotRecord {
            name: ingot.name.clone(),
            version: ingot.version,
            status: ingot.status.clone(),
            blob_hash: hash,
            body,
            updated_at: now,
        })
        .await?;

    // Purge any stale grants left behind by a previously deleted ingot of the same name.
    if let Err(e) = state
        .store
        .delete_grants_for_resource(ResourceType::Ingot, Stage::Prod, &ingot.name)
        .await
    {
        let _ = state.store.delete_ingot(&ingot.name).await;
        return Err(e.into());
    }

    if let Err(e) = state
        .sharer
        .on_create(
            &id.subject,
            &ResourceRef::prod(ResourceType::Ingot, &ingot.name),
        )
        .await
    {
        let _ = state.store.delete_ingot(&ingot.name).await;
        return Err(e.into());
    }

    let created = match state.registry.register(ingot.clone()) {
        Ok(c) => c,
        Err(e) => {
            let _ = state
                .store
                .delete_grants_for_resource(ResourceType::Ingot, Stage::Prod, &ingot.name)
                .await;
            let _ = state.store.delete_ingot(&ingot.name).await;
            return Err(e.into());
        }
    };
    state
        .engine
        .hostfns()
        .replace_config(&created.name, &limits.config);

    if let Err(e) = state
        .store
        .publish_ingot_change(IngotChange {
            name: created.name.clone(),
            op: "create".into(),
            at: now,
        })
        .await
    {
        tracing::warn!(ingot = %created.name, error = %e, "failed to publish ingot create notification");
    }

    Ok((
        StatusCode::CREATED,
        Json(json!({
            "name": created.name,
            "version": created.version,
            "status": created.status,
            "invoke_url": format!("/ingots/{}/invoke", created.name)
        })),
    ))
}

async fn list_ingots(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
) -> ApiResult<Json<Vec<Ingot>>> {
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
    Ok(Json(visible))
}

async fn get_ingot(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Path(name): Path<String>,
) -> ApiResult<Json<Ingot>> {
    state
        .authorizer
        .check(
            &id,
            &ResourceRef::prod(ResourceType::Ingot, &name),
            Action::View,
        )
        .await?;
    let ing = state.registry.get(&name)?;
    Ok(Json(ing))
}

async fn update_ingot(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Path(name): Path<String>,
    Json(req): Json<UpdateIngotRequest>,
) -> ApiResult<Json<Value>> {
    state
        .authorizer
        .check(
            &id,
            &ResourceRef::prod(ResourceType::Ingot, &name),
            Action::Edit,
        )
        .await?;
    if req.wasm_base64.trim().is_empty() {
        return Err(FoundryError::BadRequest("wasm_base64 is required".into()).into());
    }
    let wasm_bytes = base64::engine::general_purpose::STANDARD
        .decode(req.wasm_base64.trim())
        .map_err(|e| FoundryError::BadRequest(format!("invalid wasm_base64: {e}")))?;
    let _ = state.engine.compile(&wasm_bytes)?;
    let resolved_limits = match req.resource_limits {
        Some(mut rl) => {
            rl.resolve_defaults();
            rl.validate()?;
            Some(rl)
        }
        None => None,
    };

    // Serialize per-ingot mutations across live registry, durable storage, and
    // host-function config publication so rollback cannot revert a newer update
    // and host config always matches the latest live revision.
    let ingot_mutex = state.ingot_lock(&name);
    let _ingot_guard = ingot_mutex.lock().await;

    let now = Utc::now();
    let hash = state.store.save_blob(&wasm_bytes).await?;

    let (updated, prev, expected_gen) =
        state
            .registry
            .update_tracked(&name, wasm_bytes.clone(), resolved_limits)?;
    let body = serde_json::to_value(&updated).unwrap_or(Value::Null);
    if let Err(e) = state
        .store
        .save_ingot(IngotRecord {
            name: updated.name.clone(),
            version: updated.version,
            status: updated.status.clone(),
            blob_hash: hash,
            body,
            updated_at: now,
        })
        .await
    {
        // Only roll back if the exact (version, generation) installed by this
        // request is still current.
        match state
            .registry
            .restore_if_version(prev, updated.version, expected_gen)
        {
            Ok(true) => {}
            Ok(false) => {
                tracing::error!(
                    ingot = %name,
                    version = updated.version,
                    generation = expected_gen,
                    "failed to roll back live ingot after durable save error; entry was superseded"
                );
            }
            Err(rb_err) => {
                tracing::error!(
                    ingot = %name,
                    version = updated.version,
                    generation = expected_gen,
                    error = %rb_err,
                    "failed to roll back live ingot after durable save error"
                );
            }
        }
        return Err(e.into());
    }

    state.engine.invalidate_cache(&name);
    state
        .engine
        .hostfns()
        .replace_config(&updated.name, &updated.resource_limits.config);
    drop(_ingot_guard);

    if let Err(e) = state
        .store
        .publish_ingot_change(IngotChange {
            name: updated.name.clone(),
            op: "update".into(),
            at: now,
        })
        .await
    {
        tracing::warn!(ingot = %updated.name, error = %e, "failed to publish ingot update notification");
    }

    Ok(Json(json!({
        "name": updated.name,
        "version": updated.version,
        "status": updated.status
    })))
}

async fn delete_ingot(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Path(name): Path<String>,
) -> ApiResult<StatusCode> {
    state
        .authorizer
        .check(
            &id,
            &ResourceRef::prod(ResourceType::Ingot, &name),
            Action::Delete,
        )
        .await?;
    let ingot_mutex = state.ingot_lock(&name);
    let _ingot_guard = ingot_mutex.lock().await;
    // Ensure ingot exists in registry before deleting durably.
    let _ = state.registry.get(&name)?;
    // Commit the deletion before evicting the live module from the registry.
    state.store.delete_ingot(&name).await?;
    state.registry.delete(&name)?;
    state.engine.invalidate_cache(&name);
    state.engine.hostfns().delete_ingot_data(&name);
    drop(_ingot_guard);
    if let Err(e) = state
        .store
        .publish_ingot_change(IngotChange {
            name: name.clone(),
            op: "delete".into(),
            at: Utc::now(),
        })
        .await
    {
        tracing::warn!(ingot = %name, error = %e, "failed to publish ingot delete notification");
    }
    Ok(StatusCode::NO_CONTENT)
}

async fn invoke_ingot_post(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Path(name): Path<String>,
    body: Bytes,
) -> ApiResult<Response> {
    invoke_common(&state, &id, &name, &body).await
}

async fn invoke_ingot_get(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Path(name): Path<String>,
    Query(params): Query<HashMap<String, String>>,
) -> ApiResult<Response> {
    let body = serde_json::to_vec(&params).unwrap_or_else(|_| b"{}".to_vec());
    invoke_common(&state, &id, &name, &body).await
}

async fn invoke_common(
    state: &GatewayState,
    id: &Identity,
    name: &str,
    input: &[u8],
) -> ApiResult<Response> {
    state
        .authorizer
        .check(
            id,
            &ResourceRef::prod(ResourceType::Ingot, name),
            Action::Invoke,
        )
        .await?;
    let ingot = state.registry.get(name)?;
    let opts = ExecuteOptions {
        caller: BindingCaller {
            subject: Some(id.subject.clone()),
        },
        ..Default::default()
    };
    let output = state
        .engine
        .execute_with_options(&ingot, input, opts)
        .await?;
    let mut resp = output.into_response();
    resp.headers_mut().insert(
        http::header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    Ok(resp)
}
