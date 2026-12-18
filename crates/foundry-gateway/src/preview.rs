use std::collections::HashMap;
use std::convert::Infallible;
use std::sync::Arc;

use async_trait::async_trait;
use axum::body::Bytes;
use axum::extract::{Extension, Path, State};
use axum::http::{HeaderValue, StatusCode};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{Html, IntoResponse, Redirect, Response};
use axum::routing::{get, post, put};
use axum::{Json, Router};
use chrono::Utc;
use foundry_auth::{Action, Identity, ResourceRef};
use foundry_core::FoundryError;
use foundry_mcp::{McpServer, RpcRequest, ServerInfo, Tool, ToolHandler};
use foundry_preview::{ClientError, ModuleStatus, PreviewEvent};
use foundry_snapshot::ResourceType;
use futures::stream::Stream;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio_stream::StreamExt;

use crate::{ApiResult, GatewayState};

pub fn routes() -> Router<GatewayState> {
    Router::new()
        .route("/preview/{app}", put(put_app).get(redirect_app))
        .route("/preview/{app}/", get(render_page))
        .route("/preview/{app}/ssg", get(render_page))
        .route("/preview/{app}/revision", post(post_revision))
        .route("/preview/{app}/module/{*path}", get(get_module))
        .route("/preview/{app}/snapshot/{hash}/{*path}", get(get_snapshot))
        .route("/preview/{app}/events", get(events_sse))
        .route("/preview/{app}/source/{*path}", post(post_source))
        .route("/preview/{app}/hot/{*path}", post(post_source))
        .route("/preview/{app}/client-error", post(post_client_error))
        .route("/preview/{app}/errors", get(get_errors))
        .route(
            "/preview/{app}/module-status",
            post(post_module_status).get(get_module_status),
        )
        .route("/preview/{app}/vendor/{name}", get(get_vendor))
        .route("/preview/{app}/fonts/{name}", get(get_font))
        .route("/preview/{app}/publish", post(post_publish))
        .route("/preview/{app}/publishes", get(get_publishes))
        .route("/preview/{app}/rollback", post(post_rollback))
        .route("/preview/{app}/_lifecycle/status", get(lifecycle_status))
        .route("/preview/{app}/_lifecycle/plan", post(lifecycle_status))
        .route("/preview/{app}/_lifecycle/publish", post(post_publish))
        .route("/preview/{app}/_lifecycle/versions", get(get_publishes))
        .route("/preview/{app}/_lifecycle/rollback", post(post_rollback))
        .route("/apps/{*rest}", get(handle_apps))
        .route("/mcp", post(handle_mcp))
}

#[derive(Deserialize)]
struct PutAppBody {
    #[serde(default)]
    template: String,
    #[serde(default)]
    import_map: HashMap<String, String>,
}

#[derive(Deserialize)]
struct RollbackBody {
    to_version: i32,
}

#[derive(Deserialize)]
struct RevisionBody {
    #[serde(default)]
    files: HashMap<String, String>,
    #[serde(default)]
    revision: Option<i64>,
}

async fn authorize_preview_app(
    state: &GatewayState,
    id: &Identity,
    app: &str,
    action: Action,
) -> ApiResult<()> {
    if let Some(draft_id) = app.strip_prefix("draft-")
        && let Some(ws) = &state.workspace
    {
        crate::workspace_api::authorize_draft(state, ws, id, draft_id, action).await?;
    }
    Ok(())
}

async fn put_app(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Path(app): Path<String>,
    Json(body): Json<PutAppBody>,
) -> ApiResult<Json<Value>> {
    authorize_preview_app(&state, &id, &app, Action::Edit).await?;
    Ok(Json(state.preview.put_app(
        &app,
        body.template,
        body.import_map,
    )))
}

async fn redirect_app(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Path(app): Path<String>,
) -> ApiResult<Redirect> {
    authorize_preview_app(&state, &id, &app, Action::View).await?;
    Ok(Redirect::permanent(&format!("/preview/{app}/")))
}

async fn render_page(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Path(app): Path<String>,
) -> ApiResult<Html<String>> {
    authorize_preview_app(&state, &id, &app, Action::View).await?;
    Ok(Html(state.preview.render_page(&app)?))
}

async fn post_revision(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Path(app): Path<String>,
    Json(body): Json<RevisionBody>,
) -> ApiResult<Json<Value>> {
    authorize_preview_app(&state, &id, &app, Action::Edit).await?;
    let mut count = 0usize;
    for (p, src) in body.files {
        state
            .preview
            .put_source(&app, &p, src, body.revision)
            .await?;
        count += 1;
    }
    Ok(Json(json!({ "app": app, "updated": count })))
}

async fn get_module(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Path((app, path)): Path<(String, String)>,
) -> ApiResult<Response> {
    authorize_preview_app(&state, &id, &app, Action::View).await?;
    let bytes = state.preview.get_module(&app, &path)?;
    let mut resp = bytes.into_response();
    resp.headers_mut().insert(
        http::header::CONTENT_TYPE,
        HeaderValue::from_static("application/javascript; charset=utf-8"),
    );
    Ok(resp)
}

async fn get_snapshot(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Path((app, hash, path)): Path<(String, String, String)>,
) -> ApiResult<Response> {
    authorize_preview_app(&state, &id, &app, Action::View).await?;
    let bytes = state.preview.get_snapshot_asset(&app, &hash, &path)?;
    let mut resp = bytes.into_response();
    resp.headers_mut().insert(
        http::header::CONTENT_TYPE,
        HeaderValue::from_static("application/javascript; charset=utf-8"),
    );
    Ok(resp)
}

async fn events_sse(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Path(app): Path<String>,
) -> ApiResult<Sse<impl Stream<Item = Result<Event, Infallible>>>> {
    authorize_preview_app(&state, &id, &app, Action::View).await?;
    let (current_build, rx) = state.preview.subscribe_with_build(&app)?;
    let hello = PreviewEvent {
        kind: "hello".into(),
        data: Some(json!({ "build": current_build })),
    };
    let hello_ev = Ok(Event::default().data(serde_json::to_string(&hello).unwrap_or_default()));
    let initial = tokio_stream::once(hello_ev);
    let shutdown_rx = state.shutdown_rx.clone();
    let updates =
        futures::stream::unfold((rx, shutdown_rx), |(mut rx, mut shutdown_rx)| async move {
            loop {
                if *shutdown_rx.borrow() {
                    return None;
                }
                tokio::select! {
                    biased;
                    _ = shutdown_rx.changed() => {
                        if *shutdown_rx.borrow() {
                            return None;
                        }
                    }
                    msg = rx.recv() => {
                        match msg {
                            Ok(ev) => {
                                let data = serde_json::to_string(&ev).unwrap_or_default();
                                return Some((Ok(Event::default().data(data)), (rx, shutdown_rx)));
                            }
                            Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                            Err(tokio::sync::broadcast::error::RecvError::Closed) => return None,
                        }
                    }
                }
            }
        });
    Ok(Sse::new(initial.chain(updates)).keep_alive(KeepAlive::default()))
}

async fn post_source(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Path((app, path)): Path<(String, String)>,
    body: Bytes,
) -> ApiResult<Json<Value>> {
    authorize_preview_app(&state, &id, &app, Action::Edit).await?;
    let src = String::from_utf8_lossy(&body).into_owned();
    let comp = state.preview.put_source(&app, &path, src, None).await?;
    Ok(Json(serde_json::to_value(comp).unwrap()))
}

async fn post_client_error(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Path(app): Path<String>,
    Json(mut err): Json<ClientError>,
) -> ApiResult<StatusCode> {
    authorize_preview_app(&state, &id, &app, Action::Edit).await?;
    err.at = Utc::now();
    state.preview.report_client_error(&app, err)?;
    Ok(StatusCode::NO_CONTENT)
}

async fn get_errors(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Path(app): Path<String>,
) -> ApiResult<Json<Value>> {
    authorize_preview_app(&state, &id, &app, Action::View).await?;
    Ok(Json(state.preview.list_errors(&app)?))
}

async fn post_module_status(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Path(app): Path<String>,
    Json(st): Json<ModuleStatus>,
) -> ApiResult<StatusCode> {
    authorize_preview_app(&state, &id, &app, Action::Edit).await?;
    state.preview.report_module_status(&app, st)?;
    Ok(StatusCode::NO_CONTENT)
}

async fn get_module_status(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Path(app): Path<String>,
) -> ApiResult<Json<Vec<ModuleStatus>>> {
    authorize_preview_app(&state, &id, &app, Action::View).await?;
    Ok(Json(state.preview.get_module_status(&app)?))
}

async fn get_vendor(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Path((app, name)): Path<(String, String)>,
) -> ApiResult<Response> {
    authorize_preview_app(&state, &id, &app, Action::View).await?;
    let bytes = state
        .preview
        .get_vendor(&name)
        .ok_or_else(|| FoundryError::NotFound(format!("vendor {name:?} not found")))?;
    let mut resp = bytes.into_response();
    resp.headers_mut().insert(
        http::header::CONTENT_TYPE,
        HeaderValue::from_static("application/javascript; charset=utf-8"),
    );
    Ok(resp)
}

async fn get_font(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Path((app, name)): Path<(String, String)>,
) -> ApiResult<Response> {
    authorize_preview_app(&state, &id, &app, Action::View).await?;
    let bytes = state
        .preview
        .get_font(&name)
        .ok_or_else(|| FoundryError::NotFound(format!("font {name:?} not found")))?;
    Ok(bytes.into_response())
}

async fn post_publish(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Path(app): Path<String>,
) -> ApiResult<Json<Value>> {
    authorize_preview_app(&state, &id, &app, Action::Edit).await?;
    let rec = state.preview.publish_app(&app)?;
    Ok(Json(serde_json::to_value(rec).unwrap()))
}

async fn get_publishes(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Path(app): Path<String>,
) -> ApiResult<Json<Value>> {
    authorize_preview_app(&state, &id, &app, Action::View).await?;
    let list = state.preview.list_publishes(&app)?;
    Ok(Json(serde_json::to_value(list).unwrap()))
}

async fn post_rollback(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Path(app): Path<String>,
    Json(body): Json<RollbackBody>,
) -> ApiResult<Json<Value>> {
    authorize_preview_app(&state, &id, &app, Action::Edit).await?;
    let rec = state.preview.rollback_app(&app, body.to_version)?;
    Ok(Json(serde_json::to_value(rec).unwrap()))
}

async fn lifecycle_status(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Path(app): Path<String>,
) -> ApiResult<Json<Value>> {
    authorize_preview_app(&state, &id, &app, Action::View).await?;
    Ok(Json(state.preview.lifecycle_status(&app)?))
}

async fn handle_apps(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Path(rest): Path<String>,
) -> ApiResult<Html<String>> {
    let app = rest.split('/').next().unwrap_or("");
    authorize_preview_app(&state, &id, app, Action::View).await?;
    Ok(Html(state.preview.render_page(app)?))
}

// --- Streamable HTTP MCP Endpoint (`POST /mcp`) ---

struct GatewayMcpHandler {
    state: GatewayState,
    identity: Identity,
    tool: String,
}

fn enforce_session_app(id: &Identity, app: &str) -> Result<(), String> {
    if let Some(sess) = &id.session
        && app != sess.app
    {
        return Err(format!(
            "session token is confined to preview app {:?}, cannot access {:?}",
            sess.app, app
        ));
    }
    Ok(())
}

#[async_trait]
impl ToolHandler for GatewayMcpHandler {
    async fn call(&self, args: Value) -> Result<Value, String> {
        match self.tool.as_str() {
            "preview_put_app" => {
                let app = args
                    .get("app")
                    .and_then(|v| v.as_str())
                    .unwrap_or("default");
                enforce_session_app(&self.identity, app)?;
                authorize_preview_app(&self.state, &self.identity, app, Action::Edit)
                    .await
                    .map_err(|e| e.0.to_string())?;
                let tpl = args
                    .get("template")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string();
                Ok(self.state.preview.put_app(app, tpl, HashMap::new()))
            }
            "preview_put_source" => {
                let app = args
                    .get("app")
                    .and_then(|v| v.as_str())
                    .unwrap_or("default");
                enforce_session_app(&self.identity, app)?;
                authorize_preview_app(&self.state, &self.identity, app, Action::Edit)
                    .await
                    .map_err(|e| e.0.to_string())?;
                let path = args
                    .get("path")
                    .and_then(|v| v.as_str())
                    .unwrap_or("index.js");
                let src = args
                    .get("source")
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| "source must be a string".to_string())?
                    .to_string();
                self.state
                    .preview
                    .put_source(app, path, src, None)
                    .await
                    .map(|c| serde_json::to_value(c).unwrap())
                    .map_err(|e| e.to_string())
            }
            "preview_errors" => {
                let app = args
                    .get("app")
                    .and_then(|v| v.as_str())
                    .unwrap_or("default");
                enforce_session_app(&self.identity, app)?;
                authorize_preview_app(&self.state, &self.identity, app, Action::View)
                    .await
                    .map_err(|e| e.0.to_string())?;
                self.state
                    .preview
                    .list_errors(app)
                    .map_err(|e| e.to_string())
            }
            tool @ ("preview_publish" | "preview_publishes" | "preview_rollback") => {
                let app = args
                    .get("app")
                    .and_then(Value::as_str)
                    .filter(|app| !app.is_empty())
                    .ok_or("app must be a non-empty string")?;
                enforce_session_app(&self.identity, app)?;
                let action = if tool == "preview_publishes" {
                    Action::View
                } else {
                    Action::Edit
                };
                authorize_preview_app(&self.state, &self.identity, app, action)
                    .await
                    .map_err(|e| e.0.to_string())?;
                let preview = &self.state.preview;
                match tool {
                    "preview_publishes" => preview.list_publishes(app).map(|list| json!(list)),
                    "preview_rollback" => {
                        let version = foundry_mcp::rollback_version(&args)?;
                        preview
                            .rollback_app(app, version)
                            .map(|record| json!(record))
                    }
                    _ => preview.publish_app(app).map(|record| json!(record)),
                }
                .map_err(|e| e.to_string())
            }
            other if other.starts_with("ingot:") => {
                if self.identity.session.is_some() {
                    return Err("session token is confined to preview tools".into());
                }
                let name = &other["ingot:".len()..];
                self.state
                    .authorizer
                    .check(
                        &self.identity,
                        &ResourceRef::prod(ResourceType::Ingot, name),
                        Action::Invoke,
                    )
                    .await
                    .map_err(|e| e.to_string())?;
                let ingot = self.state.registry.get(name).map_err(|e| e.to_string())?;
                let bytes = serde_json::to_vec(&args).unwrap_or_default();
                let out = self
                    .state
                    .engine
                    .execute(&ingot, &bytes)
                    .await
                    .map_err(|e| e.to_string())?;
                Ok(serde_json::from_slice(&out)
                    .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&out).into_owned())))
            }
            _ => Err(format!("unknown tool {}", self.tool)),
        }
    }
}

async fn handle_mcp(
    State(state): State<GatewayState>,
    Extension(id): Extension<Identity>,
    Json(req): Json<RpcRequest>,
) -> Response {
    let mut srv = McpServer::new(ServerInfo {
        name: "agent-foundry".into(),
        version: "0.1.0".into(),
    })
    .with_plain_tool_errors(true);

    for (name, desc, schema) in [
        (
            "preview_put_app",
            "Register or update a preview app template",
            json!({
                "type": "object",
                "properties": {
                    "app": { "type": "string" },
                    "template": { "type": "string" }
                },
                "required": ["app"]
            }),
        ),
        (
            "preview_put_source",
            "Push component source code into a preview app",
            json!({
                "type": "object",
                "properties": {
                    "app": { "type": "string" },
                    "path": { "type": "string" },
                    "source": { "type": "string" }
                },
                "required": ["app", "path", "source"]
            }),
        ),
        (
            "preview_errors",
            "Read build and client errors for a preview app",
            json!({
                "type": "object",
                "properties": { "app": { "type": "string" } },
                "required": ["app"]
            }),
        ),
    ]
    .into_iter()
    .chain(foundry_mcp::publish_tools())
    {
        srv.register_tool(
            Tool {
                name: name.into(),
                description: desc.into(),
                input_schema: schema,
            },
            Arc::new(GatewayMcpHandler {
                state: state.clone(),
                identity: id.clone(),
                tool: name.into(),
            }),
        );
    }

    // Only resolve Ingot tools when needed:
    // - `tools/list`: enumerate visible Ingots (`Action::View`) for non-session callers.
    // - `tools/call` on `ingot:<name>`: register only the single requested Ingot
    //   (dispatch checks `Action::Invoke`), skipping all unrelated Ingots.
    // - Preview-only tool calls and lifecycle RPCs perform zero Ingot ACL checks.
    if id.session.is_none() {
        match req.method.as_str() {
            "tools/list" => {
                for ing in state.registry.list_metadata() {
                    if state
                        .authorizer
                        .check(
                            &id,
                            &ResourceRef::prod(ResourceType::Ingot, &ing.name),
                            Action::View,
                        )
                        .await
                        .is_err()
                    {
                        continue;
                    }
                    let tool_name = format!("ingot:{}", ing.name);
                    srv.register_tool(
                        Tool {
                            name: tool_name.clone(),
                            description: format!("Invoke Foundry Ingot {:?}", ing.name),
                            input_schema: json!({"type": "object"}),
                        },
                        Arc::new(GatewayMcpHandler {
                            state: state.clone(),
                            identity: id.clone(),
                            tool: tool_name,
                        }),
                    );
                }
            }
            "tools/call" => {
                if let Some(tool_name) = req
                    .params
                    .get("name")
                    .and_then(|v| v.as_str())
                    .filter(|n| n.starts_with("ingot:"))
                {
                    let ing_name = &tool_name["ingot:".len()..];
                    if state.registry.get(ing_name).is_ok() {
                        srv.register_tool(
                            Tool {
                                name: tool_name.to_string(),
                                description: format!("Invoke Foundry Ingot {ing_name:?}"),
                                input_schema: json!({"type": "object"}),
                            },
                            Arc::new(GatewayMcpHandler {
                                state: state.clone(),
                                identity: id.clone(),
                                tool: tool_name.to_string(),
                            }),
                        );
                    }
                }
            }
            _ => {}
        }
    }

    match srv.handle_rpc(req).await {
        Some(resp) => Json(serde_json::to_value(resp).unwrap()).into_response(),
        None => StatusCode::ACCEPTED.into_response(),
    }
}
