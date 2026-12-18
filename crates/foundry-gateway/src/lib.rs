//! HTTP entry points for running tools and managing workflows.
//!
//! Use [`router`] for the application API or [`probe_router`] for a worker
//! that only needs health checks and metrics. Both share [`GatewayState`].

pub mod auth_routes;
pub mod ingots;
pub mod preview;
pub mod schedules;
pub mod staging;
pub mod workflows;
pub mod workspace_api;

use std::collections::HashMap;
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use axum::extract::{DefaultBodyLimit, Request, State};
use axum::http::{HeaderValue, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use foundry_auth::{Auditor, Authorizer, DisabledVerifier, Identity, Sharer, Verifier};
use foundry_core::FoundryError;
use foundry_core::registry::IngotRegistry;
use foundry_engine::Engine;
use foundry_preview::PreviewManager;
use foundry_scheduler::Scheduler;
use foundry_snapshot::{FullStore, get_db_metrics};
use foundry_staging::StagingManager;
use foundry_workflow::{WorkflowEngine, get_run_metrics};
use foundry_workspace::WorkspaceStore;
use serde_json::json;

pub const MAX_BODY_BYTES: usize = 16 * 1024 * 1024;

#[derive(Clone)]
pub struct GatewayState {
    pub registry: Arc<IngotRegistry>,
    pub engine: Arc<Engine>,
    pub scheduler: Arc<Scheduler>,
    pub workflows: Arc<WorkflowEngine>,
    pub store: Arc<dyn FullStore>,
    pub staging: Arc<StagingManager>,
    pub preview: Arc<PreviewManager>,
    pub workspace: Option<Arc<WorkspaceStore>>,
    pub verifier: Arc<dyn Verifier>,
    pub authorizer: Arc<Authorizer>,
    pub sharer: Arc<Sharer>,
    pub auditor: Arc<Auditor>,
    pub distributed: bool,
    pub wait_timeout: Duration,
    pub shutdown_rx: tokio::sync::watch::Receiver<bool>,
    pub ingot_locks: Arc<Mutex<HashMap<String, Weak<tokio::sync::Mutex<()>>>>>,
    pub workflow_locks: Arc<Mutex<HashMap<String, Weak<tokio::sync::Mutex<()>>>>>,
}

impl GatewayState {
    // The server wires each shared subsystem once at startup.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        registry: Arc<IngotRegistry>,
        engine: Arc<Engine>,
        scheduler: Arc<Scheduler>,
        workflows: Arc<WorkflowEngine>,
        store: Arc<dyn FullStore>,
        preview: Arc<PreviewManager>,
        workspace: Option<Arc<WorkspaceStore>>,
        verifier: Option<Arc<dyn Verifier>>,
        distributed: bool,
    ) -> Self {
        let verifier = verifier.unwrap_or_else(|| Arc::new(DisabledVerifier));
        let authorizer = Arc::new(Authorizer::new(store.clone()));
        if !verifier.is_disabled() {
            workflows.set_authorizer(authorizer.clone());
        }
        let sharer = Arc::new(Sharer::new(store.clone()));
        let staging = StagingManager::new(store.clone());
        let (_tx, shutdown_rx) = tokio::sync::watch::channel(false);
        Self {
            registry,
            engine,
            scheduler,
            workflows,
            store,
            staging,
            preview,
            workspace,
            verifier,
            authorizer,
            sharer,
            auditor: Arc::new(Auditor),
            distributed,
            wait_timeout: Duration::from_secs(300),
            shutdown_rx,
            ingot_locks: Arc::new(Mutex::new(HashMap::new())),
            workflow_locks: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub fn with_shutdown(mut self, shutdown_rx: tokio::sync::watch::Receiver<bool>) -> Self {
        self.shutdown_rx = shutdown_rx;
        self
    }

    pub fn ingot_lock(&self, name: &str) -> Arc<tokio::sync::Mutex<()>> {
        acquire_named_lock(&self.ingot_locks, name)
    }

    pub fn workflow_lock(&self, name: &str) -> Arc<tokio::sync::Mutex<()>> {
        acquire_named_lock(&self.workflow_locks, name)
    }
}

fn acquire_named_lock(
    locks: &Mutex<HashMap<String, Weak<tokio::sync::Mutex<()>>>>,
    name: &str,
) -> Arc<tokio::sync::Mutex<()>> {
    let mut map = locks.lock().unwrap();
    if let Some(existing) = map.get(name).and_then(Weak::upgrade) {
        return existing;
    }
    if map.len() >= 64 {
        map.retain(|_, w| w.strong_count() > 0);
    }
    let lock = Arc::new(tokio::sync::Mutex::new(()));
    map.insert(name.to_string(), Arc::downgrade(&lock));
    lock
}

/// API error wrapper converting `FoundryError` to `{ "error": "..." }` JSON responses.
pub struct ApiError(pub FoundryError);

impl From<FoundryError> for ApiError {
    fn from(e: FoundryError) -> Self {
        Self(e)
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let status = match &self.0 {
            FoundryError::NotFound(_) => StatusCode::NOT_FOUND,
            FoundryError::Conflict(_) => StatusCode::CONFLICT,
            FoundryError::BadRequest(_) => StatusCode::BAD_REQUEST,
            FoundryError::Unauthorized(_) => StatusCode::UNAUTHORIZED,
            FoundryError::Forbidden(_) => StatusCode::FORBIDDEN,
            FoundryError::NotImplemented(_) => StatusCode::NOT_IMPLEMENTED,
            FoundryError::Unavailable(_) => StatusCode::SERVICE_UNAVAILABLE,
            FoundryError::Timeout(_) => StatusCode::GATEWAY_TIMEOUT,
            FoundryError::QuotaExceeded(_) => StatusCode::TOO_MANY_REQUESTS,
            FoundryError::Execution(_) | FoundryError::Storage(_) | FoundryError::Internal(_) => {
                StatusCode::INTERNAL_SERVER_ERROR
            }
        };
        (status, Json(json!({ "error": self.0.to_string() }))).into_response()
    }
}

pub type ApiResult<T> = std::result::Result<T, ApiError>;

/// Builds the full HTTP router for `--role=all` and `--role=api`.
pub fn router(state: GatewayState) -> Router {
    Router::new()
        .route(
            "/host-fns",
            get(async || Json(foundry_core::hostfn::CATALOG)),
        )
        .route("/health", get(handle_health))
        .route("/healthz", get(handle_health))
        .route("/livez", get(handle_live))
        .route("/readyz", get(handle_ready))
        .route("/metrics", get(handle_metrics))
        .merge(ingots::routes())
        .merge(schedules::routes())
        .merge(workflows::routes())
        .merge(staging::routes())
        .merge(workspace_api::routes())
        .merge(preview::routes())
        .merge(auth_routes::routes())
        .layer(middleware::from_fn_with_state(
            state.clone(),
            auth_middleware,
        ))
        .layer(DefaultBodyLimit::max(MAX_BODY_BYTES))
        .with_state(state)
}

/// Minimal probe-only router for `--role=runner` and `--role=scheduler`.
pub fn probe_router(state: GatewayState) -> Router {
    Router::new()
        .route("/healthz", get(handle_health))
        .route("/livez", get(handle_live))
        .route("/readyz", get(handle_ready))
        .route("/metrics", get(handle_metrics))
        .with_state(state)
}

async fn auth_middleware(
    State(state): State<GatewayState>,
    mut req: Request,
    next: Next,
) -> Response {
    let path = req.uri().path().to_string();
    let method = req.method().to_string();
    if matches!(
        path.as_str(),
        "/health" | "/healthz" | "/livez" | "/readyz" | "/metrics"
    ) {
        req.extensions_mut().insert(Identity::system());
        return next.run(req).await;
    }
    match state.verifier.verify_request(req.headers()).await {
        Ok(id) => {
            // Session identities can only inspect themselves and access their own preview tools.
            if let Some(sess) = &id.session {
                let prefix = format!("/preview/{}", sess.app);
                let allowed_preview = path == prefix || path.starts_with(&format!("{prefix}/"));
                let allowed_mcp = path == "/mcp" || path == "/whoami";
                if !allowed_preview && !allowed_mcp {
                    state.auditor.record(
                        &id.subject,
                        &method,
                        &path,
                        false,
                        "session_scope_denied",
                    );
                    return (
                        StatusCode::FORBIDDEN,
                        Json(json!({ "error": "session token confined to app preview and /mcp" })),
                    )
                        .into_response();
                }
            }
            state
                .auditor
                .record(&id.subject, &method, &path, true, "ok");
            req.extensions_mut().insert(id);
            next.run(req).await
        }
        Err(e) => {
            state
                .auditor
                .record("anonymous", &method, &path, false, &e.to_string());
            let status = match &e {
                FoundryError::Unavailable(_) => StatusCode::SERVICE_UNAVAILABLE,
                _ => StatusCode::UNAUTHORIZED,
            };
            (status, Json(json!({ "error": e.to_string() }))).into_response()
        }
    }
}

pub fn extract_identity(req_ext: &axum::http::Extensions) -> foundry_core::Result<Identity> {
    req_ext
        .get::<Identity>()
        .cloned()
        .ok_or_else(|| FoundryError::Unauthorized("missing authenticated identity".into()))
}

async fn handle_health() -> impl IntoResponse {
    Json(json!({ "status": "ok" }))
}

async fn handle_live() -> impl IntoResponse {
    (StatusCode::OK, "ok")
}

async fn handle_ready(State(state): State<GatewayState>) -> impl IntoResponse {
    match tokio::time::timeout(Duration::from_millis(200), state.store.ping()).await {
        Ok(Ok(())) => (StatusCode::OK, "ready").into_response(),
        _ => (StatusCode::SERVICE_UNAVAILABLE, "not ready\n").into_response(),
    }
}

async fn handle_metrics(State(state): State<GatewayState>) -> impl IntoResponse {
    let mut out = String::new();
    out.push_str("# HELP foundry_ingots Number of registered ingots\n");
    out.push_str("# TYPE foundry_ingots gauge\n");
    out.push_str(&format!("foundry_ingots {}\n", state.registry.count()));
    out.push_str("# HELP foundry_workflows Number of registered workflows\n");
    out.push_str("# TYPE foundry_workflows gauge\n");
    out.push_str(&format!(
        "foundry_workflows {}\n",
        state.workflows.list().len()
    ));
    out.push_str("# HELP foundry_schedules Number of registered schedules\n");
    out.push_str("# TYPE foundry_schedules gauge\n");
    out.push_str(&format!(
        "foundry_schedules {}\n",
        state.scheduler.list().len()
    ));

    let rm = get_run_metrics();
    out.push_str("# HELP foundry_run_in_flight Workflow runs currently executing on this pod.\n");
    out.push_str("# TYPE foundry_run_in_flight gauge\n");
    out.push_str(&format!("foundry_run_in_flight {}\n", rm.in_flight));
    out.push_str("# HELP foundry_run_enqueued_total Workflow runs enqueued by api pods.\n");
    out.push_str("# TYPE foundry_run_enqueued_total counter\n");
    out.push_str(&format!(
        "foundry_run_enqueued_total {}\n",
        rm.enqueued_total
    ));
    out.push_str("# HELP foundry_run_claimed_total Workflow runs claimed by runner pods.\n");
    out.push_str("# TYPE foundry_run_claimed_total counter\n");
    out.push_str(&format!("foundry_run_claimed_total {}\n", rm.claimed_total));
    out.push_str(
        "# HELP foundry_run_claim_latency_seconds Time from EnqueueRun to ClaimPendingRun.\n",
    );
    out.push_str("# TYPE foundry_run_claim_latency_seconds histogram\n");
    for (i, b) in rm.claim_latency_boundaries.iter().enumerate() {
        out.push_str(&format!(
            "foundry_run_claim_latency_seconds_bucket{{le=\"{b}\"}} {}\n",
            rm.claim_latency_buckets[i]
        ));
    }
    out.push_str(&format!(
        "foundry_run_claim_latency_seconds_bucket{{le=\"+Inf\"}} {}\n",
        rm.claim_latency_buckets[rm.claim_latency_buckets.len() - 1]
    ));
    out.push_str(&format!(
        "foundry_run_claim_latency_seconds_sum {}\n",
        rm.claim_latency_sum_sec
    ));
    out.push_str(&format!(
        "foundry_run_claim_latency_seconds_count {}\n",
        rm.claim_latency_count
    ));
    out.push_str("# HELP foundry_run_lease_lost_total Run leases lost by renewer.\n");
    out.push_str("# TYPE foundry_run_lease_lost_total counter\n");
    out.push_str(&format!(
        "foundry_run_lease_lost_total {}\n",
        rm.lease_lost_total
    ));
    out.push_str(
        "# HELP foundry_run_reaper_unclaims_total Expired leases reaped back to pending.\n",
    );
    out.push_str("# TYPE foundry_run_reaper_unclaims_total counter\n");
    out.push_str(&format!(
        "foundry_run_reaper_unclaims_total {}\n",
        rm.reaper_unclaims_total
    ));

    let dbm = get_db_metrics();
    out.push_str("# HELP foundry_db_tx_retries_total Postgres tx retries on 40P01/40001.\n");
    out.push_str("# TYPE foundry_db_tx_retries_total counter\n");
    for (op, n) in dbm.tx_retries_by_op {
        out.push_str(&format!("foundry_db_tx_retries_total{{op={op:?}}} {n}\n"));
    }

    let mut resp = out.into_response();
    resp.headers_mut().insert(
        http::header::CONTENT_TYPE,
        HeaderValue::from_static("text/plain; version=0.0.4; charset=utf-8"),
    );
    resp
}
