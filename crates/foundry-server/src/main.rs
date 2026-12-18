//! Starts the Foundry gateway and workers selected by the runtime role.

use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use clap::Parser;
use foundry_auth::verifier_from_env;
use foundry_core::binding::{HttpBindingResolver, parse_targets};
use foundry_core::registry::{Ingot, IngotRegistry, ResourceLimits};
use foundry_core::role::RuntimeRole;
use foundry_engine::Engine;
use foundry_gateway::{GatewayState, probe_router, router};
use foundry_preview::PreviewManager;
use foundry_scheduler::{RunnerWorker, Scheduler};
use foundry_snapshot::{FullStore, MemoryStore, PostgresStore, SqliteStore};
use foundry_workflow::WorkflowEngine;
use foundry_workspace::WorkspaceStore;
use tokio::sync::watch;

#[derive(Parser, Debug)]
#[command(
    name = "foundry",
    about = "Agent Foundry Rust gateway, runner, and scheduler"
)]
struct Cli {
    /// Process role: all, api, runner, scheduler
    #[arg(long)]
    role: Option<String>,
    /// Listen port (overrides PORT env)
    #[arg(long)]
    port: Option<u16>,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info,foundry=info".into()),
        )
        .init();

    let cli = Cli::parse();
    let role = match cli.role {
        Some(r) => r.parse::<RuntimeRole>()?,
        None => RuntimeRole::from_env()?,
    };
    let port: u16 = cli
        .port
        .or_else(|| std::env::var("PORT").ok().and_then(|v| v.parse().ok()))
        .unwrap_or(8080);

    let distributed =
        std::env::var("FOUNDRY_DISTRIBUTED").unwrap_or_default() == "1" || role != RuntimeRole::All;

    // Split roles exchange work through the same store.
    let backend = std::env::var("FOUNDRY_SNAPSHOT_BACKEND").unwrap_or_else(|_| "memory".into());
    let backend_norm = backend.trim().to_ascii_lowercase();
    if distributed && matches!(backend_norm.as_str(), "memory" | "none" | "") {
        return Err(format!(
            "distributed / split-role mode (role={role}) requires a shared snapshot backend (sqlite or postgres), got {backend:?}"
        )
        .into());
    }
    let store: Arc<dyn FullStore> = match backend_norm.as_str() {
        "memory" | "none" | "" => Arc::new(MemoryStore::new()),
        "sqlite" => {
            let path = std::env::var("FOUNDRY_DB_PATH").unwrap_or_else(|_| "foundry.db".into());
            Arc::new(SqliteStore::open(&path).await?)
        }
        "postgres" | "postgresql" => {
            let dsn = std::env::var("FOUNDRY_POSTGRES_DSN")
                .map_err(|_| "FOUNDRY_POSTGRES_DSN required for postgres backend")?;
            Arc::new(PostgresStore::connect(&dsn).await?)
        }
        other => return Err(format!("unsupported FOUNDRY_SNAPSHOT_BACKEND: {other}").into()),
    };

    let registry = Arc::new(IngotRegistry::new());
    let engine = Arc::new(Engine::new()?);
    if let Ok(raw) = std::env::var("FOUNDRY_BINDINGS") {
        let targets = parse_targets(&raw)?;
        engine.set_bindings(Some(Arc::new(HttpBindingResolver::new(
            targets,
            None,
            Duration::from_secs(30),
            1024 * 1024,
        )?)));
    }

    // Restore modules before accepting traffic so a missing blob fails startup.
    let records = store.list_ingots().await.map_err(|e| {
        tracing::error!(error = %e, "failed to list ingots from snapshot store during startup");
        e
    })?;
    for rec in records {
        let name = rec.name.clone();
        let wasm_bytes = store.load_blob(&rec.blob_hash).await.map_err(|e| {
            tracing::error!(ingot = %name, blob_hash = %rec.blob_hash, error = %e, "failed to load ingot blob during startup hydration");
            e
        })?;
        let mut limits: ResourceLimits = rec
            .body
            .get("resource_limits")
            .and_then(|v| serde_json::from_value(v.clone()).ok())
            .unwrap_or_default();
        limits.resolve_defaults();
        let ing = Ingot {
            name: rec.name,
            version: rec.version,
            language: rec
                .body
                .get("language")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .into(),
            owner: rec
                .body
                .get("owner")
                .and_then(|v| v.as_str())
                .unwrap_or("local-dev")
                .into(),
            status: "active".into(),
            created_at: rec.updated_at,
            updated_at: rec.updated_at,
            resource_limits: limits,
            wasm_bytes,
        };
        if let Err(e) = registry.restore(ing) {
            tracing::error!(ingot = %name, error = %e, "skipping ingot that failed to restore during startup hydration");
            continue;
        }
    }

    let instance_id = RuntimeRole::validated_pod_id()?;

    // Load definitions only after the modules they reference are available.
    let workflows = WorkflowEngine::new(
        engine.clone(),
        registry.clone(),
        Some(store.clone()),
        instance_id.clone(),
    );
    workflows.hydrate_defs().await?;

    let auth_mode = std::env::var("FOUNDRY_AUTH_MODE")
        .unwrap_or_default()
        .trim()
        .to_ascii_lowercase();
    let auth_disabled = auth_mode.is_empty() || auth_mode == "disabled";
    let verifier = verifier_from_env()?;
    if auth_disabled {
        tracing::warn!(
            "SECURITY WARNING: FOUNDRY_AUTH_MODE is disabled; requests authenticate as local-dev system identity. Binding to 127.0.0.1 unless FOUNDRY_BIND_ADDR is explicitly set."
        );
    }

    let preview_base = std::env::var("FOUNDRY_PREVIEW_BASE_PATH").unwrap_or_default();
    let preview = PreviewManager::new(preview_base);
    let workspace = if std::env::var("FOUNDRY_WORKSPACE_API").unwrap_or_default() == "1" {
        Some(Arc::new(WorkspaceStore::new()))
    } else {
        None
    };

    let scheduler = Scheduler::new(
        registry.clone(),
        engine.clone(),
        Some(store.clone()),
        distributed,
    );
    scheduler.hydrate().await?;

    // A watch channel lets workers finishing a tick observe shutdown before lease release.
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let mut bg_handles: Vec<tokio::task::JoinHandle<()>> = Vec::new();

    if role.enable_scheduler() {
        bg_handles.push(scheduler.start_loop(shutdown_rx.clone()));
    }
    if role.enable_runner() && distributed {
        let runner = RunnerWorker::new(
            store.clone(),
            registry.clone(),
            engine.clone(),
            instance_id.clone(),
        );
        bg_handles.push(runner.start(shutdown_rx.clone()));
        bg_handles.push(workflows.start_reaper(shutdown_rx.clone()));
    }

    let (http_shutdown_tx, http_shutdown_rx) = tokio::sync::watch::channel(false);
    let state = GatewayState::new(
        registry,
        engine,
        scheduler,
        workflows.clone(),
        store,
        preview,
        workspace,
        Some(verifier),
        distributed,
    )
    .with_shutdown(http_shutdown_rx);

    // GatewayState installs per-step authorization. Dispatching earlier could
    // let a queued run execute before those checks are active.
    if role.enable_runner() && distributed {
        bg_handles.push(workflows.start_run_dispatcher(shutdown_rx.clone()));
    }

    let app = if role.enable_api() {
        router(state)
    } else {
        probe_router(state)
    };
    let bind_ip: IpAddr = match std::env::var("FOUNDRY_BIND_ADDR") {
        Ok(raw) if !raw.trim().is_empty() => raw
            .trim()
            .parse::<IpAddr>()
            .map_err(|e| format!("invalid FOUNDRY_BIND_ADDR {raw:?}: {e}"))?,
        _ if auth_disabled => IpAddr::from([127, 0, 0, 1]),
        _ => IpAddr::from([0, 0, 0, 0]),
    };
    let addr = SocketAddr::from((bind_ip, port));
    tracing::info!(%addr, %role, %backend, distributed, auth_disabled, "agent-foundry (Rust) listening");

    let listener = tokio::net::TcpListener::bind(addr).await?;
    // Close event streams so HTTP requests can drain before workers release leases.
    axum::serve(listener, app)
        .with_graceful_shutdown(async move {
            wait_for_shutdown_signal().await;
            tracing::info!(
                "shutdown signal received, closing SSE streams and draining HTTP server..."
            );
            let _ = http_shutdown_tx.send(true);
        })
        .await?;

    tracing::info!("HTTP server drained, stopping background loops and workflow drivers...");
    let _ = shutdown_tx.send(true);
    for handle in bg_handles {
        let _ = handle.await;
    }
    workflows.shutdown_and_release_leases().await;

    Ok(())
}

async fn wait_for_shutdown_signal() {
    #[cfg(unix)]
    {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut sigterm) => {
                tokio::select! {
                    _ = tokio::signal::ctrl_c() => {}
                    _ = sigterm.recv() => {}
                }
            }
            Err(_) => {
                let _ = tokio::signal::ctrl_c().await;
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}
