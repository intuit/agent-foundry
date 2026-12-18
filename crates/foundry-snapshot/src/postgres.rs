use std::collections::HashSet;
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use foundry_core::registry::sha256_hex;
use foundry_core::{FoundryError, Result};
use sqlx::postgres::{PgListener, PgPoolOptions};
use sqlx::{PgPool, Row};
use tokio::sync::{broadcast, watch};
use uuid::Uuid;

use crate::metrics::record_tx_retry;
use crate::traits::FullStore;
use crate::types::*;

const PG_SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS workflow_defs (
    hash TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    version INT NOT NULL,
    body JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_workflow_defs_name ON workflow_defs(name, version);

CREATE TABLE IF NOT EXISTS workflow_heads (
    name TEXT PRIMARY KEY,
    def_hash TEXT NOT NULL,
    version INT NOT NULL
);

CREATE TABLE IF NOT EXISTS deleted_workflow_defs (
    name TEXT PRIMARY KEY
);

CREATE TABLE IF NOT EXISTS wasm_blobs (
    hash TEXT PRIMARY KEY,
    bytes BYTEA NOT NULL
);

CREATE TABLE IF NOT EXISTS runs (
    id TEXT PRIMARY KEY,
    workflow_name TEXT NOT NULL,
    workflow_version INT NOT NULL,
    status TEXT NOT NULL,
    started_at TIMESTAMPTZ NOT NULL,
    completed_at TIMESTAMPTZ,
    input JSONB NOT NULL,
    forked_from TEXT NOT NULL DEFAULT '',
    started_by TEXT NOT NULL DEFAULT '',
    error TEXT NOT NULL DEFAULT '',
    owner_pod TEXT NOT NULL DEFAULT '',
    lease_until TIMESTAMPTZ,
    pause_requested BOOLEAN NOT NULL DEFAULT FALSE,
    cancel_requested BOOLEAN NOT NULL DEFAULT FALSE
);
CREATE INDEX IF NOT EXISTS idx_runs_status ON runs(status);
CREATE INDEX IF NOT EXISTS idx_runs_workflow ON runs(workflow_name, started_at);

CREATE TABLE IF NOT EXISTS snapshots (
    snapshot_id TEXT PRIMARY KEY,
    run_id TEXT NOT NULL,
    snapshot_seq BIGINT NOT NULL,
    body JSONB NOT NULL,
    size_bytes BIGINT NOT NULL,
    snapshotted_at TIMESTAMPTZ NOT NULL,
    UNIQUE(run_id, snapshot_seq)
);

CREATE TABLE IF NOT EXISTS ingots (
    name TEXT PRIMARY KEY,
    version INT NOT NULL,
    status TEXT NOT NULL,
    blob_hash TEXT NOT NULL,
    body JSONB NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS grants (
    id TEXT PRIMARY KEY,
    resource_type TEXT NOT NULL,
    stage TEXT NOT NULL,
    resource_name TEXT NOT NULL,
    grantee_type TEXT NOT NULL,
    grantee_id TEXT NOT NULL,
    role TEXT NOT NULL,
    granted_by TEXT NOT NULL,
    granted_at TIMESTAMPTZ NOT NULL,
    derived_from TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS idx_grants_res ON grants(resource_type, stage, resource_name);
CREATE INDEX IF NOT EXISTS idx_grants_grantee ON grants(grantee_type, grantee_id);
CREATE UNIQUE INDEX IF NOT EXISTS ux_grants_tuple
    ON grants(resource_type, stage, resource_name, grantee_type, grantee_id, role, derived_from);

CREATE TABLE IF NOT EXISTS groups (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    description TEXT NOT NULL DEFAULT '',
    created_by TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS group_members (
    group_id TEXT NOT NULL REFERENCES groups(id) ON DELETE CASCADE,
    subject TEXT NOT NULL,
    added_by TEXT NOT NULL,
    added_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (group_id, subject)
);

CREATE TABLE IF NOT EXISTS grant_audit (
    id TEXT PRIMARY KEY,
    action TEXT NOT NULL,
    grant_id TEXT NOT NULL,
    actor TEXT NOT NULL,
    occurred_at TIMESTAMPTZ NOT NULL,
    detail_json TEXT NOT NULL DEFAULT ''
);

CREATE TABLE IF NOT EXISTS workspaces (
    id TEXT PRIMARY KEY,
    display TEXT NOT NULL,
    owner TEXT NOT NULL DEFAULT '',
    created_at TIMESTAMPTZ NOT NULL,
    policy JSONB NOT NULL,
    deleted_at TIMESTAMPTZ
);

CREATE TABLE IF NOT EXISTS stage_policies (
    stage TEXT PRIMARY KEY,
    body JSONB NOT NULL
);

CREATE TABLE IF NOT EXISTS workspace_ingots (
    workspace TEXT NOT NULL,
    name TEXT NOT NULL,
    version INT NOT NULL,
    status TEXT NOT NULL,
    blob_hash TEXT NOT NULL,
    body JSONB NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (workspace, name)
);

CREATE TABLE IF NOT EXISTS workspace_workflows (
    workspace TEXT NOT NULL,
    name TEXT NOT NULL,
    version INT NOT NULL,
    hash TEXT NOT NULL,
    body JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (workspace, name)
);

CREATE TABLE IF NOT EXISTS workspace_schedules (
    workspace TEXT NOT NULL,
    name TEXT NOT NULL,
    version INT NOT NULL,
    body JSONB NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (workspace, name)
);

CREATE TABLE IF NOT EXISTS publishes (
    id TEXT PRIMARY KEY,
    workspace TEXT NOT NULL,
    workflow_name TEXT NOT NULL,
    target_stage TEXT NOT NULL,
    actor TEXT NOT NULL,
    bundle_hash TEXT NOT NULL,
    manifest JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    target_version INT NOT NULL,
    kind TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS schedules (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    ingot TEXT NOT NULL,
    cron TEXT NOT NULL,
    input JSONB NOT NULL,
    owner TEXT NOT NULL,
    enabled BOOLEAN NOT NULL,
    timezone TEXT NOT NULL,
    retry_policy JSONB,
    next_run_at TIMESTAMPTZ NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    workspace TEXT NOT NULL DEFAULT ''
);

CREATE TABLE IF NOT EXISTS catalog_items (
    kind TEXT NOT NULL,
    id TEXT NOT NULL,
    body JSONB NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (kind, id)
);

CREATE TABLE IF NOT EXISTS schedule_runs (
    id TEXT PRIMARY KEY,
    schedule_id TEXT NOT NULL,
    status TEXT NOT NULL,
    started_at TIMESTAMPTZ NOT NULL,
    duration_ms BIGINT NOT NULL,
    output JSONB,
    error TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS idx_schedule_runs_sched_start ON schedule_runs(schedule_id, started_at);

CREATE TABLE IF NOT EXISTS invocation_requests (
    id TEXT PRIMARY KEY,
    ingot TEXT NOT NULL,
    input BYTEA NOT NULL,
    schedule_id TEXT NOT NULL,
    enqueued_at TIMESTAMPTZ NOT NULL,
    not_before TIMESTAMPTZ NOT NULL,
    attempts INT NOT NULL,
    max_attempts INT NOT NULL,
    backoff_ms BIGINT NOT NULL DEFAULT 0,
    owner_pod TEXT NOT NULL DEFAULT '',
    owner_lease_to TIMESTAMPTZ,
    claim_token TEXT NOT NULL DEFAULT ''
);
"#;

#[derive(serde::Serialize, serde::Deserialize)]
struct PgIngotNotifyEnvelope {
    origin: String,
    change: IngotChange,
}

pub struct PostgresStore {
    pool: PgPool,
    changes_tx: broadcast::Sender<IngotChange>,
    origin_id: String,
    shutdown_tx: watch::Sender<bool>,
}

impl Drop for PostgresStore {
    fn drop(&mut self) {
        let _ = self.shutdown_tx.send(true);
    }
}

impl PostgresStore {
    pub async fn connect(dsn: &str) -> Result<Self> {
        let pool = PgPoolOptions::new()
            .max_connections(20)
            .connect(dsn)
            .await
            .map_err(|e| FoundryError::Storage(format!("postgres connect: {e}")))?;

        for stmt in PG_SCHEMA.split(';') {
            let trimmed = stmt.trim();
            if trimmed.is_empty() {
                continue;
            }
            sqlx::query(trimmed)
                .execute(&pool)
                .await
                .map_err(|e| FoundryError::Storage(format!("postgres migrate: {e}")))?;
        }
        // Propagate any migration error so startup fails cleanly if a required
        // column cannot be added (IF NOT EXISTS succeeds when already present).
        for ddl in [
            "ALTER TABLE runs ADD COLUMN IF NOT EXISTS error TEXT NOT NULL DEFAULT ''",
            "ALTER TABLE invocation_requests ADD COLUMN IF NOT EXISTS backoff_ms BIGINT NOT NULL DEFAULT 0",
            "ALTER TABLE invocation_requests ADD COLUMN IF NOT EXISTS claim_token TEXT NOT NULL DEFAULT ''",
            "ALTER TABLE schedules ADD COLUMN IF NOT EXISTS workspace TEXT NOT NULL DEFAULT ''",
        ] {
            sqlx::query(ddl)
                .execute(&pool)
                .await
                .map_err(|e| FoundryError::Storage(format!("postgres migrate ({ddl}): {e}")))?;
        }

        let (changes_tx, _) = broadcast::channel(256);
        let origin_id = Uuid::new_v4().simple().to_string();
        let (shutdown_tx, mut shutdown_rx) = watch::channel(false);

        // Supervised LISTEN/NOTIFY fan-out with bounded exponential backoff on reconnect.
        // Local changes are delivered directly on publish; echoed notifications with our
        // own `origin_id` are deduplicated here so local delivery never depends on listener state.
        {
            let pool_clone = pool.clone();
            let tx = changes_tx.clone();
            let self_origin = origin_id.clone();
            tokio::spawn(async move {
                let mut backoff = Duration::from_millis(250);
                let max_backoff = Duration::from_secs(30);
                loop {
                    if *shutdown_rx.borrow() {
                        break;
                    }
                    match PgListener::connect_with(&pool_clone).await {
                        Ok(mut listener) => {
                            if listener.listen("ingot_changed").await.is_ok() {
                                backoff = Duration::from_millis(250);
                                loop {
                                    tokio::select! {
                                        _ = shutdown_rx.changed() => {
                                            return;
                                        }
                                        res = listener.recv() => {
                                            match res {
                                                Ok(notif) => {
                                                    if let Ok(env) = serde_json::from_str::<PgIngotNotifyEnvelope>(notif.payload()) {
                                                        if env.origin != self_origin {
                                                            let _ = tx.send(env.change);
                                                        }
                                                    } else if let Ok(change) = serde_json::from_str::<IngotChange>(notif.payload()) {
                                                        let _ = tx.send(change);
                                                    }
                                                }
                                                Err(e) => {
                                                    tracing::warn!(error = %e, "pg listener recv failed; reconnecting");
                                                    break;
                                                }
                                            }
                                        }
                                    }
                                }
                            }
                        }
                        Err(e) => {
                            tracing::warn!(error = %e, "pg listener connect failed; retrying");
                        }
                    }
                    tokio::select! {
                        _ = shutdown_rx.changed() => break,
                        _ = tokio::time::sleep(backoff) => {}
                    }
                    backoff = (backoff * 2).min(max_backoff);
                }
            });
        }

        Ok(Self {
            pool,
            changes_tx,
            origin_id,
            shutdown_tx,
        })
    }
}

fn pg_err(e: sqlx::Error) -> FoundryError {
    match e {
        sqlx::Error::RowNotFound => FoundryError::NotFound("record not found".into()),
        other => FoundryError::Storage(other.to_string()),
    }
}

fn is_retryable_pg(e: &sqlx::Error) -> bool {
    if let sqlx::Error::Database(db) = e
        && let Some(code) = db.code()
    {
        return code == "40P01" || code == "40001";
    }
    false
}

#[async_trait]
impl FullStore for PostgresStore {
    async fn ping(&self) -> Result<()> {
        sqlx::query("SELECT 1")
            .execute(&self.pool)
            .await
            .map_err(pg_err)?;
        Ok(())
    }

    async fn save_def(&self, mut def: WorkflowDefRecord) -> Result<String> {
        let raw = serde_json::to_vec(&def.body).unwrap_or_default();
        let hash = def_record_hash(&def.name, def.version, &raw);
        def.hash = hash.clone();
        let mut tx = self.pool.begin().await.map_err(pg_err)?;
        sqlx::query("SELECT pg_advisory_xact_lock(hashtext($1))")
            .bind(format!("wf:{}", def.name))
            .execute(&mut *tx)
            .await
            .map_err(pg_err)?;
        sqlx::query("DELETE FROM deleted_workflow_defs WHERE name = $1")
            .bind(&def.name)
            .execute(&mut *tx)
            .await
            .map_err(pg_err)?;
        sqlx::query(
            "INSERT INTO workflow_defs (hash, name, version, body, created_at)
             VALUES ($1, $2, $3, $4, $5)
             ON CONFLICT (hash) DO UPDATE SET version = EXCLUDED.version, body = EXCLUDED.body",
        )
        .bind(&def.hash)
        .bind(&def.name)
        .bind(def.version)
        .bind(&def.body)
        .bind(def.created_at)
        .execute(&mut *tx)
        .await
        .map_err(pg_err)?;
        sqlx::query(
            "INSERT INTO workflow_heads (name, def_hash, version) VALUES ($1, $2, $3)
             ON CONFLICT (name) DO UPDATE SET def_hash = EXCLUDED.def_hash, version = EXCLUDED.version",
        )
        .bind(&def.name)
        .bind(&def.hash)
        .bind(def.version)
        .execute(&mut *tx)
        .await
        .map_err(pg_err)?;
        tx.commit().await.map_err(pg_err)?;
        Ok(hash)
    }

    async fn save_def_if_version(
        &self,
        mut def: WorkflowDefRecord,
        expected_version: Option<i32>,
    ) -> Result<String> {
        let raw = serde_json::to_vec(&def.body).unwrap_or_default();
        let hash = def_record_hash(&def.name, def.version, &raw);
        def.hash = hash.clone();
        let mut tx = self.pool.begin().await.map_err(pg_err)?;
        sqlx::query("SELECT pg_advisory_xact_lock(hashtext($1))")
            .bind(format!("wf:{}", def.name))
            .execute(&mut *tx)
            .await
            .map_err(pg_err)?;
        let current: Option<i32> =
            sqlx::query_scalar("SELECT version FROM workflow_heads WHERE name = $1")
                .bind(&def.name)
                .fetch_optional(&mut *tx)
                .await
                .map_err(pg_err)?;
        if current != expected_version {
            return Err(FoundryError::Conflict(format!(
                "workflow {:?} version conflict: expected {:?}, stored {:?}",
                def.name, expected_version, current
            )));
        }
        sqlx::query("DELETE FROM deleted_workflow_defs WHERE name = $1")
            .bind(&def.name)
            .execute(&mut *tx)
            .await
            .map_err(pg_err)?;
        sqlx::query(
            "INSERT INTO workflow_defs (hash, name, version, body, created_at)
             VALUES ($1, $2, $3, $4, $5)
             ON CONFLICT (hash) DO UPDATE SET version = EXCLUDED.version, body = EXCLUDED.body",
        )
        .bind(&def.hash)
        .bind(&def.name)
        .bind(def.version)
        .bind(&def.body)
        .bind(def.created_at)
        .execute(&mut *tx)
        .await
        .map_err(pg_err)?;
        sqlx::query(
            "INSERT INTO workflow_heads (name, def_hash, version) VALUES ($1, $2, $3)
             ON CONFLICT (name) DO UPDATE SET def_hash = EXCLUDED.def_hash, version = EXCLUDED.version",
        )
        .bind(&def.name)
        .bind(&def.hash)
        .bind(def.version)
        .execute(&mut *tx)
        .await
        .map_err(pg_err)?;
        tx.commit().await.map_err(pg_err)?;
        Ok(hash)
    }

    async fn delete_def(&self, name: &str) -> Result<()> {
        let mut tx = self.pool.begin().await.map_err(pg_err)?;
        sqlx::query("SELECT pg_advisory_xact_lock(hashtext($1))")
            .bind(format!("wf:{name}"))
            .execute(&mut *tx)
            .await
            .map_err(pg_err)?;
        sqlx::query("DELETE FROM workflow_heads WHERE name = $1")
            .bind(name)
            .execute(&mut *tx)
            .await
            .map_err(pg_err)?;
        sqlx::query("INSERT INTO deleted_workflow_defs (name) VALUES ($1) ON CONFLICT DO NOTHING")
            .bind(name)
            .execute(&mut *tx)
            .await
            .map_err(pg_err)?;
        tx.commit().await.map_err(pg_err)?;
        Ok(())
    }

    async fn delete_def_if_version(&self, name: &str, expected_version: i32) -> Result<bool> {
        let mut tx = self.pool.begin().await.map_err(pg_err)?;
        sqlx::query("SELECT pg_advisory_xact_lock(hashtext($1))")
            .bind(format!("wf:{name}"))
            .execute(&mut *tx)
            .await
            .map_err(pg_err)?;
        let res = sqlx::query("DELETE FROM workflow_heads WHERE name = $1 AND version = $2")
            .bind(name)
            .bind(expected_version)
            .execute(&mut *tx)
            .await
            .map_err(pg_err)?;
        if res.rows_affected() == 0 {
            return Ok(false);
        }
        sqlx::query("INSERT INTO deleted_workflow_defs (name) VALUES ($1) ON CONFLICT DO NOTHING")
            .bind(name)
            .execute(&mut *tx)
            .await
            .map_err(pg_err)?;
        tx.commit().await.map_err(pg_err)?;
        Ok(true)
    }

    async fn load_def(&self, hash: &str) -> Result<WorkflowDefRecord> {
        let r = sqlx::query(
            "SELECT hash, name, version, body, created_at FROM workflow_defs WHERE hash = $1",
        )
        .bind(hash)
        .fetch_one(&self.pool)
        .await
        .map_err(pg_err)?;
        Ok(WorkflowDefRecord {
            hash: r.get("hash"),
            name: r.get("name"),
            version: r.get("version"),
            body: r.get("body"),
            created_at: r.get("created_at"),
        })
    }

    async fn load_def_by_name(&self, name: &str) -> Result<WorkflowDefRecord> {
        let r = sqlx::query(
            "SELECT d.hash, d.name, d.version, d.body, d.created_at
             FROM workflow_heads h
             JOIN workflow_defs d ON d.hash = h.def_hash
             WHERE h.name = $1",
        )
        .bind(name)
        .fetch_one(&self.pool)
        .await
        .map_err(pg_err)?;
        Ok(WorkflowDefRecord {
            hash: r.get("hash"),
            name: r.get("name"),
            version: r.get("version"),
            body: r.get("body"),
            created_at: r.get("created_at"),
        })
    }

    async fn load_all_defs(&self) -> Result<Vec<WorkflowDefRecord>> {
        let rows = sqlx::query(
            "SELECT d.hash, d.name, d.version, d.body, d.created_at
             FROM workflow_defs d
             INNER JOIN workflow_heads h ON d.hash = h.def_hash
             ORDER BY d.name",
        )
        .fetch_all(&self.pool)
        .await
        .map_err(pg_err)?;
        Ok(rows
            .into_iter()
            .map(|r| WorkflowDefRecord {
                hash: r.get("hash"),
                name: r.get("name"),
                version: r.get("version"),
                body: r.get("body"),
                created_at: r.get("created_at"),
            })
            .collect())
    }

    async fn save_blob(&self, bytes: &[u8]) -> Result<String> {
        let hash = sha256_hex(bytes);
        sqlx::query("INSERT INTO wasm_blobs (hash, bytes) VALUES ($1, $2) ON CONFLICT DO NOTHING")
            .bind(&hash)
            .bind(bytes)
            .execute(&self.pool)
            .await
            .map_err(pg_err)?;
        Ok(hash)
    }

    async fn load_blob(&self, hash: &str) -> Result<Vec<u8>> {
        let r = sqlx::query("SELECT bytes FROM wasm_blobs WHERE hash = $1")
            .bind(hash)
            .fetch_one(&self.pool)
            .await
            .map_err(pg_err)?;
        Ok(r.get("bytes"))
    }

    async fn save_run(&self, run: RunRecord) -> Result<()> {
        sqlx::query(
            "INSERT INTO runs (id, workflow_name, workflow_version, status, started_at, completed_at, input, forked_from, started_by, error)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
             ON CONFLICT (id) DO UPDATE SET status = EXCLUDED.status, completed_at = EXCLUDED.completed_at, input = EXCLUDED.input, error = EXCLUDED.error",
        )
        .bind(&run.id)
        .bind(&run.workflow_name)
        .bind(run.workflow_version)
        .bind(&run.status)
        .bind(run.started_at)
        .bind(run.completed_at)
        .bind(&run.input)
        .bind(&run.forked_from)
        .bind(&run.started_by)
        .bind(&run.error)
        .execute(&self.pool)
        .await
        .map_err(pg_err)?;
        Ok(())
    }

    async fn enqueue_run_with_snapshot(&self, run: RunRecord, mut snap: Snapshot) -> Result<()> {
        if snap.snapshot_id.is_empty() {
            snap.snapshot_id = format!("snap-{}", &Uuid::new_v4().simple().to_string()[..16]);
        }
        let body = serde_json::to_value(&snap).map_err(|e| FoundryError::Storage(e.to_string()))?;
        let size = serde_json::to_vec(&snap)
            .map(|v| v.len() as i64)
            .unwrap_or(0);
        let mut tx = self.pool.begin().await.map_err(pg_err)?;
        sqlx::query(
            "INSERT INTO runs (id, workflow_name, workflow_version, status, started_at, completed_at, input, forked_from, started_by, error)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)",
        )
        .bind(&run.id)
        .bind(&run.workflow_name)
        .bind(run.workflow_version)
        .bind(&run.status)
        .bind(run.started_at)
        .bind(run.completed_at)
        .bind(&run.input)
        .bind(&run.forked_from)
        .bind(&run.started_by)
        .bind(&run.error)
        .execute(&mut *tx)
        .await
        .map_err(|e| {
            if let sqlx::Error::Database(db) = &e
                && db.code().as_deref() == Some("23505")
            {
                return FoundryError::Conflict(format!("run {:?} already exists", run.id));
            }
            pg_err(e)
        })?;
        sqlx::query(
            "INSERT INTO snapshots (snapshot_id, run_id, snapshot_seq, body, size_bytes, snapshotted_at)
             VALUES ($1, $2, $3, $4, $5, $6)",
        )
        .bind(&snap.snapshot_id)
        .bind(&snap.run.id)
        .bind(snap.snapshot_seq)
        .bind(&body)
        .bind(size)
        .bind(snap.snapshotted_at)
        .execute(&mut *tx)
        .await
        .map_err(|e| {
            if let sqlx::Error::Database(db) = &e
                && db.code().as_deref() == Some("23505")
            {
                return FoundryError::Conflict("snapshot sequence conflict".into());
            }
            pg_err(e)
        })?;
        tx.commit().await.map_err(pg_err)?;
        Ok(())
    }

    async fn save_run_if_owned(&self, run: RunRecord, pod_id: &str) -> Result<bool> {
        let res = sqlx::query(
            "UPDATE runs SET status = $1, completed_at = $2, input = $3, error = $4
             WHERE id = $5 AND owner_pod = $6 AND lease_until IS NOT NULL AND lease_until > NOW()",
        )
        .bind(&run.status)
        .bind(run.completed_at)
        .bind(&run.input)
        .bind(&run.error)
        .bind(&run.id)
        .bind(pod_id)
        .execute(&self.pool)
        .await
        .map_err(pg_err)?;
        Ok(res.rows_affected() == 1)
    }

    async fn load_run(&self, run_id: &str) -> Result<RunRecord> {
        let r = sqlx::query(
            "SELECT id, workflow_name, workflow_version, status, started_at, completed_at, input, forked_from, started_by, error
             FROM runs WHERE id = $1",
        )
        .bind(run_id)
        .fetch_one(&self.pool)
        .await
        .map_err(pg_err)?;
        Ok(pg_row_to_run(&r))
    }

    async fn get_run_with_latest_snapshot(
        &self,
        run_id: &str,
    ) -> Result<(RunRecord, Option<Snapshot>)> {
        let mut tx = self.pool.begin().await.map_err(pg_err)?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .execute(&mut *tx)
            .await
            .map_err(pg_err)?;
        let r = sqlx::query(
            "SELECT id, workflow_name, workflow_version, status, started_at, completed_at, input, forked_from, started_by, error
             FROM runs WHERE id = $1",
        )
        .bind(run_id)
        .fetch_one(&mut *tx)
        .await
        .map_err(pg_err)?;
        let run = pg_row_to_run(&r);
        let snap_row = sqlx::query(
            "SELECT body FROM snapshots WHERE run_id = $1 ORDER BY snapshot_seq DESC LIMIT 1",
        )
        .bind(run_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(pg_err)?;
        let snap = match snap_row {
            Some(sr) => {
                let body: serde_json::Value = sr.get("body");
                Some(
                    serde_json::from_value(body)
                        .map_err(|e| FoundryError::Storage(format!("corrupt snapshot: {e}")))?,
                )
            }
            None => None,
        };
        tx.commit().await.map_err(pg_err)?;
        Ok((run, snap))
    }

    async fn cancel_run_if_status(
        &self,
        run_id: &str,
        allowed_statuses: &[&str],
        error: &str,
    ) -> Result<Option<RunRecord>> {
        let mut tx = self.pool.begin().await.map_err(pg_err)?;
        let r = sqlx::query(
            "SELECT id, workflow_name, workflow_version, status, started_at, completed_at, input, forked_from, started_by, error, owner_pod, lease_until
             FROM runs WHERE id = $1 FOR UPDATE",
        )
        .bind(run_id)
        .fetch_one(&mut *tx)
        .await
        .map_err(pg_err)?;
        let now = Utc::now();
        let owner_pod: String = r.get("owner_pod");
        let lease_until: Option<DateTime<Utc>> = r.get("lease_until");
        let has_active_lease =
            !owner_pod.is_empty() && lease_until.map(|t| t > now).unwrap_or(false);
        if has_active_lease {
            return Ok(None);
        }
        let mut run = pg_row_to_run(&r);
        if !allowed_statuses.contains(&run.status.as_str()) {
            return Ok(None);
        }
        run.status = "cancelled".into();
        run.completed_at = Some(now);
        if !error.is_empty() {
            run.error = error.to_string();
        }
        sqlx::query(
            "UPDATE runs SET status = 'cancelled', completed_at = $1, error = $2 WHERE id = $3",
        )
        .bind(now)
        .bind(&run.error)
        .bind(run_id)
        .execute(&mut *tx)
        .await
        .map_err(pg_err)?;
        tx.commit().await.map_err(pg_err)?;
        Ok(Some(run))
    }

    async fn list_runs_by_status(&self, status: &str) -> Result<Vec<RunRecord>> {
        let rows = sqlx::query(
            "SELECT id, workflow_name, workflow_version, status, started_at, completed_at, input, forked_from, started_by, error
             FROM runs WHERE status = $1 ORDER BY started_at ASC",
        )
        .bind(status)
        .fetch_all(&self.pool)
        .await
        .map_err(pg_err)?;
        Ok(rows.iter().map(pg_row_to_run).collect())
    }

    async fn list_runs_by_workflow(&self, workflow_name: &str) -> Result<Vec<RunRecord>> {
        let rows = sqlx::query(
            "SELECT id, workflow_name, workflow_version, status, started_at, completed_at, input, forked_from, started_by, error
             FROM runs WHERE workflow_name = $1 ORDER BY started_at ASC",
        )
        .bind(workflow_name)
        .fetch_all(&self.pool)
        .await
        .map_err(pg_err)?;
        Ok(rows.iter().map(pg_row_to_run).collect())
    }

    async fn append_snapshot(&self, mut snap: Snapshot) -> Result<String> {
        if snap.snapshot_id.is_empty() {
            snap.snapshot_id = format!("snap-{}", &Uuid::new_v4().simple().to_string()[..16]);
        }
        let body = serde_json::to_value(&snap).map_err(|e| FoundryError::Storage(e.to_string()))?;
        let size = serde_json::to_vec(&snap)
            .map(|v| v.len() as i64)
            .unwrap_or(0);
        sqlx::query(
            "INSERT INTO snapshots (snapshot_id, run_id, snapshot_seq, body, size_bytes, snapshotted_at)
             VALUES ($1, $2, $3, $4, $5, $6)",
        )
        .bind(&snap.snapshot_id)
        .bind(&snap.run.id)
        .bind(snap.snapshot_seq)
        .bind(&body)
        .bind(size)
        .bind(snap.snapshotted_at)
        .execute(&self.pool)
        .await
        .map_err(|e| {
            if let sqlx::Error::Database(db) = &e
                && db.code().as_deref() == Some("23505")
            {
                return FoundryError::Conflict("snapshot sequence conflict".into());
            }
            pg_err(e)
        })?;
        Ok(snap.snapshot_id)
    }

    async fn append_snapshot_if_owned(
        &self,
        mut snap: Snapshot,
        pod_id: &str,
    ) -> Result<Option<String>> {
        if snap.snapshot_id.is_empty() {
            snap.snapshot_id = format!("snap-{}", &Uuid::new_v4().simple().to_string()[..16]);
        }
        let body = serde_json::to_value(&snap).map_err(|e| FoundryError::Storage(e.to_string()))?;
        let size = serde_json::to_vec(&snap)
            .map(|v| v.len() as i64)
            .unwrap_or(0);
        let mut tx = self.pool.begin().await.map_err(pg_err)?;
        let owned: Option<i32> = sqlx::query_scalar(
            "SELECT 1 FROM runs WHERE id = $1 AND owner_pod = $2 AND lease_until IS NOT NULL AND lease_until > NOW() FOR SHARE",
        )
        .bind(&snap.run.id)
        .bind(pod_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(pg_err)?;
        if owned.is_none() {
            return Ok(None);
        }
        sqlx::query(
            "INSERT INTO snapshots (snapshot_id, run_id, snapshot_seq, body, size_bytes, snapshotted_at)
             VALUES ($1, $2, $3, $4, $5, $6)",
        )
        .bind(&snap.snapshot_id)
        .bind(&snap.run.id)
        .bind(snap.snapshot_seq)
        .bind(&body)
        .bind(size)
        .bind(snap.snapshotted_at)
        .execute(&mut *tx)
        .await
        .map_err(|e| {
            if let sqlx::Error::Database(db) = &e
                && db.code().as_deref() == Some("23505")
            {
                return FoundryError::Conflict("snapshot sequence conflict".into());
            }
            pg_err(e)
        })?;
        tx.commit().await.map_err(pg_err)?;
        Ok(Some(snap.snapshot_id))
    }

    async fn latest_snapshot(&self, run_id: &str) -> Result<Snapshot> {
        let r = sqlx::query(
            "SELECT body FROM snapshots WHERE run_id = $1 ORDER BY snapshot_seq DESC LIMIT 1",
        )
        .bind(run_id)
        .fetch_one(&self.pool)
        .await
        .map_err(pg_err)?;
        let body: serde_json::Value = r.get("body");
        serde_json::from_value(body).map_err(|e| FoundryError::Storage(e.to_string()))
    }

    async fn list_snapshots(&self, run_id: &str) -> Result<Vec<SnapshotMeta>> {
        let rows = sqlx::query(
            "SELECT snapshot_id, snapshot_seq, size_bytes, snapshotted_at
             FROM snapshots WHERE run_id = $1 ORDER BY snapshot_seq ASC",
        )
        .bind(run_id)
        .fetch_all(&self.pool)
        .await
        .map_err(pg_err)?;
        Ok(rows
            .into_iter()
            .map(|r| SnapshotMeta {
                snapshot_id: r.get("snapshot_id"),
                snapshot_seq: r.get("snapshot_seq"),
                size_bytes: r.get("size_bytes"),
                snapshotted_at: r.get("snapshotted_at"),
            })
            .collect())
    }

    async fn load_snapshot(&self, snapshot_id: &str) -> Result<Snapshot> {
        let r = sqlx::query("SELECT body FROM snapshots WHERE snapshot_id = $1")
            .bind(snapshot_id)
            .fetch_one(&self.pool)
            .await
            .map_err(pg_err)?;
        let body: serde_json::Value = r.get("body");
        serde_json::from_value(body).map_err(|e| FoundryError::Storage(e.to_string()))
    }

    async fn save_ingot(&self, rec: IngotRecord) -> Result<()> {
        sqlx::query(
            "INSERT INTO ingots (name, version, status, blob_hash, body, updated_at)
             VALUES ($1, $2, $3, $4, $5, $6)
             ON CONFLICT (name) DO UPDATE SET
               version = EXCLUDED.version, status = EXCLUDED.status,
               blob_hash = EXCLUDED.blob_hash, body = EXCLUDED.body, updated_at = EXCLUDED.updated_at",
        )
        .bind(&rec.name)
        .bind(rec.version)
        .bind(&rec.status)
        .bind(&rec.blob_hash)
        .bind(&rec.body)
        .bind(rec.updated_at)
        .execute(&self.pool)
        .await
        .map_err(pg_err)?;
        Ok(())
    }

    async fn create_ingot_if_absent(&self, rec: IngotRecord) -> Result<()> {
        let mut tx = self.pool.begin().await.map_err(pg_err)?;
        sqlx::query("SELECT pg_advisory_xact_lock(hashtext($1))")
            .bind(format!("ingot:{}", rec.name))
            .execute(&mut *tx)
            .await
            .map_err(pg_err)?;
        let existing_status: Option<String> =
            sqlx::query_scalar("SELECT status FROM ingots WHERE name = $1")
                .bind(&rec.name)
                .fetch_optional(&mut *tx)
                .await
                .map_err(pg_err)?;
        if matches!(existing_status.as_deref(), Some(s) if s != "deleted") {
            return Err(FoundryError::Conflict(format!(
                "ingot {:?} already exists",
                rec.name
            )));
        }
        let res = sqlx::query(
            "INSERT INTO ingots (name, version, status, blob_hash, body, updated_at)
             VALUES ($1, $2, $3, $4, $5, $6)
             ON CONFLICT (name) DO UPDATE SET
               version = EXCLUDED.version, status = EXCLUDED.status,
               blob_hash = EXCLUDED.blob_hash, body = EXCLUDED.body, updated_at = EXCLUDED.updated_at
             WHERE ingots.status = 'deleted'",
        )
        .bind(&rec.name)
        .bind(rec.version)
        .bind(&rec.status)
        .bind(&rec.blob_hash)
        .bind(&rec.body)
        .bind(rec.updated_at)
        .execute(&mut *tx)
        .await
        .map_err(pg_err)?;
        if res.rows_affected() == 0 {
            return Err(FoundryError::Conflict(format!(
                "ingot {:?} already exists",
                rec.name
            )));
        }
        tx.commit().await.map_err(pg_err)?;
        Ok(())
    }

    async fn load_ingot(&self, name: &str) -> Result<IngotRecord> {
        let r = sqlx::query(
            "SELECT name, version, status, blob_hash, body, updated_at FROM ingots WHERE name = $1",
        )
        .bind(name)
        .fetch_one(&self.pool)
        .await
        .map_err(pg_err)?;
        Ok(IngotRecord {
            name: r.get("name"),
            version: r.get("version"),
            status: r.get("status"),
            blob_hash: r.get("blob_hash"),
            body: r.get("body"),
            updated_at: r.get("updated_at"),
        })
    }

    async fn list_ingots(&self) -> Result<Vec<IngotRecord>> {
        let rows = sqlx::query("SELECT name, version, status, blob_hash, body, updated_at FROM ingots WHERE status != 'deleted'")
            .fetch_all(&self.pool)
            .await
            .map_err(pg_err)?;
        Ok(rows
            .into_iter()
            .map(|r| IngotRecord {
                name: r.get("name"),
                version: r.get("version"),
                status: r.get("status"),
                blob_hash: r.get("blob_hash"),
                body: r.get("body"),
                updated_at: r.get("updated_at"),
            })
            .collect())
    }

    async fn delete_ingot(&self, name: &str) -> Result<()> {
        sqlx::query("UPDATE ingots SET status = 'deleted', updated_at = NOW() WHERE name = $1")
            .bind(name)
            .execute(&self.pool)
            .await
            .map_err(pg_err)?;
        Ok(())
    }

    async fn delete_ingot_if_version(&self, name: &str, expected_version: i32) -> Result<bool> {
        let res = sqlx::query(
            "UPDATE ingots SET status = 'deleted', updated_at = NOW() WHERE name = $1 AND status != 'deleted' AND version = $2",
        )
        .bind(name)
        .bind(expected_version)
        .execute(&self.pool)
        .await
        .map_err(pg_err)?;
        Ok(res.rows_affected() > 0)
    }

    async fn restore_ingot_if_version(
        &self,
        prev: IngotRecord,
        expected_current_version: i32,
    ) -> Result<bool> {
        let res = sqlx::query(
            "UPDATE ingots SET version = $1, status = $2, blob_hash = $3, body = $4, updated_at = $5
             WHERE name = $6 AND status != 'deleted' AND version = $7",
        )
        .bind(prev.version)
        .bind(&prev.status)
        .bind(&prev.blob_hash)
        .bind(&prev.body)
        .bind(prev.updated_at)
        .bind(&prev.name)
        .bind(expected_current_version)
        .execute(&self.pool)
        .await
        .map_err(pg_err)?;
        Ok(res.rows_affected() > 0)
    }

    async fn gc(&self, policy: RetentionPolicy) -> Result<usize> {
        let snap_cutoff = policy.now - policy.intermediate_snapshot_ttl;
        let run_cutoff = policy.now - policy.run_ttl;
        let mut tx = self.pool.begin().await.map_err(pg_err)?;
        let r1 = sqlx::query(
            "DELETE FROM snapshots WHERE snapshotted_at < $1 AND snapshot_seq < (
                SELECT MAX(s2.snapshot_seq) FROM snapshots s2 WHERE s2.run_id = snapshots.run_id
             )",
        )
        .bind(snap_cutoff)
        .execute(&mut *tx)
        .await
        .map_err(pg_err)?
        .rows_affected();
        let r_orphans = sqlx::query(
            "DELETE FROM snapshots WHERE run_id IN (
                SELECT id FROM runs WHERE status IN ('failed', 'cancelled') AND completed_at IS NOT NULL AND completed_at < $1
             )",
        )
        .bind(run_cutoff)
        .execute(&mut *tx)
        .await
        .map_err(pg_err)?
        .rows_affected();
        let r2 = sqlx::query(
            "DELETE FROM runs WHERE status IN ('failed', 'cancelled') AND completed_at IS NOT NULL AND completed_at < $1",
        )
        .bind(run_cutoff)
        .execute(&mut *tx)
        .await
        .map_err(pg_err)?
        .rows_affected();
        tx.commit().await.map_err(pg_err)?;
        Ok((r1 + r_orphans + r2) as usize)
    }

    async fn create_grant(&self, mut grant: Grant) -> Result<Grant> {
        if grant.id.is_empty() {
            grant.id = format!("grt-{}", &Uuid::new_v4().simple().to_string()[..16]);
        }
        let res = sqlx::query(
            "INSERT INTO grants (id, resource_type, stage, resource_name, grantee_type, grantee_id, role, granted_by, granted_at, derived_from)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
             ON CONFLICT (resource_type, stage, resource_name, grantee_type, grantee_id, role, derived_from) DO NOTHING",
        )
        .bind(&grant.id)
        .bind(grant.resource_type.as_str())
        .bind(grant.stage.as_str())
        .bind(&grant.resource_name)
        .bind(grant.grantee_type.as_str())
        .bind(&grant.grantee_id)
        .bind(grant.role.as_str())
        .bind(&grant.granted_by)
        .bind(grant.granted_at)
        .bind(&grant.derived_from)
        .execute(&self.pool)
        .await
        .map_err(|e| {
            if let sqlx::Error::Database(db) = &e
                && db.code().as_deref() == Some("23505")
            {
                return FoundryError::Conflict(format!("grant id {:?} already exists", grant.id));
            }
            pg_err(e)
        })?;
        if res.rows_affected() == 0 {
            let existing = sqlx::query(
                "SELECT id, resource_type, stage, resource_name, grantee_type, grantee_id, role, granted_by, granted_at, derived_from
                 FROM grants
                 WHERE resource_type = $1 AND stage = $2 AND resource_name = $3
                   AND grantee_type = $4 AND grantee_id = $5 AND role = $6 AND derived_from = $7",
            )
            .bind(grant.resource_type.as_str())
            .bind(grant.stage.as_str())
            .bind(&grant.resource_name)
            .bind(grant.grantee_type.as_str())
            .bind(&grant.grantee_id)
            .bind(grant.role.as_str())
            .bind(&grant.derived_from)
            .fetch_one(&self.pool)
            .await
            .map_err(pg_err)?;
            return pg_row_to_grant(&existing);
        }
        Ok(grant)
    }

    async fn create_grants_atomic(
        &self,
        mut parent: Grant,
        derived: Vec<Grant>,
    ) -> Result<(Grant, Vec<Grant>)> {
        let mut tx = self.pool.begin().await.map_err(pg_err)?;
        if parent.id.is_empty() {
            parent.id = format!("grt-{}", &Uuid::new_v4().simple().to_string()[..16]);
        }
        let parent_saved = pg_insert_grant_in_tx(&mut tx, parent).await?;
        let mut derived_saved = Vec::with_capacity(derived.len());
        for mut dg in derived {
            if dg.id.is_empty() {
                dg.id = format!("grt-{}", &Uuid::new_v4().simple().to_string()[..16]);
            }
            dg.derived_from = parent_saved.id.clone();
            derived_saved.push(pg_insert_grant_in_tx(&mut tx, dg).await?);
        }
        tx.commit().await.map_err(pg_err)?;
        Ok((parent_saved, derived_saved))
    }

    async fn delete_grants_for_resource(
        &self,
        rt: ResourceType,
        stage: Stage,
        resource_name: &str,
    ) -> Result<usize> {
        let res = sqlx::query(
            "DELETE FROM grants WHERE resource_type = $1 AND stage = $2 AND resource_name = $3",
        )
        .bind(rt.as_str())
        .bind(stage.as_str())
        .bind(resource_name)
        .execute(&self.pool)
        .await
        .map_err(pg_err)?;
        Ok(res.rows_affected() as usize)
    }

    async fn revoke_grant(&self, id: &str, actor: &str) -> Result<()> {
        let mut tx = self.pool.begin().await.map_err(pg_err)?;
        let res = sqlx::query("DELETE FROM grants WHERE id = $1")
            .bind(id)
            .execute(&mut *tx)
            .await
            .map_err(pg_err)?;
        if res.rows_affected() == 0 {
            return Err(FoundryError::NotFound(format!("grant {id:?} not found")));
        }
        sqlx::query("DELETE FROM grants WHERE derived_from = $1")
            .bind(id)
            .execute(&mut *tx)
            .await
            .map_err(pg_err)?;
        sqlx::query(
            "INSERT INTO grant_audit (id, action, grant_id, actor, occurred_at, detail_json)
             VALUES ($1, $2, $3, $4, $5, $6)",
        )
        .bind(format!(
            "aud-{}",
            &Uuid::new_v4().simple().to_string()[..12]
        ))
        .bind("revoke")
        .bind(id)
        .bind(actor)
        .bind(Utc::now())
        .bind("")
        .execute(&mut *tx)
        .await
        .map_err(pg_err)?;
        tx.commit().await.map_err(pg_err)?;
        Ok(())
    }

    async fn get_grant(&self, id: &str) -> Result<Grant> {
        let r = sqlx::query(
            "SELECT id, resource_type, stage, resource_name, grantee_type, grantee_id, role, granted_by, granted_at, derived_from FROM grants WHERE id = $1",
        )
        .bind(id)
        .fetch_one(&self.pool)
        .await
        .map_err(pg_err)?;
        pg_row_to_grant(&r)
    }

    async fn list_grants_for_resource(
        &self,
        rt: ResourceType,
        stage: Stage,
        name: &str,
    ) -> Result<Vec<Grant>> {
        let rows = sqlx::query(
            "SELECT id, resource_type, stage, resource_name, grantee_type, grantee_id, role, granted_by, granted_at, derived_from
             FROM grants WHERE resource_type = $1 AND stage = $2 AND resource_name = $3",
        )
        .bind(rt.as_str())
        .bind(stage.as_str())
        .bind(name)
        .fetch_all(&self.pool)
        .await
        .map_err(pg_err)?;
        rows.iter().map(pg_row_to_grant).collect()
    }

    async fn list_grants_for_subject(
        &self,
        subject: &str,
        groups: &[String],
    ) -> Result<Vec<Grant>> {
        let rows = sqlx::query(
            "SELECT id, resource_type, stage, resource_name, grantee_type, grantee_id, role, granted_by, granted_at, derived_from
             FROM grants
             WHERE (grantee_type = 'user' AND grantee_id = $1)
                OR (grantee_type = 'group' AND grantee_id = ANY($2))",
        )
        .bind(subject)
        .bind(groups)
        .fetch_all(&self.pool)
        .await
        .map_err(pg_err)?;
        rows.iter().map(pg_row_to_grant).collect()
    }

    async fn effective_roles(
        &self,
        subject: &str,
        groups: &[String],
        rt: ResourceType,
        stage: Stage,
        name: &str,
    ) -> Result<Vec<AclRole>> {
        let grants = self.list_grants_for_resource(rt, stage, name).await?;
        let gset: HashSet<&str> = groups.iter().map(|s| s.as_str()).collect();
        let mut roles = HashSet::new();
        for g in grants {
            let matched = match g.grantee_type {
                GranteeType::User => g.grantee_id == subject,
                GranteeType::Group => gset.contains(g.grantee_id.as_str()),
            };
            if matched {
                roles.insert(g.role);
            }
        }
        let mut out: Vec<AclRole> = roles.into_iter().collect();
        out.sort();
        Ok(out)
    }

    async fn list_derived_grants(&self, parent_id: &str) -> Result<Vec<Grant>> {
        let rows = sqlx::query(
            "SELECT id, resource_type, stage, resource_name, grantee_type, grantee_id, role, granted_by, granted_at, derived_from
             FROM grants WHERE derived_from = $1",
        )
        .bind(parent_id)
        .fetch_all(&self.pool)
        .await
        .map_err(pg_err)?;
        rows.iter().map(pg_row_to_grant).collect()
    }

    async fn append_grant_audit(&self, audit: GrantAudit) -> Result<()> {
        sqlx::query(
            "INSERT INTO grant_audit (id, action, grant_id, actor, occurred_at, detail_json) VALUES ($1, $2, $3, $4, $5, $6)",
        )
        .bind(&audit.id)
        .bind(&audit.action)
        .bind(&audit.grant_id)
        .bind(&audit.actor)
        .bind(audit.occurred_at)
        .bind(&audit.detail_json)
        .execute(&self.pool)
        .await
        .map_err(pg_err)?;
        Ok(())
    }

    async fn create_group(&self, mut group: Group) -> Result<Group> {
        if group.id.is_empty() {
            group.id = format!("grp-{}", &Uuid::new_v4().simple().to_string()[..12]);
        }
        if group.id == SESSIONS_GROUP_ID {
            return Err(FoundryError::BadRequest(format!(
                "group id {SESSIONS_GROUP_ID:?} is reserved"
            )));
        }
        sqlx::query("INSERT INTO groups (id, name, description, created_by, created_at) VALUES ($1, $2, $3, $4, $5)")
            .bind(&group.id)
            .bind(&group.name)
            .bind(&group.description)
            .bind(&group.created_by)
            .bind(group.created_at)
            .execute(&self.pool)
            .await
            .map_err(|e| {
                if let sqlx::Error::Database(db) = &e
                    && db.code().as_deref() == Some("23505")
                {
                    return FoundryError::Conflict(format!("group {:?} already exists", group.id));
                }
                pg_err(e)
            })?;
        Ok(group)
    }

    async fn get_group(&self, id: &str) -> Result<Group> {
        let r = sqlx::query(
            "SELECT id, name, description, created_by, created_at FROM groups WHERE id = $1",
        )
        .bind(id)
        .fetch_one(&self.pool)
        .await
        .map_err(pg_err)?;
        Ok(Group {
            id: r.get("id"),
            name: r.get("name"),
            description: r.get("description"),
            created_by: r.get("created_by"),
            created_at: r.get("created_at"),
        })
    }

    async fn delete_group(&self, id: &str) -> Result<()> {
        let mut tx = self.pool.begin().await.map_err(pg_err)?;
        let res = sqlx::query("DELETE FROM groups WHERE id = $1")
            .bind(id)
            .execute(&mut *tx)
            .await
            .map_err(pg_err)?;
        if res.rows_affected() == 0 {
            return Err(FoundryError::NotFound(format!("group {id:?} not found")));
        }
        sqlx::query("DELETE FROM group_members WHERE group_id = $1")
            .bind(id)
            .execute(&mut *tx)
            .await
            .map_err(pg_err)?;
        sqlx::query("DELETE FROM grants WHERE grantee_type = 'group' AND grantee_id = $1")
            .bind(id)
            .execute(&mut *tx)
            .await
            .map_err(pg_err)?;
        tx.commit().await.map_err(pg_err)?;
        Ok(())
    }

    async fn list_groups(&self) -> Result<Vec<Group>> {
        let rows = sqlx::query("SELECT id, name, description, created_by, created_at FROM groups")
            .fetch_all(&self.pool)
            .await
            .map_err(pg_err)?;
        Ok(rows
            .into_iter()
            .map(|r| Group {
                id: r.get("id"),
                name: r.get("name"),
                description: r.get("description"),
                created_by: r.get("created_by"),
                created_at: r.get("created_at"),
            })
            .collect())
    }

    async fn list_groups_for_subject(&self, subject: &str) -> Result<Vec<Group>> {
        let rows = sqlx::query(
            "SELECT g.id, g.name, g.description, g.created_by, g.created_at
             FROM groups g INNER JOIN group_members m ON g.id = m.group_id WHERE m.subject = $1",
        )
        .bind(subject)
        .fetch_all(&self.pool)
        .await
        .map_err(pg_err)?;
        Ok(rows
            .into_iter()
            .map(|r| Group {
                id: r.get("id"),
                name: r.get("name"),
                description: r.get("description"),
                created_by: r.get("created_by"),
                created_at: r.get("created_at"),
            })
            .collect())
    }

    async fn add_group_member(&self, member: GroupMember) -> Result<()> {
        let _ = self.get_group(&member.group_id).await?;
        sqlx::query(
            "INSERT INTO group_members (group_id, subject, added_by, added_at) VALUES ($1, $2, $3, $4) ON CONFLICT DO NOTHING",
        )
        .bind(&member.group_id)
        .bind(&member.subject)
        .bind(&member.added_by)
        .bind(member.added_at)
        .execute(&self.pool)
        .await
        .map_err(pg_err)?;
        Ok(())
    }

    async fn remove_group_member(&self, group_id: &str, subject: &str) -> Result<()> {
        sqlx::query("DELETE FROM group_members WHERE group_id = $1 AND subject = $2")
            .bind(group_id)
            .bind(subject)
            .execute(&self.pool)
            .await
            .map_err(pg_err)?;
        Ok(())
    }

    async fn list_group_members(&self, group_id: &str) -> Result<Vec<GroupMember>> {
        let _ = self.get_group(group_id).await?;
        let rows = sqlx::query(
            "SELECT group_id, subject, added_by, added_at FROM group_members WHERE group_id = $1",
        )
        .bind(group_id)
        .fetch_all(&self.pool)
        .await
        .map_err(pg_err)?;
        Ok(rows
            .into_iter()
            .map(|r| GroupMember {
                group_id: r.get("group_id"),
                subject: r.get("subject"),
                added_by: r.get("added_by"),
                added_at: r.get("added_at"),
            })
            .collect())
    }

    async fn save_workspace(&self, ws: StagingWorkspace) -> Result<()> {
        let pol = serde_json::to_value(&ws.policy).unwrap_or(serde_json::json!({}));
        sqlx::query(
            "INSERT INTO workspaces (id, display, owner, created_at, policy, deleted_at)
             VALUES ($1, $2, $3, $4, $5, $6)
             ON CONFLICT (id) DO UPDATE SET display = EXCLUDED.display, policy = EXCLUDED.policy, deleted_at = EXCLUDED.deleted_at",
        )
        .bind(&ws.id)
        .bind(&ws.display)
        .bind(&ws.owner)
        .bind(ws.created_at)
        .bind(&pol)
        .bind(ws.deleted_at)
        .execute(&self.pool)
        .await
        .map_err(pg_err)?;
        Ok(())
    }

    async fn load_workspace(&self, id: &str) -> Result<StagingWorkspace> {
        let r = sqlx::query("SELECT id, display, owner, created_at, policy, deleted_at FROM workspaces WHERE id = $1 AND deleted_at IS NULL")
            .bind(id)
            .fetch_one(&self.pool)
            .await
            .map_err(pg_err)?;
        let pol: serde_json::Value = r.get("policy");
        Ok(StagingWorkspace {
            id: r.get("id"),
            display: r.get("display"),
            owner: r.get("owner"),
            created_at: r.get("created_at"),
            policy: serde_json::from_value(pol).unwrap_or_default(),
            deleted_at: r.get("deleted_at"),
        })
    }

    async fn list_workspaces(&self) -> Result<Vec<StagingWorkspace>> {
        let rows = sqlx::query("SELECT id, display, owner, created_at, policy, deleted_at FROM workspaces WHERE deleted_at IS NULL")
            .fetch_all(&self.pool)
            .await
            .map_err(pg_err)?;
        Ok(rows
            .into_iter()
            .map(|r| {
                let pol: serde_json::Value = r.get("policy");
                StagingWorkspace {
                    id: r.get("id"),
                    display: r.get("display"),
                    owner: r.get("owner"),
                    created_at: r.get("created_at"),
                    policy: serde_json::from_value(pol).unwrap_or_default(),
                    deleted_at: r.get("deleted_at"),
                }
            })
            .collect())
    }

    async fn delete_workspace(&self, id: &str) -> Result<()> {
        let res = sqlx::query(
            "UPDATE workspaces SET deleted_at = NOW() WHERE id = $1 AND deleted_at IS NULL",
        )
        .bind(id)
        .execute(&self.pool)
        .await
        .map_err(pg_err)?;
        if res.rows_affected() == 0 {
            return Err(FoundryError::NotFound(format!(
                "workspace {id:?} not found"
            )));
        }
        Ok(())
    }

    async fn save_stage_policy(&self, policy: StagePolicy) -> Result<()> {
        let body = serde_json::to_value(&policy).unwrap_or(serde_json::json!({}));
        sqlx::query("INSERT INTO stage_policies (stage, body) VALUES ($1, $2) ON CONFLICT (stage) DO UPDATE SET body = EXCLUDED.body")
            .bind(&policy.stage)
            .bind(&body)
            .execute(&self.pool)
            .await
            .map_err(pg_err)?;
        Ok(())
    }

    async fn load_stage_policy(&self, stage: &str) -> Result<StagePolicy> {
        let r = sqlx::query("SELECT body FROM stage_policies WHERE stage = $1")
            .bind(stage)
            .fetch_one(&self.pool)
            .await
            .map_err(pg_err)?;
        let body: serde_json::Value = r.get("body");
        serde_json::from_value(body).map_err(|e| FoundryError::Storage(e.to_string()))
    }

    async fn save_workspace_ingot(&self, rec: WorkspaceIngotRecord) -> Result<()> {
        sqlx::query(
            "INSERT INTO workspace_ingots (workspace, name, version, status, blob_hash, body, updated_at)
             VALUES ($1, $2, $3, $4, $5, $6, $7)
             ON CONFLICT (workspace, name) DO UPDATE SET version = EXCLUDED.version, blob_hash = EXCLUDED.blob_hash, body = EXCLUDED.body, updated_at = EXCLUDED.updated_at",
        )
        .bind(&rec.workspace)
        .bind(&rec.name)
        .bind(rec.version)
        .bind(&rec.status)
        .bind(&rec.blob_hash)
        .bind(&rec.body)
        .bind(rec.updated_at)
        .execute(&self.pool)
        .await
        .map_err(pg_err)?;
        Ok(())
    }

    async fn load_workspace_ingot(
        &self,
        workspace: &str,
        name: &str,
    ) -> Result<WorkspaceIngotRecord> {
        let r = sqlx::query("SELECT workspace, name, version, status, blob_hash, body, updated_at FROM workspace_ingots WHERE workspace = $1 AND name = $2")
            .bind(workspace)
            .bind(name)
            .fetch_one(&self.pool)
            .await
            .map_err(pg_err)?;
        Ok(WorkspaceIngotRecord {
            workspace: r.get("workspace"),
            name: r.get("name"),
            version: r.get("version"),
            status: r.get("status"),
            blob_hash: r.get("blob_hash"),
            body: r.get("body"),
            updated_at: r.get("updated_at"),
        })
    }

    async fn list_workspace_ingots(&self, workspace: &str) -> Result<Vec<WorkspaceIngotRecord>> {
        let rows = sqlx::query("SELECT workspace, name, version, status, blob_hash, body, updated_at FROM workspace_ingots WHERE workspace = $1")
            .bind(workspace)
            .fetch_all(&self.pool)
            .await
            .map_err(pg_err)?;
        Ok(rows
            .into_iter()
            .map(|r| WorkspaceIngotRecord {
                workspace: r.get("workspace"),
                name: r.get("name"),
                version: r.get("version"),
                status: r.get("status"),
                blob_hash: r.get("blob_hash"),
                body: r.get("body"),
                updated_at: r.get("updated_at"),
            })
            .collect())
    }

    async fn delete_workspace_ingot(&self, workspace: &str, name: &str) -> Result<()> {
        sqlx::query("DELETE FROM workspace_ingots WHERE workspace = $1 AND name = $2")
            .bind(workspace)
            .bind(name)
            .execute(&self.pool)
            .await
            .map_err(pg_err)?;
        Ok(())
    }

    async fn save_workspace_workflow(&self, rec: WorkspaceWorkflowRecord) -> Result<()> {
        sqlx::query(
            "INSERT INTO workspace_workflows (workspace, name, version, hash, body, created_at)
             VALUES ($1, $2, $3, $4, $5, $6)
             ON CONFLICT (workspace, name) DO UPDATE SET version = EXCLUDED.version, hash = EXCLUDED.hash, body = EXCLUDED.body",
        )
        .bind(&rec.workspace)
        .bind(&rec.name)
        .bind(rec.version)
        .bind(&rec.hash)
        .bind(&rec.body)
        .bind(rec.created_at)
        .execute(&self.pool)
        .await
        .map_err(pg_err)?;
        Ok(())
    }

    async fn load_workspace_workflow(
        &self,
        workspace: &str,
        name: &str,
    ) -> Result<WorkspaceWorkflowRecord> {
        let r = sqlx::query("SELECT workspace, name, version, hash, body, created_at FROM workspace_workflows WHERE workspace = $1 AND name = $2")
            .bind(workspace)
            .bind(name)
            .fetch_one(&self.pool)
            .await
            .map_err(pg_err)?;
        Ok(WorkspaceWorkflowRecord {
            workspace: r.get("workspace"),
            name: r.get("name"),
            version: r.get("version"),
            hash: r.get("hash"),
            body: r.get("body"),
            created_at: r.get("created_at"),
        })
    }

    async fn list_workspace_workflows(
        &self,
        workspace: &str,
    ) -> Result<Vec<WorkspaceWorkflowRecord>> {
        let rows = sqlx::query("SELECT workspace, name, version, hash, body, created_at FROM workspace_workflows WHERE workspace = $1")
            .bind(workspace)
            .fetch_all(&self.pool)
            .await
            .map_err(pg_err)?;
        Ok(rows
            .into_iter()
            .map(|r| WorkspaceWorkflowRecord {
                workspace: r.get("workspace"),
                name: r.get("name"),
                version: r.get("version"),
                hash: r.get("hash"),
                body: r.get("body"),
                created_at: r.get("created_at"),
            })
            .collect())
    }

    async fn delete_workspace_workflow(&self, workspace: &str, name: &str) -> Result<()> {
        sqlx::query("DELETE FROM workspace_workflows WHERE workspace = $1 AND name = $2")
            .bind(workspace)
            .bind(name)
            .execute(&self.pool)
            .await
            .map_err(pg_err)?;
        Ok(())
    }

    async fn save_workspace_schedule(&self, rec: WorkspaceScheduleRecord) -> Result<()> {
        sqlx::query(
            "INSERT INTO workspace_schedules (workspace, name, version, body, updated_at)
             VALUES ($1, $2, $3, $4, $5)
             ON CONFLICT (workspace, name) DO UPDATE SET version = EXCLUDED.version, body = EXCLUDED.body, updated_at = EXCLUDED.updated_at",
        )
        .bind(&rec.workspace)
        .bind(&rec.name)
        .bind(rec.version)
        .bind(&rec.body)
        .bind(rec.updated_at)
        .execute(&self.pool)
        .await
        .map_err(pg_err)?;
        Ok(())
    }

    async fn load_workspace_schedule(
        &self,
        workspace: &str,
        name: &str,
    ) -> Result<WorkspaceScheduleRecord> {
        let r = sqlx::query("SELECT workspace, name, version, body, updated_at FROM workspace_schedules WHERE workspace = $1 AND name = $2")
            .bind(workspace)
            .bind(name)
            .fetch_one(&self.pool)
            .await
            .map_err(pg_err)?;
        Ok(WorkspaceScheduleRecord {
            workspace: r.get("workspace"),
            name: r.get("name"),
            version: r.get("version"),
            body: r.get("body"),
            updated_at: r.get("updated_at"),
        })
    }

    async fn list_workspace_schedules(
        &self,
        workspace: &str,
    ) -> Result<Vec<WorkspaceScheduleRecord>> {
        let rows = sqlx::query("SELECT workspace, name, version, body, updated_at FROM workspace_schedules WHERE workspace = $1")
            .bind(workspace)
            .fetch_all(&self.pool)
            .await
            .map_err(pg_err)?;
        Ok(rows
            .into_iter()
            .map(|r| WorkspaceScheduleRecord {
                workspace: r.get("workspace"),
                name: r.get("name"),
                version: r.get("version"),
                body: r.get("body"),
                updated_at: r.get("updated_at"),
            })
            .collect())
    }

    async fn delete_workspace_schedule(&self, workspace: &str, name: &str) -> Result<()> {
        sqlx::query("DELETE FROM workspace_schedules WHERE workspace = $1 AND name = $2")
            .bind(workspace)
            .bind(name)
            .execute(&self.pool)
            .await
            .map_err(pg_err)?;
        Ok(())
    }

    async fn publish_workflow(
        &self,
        req: PublishRequest,
        manifest: PublishManifest,
    ) -> Result<PublishRecord> {
        for attempt in 0..3 {
            let res: std::result::Result<Result<PublishRecord>, sqlx::Error> = async {
                let mut tx = self.pool.begin().await?;
                sqlx::query("SELECT pg_advisory_xact_lock(hashtext($1))")
                    .bind(format!("wf:{}", req.workflow_name))
                    .execute(&mut *tx)
                    .await?;
                // Acquire sorted per-ingot advisory locks so concurrent publishes
                // across different workflows sharing an ingot serialize cleanly.
                let mut lock_ingots: Vec<&str> = manifest
                    .ingots
                    .iter()
                    .map(|i| i.name.as_str())
                    .chain(req.expected_ingot_existence.keys().map(String::as_str))
                    .collect();
                lock_ingots.sort_unstable();
                lock_ingots.dedup();
                for iname in lock_ingots {
                    sqlx::query("SELECT pg_advisory_xact_lock(hashtext($1))")
                        .bind(format!("ingot:{iname}"))
                        .execute(&mut *tx)
                        .await?;
                }
                let active_ver: i32 = sqlx::query_scalar(
                    "SELECT version FROM workflow_heads WHERE name = $1",
                )
                .bind(&req.workflow_name)
                .fetch_optional(&mut *tx)
                .await?
                .unwrap_or(0);
                if req.expect_target_version >= 0 && active_ver != req.expect_target_version {
                    return Ok(Err(FoundryError::Conflict(
                        "version conflict: prod is ahead of expected target".into(),
                    )));
                }
                for (ing_name, expected_exists) in &req.expected_ingot_existence {
                    let status: Option<String> =
                        sqlx::query_scalar("SELECT status FROM ingots WHERE name = $1")
                            .bind(ing_name)
                            .fetch_optional(&mut *tx)
                            .await?;
                    let actual_exists = status.as_deref().map(|s| s != "deleted").unwrap_or(false);
                    if actual_exists != *expected_exists {
                        return Ok(Err(FoundryError::Conflict(format!(
                            "ingot {ing_name:?} existence changed concurrently (expected active={expected_exists}, actual={actual_exists})"
                        ))));
                    }
                }
                let hist_max: Option<i32> =
                    sqlx::query_scalar("SELECT MAX(version) FROM workflow_defs WHERE name = $1")
                        .bind(&req.workflow_name)
                        .fetch_one(&mut *tx)
                        .await?;
                let target_version = active_ver.max(hist_max.unwrap_or(0)) + 1;
                let now = Utc::now();
                let prepared_schedules = match manifest.prepare_unique_schedules(&req.actor, now) {
                    Ok(v) => v,
                    Err(e) => return Ok(Err(e)),
                };
                // Acquire sorted per-schedule ID locks before schedule name locks
                // (canonical order: wf -> ingot -> sched_id -> sched_name).
                let mut lock_sched_ids: Vec<&str> = prepared_schedules
                    .iter()
                    .map(|s| s.id.as_str())
                    .chain(req.expected_schedule_existence.keys().map(String::as_str))
                    .collect();
                lock_sched_ids.sort_unstable();
                lock_sched_ids.dedup();
                for sid in lock_sched_ids {
                    sqlx::query("SELECT pg_advisory_xact_lock(hashtext($1))")
                        .bind(format!("sched_id:{sid}"))
                        .execute(&mut *tx)
                        .await?;
                }
                // Enforce the same schedule-name uniqueness rule as standalone
                // `create_schedule_atomic` under sorted advisory locks.
                let mut sched_names: Vec<&str> =
                    prepared_schedules.iter().map(|s| s.name.as_str()).collect();
                sched_names.sort_unstable();
                let before_dedup = sched_names.len();
                sched_names.dedup();
                if sched_names.len() != before_dedup {
                    return Ok(Err(FoundryError::Conflict(
                        "duplicate schedule name in publish manifest".into(),
                    )));
                }
                for sname in &sched_names {
                    sqlx::query("SELECT pg_advisory_xact_lock(hashtext($1))")
                        .bind(format!("sched_name:{sname}"))
                        .execute(&mut *tx)
                        .await?;
                }
                for (sched_id, expected_exists) in &req.expected_schedule_existence {
                    let exists: Option<i32> =
                        sqlx::query_scalar("SELECT 1 FROM schedules WHERE id = $1")
                            .bind(sched_id)
                            .fetch_optional(&mut *tx)
                            .await?;
                    let actual_exists = exists.is_some();
                    if actual_exists != *expected_exists {
                        return Ok(Err(FoundryError::Conflict(format!(
                            "schedule {sched_id:?} existence changed concurrently (expected exists={expected_exists}, actual={actual_exists})"
                        ))));
                    }
                }
                let manifest_ids: std::collections::HashSet<&str> =
                    prepared_schedules.iter().map(|s| s.id.as_str()).collect();
                for sched in &prepared_schedules {
                    let holders: Vec<String> =
                        sqlx::query_scalar("SELECT id FROM schedules WHERE name = $1")
                            .bind(&sched.name)
                            .fetch_all(&mut *tx)
                            .await?;
                    if holders
                        .iter()
                        .any(|holder_id| !manifest_ids.contains(holder_id.as_str()))
                    {
                        return Ok(Err(FoundryError::Conflict(format!(
                            "schedule {:?} already exists",
                            sched.name
                        ))));
                    }
                }
                for ing in &manifest.ingots {
                    sqlx::query(
                        "INSERT INTO ingots (name, version, status, blob_hash, body, updated_at)
                         VALUES ($1, 1, 'active', $2, $3, $4)
                         ON CONFLICT (name) DO UPDATE SET
                           version = CASE WHEN ingots.status = 'deleted' THEN 1 ELSE ingots.version + 1 END,
                           status = 'active',
                           blob_hash = EXCLUDED.blob_hash,
                           body = EXCLUDED.body,
                           updated_at = EXCLUDED.updated_at",
                    )
                    .bind(&ing.name)
                    .bind(&ing.blob_hash)
                    .bind(&ing.body)
                    .bind(now)
                    .execute(&mut *tx)
                    .await?;
                }
                for sched in &prepared_schedules {
                    match req.expected_schedule_existence.get(&sched.id) {
                        Some(false) => {
                            let res = sqlx::query(
                                "INSERT INTO schedules (id, name, ingot, cron, input, owner, enabled, timezone, retry_policy, next_run_at, created_at, updated_at, workspace)
                                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
                                 ON CONFLICT (id) DO NOTHING",
                            )
                            .bind(&sched.id)
                            .bind(&sched.name)
                            .bind(&sched.ingot)
                            .bind(&sched.cron)
                            .bind(&sched.input)
                            .bind(&sched.owner)
                            .bind(sched.enabled)
                            .bind(&sched.timezone)
                            .bind(&sched.retry_policy)
                            .bind(sched.next_run_at)
                            .bind(sched.created_at)
                            .bind(now)
                            .bind(&sched.workspace)
                            .execute(&mut *tx)
                            .await?;
                            if res.rows_affected() == 0 {
                                return Ok(Err(FoundryError::Conflict(format!(
                                    "schedule {:?} was created concurrently",
                                    sched.id
                                ))));
                            }
                        }
                        Some(true) => {
                            let res = sqlx::query(
                                "UPDATE schedules
                                 SET name = $2, ingot = $3, cron = $4, input = $5, owner = $6,
                                     enabled = $7, timezone = $8, retry_policy = $9,
                                     next_run_at = $10, updated_at = $11
                                 WHERE id = $1 AND workspace = $12",
                            )
                            .bind(&sched.id)
                            .bind(&sched.name)
                            .bind(&sched.ingot)
                            .bind(&sched.cron)
                            .bind(&sched.input)
                            .bind(&sched.owner)
                            .bind(sched.enabled)
                            .bind(&sched.timezone)
                            .bind(&sched.retry_policy)
                            .bind(sched.next_run_at)
                            .bind(now)
                            .bind(&sched.workspace)
                            .execute(&mut *tx)
                            .await?;
                            if res.rows_affected() == 0 {
                                return Ok(Err(FoundryError::Conflict(format!(
                                    "schedule {:?} changed concurrently or belongs to a different workspace",
                                    sched.id
                                ))));
                            }
                        }
                        None => {
                            let res = sqlx::query(
                                "INSERT INTO schedules (id, name, ingot, cron, input, owner, enabled, timezone, retry_policy, next_run_at, created_at, updated_at, workspace)
                                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
                                 ON CONFLICT (id) DO UPDATE SET
                                   name = EXCLUDED.name, ingot = EXCLUDED.ingot, cron = EXCLUDED.cron,
                                   input = EXCLUDED.input, owner = EXCLUDED.owner, enabled = EXCLUDED.enabled,
                                   timezone = EXCLUDED.timezone, retry_policy = EXCLUDED.retry_policy,
                                   next_run_at = EXCLUDED.next_run_at, updated_at = EXCLUDED.updated_at,
                                   workspace = EXCLUDED.workspace
                                 WHERE schedules.workspace = EXCLUDED.workspace",
                            )
                            .bind(&sched.id)
                            .bind(&sched.name)
                            .bind(&sched.ingot)
                            .bind(&sched.cron)
                            .bind(&sched.input)
                            .bind(&sched.owner)
                            .bind(sched.enabled)
                            .bind(&sched.timezone)
                            .bind(&sched.retry_policy)
                            .bind(sched.next_run_at)
                            .bind(sched.created_at)
                            .bind(now)
                            .bind(&sched.workspace)
                            .execute(&mut *tx)
                            .await?;
                            if res.rows_affected() == 0 {
                                return Ok(Err(FoundryError::Conflict(format!(
                                    "schedule {:?} already exists and belongs to a different workspace",
                                    sched.id
                                ))));
                            }
                        }
                    }
                }
                let wf_raw = serde_json::to_vec(&manifest.workflow.body).unwrap_or_default();
                let wf_hash = def_record_hash(&req.workflow_name, target_version, &wf_raw);
                sqlx::query("DELETE FROM deleted_workflow_defs WHERE name = $1")
                    .bind(&req.workflow_name)
                    .execute(&mut *tx)
                    .await?;
                sqlx::query(
                    "INSERT INTO workflow_defs (hash, name, version, body, created_at)
                     VALUES ($1, $2, $3, $4, $5)
                     ON CONFLICT (hash) DO UPDATE SET version = EXCLUDED.version, body = EXCLUDED.body",
                )
                .bind(&wf_hash)
                .bind(&req.workflow_name)
                .bind(target_version)
                .bind(&manifest.workflow.body)
                .bind(now)
                .execute(&mut *tx)
                .await?;
                sqlx::query(
                    "INSERT INTO workflow_heads (name, def_hash, version) VALUES ($1, $2, $3)
                     ON CONFLICT (name) DO UPDATE SET def_hash = EXCLUDED.def_hash, version = EXCLUDED.version",
                )
                .bind(&req.workflow_name)
                .bind(&wf_hash)
                .bind(target_version)
                .execute(&mut *tx)
                .await?;
                let rec = PublishRecord {
                    id: format!("pub-{}", &Uuid::new_v4().simple().to_string()[..16]),
                    workspace: req.workspace.clone(),
                    workflow_name: req.workflow_name.clone(),
                    target_stage: "prod".into(),
                    actor: req.actor.clone(),
                    bundle_hash: manifest.bundle_hash.clone(),
                    manifest: serde_json::to_value(&manifest).unwrap_or(serde_json::Value::Null),
                    created_at: now,
                    target_version,
                    kind: "publish".into(),
                };
                sqlx::query(
                    "INSERT INTO publishes (id, workspace, workflow_name, target_stage, actor, bundle_hash, manifest, created_at, target_version, kind)
                     VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)",
                )
                .bind(&rec.id)
                .bind(&rec.workspace)
                .bind(&rec.workflow_name)
                .bind(&rec.target_stage)
                .bind(&rec.actor)
                .bind(&rec.bundle_hash)
                .bind(&rec.manifest)
                .bind(rec.created_at)
                .bind(rec.target_version)
                .bind(&rec.kind)
                .execute(&mut *tx)
                .await?;
                for g in &req.creator_grants {
                    if let Err(e) = pg_insert_grant_in_tx(&mut tx, g.clone()).await {
                        return Ok(Err(e));
                    }
                }
                tx.commit().await?;
                Ok(Ok(rec))
            }
            .await;

            match res {
                Ok(inner) => return inner,
                Err(e) if is_retryable_pg(&e) && attempt < 2 => {
                    record_tx_retry("publish_workflow");
                    continue;
                }
                Err(e) => return Err(pg_err(e)),
            }
        }
        Err(FoundryError::Storage("publish retries exhausted".into()))
    }

    async fn rollback_workflow(&self, req: RollbackRequest) -> Result<PublishRecord> {
        for attempt in 0..3 {
            let res: std::result::Result<Result<PublishRecord>, sqlx::Error> = async {
                let mut tx = self.pool.begin().await?;
                sqlx::query("SELECT pg_advisory_xact_lock(hashtext($1))")
                    .bind(format!("wf:{}", req.workflow_name))
                    .execute(&mut *tx)
                    .await?;
                if let Some(exp) = req.expect_current_version {
                    let active_ver: i32 = sqlx::query_scalar(
                        "SELECT version FROM workflow_heads WHERE name = $1",
                    )
                    .bind(&req.workflow_name)
                    .fetch_optional(&mut *tx)
                    .await?
                    .unwrap_or(0);
                    if active_ver != exp {
                        return Ok(Err(FoundryError::Conflict(format!(
                            "rollback version conflict for {:?}: expected current version {exp}, found {active_ver}",
                            req.workflow_name
                        ))));
                    }
                }
                let r = sqlx::query(
                    "SELECT id, workspace, workflow_name, target_stage, actor, bundle_hash, manifest, created_at, target_version, kind
                     FROM publishes WHERE workflow_name = $1 AND target_version = $2 LIMIT 1",
                )
                .bind(&req.workflow_name)
                .bind(req.to_version)
                .fetch_one(&mut *tx)
                .await?;
                let target = pg_row_to_publish(&r);
                let mf: PublishManifest = match serde_json::from_value(target.manifest.clone()) {
                    Ok(m) => m,
                    Err(e) => {
                        return Ok(Err(FoundryError::Storage(format!(
                            "corrupt publish manifest for {:?} v{}: {e}",
                            req.workflow_name, req.to_version
                        ))));
                    }
                };
                let cur: Option<i32> =
                    sqlx::query_scalar("SELECT MAX(version) FROM workflow_defs WHERE name = $1")
                        .bind(&req.workflow_name)
                        .fetch_one(&mut *tx)
                        .await?;
                let next_ver = cur.unwrap_or(0) + 1;
                let now = Utc::now();
                let prepared_schedules = match mf.prepare_unique_schedules(&req.actor, now) {
                    Ok(v) => v,
                    Err(e) => return Ok(Err(e)),
                };
                // Acquire sorted per-ingot, per-schedule ID, and per-schedule name
                // locks in the exact same canonical order as `publish_workflow`.
                let mut lock_ingots: Vec<&str> =
                    mf.ingots.iter().map(|i| i.name.as_str()).collect();
                lock_ingots.sort_unstable();
                lock_ingots.dedup();
                for iname in lock_ingots {
                    sqlx::query("SELECT pg_advisory_xact_lock(hashtext($1))")
                        .bind(format!("ingot:{iname}"))
                        .execute(&mut *tx)
                        .await?;
                }
                let mut lock_sched_ids: Vec<&str> = prepared_schedules
                    .iter()
                    .map(|s| s.id.as_str())
                    .chain(req.expected_schedule_existence.keys().map(String::as_str))
                    .collect();
                lock_sched_ids.sort_unstable();
                lock_sched_ids.dedup();
                for sid in lock_sched_ids {
                    sqlx::query("SELECT pg_advisory_xact_lock(hashtext($1))")
                        .bind(format!("sched_id:{sid}"))
                        .execute(&mut *tx)
                        .await?;
                }
                let mut sched_names: Vec<&str> =
                    prepared_schedules.iter().map(|s| s.name.as_str()).collect();
                sched_names.sort_unstable();
                let before_dedup = sched_names.len();
                sched_names.dedup();
                if sched_names.len() != before_dedup {
                    return Ok(Err(FoundryError::Conflict(
                        "duplicate schedule name in rollback manifest".into(),
                    )));
                }
                for sname in &sched_names {
                    sqlx::query("SELECT pg_advisory_xact_lock(hashtext($1))")
                        .bind(format!("sched_name:{sname}"))
                        .execute(&mut *tx)
                        .await?;
                }
                for (sched_id, expected_exists) in &req.expected_schedule_existence {
                    let exists: Option<i32> =
                        sqlx::query_scalar("SELECT 1 FROM schedules WHERE id = $1")
                            .bind(sched_id)
                            .fetch_optional(&mut *tx)
                            .await?;
                    let actual_exists = exists.is_some();
                    if actual_exists != *expected_exists {
                        return Ok(Err(FoundryError::Conflict(format!(
                            "schedule {sched_id:?} existence changed concurrently (expected exists={expected_exists}, actual={actual_exists})"
                        ))));
                    }
                }
                let manifest_ids: std::collections::HashSet<&str> =
                    prepared_schedules.iter().map(|s| s.id.as_str()).collect();
                for sched in &prepared_schedules {
                    let holders: Vec<String> =
                        sqlx::query_scalar("SELECT id FROM schedules WHERE name = $1")
                            .bind(&sched.name)
                            .fetch_all(&mut *tx)
                            .await?;
                    if holders
                        .iter()
                        .any(|holder_id| !manifest_ids.contains(holder_id.as_str()))
                    {
                        return Ok(Err(FoundryError::Conflict(format!(
                            "schedule {:?} already exists",
                            sched.name
                        ))));
                    }
                }

                for ing in &mf.ingots {
                    sqlx::query(
                        "INSERT INTO ingots (name, version, status, blob_hash, body, updated_at)
                         VALUES ($1, 1, 'active', $2, $3, $4)
                         ON CONFLICT (name) DO UPDATE SET
                           version = CASE WHEN ingots.status = 'deleted' THEN 1 ELSE ingots.version + 1 END,
                           status = 'active',
                           blob_hash = EXCLUDED.blob_hash,
                           body = EXCLUDED.body,
                           updated_at = EXCLUDED.updated_at",
                    )
                    .bind(&ing.name)
                    .bind(&ing.blob_hash)
                    .bind(&ing.body)
                    .bind(now)
                    .execute(&mut *tx)
                    .await?;
                }
                for sched in &prepared_schedules {
                    match req.expected_schedule_existence.get(&sched.id) {
                        Some(false) => {
                            let res = sqlx::query(
                                "INSERT INTO schedules (id, name, ingot, cron, input, owner, enabled, timezone, retry_policy, next_run_at, created_at, updated_at, workspace)
                                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
                                 ON CONFLICT (id) DO NOTHING",
                            )
                            .bind(&sched.id)
                            .bind(&sched.name)
                            .bind(&sched.ingot)
                            .bind(&sched.cron)
                            .bind(&sched.input)
                            .bind(&sched.owner)
                            .bind(sched.enabled)
                            .bind(&sched.timezone)
                            .bind(&sched.retry_policy)
                            .bind(sched.next_run_at)
                            .bind(sched.created_at)
                            .bind(now)
                            .bind(&sched.workspace)
                            .execute(&mut *tx)
                            .await?;
                            if res.rows_affected() == 0 {
                                return Ok(Err(FoundryError::Conflict(format!(
                                    "schedule {:?} was created concurrently",
                                    sched.id
                                ))));
                            }
                        }
                        Some(true) => {
                            let res = sqlx::query(
                                "UPDATE schedules
                                 SET name = $2, ingot = $3, cron = $4, input = $5, owner = $6,
                                     enabled = $7, timezone = $8, retry_policy = $9,
                                     next_run_at = $10, updated_at = $11
                                 WHERE id = $1 AND workspace = $12",
                            )
                            .bind(&sched.id)
                            .bind(&sched.name)
                            .bind(&sched.ingot)
                            .bind(&sched.cron)
                            .bind(&sched.input)
                            .bind(&sched.owner)
                            .bind(sched.enabled)
                            .bind(&sched.timezone)
                            .bind(&sched.retry_policy)
                            .bind(sched.next_run_at)
                            .bind(now)
                            .bind(&sched.workspace)
                            .execute(&mut *tx)
                            .await?;
                            if res.rows_affected() == 0 {
                                return Ok(Err(FoundryError::Conflict(format!(
                                    "schedule {:?} changed concurrently or belongs to a different workspace",
                                    sched.id
                                ))));
                            }
                        }
                        None => {
                            let res = sqlx::query(
                                "INSERT INTO schedules (id, name, ingot, cron, input, owner, enabled, timezone, retry_policy, next_run_at, created_at, updated_at, workspace)
                                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
                                 ON CONFLICT (id) DO UPDATE SET
                                   name = EXCLUDED.name, ingot = EXCLUDED.ingot, cron = EXCLUDED.cron,
                                   input = EXCLUDED.input, owner = EXCLUDED.owner, enabled = EXCLUDED.enabled,
                                   timezone = EXCLUDED.timezone, retry_policy = EXCLUDED.retry_policy,
                                   next_run_at = EXCLUDED.next_run_at, updated_at = EXCLUDED.updated_at,
                                   workspace = EXCLUDED.workspace
                                 WHERE schedules.workspace = EXCLUDED.workspace",
                            )
                            .bind(&sched.id)
                            .bind(&sched.name)
                            .bind(&sched.ingot)
                            .bind(&sched.cron)
                            .bind(&sched.input)
                            .bind(&sched.owner)
                            .bind(sched.enabled)
                            .bind(&sched.timezone)
                            .bind(&sched.retry_policy)
                            .bind(sched.next_run_at)
                            .bind(sched.created_at)
                            .bind(now)
                            .bind(&sched.workspace)
                            .execute(&mut *tx)
                            .await?;
                            if res.rows_affected() == 0 {
                                return Ok(Err(FoundryError::Conflict(format!(
                                    "schedule {:?} already exists and belongs to a different workspace",
                                    sched.id
                                ))));
                            }
                        }
                    }
                }

                let wf_raw = serde_json::to_vec(&mf.workflow.body).unwrap_or_default();
                let wf_hash = def_record_hash(&req.workflow_name, next_ver, &wf_raw);
                sqlx::query("DELETE FROM deleted_workflow_defs WHERE name = $1")
                    .bind(&req.workflow_name)
                    .execute(&mut *tx)
                    .await?;
                sqlx::query(
                    "INSERT INTO workflow_defs (hash, name, version, body, created_at)
                     VALUES ($1, $2, $3, $4, $5)
                     ON CONFLICT (hash) DO UPDATE SET version = EXCLUDED.version, body = EXCLUDED.body",
                )
                .bind(&wf_hash)
                .bind(&req.workflow_name)
                .bind(next_ver)
                .bind(&mf.workflow.body)
                .bind(now)
                .execute(&mut *tx)
                .await?;
                sqlx::query(
                    "INSERT INTO workflow_heads (name, def_hash, version) VALUES ($1, $2, $3)
                     ON CONFLICT (name) DO UPDATE SET def_hash = EXCLUDED.def_hash, version = EXCLUDED.version",
                )
                .bind(&req.workflow_name)
                .bind(&wf_hash)
                .bind(next_ver)
                .execute(&mut *tx)
                .await?;

                let rec = PublishRecord {
                    id: format!("pub-{}", &Uuid::new_v4().simple().to_string()[..16]),
                    workspace: target.workspace,
                    workflow_name: req.workflow_name.clone(),
                    target_stage: "prod".into(),
                    actor: req.actor.clone(),
                    bundle_hash: target.bundle_hash,
                    manifest: target.manifest,
                    created_at: now,
                    target_version: next_ver,
                    kind: "rollback".into(),
                };
                sqlx::query(
                    "INSERT INTO publishes (id, workspace, workflow_name, target_stage, actor, bundle_hash, manifest, created_at, target_version, kind)
                     VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)",
                )
                .bind(&rec.id)
                .bind(&rec.workspace)
                .bind(&rec.workflow_name)
                .bind(&rec.target_stage)
                .bind(&rec.actor)
                .bind(&rec.bundle_hash)
                .bind(&rec.manifest)
                .bind(rec.created_at)
                .bind(rec.target_version)
                .bind(&rec.kind)
                .execute(&mut *tx)
                .await?;
                for g in &req.creator_grants {
                    if let Err(e) = pg_insert_grant_in_tx(&mut tx, g.clone()).await {
                        return Ok(Err(e));
                    }
                }
                tx.commit().await?;
                Ok(Ok(rec))
            }
            .await;

            match res {
                Ok(inner) => return inner,
                Err(e) if is_retryable_pg(&e) && attempt < 2 => {
                    record_tx_retry("rollback_workflow");
                    continue;
                }
                Err(e) => return Err(pg_err(e)),
            }
        }
        Err(FoundryError::Storage("rollback retries exhausted".into()))
    }

    async fn list_publishes(&self, workflow: &str) -> Result<Vec<PublishRecord>> {
        let rows = if workflow.is_empty() {
            sqlx::query("SELECT id, workspace, workflow_name, target_stage, actor, bundle_hash, manifest, created_at, target_version, kind FROM publishes ORDER BY created_at ASC")
                .fetch_all(&self.pool)
                .await
                .map_err(pg_err)?
        } else {
            sqlx::query("SELECT id, workspace, workflow_name, target_stage, actor, bundle_hash, manifest, created_at, target_version, kind FROM publishes WHERE workflow_name = $1 ORDER BY created_at ASC")
                .bind(workflow)
                .fetch_all(&self.pool)
                .await
                .map_err(pg_err)?
        };
        Ok(rows.iter().map(pg_row_to_publish).collect())
    }

    async fn claim_pending_run(&self, run_id: &str, pod_id: &str, ttl: Duration) -> Result<bool> {
        let until =
            Utc::now() + chrono::Duration::from_std(ttl).unwrap_or(chrono::Duration::seconds(30));
        let res = sqlx::query(
            "UPDATE runs SET status = 'running', owner_pod = $1, lease_until = $2
             WHERE id = $3 AND status = 'pending'",
        )
        .bind(pod_id)
        .bind(until)
        .bind(run_id)
        .execute(&self.pool)
        .await
        .map_err(pg_err)?;
        Ok(res.rows_affected() == 1)
    }

    async fn claim_run_lease(&self, run_id: &str, pod_id: &str, ttl: Duration) -> Result<bool> {
        let mut tx = self.pool.begin().await.map_err(pg_err)?;
        let row = sqlx::query("SELECT owner_pod, lease_until FROM runs WHERE id = $1 FOR UPDATE")
            .bind(run_id)
            .fetch_optional(&mut *tx)
            .await
            .map_err(pg_err)?;
        let Some(row) = row else {
            return Ok(false);
        };
        let cur_owner: String = row.get("owner_pod");
        let cur_until: Option<DateTime<Utc>> = row.get("lease_until");
        // Sample fresh wall-clock time after acquiring the row lock so pool/lock
        // contention never produces an already-expired lease.
        let now = Utc::now();
        let claimable = cur_owner.is_empty() || cur_until.map(|t| t <= now).unwrap_or(true);
        if !claimable {
            return Ok(false);
        }
        let until = now + chrono::Duration::from_std(ttl).unwrap_or(chrono::Duration::seconds(30));
        sqlx::query("UPDATE runs SET owner_pod = $1, lease_until = $2 WHERE id = $3")
            .bind(pod_id)
            .bind(until)
            .bind(run_id)
            .execute(&mut *tx)
            .await
            .map_err(pg_err)?;
        tx.commit().await.map_err(pg_err)?;
        Ok(true)
    }

    async fn renew_run_lease(&self, run_id: &str, pod_id: &str, ttl: Duration) -> Result<bool> {
        let mut tx = self.pool.begin().await.map_err(pg_err)?;
        let row = sqlx::query("SELECT owner_pod, lease_until FROM runs WHERE id = $1 FOR UPDATE")
            .bind(run_id)
            .fetch_optional(&mut *tx)
            .await
            .map_err(pg_err)?;
        let Some(row) = row else {
            return Ok(false);
        };
        let cur_owner: String = row.get("owner_pod");
        let cur_until: Option<DateTime<Utc>> = row.get("lease_until");
        let now = Utc::now();
        if cur_owner != pod_id || cur_until.map(|t| t <= now).unwrap_or(false) {
            return Ok(false);
        }
        let until = now + chrono::Duration::from_std(ttl).unwrap_or(chrono::Duration::seconds(30));
        sqlx::query("UPDATE runs SET lease_until = $1 WHERE id = $2")
            .bind(until)
            .bind(run_id)
            .execute(&mut *tx)
            .await
            .map_err(pg_err)?;
        tx.commit().await.map_err(pg_err)?;
        Ok(true)
    }

    async fn release_run_lease(&self, run_id: &str, pod_id: &str) -> Result<()> {
        sqlx::query(
            "UPDATE runs
             SET owner_pod = '', lease_until = NULL,
                 status = CASE WHEN status = 'running' THEN 'pending' ELSE status END
             WHERE id = $1 AND owner_pod = $2",
        )
        .bind(run_id)
        .bind(pod_id)
        .execute(&self.pool)
        .await
        .map_err(pg_err)?;
        Ok(())
    }

    async fn release_all_run_leases(&self, pod_id: &str) -> Result<()> {
        let prefix = format!("{pod_id}:");
        sqlx::query(
            "UPDATE runs
             SET owner_pod = '', lease_until = NULL,
                 status = CASE WHEN status = 'running' THEN 'pending' ELSE status END
             WHERE owner_pod = $1 OR left(owner_pod, char_length($2)) = $2",
        )
        .bind(pod_id)
        .bind(&prefix)
        .execute(&self.pool)
        .await
        .map_err(pg_err)?;
        Ok(())
    }

    async fn list_claimable_runs(&self) -> Result<Vec<String>> {
        let rows = sqlx::query("SELECT id FROM runs WHERE status = 'pending' OR (status = 'running' AND (lease_until IS NULL OR lease_until <= NOW()))")
            .fetch_all(&self.pool)
            .await
            .map_err(pg_err)?;
        Ok(rows.into_iter().map(|r| r.get("id")).collect())
    }

    async fn reap_expired_runs(&self) -> Result<usize> {
        let res = sqlx::query(
            "UPDATE runs SET status = 'pending', owner_pod = '', lease_until = NULL
             WHERE status = 'running' AND lease_until IS NOT NULL AND lease_until <= NOW()",
        )
        .execute(&self.pool)
        .await
        .map_err(pg_err)?;
        Ok(res.rows_affected() as usize)
    }

    async fn request_pause(&self, run_id: &str) -> Result<()> {
        sqlx::query("UPDATE runs SET pause_requested = TRUE WHERE id = $1")
            .bind(run_id)
            .execute(&self.pool)
            .await
            .map_err(pg_err)?;
        Ok(())
    }

    async fn request_cancel(&self, run_id: &str) -> Result<()> {
        sqlx::query("UPDATE runs SET cancel_requested = TRUE WHERE id = $1")
            .bind(run_id)
            .execute(&self.pool)
            .await
            .map_err(pg_err)?;
        Ok(())
    }

    async fn clear_steering(&self, run_id: &str) -> Result<()> {
        sqlx::query("UPDATE runs SET pause_requested = FALSE WHERE id = $1")
            .bind(run_id)
            .execute(&self.pool)
            .await
            .map_err(pg_err)?;
        Ok(())
    }

    async fn get_steering(&self, run_id: &str) -> Result<SteeringFlags> {
        let row = sqlx::query("SELECT pause_requested, cancel_requested FROM runs WHERE id = $1")
            .bind(run_id)
            .fetch_optional(&self.pool)
            .await
            .map_err(pg_err)?;
        Ok(match row {
            Some(r) => SteeringFlags {
                pause_requested: r.get("pause_requested"),
                cancel_requested: r.get("cancel_requested"),
            },
            None => SteeringFlags::default(),
        })
    }

    async fn enqueue_invocation(&self, mut req: InvocationRequest) -> Result<()> {
        if req.id.is_empty() {
            req.id = format!("inv-{}", &Uuid::new_v4().simple().to_string()[..16]);
        }
        sqlx::query(
            "INSERT INTO invocation_requests (id, ingot, input, schedule_id, enqueued_at, not_before, attempts, max_attempts, backoff_ms, owner_pod, owner_lease_to, claim_token)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)",
        )
        .bind(&req.id)
        .bind(&req.ingot)
        .bind(&req.input)
        .bind(&req.schedule_id)
        .bind(req.enqueued_at)
        .bind(req.not_before)
        .bind(req.attempts)
        .bind(req.max_attempts)
        .bind(req.backoff_ms)
        .bind(&req.owner_pod)
        .bind(req.owner_lease_to)
        .bind(&req.claim_token)
        .execute(&self.pool)
        .await
        .map_err(pg_err)?;
        let _ = sqlx::query("SELECT pg_notify('invocations_pending', $1)")
            .bind(&req.id)
            .execute(&self.pool)
            .await;
        Ok(())
    }

    async fn claim_invocation(
        &self,
        pod_id: &str,
        ttl: Duration,
    ) -> Result<Option<InvocationRequest>> {
        let mut tx = self.pool.begin().await.map_err(pg_err)?;

        // Transition exhausted requests into terminal failed schedule history.
        let exhausted = sqlx::query(
            "SELECT id, schedule_id, max_attempts
             FROM invocation_requests
             WHERE max_attempts > 0 AND attempts >= max_attempts
               AND (owner_pod = '' OR owner_lease_to IS NULL OR owner_lease_to <= NOW())
             FOR UPDATE SKIP LOCKED",
        )
        .fetch_all(&mut *tx)
        .await
        .map_err(pg_err)?;
        for ex in exhausted {
            let ex_id: String = ex.get("id");
            let sched_id: String = ex.get("schedule_id");
            let max_att: i32 = ex.get("max_attempts");
            sqlx::query("DELETE FROM invocation_requests WHERE id = $1")
                .bind(&ex_id)
                .execute(&mut *tx)
                .await
                .map_err(pg_err)?;
            if !sched_id.is_empty() {
                sqlx::query(
                    "INSERT INTO schedule_runs (id, schedule_id, status, started_at, duration_ms, output, error)
                     VALUES ($1, $2, 'failed', NOW(), 0, NULL, $3)",
                )
                .bind(format!("srun-{}", &Uuid::new_v4().simple().to_string()[..12]))
                .bind(&sched_id)
                .bind(format!("max_attempts ({max_att}) exhausted"))
                .execute(&mut *tx)
                .await
                .map_err(pg_err)?;
            }
        }

        let row = sqlx::query(
            "SELECT id, ingot, input, schedule_id, enqueued_at, not_before, attempts, max_attempts, backoff_ms
             FROM invocation_requests
             WHERE not_before <= NOW()
               AND (max_attempts <= 0 OR attempts < max_attempts)
               AND (owner_pod = '' OR owner_lease_to IS NULL OR owner_lease_to <= NOW())
             ORDER BY enqueued_at ASC
             FOR UPDATE SKIP LOCKED
             LIMIT 1",
        )
        .fetch_optional(&mut *tx)
        .await
        .map_err(pg_err)?;
        let Some(r) = row else {
            tx.commit().await.map_err(pg_err)?;
            return Ok(None);
        };
        let id: String = r.get("id");
        let until =
            Utc::now() + chrono::Duration::from_std(ttl).unwrap_or(chrono::Duration::seconds(30));
        let attempts: i32 = r.get::<i32, _>("attempts") + 1;
        let token = format!("clm-{}", &Uuid::new_v4().simple().to_string()[..16]);
        sqlx::query(
            "UPDATE invocation_requests SET owner_pod = $1, owner_lease_to = $2, attempts = $3, claim_token = $4 WHERE id = $5",
        )
        .bind(pod_id)
        .bind(until)
        .bind(attempts)
        .bind(&token)
        .bind(&id)
        .execute(&mut *tx)
        .await
        .map_err(pg_err)?;
        tx.commit().await.map_err(pg_err)?;
        Ok(Some(InvocationRequest {
            id,
            ingot: r.get("ingot"),
            input: r.get("input"),
            schedule_id: r.get("schedule_id"),
            enqueued_at: r.get("enqueued_at"),
            not_before: r.get("not_before"),
            attempts,
            max_attempts: r.get("max_attempts"),
            backoff_ms: r.get("backoff_ms"),
            owner_pod: pod_id.to_string(),
            owner_lease_to: Some(until),
            claim_token: token,
        }))
    }

    async fn renew_invocation(
        &self,
        request_id: &str,
        pod_id: &str,
        claim_token: &str,
        ttl: Duration,
    ) -> Result<bool> {
        let until =
            Utc::now() + chrono::Duration::from_std(ttl).unwrap_or(chrono::Duration::seconds(30));
        let res = sqlx::query(
            "UPDATE invocation_requests SET owner_lease_to = $1
             WHERE id = $2 AND owner_pod = $3 AND claim_token = $4 AND owner_lease_to IS NOT NULL AND owner_lease_to > NOW()",
        )
        .bind(until)
        .bind(request_id)
        .bind(pod_id)
        .bind(claim_token)
        .execute(&self.pool)
        .await
        .map_err(pg_err)?;
        Ok(res.rows_affected() == 1)
    }

    async fn complete_invocation(&self, res: InvocationResult, claim_token: &str) -> Result<bool> {
        let mut tx = self.pool.begin().await.map_err(pg_err)?;
        let del = sqlx::query("DELETE FROM invocation_requests WHERE id = $1 AND claim_token = $2")
            .bind(&res.request_id)
            .bind(claim_token)
            .execute(&mut *tx)
            .await
            .map_err(pg_err)?;
        if del.rows_affected() == 0 {
            return Ok(false);
        }
        if !res.schedule_id.is_empty() {
            sqlx::query(
                "INSERT INTO schedule_runs (id, schedule_id, status, started_at, duration_ms, output, error)
                 VALUES ($1, $2, $3, $4, $5, $6, $7)",
            )
            .bind(format!("srun-{}", &Uuid::new_v4().simple().to_string()[..12]))
            .bind(&res.schedule_id)
            .bind(&res.status)
            .bind(res.started_at)
            .bind(res.duration_ms)
            .bind(&res.output)
            .bind(&res.error)
            .execute(&mut *tx)
            .await
            .map_err(pg_err)?;
        }
        tx.commit().await.map_err(pg_err)?;
        Ok(true)
    }

    async fn fail_invocation(
        &self,
        request_id: &str,
        claim_token: &str,
        _err_msg: &str,
        retry_after: Duration,
    ) -> Result<bool> {
        let nb = Utc::now()
            + chrono::Duration::from_std(retry_after).unwrap_or(chrono::Duration::seconds(2));
        let res = sqlx::query(
            "UPDATE invocation_requests
             SET owner_pod = '', owner_lease_to = NULL, claim_token = '', not_before = $1
             WHERE id = $2 AND claim_token = $3",
        )
        .bind(nb)
        .bind(request_id)
        .bind(claim_token)
        .execute(&self.pool)
        .await
        .map_err(pg_err)?;
        Ok(res.rows_affected() == 1)
    }

    async fn dispatch_schedule_occurrence(
        &self,
        schedule_id: &str,
        expected_next_run: DateTime<Utc>,
        new_next_run: DateTime<Utc>,
        req: Option<InvocationRequest>,
    ) -> Result<bool> {
        let mut tx = self.pool.begin().await.map_err(pg_err)?;
        let res = sqlx::query(
            "UPDATE schedules SET next_run_at = $1, updated_at = NOW()
             WHERE id = $2 AND enabled = TRUE AND next_run_at = $3",
        )
        .bind(new_next_run)
        .bind(schedule_id)
        .bind(expected_next_run)
        .execute(&mut *tx)
        .await
        .map_err(pg_err)?;
        if res.rows_affected() != 1 {
            return Ok(false);
        }
        let mut notify_id = None;
        if let Some(mut req) = req {
            if req.id.is_empty() {
                req.id = format!("inv-{}", &Uuid::new_v4().simple().to_string()[..16]);
            }
            notify_id = Some(req.id.clone());
            sqlx::query(
                "INSERT INTO invocation_requests (id, ingot, input, schedule_id, enqueued_at, not_before, attempts, max_attempts, backoff_ms, owner_pod, owner_lease_to, claim_token)
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)",
            )
            .bind(&req.id)
            .bind(&req.ingot)
            .bind(&req.input)
            .bind(&req.schedule_id)
            .bind(req.enqueued_at)
            .bind(req.not_before)
            .bind(req.attempts)
            .bind(req.max_attempts)
            .bind(req.backoff_ms)
            .bind(&req.owner_pod)
            .bind(req.owner_lease_to)
            .bind(&req.claim_token)
            .execute(&mut *tx)
            .await
            .map_err(pg_err)?;
        }
        tx.commit().await.map_err(pg_err)?;
        if let Some(id) = notify_id {
            let _ = sqlx::query("SELECT pg_notify('invocations_pending', $1)")
                .bind(&id)
                .execute(&self.pool)
                .await;
        }
        Ok(true)
    }

    async fn save_schedule(&self, s: ScheduleRecord) -> Result<()> {
        sqlx::query(
            "INSERT INTO schedules (id, name, ingot, cron, input, owner, enabled, timezone, retry_policy, next_run_at, created_at, updated_at, workspace)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
             ON CONFLICT (id) DO UPDATE SET
               name = EXCLUDED.name, ingot = EXCLUDED.ingot, cron = EXCLUDED.cron,
               input = EXCLUDED.input, owner = EXCLUDED.owner, enabled = EXCLUDED.enabled,
               timezone = EXCLUDED.timezone, retry_policy = EXCLUDED.retry_policy,
               next_run_at = EXCLUDED.next_run_at, updated_at = EXCLUDED.updated_at,
               workspace = EXCLUDED.workspace",
        )
        .bind(&s.id)
        .bind(&s.name)
        .bind(&s.ingot)
        .bind(&s.cron)
        .bind(&s.input)
        .bind(&s.owner)
        .bind(s.enabled)
        .bind(&s.timezone)
        .bind(&s.retry_policy)
        .bind(s.next_run_at)
        .bind(s.created_at)
        .bind(s.updated_at)
        .bind(&s.workspace)
        .execute(&self.pool)
        .await
        .map_err(pg_err)?;
        Ok(())
    }

    async fn create_schedule_atomic(
        &self,
        s: ScheduleRecord,
        owner_grant: Option<Grant>,
    ) -> Result<ScheduleRecord> {
        let mut tx = self.pool.begin().await.map_err(pg_err)?;
        sqlx::query("SELECT pg_advisory_xact_lock(hashtext($1))")
            .bind(format!("sched_name:{}", s.name))
            .execute(&mut *tx)
            .await
            .map_err(pg_err)?;
        let dup: Option<String> = sqlx::query_scalar("SELECT id FROM schedules WHERE name = $1")
            .bind(&s.name)
            .fetch_optional(&mut *tx)
            .await
            .map_err(pg_err)?;
        if dup.is_some() {
            return Err(FoundryError::Conflict(format!(
                "schedule {:?} already exists",
                s.name
            )));
        }
        sqlx::query(
            "INSERT INTO schedules (id, name, ingot, cron, input, owner, enabled, timezone, retry_policy, next_run_at, created_at, updated_at, workspace)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)",
        )
        .bind(&s.id)
        .bind(&s.name)
        .bind(&s.ingot)
        .bind(&s.cron)
        .bind(&s.input)
        .bind(&s.owner)
        .bind(s.enabled)
        .bind(&s.timezone)
        .bind(&s.retry_policy)
        .bind(s.next_run_at)
        .bind(s.created_at)
        .bind(s.updated_at)
        .bind(&s.workspace)
        .execute(&mut *tx)
        .await
        .map_err(|e| {
            if let sqlx::Error::Database(db) = &e
                && db.code().as_deref() == Some("23505")
            {
                return FoundryError::Conflict(format!("schedule {:?} already exists", s.name));
            }
            pg_err(e)
        })?;
        if let Some(mut g) = owner_grant {
            if g.id.is_empty() {
                g.id = format!("grt-{}", &Uuid::new_v4().simple().to_string()[..16]);
            }
            let _ = pg_insert_grant_in_tx(&mut tx, g).await?;
        }
        tx.commit().await.map_err(pg_err)?;
        Ok(s)
    }

    async fn update_schedule_if_exists(
        &self,
        id: &str,
        patch: SchedulePatch,
    ) -> Result<ScheduleRecord> {
        let mut tx = self.pool.begin().await.map_err(pg_err)?;
        let existing = sqlx::query(
            "SELECT id, name, ingot, cron, input, owner, enabled, timezone, retry_policy, next_run_at, created_at, updated_at, workspace
             FROM schedules WHERE id = $1 FOR UPDATE",
        )
        .bind(id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(pg_err)?;
        let Some(row) = existing else {
            return Err(FoundryError::NotFound(format!("schedule {id:?} not found")));
        };
        let mut updated = pg_row_to_schedule(&row);
        if let Some((cron, next_run_at)) = patch.cron {
            updated.cron = cron;
            updated.next_run_at = next_run_at;
        }
        if let Some(input) = patch.input {
            updated.input = input;
        }
        if let Some(enabled) = patch.enabled {
            updated.enabled = enabled;
        }
        updated.updated_at = patch.updated_at;
        sqlx::query(
            "UPDATE schedules SET cron = $1, input = $2, enabled = $3, next_run_at = $4, updated_at = $5
             WHERE id = $6",
        )
        .bind(&updated.cron)
        .bind(&updated.input)
        .bind(updated.enabled)
        .bind(updated.next_run_at)
        .bind(updated.updated_at)
        .bind(&updated.id)
        .execute(&mut *tx)
        .await
        .map_err(pg_err)?;
        tx.commit().await.map_err(pg_err)?;
        Ok(updated)
    }

    async fn load_schedule(&self, id: &str) -> Result<ScheduleRecord> {
        let r = sqlx::query(
            "SELECT id, name, ingot, cron, input, owner, enabled, timezone, retry_policy, next_run_at, created_at, updated_at, workspace FROM schedules WHERE id = $1",
        )
        .bind(id)
        .fetch_one(&self.pool)
        .await
        .map_err(pg_err)?;
        Ok(pg_row_to_schedule(&r))
    }

    async fn list_schedules(&self) -> Result<Vec<ScheduleRecord>> {
        let rows = sqlx::query(
            "SELECT id, name, ingot, cron, input, owner, enabled, timezone, retry_policy, next_run_at, created_at, updated_at, workspace FROM schedules",
        )
        .fetch_all(&self.pool)
        .await
        .map_err(pg_err)?;
        Ok(rows.iter().map(pg_row_to_schedule).collect())
    }

    async fn delete_schedule(&self, id: &str) -> Result<()> {
        let mut tx = self.pool.begin().await.map_err(pg_err)?;
        sqlx::query("DELETE FROM schedules WHERE id = $1")
            .bind(id)
            .execute(&mut *tx)
            .await
            .map_err(pg_err)?;
        sqlx::query("DELETE FROM schedule_runs WHERE schedule_id = $1")
            .bind(id)
            .execute(&mut *tx)
            .await
            .map_err(pg_err)?;
        tx.commit().await.map_err(pg_err)?;
        Ok(())
    }

    async fn update_schedule_next_run(&self, id: &str, next_run_at: DateTime<Utc>) -> Result<()> {
        sqlx::query("UPDATE schedules SET next_run_at = $1, updated_at = NOW() WHERE id = $2")
            .bind(next_run_at)
            .bind(id)
            .execute(&self.pool)
            .await
            .map_err(pg_err)?;
        Ok(())
    }

    async fn append_schedule_run(&self, run: ScheduleRunRecord) -> Result<()> {
        sqlx::query(
            "INSERT INTO schedule_runs (id, schedule_id, status, started_at, duration_ms, output, error)
             VALUES ($1, $2, $3, $4, $5, $6, $7)",
        )
        .bind(&run.id)
        .bind(&run.schedule_id)
        .bind(&run.status)
        .bind(run.started_at)
        .bind(run.duration_ms)
        .bind(&run.output)
        .bind(&run.error)
        .execute(&self.pool)
        .await
        .map_err(pg_err)?;
        Ok(())
    }

    async fn list_schedule_runs(
        &self,
        schedule_id: &str,
        limit: usize,
    ) -> Result<Vec<ScheduleRunRecord>> {
        let rows = sqlx::query(
            "SELECT id, schedule_id, status, started_at, duration_ms, output, error
             FROM schedule_runs WHERE schedule_id = $1 ORDER BY started_at DESC LIMIT $2",
        )
        .bind(schedule_id)
        .bind(limit as i64)
        .fetch_all(&self.pool)
        .await
        .map_err(pg_err)?;
        let mut out: Vec<ScheduleRunRecord> = rows
            .into_iter()
            .map(|r| ScheduleRunRecord {
                id: r.get("id"),
                schedule_id: r.get("schedule_id"),
                status: r.get("status"),
                started_at: r.get("started_at"),
                duration_ms: r.get("duration_ms"),
                output: r.get("output"),
                error: r.get("error"),
            })
            .collect();
        out.reverse();
        Ok(out)
    }

    async fn publish_ingot_change(&self, change: IngotChange) -> Result<()> {
        let envelope = PgIngotNotifyEnvelope {
            origin: self.origin_id.clone(),
            change: change.clone(),
        };
        let payload = serde_json::to_string(&envelope)
            .map_err(|e| FoundryError::Storage(format!("serialize ingot change: {e}")))?;
        // Always deliver locally so local subscribers never miss an event if PgListener
        // disconnects mid-flight; echoed NOTIFY from our own origin_id is filtered out.
        let _ = self.changes_tx.send(change);
        if let Err(e) = sqlx::query("SELECT pg_notify('ingot_changed', $1)")
            .bind(&payload)
            .execute(&self.pool)
            .await
        {
            tracing::warn!(error = %e, payload_len = payload.len(), "pg_notify ingot_changed failed");
        }
        Ok(())
    }

    fn subscribe_ingot_changes(&self) -> broadcast::Receiver<IngotChange> {
        self.changes_tx.subscribe()
    }

    async fn put_catalog_item(&self, kind: &str, id: &str, body: serde_json::Value) -> Result<()> {
        sqlx::query(
            "INSERT INTO catalog_items (kind, id, body, updated_at)
             VALUES ($1, $2, $3, $4)
             ON CONFLICT (kind, id) DO UPDATE SET body = EXCLUDED.body, updated_at = EXCLUDED.updated_at",
        )
        .bind(kind)
        .bind(id)
        .bind(&body)
        .bind(Utc::now())
        .execute(&self.pool)
        .await
        .map_err(pg_err)?;
        Ok(())
    }

    async fn get_catalog_item(&self, kind: &str, id: &str) -> Result<serde_json::Value> {
        let r = sqlx::query("SELECT body FROM catalog_items WHERE kind = $1 AND id = $2")
            .bind(kind)
            .bind(id)
            .fetch_one(&self.pool)
            .await
            .map_err(pg_err)?;
        Ok(r.get("body"))
    }

    async fn list_catalog_items(&self, kind: &str) -> Result<Vec<serde_json::Value>> {
        let rows = sqlx::query("SELECT body FROM catalog_items WHERE kind = $1 ORDER BY id ASC")
            .bind(kind)
            .fetch_all(&self.pool)
            .await
            .map_err(pg_err)?;
        Ok(rows.into_iter().map(|r| r.get("body")).collect())
    }

    async fn list_catalog_items_by_field(
        &self,
        kind: &str,
        field: &str,
        value: &str,
    ) -> Result<Vec<serde_json::Value>> {
        crate::traits::validate_catalog_field(field)?;
        let rows = sqlx::query(
            "SELECT body FROM catalog_items WHERE kind = $1 AND jsonb_typeof(body->$2) = 'string' AND body->>$2 = $3 ORDER BY id ASC",
        )
        .bind(kind)
        .bind(field)
        .bind(value)
        .fetch_all(&self.pool)
        .await
        .map_err(pg_err)?;
        Ok(rows.into_iter().map(|r| r.get("body")).collect())
    }
}

async fn pg_insert_grant_in_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    mut grant: Grant,
) -> Result<Grant> {
    if grant.id.is_empty() {
        grant.id = format!("grt-{}", &Uuid::new_v4().simple().to_string()[..16]);
    }
    for _ in 0..2 {
        let res = sqlx::query(
            "INSERT INTO grants (id, resource_type, stage, resource_name, grantee_type, grantee_id, role, granted_by, granted_at, derived_from)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
             ON CONFLICT (resource_type, stage, resource_name, grantee_type, grantee_id, role, derived_from) DO NOTHING",
        )
        .bind(&grant.id)
        .bind(grant.resource_type.as_str())
        .bind(grant.stage.as_str())
        .bind(&grant.resource_name)
        .bind(grant.grantee_type.as_str())
        .bind(&grant.grantee_id)
        .bind(grant.role.as_str())
        .bind(&grant.granted_by)
        .bind(grant.granted_at)
        .bind(&grant.derived_from)
        .execute(&mut **tx)
        .await
        .map_err(|e| {
            if let sqlx::Error::Database(db) = &e
                && db.code().as_deref() == Some("23505")
            {
                return FoundryError::Conflict(format!("grant id {:?} already exists", grant.id));
            }
            pg_err(e)
        })?;
        if res.rows_affected() > 0 {
            return Ok(grant);
        }
        // Lock the reused parent/existing grant row (`FOR SHARE`) until this
        // transaction commits so a concurrent revoke cannot delete it while
        // derived child grants are inserted.
        let existing = sqlx::query(
            "SELECT id, resource_type, stage, resource_name, grantee_type, grantee_id, role, granted_by, granted_at, derived_from
             FROM grants
             WHERE resource_type = $1 AND stage = $2 AND resource_name = $3
               AND grantee_type = $4 AND grantee_id = $5 AND role = $6 AND derived_from = $7
             FOR SHARE",
        )
        .bind(grant.resource_type.as_str())
        .bind(grant.stage.as_str())
        .bind(&grant.resource_name)
        .bind(grant.grantee_type.as_str())
        .bind(&grant.grantee_id)
        .bind(grant.role.as_str())
        .bind(&grant.derived_from)
        .fetch_optional(&mut **tx)
        .await
        .map_err(pg_err)?;
        if let Some(row) = existing {
            return pg_row_to_grant(&row);
        }
    }
    Err(FoundryError::Conflict(
        "concurrent grant revocation during grant creation".into(),
    ))
}

fn pg_row_to_run(r: &sqlx::postgres::PgRow) -> RunRecord {
    RunRecord {
        id: r.get("id"),
        workflow_name: r.get("workflow_name"),
        workflow_version: r.get("workflow_version"),
        status: r.get("status"),
        started_at: r.get("started_at"),
        completed_at: r.get("completed_at"),
        input: r.get("input"),
        forked_from: r.get("forked_from"),
        started_by: r.get("started_by"),
        error: r.get("error"),
    }
}

fn pg_row_to_grant(r: &sqlx::postgres::PgRow) -> Result<Grant> {
    let rt_s: String = r.get("resource_type");
    let st_s: String = r.get("stage");
    let gt_s: String = r.get("grantee_type");
    let role_s: String = r.get("role");
    Ok(Grant {
        id: r.get("id"),
        resource_type: ResourceType::from_str_opt(&rt_s).ok_or_else(|| {
            FoundryError::Storage(format!("invalid grant resource_type {rt_s:?}"))
        })?,
        stage: Stage::from_str_opt(&st_s)
            .ok_or_else(|| FoundryError::Storage(format!("invalid grant stage {st_s:?}")))?,
        resource_name: r.get("resource_name"),
        grantee_type: GranteeType::from_str_opt(&gt_s)
            .ok_or_else(|| FoundryError::Storage(format!("invalid grant grantee_type {gt_s:?}")))?,
        grantee_id: r.get("grantee_id"),
        role: AclRole::from_str_opt(&role_s)
            .ok_or_else(|| FoundryError::Storage(format!("invalid grant role {role_s:?}")))?,
        granted_by: r.get("granted_by"),
        granted_at: r.get("granted_at"),
        derived_from: r.get("derived_from"),
    })
}

fn pg_row_to_publish(r: &sqlx::postgres::PgRow) -> PublishRecord {
    PublishRecord {
        id: r.get("id"),
        workspace: r.get("workspace"),
        workflow_name: r.get("workflow_name"),
        target_stage: r.get("target_stage"),
        actor: r.get("actor"),
        bundle_hash: r.get("bundle_hash"),
        manifest: r.get("manifest"),
        created_at: r.get("created_at"),
        target_version: r.get("target_version"),
        kind: r.get("kind"),
    }
}

fn pg_row_to_schedule(r: &sqlx::postgres::PgRow) -> ScheduleRecord {
    ScheduleRecord {
        id: r.get("id"),
        name: r.get("name"),
        ingot: r.get("ingot"),
        cron: r.get("cron"),
        input: r.get("input"),
        owner: r.get("owner"),
        enabled: r.get("enabled"),
        timezone: r.get("timezone"),
        retry_policy: r.get("retry_policy"),
        next_run_at: r.get("next_run_at"),
        created_at: r.get("created_at"),
        updated_at: r.get("updated_at"),
        workspace: r.get("workspace"),
    }
}
