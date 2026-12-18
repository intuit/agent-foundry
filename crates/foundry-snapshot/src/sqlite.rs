use std::collections::HashSet;
use std::str::FromStr;
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use foundry_core::registry::sha256_hex;
use foundry_core::{FoundryError, Result};
use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions};
use sqlx::{Row, SqlitePool};
use tokio::sync::broadcast;
use uuid::Uuid;

use crate::traits::FullStore;
use crate::types::*;

const SQLITE_SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS workflow_defs (
    hash TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    version INTEGER NOT NULL,
    body TEXT NOT NULL,
    created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_workflow_defs_name ON workflow_defs(name, version);

CREATE TABLE IF NOT EXISTS workflow_heads (
    name TEXT PRIMARY KEY,
    def_hash TEXT NOT NULL,
    version INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS deleted_workflow_defs (
    name TEXT PRIMARY KEY
);

CREATE TABLE IF NOT EXISTS wasm_blobs (
    hash TEXT PRIMARY KEY,
    bytes BLOB NOT NULL
);

CREATE TABLE IF NOT EXISTS runs (
    id TEXT PRIMARY KEY,
    workflow_name TEXT NOT NULL,
    workflow_version INTEGER NOT NULL,
    status TEXT NOT NULL,
    started_at TEXT NOT NULL,
    completed_at TEXT,
    input TEXT NOT NULL,
    forked_from TEXT NOT NULL DEFAULT '',
    started_by TEXT NOT NULL DEFAULT '',
    error TEXT NOT NULL DEFAULT '',
    owner_pod TEXT NOT NULL DEFAULT '',
    lease_until TEXT,
    pause_requested INTEGER NOT NULL DEFAULT 0,
    cancel_requested INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_runs_status ON runs(status);
CREATE INDEX IF NOT EXISTS idx_runs_workflow ON runs(workflow_name, started_at);

CREATE TABLE IF NOT EXISTS snapshots (
    snapshot_id TEXT PRIMARY KEY,
    run_id TEXT NOT NULL,
    snapshot_seq INTEGER NOT NULL,
    body TEXT NOT NULL,
    size_bytes INTEGER NOT NULL,
    snapshotted_at TEXT NOT NULL,
    UNIQUE(run_id, snapshot_seq)
);
CREATE INDEX IF NOT EXISTS idx_snapshots_run ON snapshots(run_id, snapshot_seq);

CREATE TABLE IF NOT EXISTS ingots (
    name TEXT PRIMARY KEY,
    version INTEGER NOT NULL,
    status TEXT NOT NULL,
    blob_hash TEXT NOT NULL,
    body TEXT NOT NULL,
    updated_at TEXT NOT NULL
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
    granted_at TEXT NOT NULL,
    derived_from TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS idx_grants_res ON grants(resource_type, stage, resource_name);
CREATE INDEX IF NOT EXISTS idx_grants_grantee ON grants(grantee_type, grantee_id);

CREATE TABLE IF NOT EXISTS groups (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    description TEXT NOT NULL DEFAULT '',
    created_by TEXT NOT NULL,
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS group_members (
    group_id TEXT NOT NULL REFERENCES groups(id) ON DELETE CASCADE,
    subject TEXT NOT NULL,
    added_by TEXT NOT NULL,
    added_at TEXT NOT NULL,
    PRIMARY KEY (group_id, subject)
);

CREATE TABLE IF NOT EXISTS grant_audit (
    id TEXT PRIMARY KEY,
    action TEXT NOT NULL,
    grant_id TEXT NOT NULL,
    actor TEXT NOT NULL,
    occurred_at TEXT NOT NULL,
    detail_json TEXT NOT NULL DEFAULT ''
);

CREATE TABLE IF NOT EXISTS workspaces (
    id TEXT PRIMARY KEY,
    display TEXT NOT NULL,
    owner TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL,
    policy TEXT NOT NULL,
    deleted_at TEXT
);

CREATE TABLE IF NOT EXISTS stage_policies (
    stage TEXT PRIMARY KEY,
    body TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS workspace_ingots (
    workspace TEXT NOT NULL,
    name TEXT NOT NULL,
    version INTEGER NOT NULL,
    status TEXT NOT NULL,
    blob_hash TEXT NOT NULL,
    body TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (workspace, name)
);

CREATE TABLE IF NOT EXISTS workspace_workflows (
    workspace TEXT NOT NULL,
    name TEXT NOT NULL,
    version INTEGER NOT NULL,
    hash TEXT NOT NULL,
    body TEXT NOT NULL,
    created_at TEXT NOT NULL,
    PRIMARY KEY (workspace, name)
);

CREATE TABLE IF NOT EXISTS workspace_schedules (
    workspace TEXT NOT NULL,
    name TEXT NOT NULL,
    version INTEGER NOT NULL,
    body TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (workspace, name)
);

CREATE TABLE IF NOT EXISTS publishes (
    id TEXT PRIMARY KEY,
    workspace TEXT NOT NULL,
    workflow_name TEXT NOT NULL,
    target_stage TEXT NOT NULL,
    actor TEXT NOT NULL,
    bundle_hash TEXT NOT NULL,
    manifest TEXT NOT NULL,
    created_at TEXT NOT NULL,
    target_version INTEGER NOT NULL,
    kind TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS schedules (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    ingot TEXT NOT NULL,
    cron TEXT NOT NULL,
    input TEXT NOT NULL,
    owner TEXT NOT NULL,
    enabled INTEGER NOT NULL,
    timezone TEXT NOT NULL,
    retry_policy TEXT,
    next_run_at TEXT NOT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    workspace TEXT NOT NULL DEFAULT ''
);

CREATE TABLE IF NOT EXISTS catalog_items (
    kind TEXT NOT NULL,
    id TEXT NOT NULL,
    body TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (kind, id)
);

CREATE TABLE IF NOT EXISTS schedule_runs (
    id TEXT PRIMARY KEY,
    schedule_id TEXT NOT NULL,
    status TEXT NOT NULL,
    started_at TEXT NOT NULL,
    duration_ms INTEGER NOT NULL,
    output TEXT,
    error TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS idx_schedule_runs_sched_start ON schedule_runs(schedule_id, started_at);

CREATE TABLE IF NOT EXISTS invocation_requests (
    id TEXT PRIMARY KEY,
    ingot TEXT NOT NULL,
    input BLOB NOT NULL,
    schedule_id TEXT NOT NULL,
    enqueued_at TEXT NOT NULL,
    not_before TEXT NOT NULL,
    attempts INTEGER NOT NULL,
    max_attempts INTEGER NOT NULL,
    backoff_ms INTEGER NOT NULL DEFAULT 0,
    owner_pod TEXT NOT NULL DEFAULT '',
    owner_lease_to TEXT,
    claim_token TEXT NOT NULL DEFAULT ''
);
"#;

pub struct SqliteStore {
    pool: SqlitePool,
    changes_tx: broadcast::Sender<IngotChange>,
}

impl SqliteStore {
    pub async fn open(path: &str) -> Result<Self> {
        let dsn = if path == ":memory:" || path.starts_with("sqlite:") {
            path.to_string()
        } else {
            format!("sqlite://{path}")
        };
        let opts = SqliteConnectOptions::from_str(&dsn)
            .map_err(|e| FoundryError::Storage(format!("sqlite dsn: {e}")))?
            .create_if_missing(true)
            .foreign_keys(true)
            .journal_mode(SqliteJournalMode::Wal)
            .busy_timeout(Duration::from_secs(5));
        let pool = SqlitePoolOptions::new()
            .max_connections(if path == ":memory:" { 1 } else { 8 })
            .connect_with(opts)
            .await
            .map_err(|e| FoundryError::Storage(format!("sqlite connect: {e}")))?;

        for stmt in SQLITE_SCHEMA.split(';') {
            let trimmed = stmt.trim();
            if trimmed.is_empty() {
                continue;
            }
            sqlx::query(trimmed)
                .execute(&pool)
                .await
                .map_err(|e| FoundryError::Storage(format!("sqlite migrate: {e}")))?;
        }
        // Schema evolution for existing DBs: tolerate already-present columns,
        // propagate any other migration failure, and verify required columns exist.
        for (table, col, ddl) in [
            (
                "runs",
                "error",
                "ALTER TABLE runs ADD COLUMN error TEXT NOT NULL DEFAULT ''",
            ),
            (
                "invocation_requests",
                "backoff_ms",
                "ALTER TABLE invocation_requests ADD COLUMN backoff_ms INTEGER NOT NULL DEFAULT 0",
            ),
            (
                "invocation_requests",
                "claim_token",
                "ALTER TABLE invocation_requests ADD COLUMN claim_token TEXT NOT NULL DEFAULT ''",
            ),
            (
                "schedules",
                "workspace",
                "ALTER TABLE schedules ADD COLUMN workspace TEXT NOT NULL DEFAULT ''",
            ),
        ] {
            if let Err(e) = sqlx::query(ddl).execute(&pool).await {
                let msg = e.to_string().to_ascii_lowercase();
                if !msg.contains("duplicate column name") {
                    return Err(FoundryError::Storage(format!(
                        "sqlite migrate {table}.{col}: {e}"
                    )));
                }
            }
            let cols: Vec<String> = sqlx::query(&format!("PRAGMA table_info({table})"))
                .fetch_all(&pool)
                .await
                .map_err(db_err)?
                .into_iter()
                .map(|r| r.get::<String, _>("name"))
                .collect();
            if !cols.iter().any(|c| c == col) {
                return Err(FoundryError::Storage(format!(
                    "sqlite schema verification failed: missing required column {table}.{col}"
                )));
            }
        }
        let (changes_tx, _) = broadcast::channel(256);
        Ok(Self { pool, changes_tx })
    }
}

fn db_err(e: sqlx::Error) -> FoundryError {
    match e {
        sqlx::Error::RowNotFound => FoundryError::NotFound("record not found".into()),
        other => FoundryError::Storage(other.to_string()),
    }
}

/// Fixed-width UTC RFC3339 timestamp with nanosecond precision so SQLite TEXT
/// comparisons (`<`, `<=`, `ORDER BY`) are strictly chronological.
fn fmt_ts(dt: DateTime<Utc>) -> String {
    dt.format("%Y-%m-%dT%H:%M:%S%.9fZ").to_string()
}

fn parse_ts(s: &str) -> DateTime<Utc> {
    DateTime::parse_from_rfc3339(s)
        .map(|d| d.with_timezone(&Utc))
        .unwrap_or_else(|_| Utc::now())
}

fn parse_ts_strict(field: &str, s: &str) -> Result<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(s)
        .map(|d| d.with_timezone(&Utc))
        .map_err(|e| FoundryError::Storage(format!("malformed timestamp in {field}: {e}")))
}

#[async_trait]
impl FullStore for SqliteStore {
    async fn ping(&self) -> Result<()> {
        sqlx::query("SELECT 1")
            .execute(&self.pool)
            .await
            .map_err(db_err)?;
        Ok(())
    }

    async fn save_def(&self, mut def: WorkflowDefRecord) -> Result<String> {
        let body_str =
            serde_json::to_string(&def.body).map_err(|e| FoundryError::Storage(e.to_string()))?;
        let hash = def_record_hash(&def.name, def.version, body_str.as_bytes());
        def.hash = hash.clone();
        let mut tx = self
            .pool
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(db_err)?;
        sqlx::query("DELETE FROM deleted_workflow_defs WHERE name = ?")
            .bind(&def.name)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        sqlx::query(
            "INSERT OR REPLACE INTO workflow_defs (hash, name, version, body, created_at) VALUES (?, ?, ?, ?, ?)",
        )
        .bind(&def.hash)
        .bind(&def.name)
        .bind(def.version)
        .bind(&body_str)
        .bind(fmt_ts(def.created_at))
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        sqlx::query(
            "INSERT OR REPLACE INTO workflow_heads (name, def_hash, version) VALUES (?, ?, ?)",
        )
        .bind(&def.name)
        .bind(&def.hash)
        .bind(def.version)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        tx.commit().await.map_err(db_err)?;
        Ok(hash)
    }

    async fn save_def_if_version(
        &self,
        mut def: WorkflowDefRecord,
        expected_version: Option<i32>,
    ) -> Result<String> {
        let body_str =
            serde_json::to_string(&def.body).map_err(|e| FoundryError::Storage(e.to_string()))?;
        let hash = def_record_hash(&def.name, def.version, body_str.as_bytes());
        def.hash = hash.clone();
        let mut tx = self
            .pool
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(db_err)?;
        let current: Option<i32> =
            sqlx::query_scalar("SELECT version FROM workflow_heads WHERE name = ?")
                .bind(&def.name)
                .fetch_optional(&mut *tx)
                .await
                .map_err(db_err)?;
        if current != expected_version {
            return Err(FoundryError::Conflict(format!(
                "workflow {:?} version conflict: expected {:?}, stored {:?}",
                def.name, expected_version, current
            )));
        }
        sqlx::query("DELETE FROM deleted_workflow_defs WHERE name = ?")
            .bind(&def.name)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        sqlx::query(
            "INSERT OR REPLACE INTO workflow_defs (hash, name, version, body, created_at) VALUES (?, ?, ?, ?, ?)",
        )
        .bind(&def.hash)
        .bind(&def.name)
        .bind(def.version)
        .bind(&body_str)
        .bind(fmt_ts(def.created_at))
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        sqlx::query(
            "INSERT OR REPLACE INTO workflow_heads (name, def_hash, version) VALUES (?, ?, ?)",
        )
        .bind(&def.name)
        .bind(&def.hash)
        .bind(def.version)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        tx.commit().await.map_err(db_err)?;
        Ok(hash)
    }

    async fn delete_def(&self, name: &str) -> Result<()> {
        let mut tx = self
            .pool
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(db_err)?;
        sqlx::query("DELETE FROM workflow_heads WHERE name = ?")
            .bind(name)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        sqlx::query("INSERT OR IGNORE INTO deleted_workflow_defs (name) VALUES (?)")
            .bind(name)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        tx.commit().await.map_err(db_err)?;
        Ok(())
    }

    async fn delete_def_if_version(&self, name: &str, expected_version: i32) -> Result<bool> {
        let mut tx = self
            .pool
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(db_err)?;
        let res = sqlx::query("DELETE FROM workflow_heads WHERE name = ? AND version = ?")
            .bind(name)
            .bind(expected_version)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        if res.rows_affected() == 0 {
            return Ok(false);
        }
        sqlx::query("INSERT OR IGNORE INTO deleted_workflow_defs (name) VALUES (?)")
            .bind(name)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        tx.commit().await.map_err(db_err)?;
        Ok(true)
    }

    async fn load_def(&self, hash: &str) -> Result<WorkflowDefRecord> {
        let row = sqlx::query(
            "SELECT hash, name, version, body, created_at FROM workflow_defs WHERE hash = ?",
        )
        .bind(hash)
        .fetch_one(&self.pool)
        .await
        .map_err(db_err)?;
        let body: String = row.get("body");
        let ts: String = row.get("created_at");
        Ok(WorkflowDefRecord {
            hash: row.get("hash"),
            name: row.get("name"),
            version: row.get("version"),
            body: serde_json::from_str(&body).unwrap_or(serde_json::Value::Null),
            created_at: parse_ts(&ts),
        })
    }

    async fn load_def_by_name(&self, name: &str) -> Result<WorkflowDefRecord> {
        let row = sqlx::query(
            "SELECT d.hash, d.name, d.version, d.body, d.created_at
             FROM workflow_heads h
             JOIN workflow_defs d ON d.hash = h.def_hash
             WHERE h.name = ?",
        )
        .bind(name)
        .fetch_one(&self.pool)
        .await
        .map_err(db_err)?;
        let body: String = row.get("body");
        let ts: String = row.get("created_at");
        Ok(WorkflowDefRecord {
            hash: row.get("hash"),
            name: row.get("name"),
            version: row.get("version"),
            body: serde_json::from_str(&body).unwrap_or(serde_json::Value::Null),
            created_at: parse_ts(&ts),
        })
    }

    async fn load_all_defs(&self) -> Result<Vec<WorkflowDefRecord>> {
        let rows = sqlx::query(
            "SELECT d.hash, d.name, d.version, d.body, d.created_at
             FROM workflow_defs d
             INNER JOIN workflow_heads h ON d.hash = h.def_hash",
        )
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(rows
            .into_iter()
            .map(|row| {
                let body: String = row.get("body");
                let ts: String = row.get("created_at");
                WorkflowDefRecord {
                    hash: row.get("hash"),
                    name: row.get("name"),
                    version: row.get("version"),
                    body: serde_json::from_str(&body).unwrap_or(serde_json::Value::Null),
                    created_at: parse_ts(&ts),
                }
            })
            .collect())
    }

    async fn save_blob(&self, bytes: &[u8]) -> Result<String> {
        let hash = sha256_hex(bytes);
        sqlx::query("INSERT OR IGNORE INTO wasm_blobs (hash, bytes) VALUES (?, ?)")
            .bind(&hash)
            .bind(bytes)
            .execute(&self.pool)
            .await
            .map_err(db_err)?;
        Ok(hash)
    }

    async fn load_blob(&self, hash: &str) -> Result<Vec<u8>> {
        let row = sqlx::query("SELECT bytes FROM wasm_blobs WHERE hash = ?")
            .bind(hash)
            .fetch_one(&self.pool)
            .await
            .map_err(db_err)?;
        Ok(row.get("bytes"))
    }

    async fn save_run(&self, run: RunRecord) -> Result<()> {
        let input_str = serde_json::to_string(&run.input).unwrap_or_else(|_| "null".into());
        sqlx::query(
            "INSERT INTO runs (id, workflow_name, workflow_version, status, started_at, completed_at, input, forked_from, started_by, error)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
             ON CONFLICT(id) DO UPDATE SET
               status = excluded.status,
               completed_at = excluded.completed_at,
               input = excluded.input,
               error = excluded.error",
        )
        .bind(&run.id)
        .bind(&run.workflow_name)
        .bind(run.workflow_version)
        .bind(&run.status)
        .bind(fmt_ts(run.started_at))
        .bind(run.completed_at.map(fmt_ts))
        .bind(&input_str)
        .bind(&run.forked_from)
        .bind(&run.started_by)
        .bind(&run.error)
        .execute(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(())
    }

    async fn enqueue_run_with_snapshot(&self, run: RunRecord, mut snap: Snapshot) -> Result<()> {
        if snap.snapshot_id.is_empty() {
            snap.snapshot_id = format!("snap-{}", &Uuid::new_v4().simple().to_string()[..16]);
        }
        let input_str = serde_json::to_string(&run.input).unwrap_or_else(|_| "null".into());
        let body =
            serde_json::to_string(&snap).map_err(|e| FoundryError::Storage(e.to_string()))?;
        let size = body.len() as i64;
        let mut tx = self.pool.begin().await.map_err(db_err)?;
        sqlx::query(
            "INSERT INTO runs (id, workflow_name, workflow_version, status, started_at, completed_at, input, forked_from, started_by, error)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(&run.id)
        .bind(&run.workflow_name)
        .bind(run.workflow_version)
        .bind(&run.status)
        .bind(fmt_ts(run.started_at))
        .bind(run.completed_at.map(fmt_ts))
        .bind(&input_str)
        .bind(&run.forked_from)
        .bind(&run.started_by)
        .bind(&run.error)
        .execute(&mut *tx)
        .await
        .map_err(|e| {
            if e.to_string().contains("UNIQUE") {
                FoundryError::Conflict(format!("run {:?} already exists", run.id))
            } else {
                db_err(e)
            }
        })?;
        sqlx::query(
            "INSERT INTO snapshots (snapshot_id, run_id, snapshot_seq, body, size_bytes, snapshotted_at)
             VALUES (?, ?, ?, ?, ?, ?)",
        )
        .bind(&snap.snapshot_id)
        .bind(&snap.run.id)
        .bind(snap.snapshot_seq)
        .bind(&body)
        .bind(size)
        .bind(fmt_ts(snap.snapshotted_at))
        .execute(&mut *tx)
        .await
        .map_err(|e| {
            if e.to_string().contains("UNIQUE") {
                FoundryError::Conflict("snapshot sequence conflict".into())
            } else {
                db_err(e)
            }
        })?;
        tx.commit().await.map_err(db_err)?;
        Ok(())
    }

    async fn save_run_if_owned(&self, run: RunRecord, pod_id: &str) -> Result<bool> {
        let input_str = serde_json::to_string(&run.input).unwrap_or_else(|_| "null".into());
        // Acquire SQLite write lock before sampling `now` so lease expiry is
        // checked after waiting for any concurrent writer.
        let mut tx = self
            .pool
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(db_err)?;
        let now = fmt_ts(Utc::now());
        let res = sqlx::query(
            "UPDATE runs SET status = ?, completed_at = ?, input = ?, error = ?
             WHERE id = ? AND owner_pod = ? AND lease_until IS NOT NULL AND lease_until > ?",
        )
        .bind(&run.status)
        .bind(run.completed_at.map(fmt_ts))
        .bind(&input_str)
        .bind(&run.error)
        .bind(&run.id)
        .bind(pod_id)
        .bind(&now)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        tx.commit().await.map_err(db_err)?;
        Ok(res.rows_affected() == 1)
    }

    async fn load_run(&self, run_id: &str) -> Result<RunRecord> {
        let row = sqlx::query(
            "SELECT id, workflow_name, workflow_version, status, started_at, completed_at, input, forked_from, started_by, error
             FROM runs WHERE id = ?",
        )
        .bind(run_id)
        .fetch_one(&self.pool)
        .await
        .map_err(db_err)?;
        row_to_run(&row)
    }

    async fn get_run_with_latest_snapshot(
        &self,
        run_id: &str,
    ) -> Result<(RunRecord, Option<Snapshot>)> {
        let mut tx = self.pool.begin().await.map_err(db_err)?;
        let run_row = sqlx::query(
            "SELECT id, workflow_name, workflow_version, status, started_at, completed_at, input, forked_from, started_by, error
             FROM runs WHERE id = ?",
        )
        .bind(run_id)
        .fetch_one(&mut *tx)
        .await
        .map_err(db_err)?;
        let run = row_to_run(&run_row)?;
        let snap_row = sqlx::query(
            "SELECT body FROM snapshots WHERE run_id = ? ORDER BY snapshot_seq DESC LIMIT 1",
        )
        .bind(run_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;
        let snap = match snap_row {
            Some(r) => {
                let body: String = r.get("body");
                Some(
                    serde_json::from_str(&body)
                        .map_err(|e| FoundryError::Storage(format!("corrupt snapshot: {e}")))?,
                )
            }
            None => None,
        };
        tx.commit().await.map_err(db_err)?;
        Ok((run, snap))
    }

    async fn cancel_run_if_status(
        &self,
        run_id: &str,
        allowed_statuses: &[&str],
        error: &str,
    ) -> Result<Option<RunRecord>> {
        let mut tx = self
            .pool
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(db_err)?;
        let row = sqlx::query(
            "SELECT id, workflow_name, workflow_version, status, started_at, completed_at, input, forked_from, started_by, error, owner_pod, lease_until
             FROM runs WHERE id = ?",
        )
        .bind(run_id)
        .fetch_one(&mut *tx)
        .await
        .map_err(db_err)?;
        let now = Utc::now();
        let owner_pod: String = row.get("owner_pod");
        let lease_until: Option<String> = row.get("lease_until");
        let has_active_lease = !owner_pod.is_empty()
            && lease_until
                .as_deref()
                .map(|t| parse_ts(t) > now)
                .unwrap_or(false);
        if has_active_lease {
            return Ok(None);
        }
        let mut run = row_to_run(&row)?;
        if !allowed_statuses.contains(&run.status.as_str()) {
            return Ok(None);
        }
        run.status = "cancelled".into();
        run.completed_at = Some(now);
        if !error.is_empty() {
            run.error = error.to_string();
        }
        sqlx::query(
            "UPDATE runs SET status = 'cancelled', completed_at = ?, error = ? WHERE id = ?",
        )
        .bind(fmt_ts(now))
        .bind(&run.error)
        .bind(run_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        tx.commit().await.map_err(db_err)?;
        Ok(Some(run))
    }

    async fn list_runs_by_status(&self, status: &str) -> Result<Vec<RunRecord>> {
        let rows = sqlx::query(
            "SELECT id, workflow_name, workflow_version, status, started_at, completed_at, input, forked_from, started_by, error
             FROM runs WHERE status = ? ORDER BY started_at ASC",
        )
        .bind(status)
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;
        rows.iter().map(row_to_run).collect()
    }

    async fn list_runs_by_workflow(&self, workflow_name: &str) -> Result<Vec<RunRecord>> {
        let rows = sqlx::query(
            "SELECT id, workflow_name, workflow_version, status, started_at, completed_at, input, forked_from, started_by, error
             FROM runs WHERE workflow_name = ? ORDER BY started_at ASC",
        )
        .bind(workflow_name)
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;
        rows.iter().map(row_to_run).collect()
    }

    async fn append_snapshot(&self, mut snap: Snapshot) -> Result<String> {
        if snap.snapshot_id.is_empty() {
            snap.snapshot_id = format!("snap-{}", &Uuid::new_v4().simple().to_string()[..16]);
        }
        let body =
            serde_json::to_string(&snap).map_err(|e| FoundryError::Storage(e.to_string()))?;
        let size = body.len() as i64;
        sqlx::query(
            "INSERT INTO snapshots (snapshot_id, run_id, snapshot_seq, body, size_bytes, snapshotted_at)
             VALUES (?, ?, ?, ?, ?, ?)",
        )
        .bind(&snap.snapshot_id)
        .bind(&snap.run.id)
        .bind(snap.snapshot_seq)
        .bind(&body)
        .bind(size)
        .bind(fmt_ts(snap.snapshotted_at))
        .execute(&self.pool)
        .await
        .map_err(|e| {
            let s = e.to_string();
            if s.contains("UNIQUE") {
                FoundryError::Conflict("snapshot sequence conflict".into())
            } else {
                db_err(e)
            }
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
        let body =
            serde_json::to_string(&snap).map_err(|e| FoundryError::Storage(e.to_string()))?;
        let size = body.len() as i64;
        // Acquire immediate write lock before reading ownership and sampling `now`.
        let mut tx = self
            .pool
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(db_err)?;
        let now = fmt_ts(Utc::now());
        let owned: Option<i32> = sqlx::query_scalar(
            "SELECT 1 FROM runs WHERE id = ? AND owner_pod = ? AND lease_until IS NOT NULL AND lease_until > ?",
        )
        .bind(&snap.run.id)
        .bind(pod_id)
        .bind(&now)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;
        if owned.is_none() {
            return Ok(None);
        }
        sqlx::query(
            "INSERT INTO snapshots (snapshot_id, run_id, snapshot_seq, body, size_bytes, snapshotted_at)
             VALUES (?, ?, ?, ?, ?, ?)",
        )
        .bind(&snap.snapshot_id)
        .bind(&snap.run.id)
        .bind(snap.snapshot_seq)
        .bind(&body)
        .bind(size)
        .bind(fmt_ts(snap.snapshotted_at))
        .execute(&mut *tx)
        .await
        .map_err(|e| {
            if e.to_string().contains("UNIQUE") {
                FoundryError::Conflict("snapshot sequence conflict".into())
            } else {
                db_err(e)
            }
        })?;
        tx.commit().await.map_err(db_err)?;
        Ok(Some(snap.snapshot_id))
    }

    async fn latest_snapshot(&self, run_id: &str) -> Result<Snapshot> {
        let row = sqlx::query(
            "SELECT body FROM snapshots WHERE run_id = ? ORDER BY snapshot_seq DESC LIMIT 1",
        )
        .bind(run_id)
        .fetch_one(&self.pool)
        .await
        .map_err(db_err)?;
        let body: String = row.get("body");
        serde_json::from_str(&body).map_err(|e| FoundryError::Storage(e.to_string()))
    }

    async fn list_snapshots(&self, run_id: &str) -> Result<Vec<SnapshotMeta>> {
        let rows = sqlx::query(
            "SELECT snapshot_id, snapshot_seq, size_bytes, snapshotted_at
             FROM snapshots WHERE run_id = ? ORDER BY snapshot_seq ASC",
        )
        .bind(run_id)
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(rows
            .into_iter()
            .map(|r| {
                let ts: String = r.get("snapshotted_at");
                SnapshotMeta {
                    snapshot_id: r.get("snapshot_id"),
                    snapshot_seq: r.get("snapshot_seq"),
                    size_bytes: r.get("size_bytes"),
                    snapshotted_at: parse_ts(&ts),
                }
            })
            .collect())
    }

    async fn load_snapshot(&self, snapshot_id: &str) -> Result<Snapshot> {
        let row = sqlx::query("SELECT body FROM snapshots WHERE snapshot_id = ?")
            .bind(snapshot_id)
            .fetch_one(&self.pool)
            .await
            .map_err(db_err)?;
        let body: String = row.get("body");
        serde_json::from_str(&body).map_err(|e| FoundryError::Storage(e.to_string()))
    }

    async fn save_ingot(&self, rec: IngotRecord) -> Result<()> {
        let body = serde_json::to_string(&rec.body).unwrap_or_else(|_| "{}".into());
        sqlx::query(
            "INSERT OR REPLACE INTO ingots (name, version, status, blob_hash, body, updated_at)
             VALUES (?, ?, ?, ?, ?, ?)",
        )
        .bind(&rec.name)
        .bind(rec.version)
        .bind(&rec.status)
        .bind(&rec.blob_hash)
        .bind(&body)
        .bind(fmt_ts(rec.updated_at))
        .execute(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(())
    }

    async fn create_ingot_if_absent(&self, rec: IngotRecord) -> Result<()> {
        let body = serde_json::to_string(&rec.body).unwrap_or_else(|_| "{}".into());
        let mut tx = self
            .pool
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(db_err)?;
        let existing_status: Option<String> =
            sqlx::query_scalar("SELECT status FROM ingots WHERE name = ?")
                .bind(&rec.name)
                .fetch_optional(&mut *tx)
                .await
                .map_err(db_err)?;
        if matches!(existing_status.as_deref(), Some(s) if s != "deleted") {
            return Err(FoundryError::Conflict(format!(
                "ingot {:?} already exists",
                rec.name
            )));
        }
        sqlx::query(
            "INSERT OR REPLACE INTO ingots (name, version, status, blob_hash, body, updated_at)
             VALUES (?, ?, ?, ?, ?, ?)",
        )
        .bind(&rec.name)
        .bind(rec.version)
        .bind(&rec.status)
        .bind(&rec.blob_hash)
        .bind(&body)
        .bind(fmt_ts(rec.updated_at))
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        tx.commit().await.map_err(db_err)?;
        Ok(())
    }

    async fn load_ingot(&self, name: &str) -> Result<IngotRecord> {
        let row = sqlx::query(
            "SELECT name, version, status, blob_hash, body, updated_at FROM ingots WHERE name = ?",
        )
        .bind(name)
        .fetch_one(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(row_to_ingot(&row))
    }

    async fn list_ingots(&self) -> Result<Vec<IngotRecord>> {
        let rows = sqlx::query(
            "SELECT name, version, status, blob_hash, body, updated_at FROM ingots WHERE status != 'deleted'",
        )
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(rows.iter().map(row_to_ingot).collect())
    }

    async fn delete_ingot(&self, name: &str) -> Result<()> {
        sqlx::query("UPDATE ingots SET status = 'deleted', updated_at = ? WHERE name = ?")
            .bind(fmt_ts(Utc::now()))
            .bind(name)
            .execute(&self.pool)
            .await
            .map_err(db_err)?;
        Ok(())
    }

    async fn delete_ingot_if_version(&self, name: &str, expected_version: i32) -> Result<bool> {
        let res = sqlx::query(
            "UPDATE ingots SET status = 'deleted', updated_at = ? WHERE name = ? AND status != 'deleted' AND version = ?",
        )
        .bind(fmt_ts(Utc::now()))
        .bind(name)
        .bind(expected_version)
        .execute(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(res.rows_affected() > 0)
    }

    async fn restore_ingot_if_version(
        &self,
        prev: IngotRecord,
        expected_current_version: i32,
    ) -> Result<bool> {
        let body = serde_json::to_string(&prev.body).unwrap_or_else(|_| "{}".into());
        let res = sqlx::query(
            "UPDATE ingots SET version = ?, status = ?, blob_hash = ?, body = ?, updated_at = ?
             WHERE name = ? AND status != 'deleted' AND version = ?",
        )
        .bind(prev.version)
        .bind(&prev.status)
        .bind(&prev.blob_hash)
        .bind(&body)
        .bind(fmt_ts(prev.updated_at))
        .bind(&prev.name)
        .bind(expected_current_version)
        .execute(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(res.rows_affected() > 0)
    }

    async fn gc(&self, policy: RetentionPolicy) -> Result<usize> {
        let snap_cutoff = fmt_ts(policy.now - policy.intermediate_snapshot_ttl);
        let run_cutoff = fmt_ts(policy.now - policy.run_ttl);
        let mut tx = self.pool.begin().await.map_err(db_err)?;
        let r1 = sqlx::query(
            "DELETE FROM snapshots WHERE snapshotted_at < ? AND snapshot_seq < (
                SELECT MAX(s2.snapshot_seq) FROM snapshots s2 WHERE s2.run_id = snapshots.run_id
             )",
        )
        .bind(&snap_cutoff)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?
        .rows_affected();
        let r_orphans = sqlx::query(
            "DELETE FROM snapshots WHERE run_id IN (
                SELECT id FROM runs WHERE status IN ('failed', 'cancelled') AND completed_at IS NOT NULL AND completed_at < ?
             )",
        )
        .bind(&run_cutoff)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?
        .rows_affected();
        let r2 = sqlx::query(
            "DELETE FROM runs WHERE status IN ('failed', 'cancelled') AND completed_at IS NOT NULL AND completed_at < ?",
        )
        .bind(&run_cutoff)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?
        .rows_affected();
        tx.commit().await.map_err(db_err)?;
        Ok((r1 + r_orphans + r2) as usize)
    }

    async fn create_grant(&self, grant: Grant) -> Result<Grant> {
        let mut tx = self
            .pool
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(db_err)?;
        let grant = insert_grant_sqlite_tx(&mut tx, grant).await?;
        tx.commit().await.map_err(db_err)?;
        Ok(grant)
    }

    async fn create_grants_atomic(
        &self,
        parent: Grant,
        derived: Vec<Grant>,
    ) -> Result<(Grant, Vec<Grant>)> {
        let mut tx = self
            .pool
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(db_err)?;
        let p = insert_grant_sqlite_tx(&mut tx, parent).await?;
        let mut out = Vec::with_capacity(derived.len());
        for mut dg in derived {
            dg.derived_from = p.id.clone();
            out.push(insert_grant_sqlite_tx(&mut tx, dg).await?);
        }
        tx.commit().await.map_err(db_err)?;
        Ok((p, out))
    }

    async fn delete_grants_for_resource(
        &self,
        rt: ResourceType,
        stage: Stage,
        name: &str,
    ) -> Result<usize> {
        let res = sqlx::query(
            "DELETE FROM grants WHERE resource_type = ? AND stage = ? AND resource_name = ?",
        )
        .bind(rt.as_str())
        .bind(stage.as_str())
        .bind(name)
        .execute(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(res.rows_affected() as usize)
    }

    async fn revoke_grant(&self, id: &str, actor: &str) -> Result<()> {
        let mut tx = self
            .pool
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(db_err)?;
        let res = sqlx::query("DELETE FROM grants WHERE id = ?")
            .bind(id)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        if res.rows_affected() == 0 {
            return Err(FoundryError::NotFound(format!("grant {id:?} not found")));
        }
        sqlx::query("DELETE FROM grants WHERE derived_from = ?")
            .bind(id)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        sqlx::query(
            "INSERT INTO grant_audit (id, action, grant_id, actor, occurred_at, detail_json)
             VALUES (?, 'revoke', ?, ?, ?, '')",
        )
        .bind(format!(
            "aud-{}",
            &Uuid::new_v4().simple().to_string()[..12]
        ))
        .bind(id)
        .bind(actor)
        .bind(fmt_ts(Utc::now()))
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        tx.commit().await.map_err(db_err)?;
        Ok(())
    }

    async fn get_grant(&self, id: &str) -> Result<Grant> {
        let row = sqlx::query(
            "SELECT id, resource_type, stage, resource_name, grantee_type, grantee_id, role, granted_by, granted_at, derived_from
             FROM grants WHERE id = ?",
        )
        .bind(id)
        .fetch_one(&self.pool)
        .await
        .map_err(db_err)?;
        row_to_grant(&row)
    }

    async fn list_grants_for_resource(
        &self,
        rt: ResourceType,
        stage: Stage,
        name: &str,
    ) -> Result<Vec<Grant>> {
        let rows = sqlx::query(
            "SELECT id, resource_type, stage, resource_name, grantee_type, grantee_id, role, granted_by, granted_at, derived_from
             FROM grants WHERE resource_type = ? AND stage = ? AND resource_name = ?",
        )
        .bind(rt.as_str())
        .bind(stage.as_str())
        .bind(name)
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;
        rows.iter().map(row_to_grant).collect()
    }

    async fn list_grants_for_subject(
        &self,
        subject: &str,
        groups: &[String],
    ) -> Result<Vec<Grant>> {
        let rows = if groups.is_empty() {
            sqlx::query(
                "SELECT id, resource_type, stage, resource_name, grantee_type, grantee_id, role, granted_by, granted_at, derived_from
                 FROM grants WHERE grantee_type = 'user' AND grantee_id = ?",
            )
            .bind(subject)
            .fetch_all(&self.pool)
            .await
            .map_err(db_err)?
        } else {
            let placeholders = vec!["?"; groups.len()].join(", ");
            let sql = format!(
                "SELECT id, resource_type, stage, resource_name, grantee_type, grantee_id, role, granted_by, granted_at, derived_from
                 FROM grants
                 WHERE (grantee_type = 'user' AND grantee_id = ?)
                    OR (grantee_type = 'group' AND grantee_id IN ({placeholders}))"
            );
            let mut q = sqlx::query(&sql).bind(subject);
            for g in groups {
                q = q.bind(g);
            }
            q.fetch_all(&self.pool).await.map_err(db_err)?
        };
        rows.iter().map(row_to_grant).collect()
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
             FROM grants WHERE derived_from = ?",
        )
        .bind(parent_id)
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;
        rows.iter().map(row_to_grant).collect()
    }

    async fn append_grant_audit(&self, audit: GrantAudit) -> Result<()> {
        sqlx::query(
            "INSERT INTO grant_audit (id, action, grant_id, actor, occurred_at, detail_json) VALUES (?, ?, ?, ?, ?, ?)",
        )
        .bind(&audit.id)
        .bind(&audit.action)
        .bind(&audit.grant_id)
        .bind(&audit.actor)
        .bind(fmt_ts(audit.occurred_at))
        .bind(&audit.detail_json)
        .execute(&self.pool)
        .await
        .map_err(db_err)?;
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
        sqlx::query(
            "INSERT INTO groups (id, name, description, created_by, created_at) VALUES (?, ?, ?, ?, ?)",
        )
        .bind(&group.id)
        .bind(&group.name)
        .bind(&group.description)
        .bind(&group.created_by)
        .bind(fmt_ts(group.created_at))
        .execute(&self.pool)
        .await
        .map_err(|e| {
            if e.to_string().contains("UNIQUE") {
                FoundryError::Conflict(format!("group {:?} already exists", group.id))
            } else {
                db_err(e)
            }
        })?;
        Ok(group)
    }

    async fn get_group(&self, id: &str) -> Result<Group> {
        let row = sqlx::query(
            "SELECT id, name, description, created_by, created_at FROM groups WHERE id = ?",
        )
        .bind(id)
        .fetch_one(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(row_to_group(&row))
    }

    async fn delete_group(&self, id: &str) -> Result<()> {
        let mut tx = self.pool.begin().await.map_err(db_err)?;
        let res = sqlx::query("DELETE FROM groups WHERE id = ?")
            .bind(id)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        if res.rows_affected() == 0 {
            return Err(FoundryError::NotFound(format!("group {id:?} not found")));
        }
        sqlx::query("DELETE FROM group_members WHERE group_id = ?")
            .bind(id)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        sqlx::query("DELETE FROM grants WHERE grantee_type = 'group' AND grantee_id = ?")
            .bind(id)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        tx.commit().await.map_err(db_err)?;
        Ok(())
    }

    async fn list_groups(&self) -> Result<Vec<Group>> {
        let rows = sqlx::query("SELECT id, name, description, created_by, created_at FROM groups")
            .fetch_all(&self.pool)
            .await
            .map_err(db_err)?;
        Ok(rows.iter().map(row_to_group).collect())
    }

    async fn list_groups_for_subject(&self, subject: &str) -> Result<Vec<Group>> {
        let rows = sqlx::query(
            "SELECT g.id, g.name, g.description, g.created_by, g.created_at
             FROM groups g INNER JOIN group_members m ON g.id = m.group_id WHERE m.subject = ?",
        )
        .bind(subject)
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(rows.iter().map(row_to_group).collect())
    }

    async fn add_group_member(&self, member: GroupMember) -> Result<()> {
        let _ = self.get_group(&member.group_id).await?;
        sqlx::query(
            "INSERT OR IGNORE INTO group_members (group_id, subject, added_by, added_at) VALUES (?, ?, ?, ?)",
        )
        .bind(&member.group_id)
        .bind(&member.subject)
        .bind(&member.added_by)
        .bind(fmt_ts(member.added_at))
        .execute(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(())
    }

    async fn remove_group_member(&self, group_id: &str, subject: &str) -> Result<()> {
        sqlx::query("DELETE FROM group_members WHERE group_id = ? AND subject = ?")
            .bind(group_id)
            .bind(subject)
            .execute(&self.pool)
            .await
            .map_err(db_err)?;
        Ok(())
    }

    async fn list_group_members(&self, group_id: &str) -> Result<Vec<GroupMember>> {
        let _ = self.get_group(group_id).await?;
        let rows = sqlx::query(
            "SELECT group_id, subject, added_by, added_at FROM group_members WHERE group_id = ?",
        )
        .bind(group_id)
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(rows
            .into_iter()
            .map(|r| {
                let ts: String = r.get("added_at");
                GroupMember {
                    group_id: r.get("group_id"),
                    subject: r.get("subject"),
                    added_by: r.get("added_by"),
                    added_at: parse_ts(&ts),
                }
            })
            .collect())
    }

    async fn save_workspace(&self, ws: StagingWorkspace) -> Result<()> {
        let pol = serde_json::to_string(&ws.policy).unwrap_or_else(|_| "{}".into());
        sqlx::query(
            "INSERT OR REPLACE INTO workspaces (id, display, owner, created_at, policy, deleted_at)
             VALUES (?, ?, ?, ?, ?, ?)",
        )
        .bind(&ws.id)
        .bind(&ws.display)
        .bind(&ws.owner)
        .bind(fmt_ts(ws.created_at))
        .bind(&pol)
        .bind(ws.deleted_at.map(fmt_ts))
        .execute(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(())
    }

    async fn load_workspace(&self, id: &str) -> Result<StagingWorkspace> {
        let row = sqlx::query(
            "SELECT id, display, owner, created_at, policy, deleted_at FROM workspaces WHERE id = ? AND deleted_at IS NULL",
        )
        .bind(id)
        .fetch_one(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(row_to_workspace(&row))
    }

    async fn list_workspaces(&self) -> Result<Vec<StagingWorkspace>> {
        let rows = sqlx::query(
            "SELECT id, display, owner, created_at, policy, deleted_at FROM workspaces WHERE deleted_at IS NULL",
        )
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(rows.iter().map(row_to_workspace).collect())
    }

    async fn delete_workspace(&self, id: &str) -> Result<()> {
        let res = sqlx::query("UPDATE workspaces SET deleted_at = ? WHERE id = ?")
            .bind(fmt_ts(Utc::now()))
            .bind(id)
            .execute(&self.pool)
            .await
            .map_err(db_err)?;
        if res.rows_affected() == 0 {
            return Err(FoundryError::NotFound(format!(
                "workspace {id:?} not found"
            )));
        }
        Ok(())
    }

    async fn save_stage_policy(&self, policy: StagePolicy) -> Result<()> {
        let body = serde_json::to_string(&policy).unwrap_or_else(|_| "{}".into());
        sqlx::query("INSERT OR REPLACE INTO stage_policies (stage, body) VALUES (?, ?)")
            .bind(&policy.stage)
            .bind(&body)
            .execute(&self.pool)
            .await
            .map_err(db_err)?;
        Ok(())
    }

    async fn load_stage_policy(&self, stage: &str) -> Result<StagePolicy> {
        let row = sqlx::query("SELECT body FROM stage_policies WHERE stage = ?")
            .bind(stage)
            .fetch_one(&self.pool)
            .await
            .map_err(db_err)?;
        let body: String = row.get("body");
        serde_json::from_str(&body).map_err(|e| FoundryError::Storage(e.to_string()))
    }

    async fn save_workspace_ingot(&self, rec: WorkspaceIngotRecord) -> Result<()> {
        let body = serde_json::to_string(&rec.body).unwrap_or_else(|_| "{}".into());
        sqlx::query(
            "INSERT OR REPLACE INTO workspace_ingots (workspace, name, version, status, blob_hash, body, updated_at)
             VALUES (?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(&rec.workspace)
        .bind(&rec.name)
        .bind(rec.version)
        .bind(&rec.status)
        .bind(&rec.blob_hash)
        .bind(&body)
        .bind(fmt_ts(rec.updated_at))
        .execute(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(())
    }

    async fn load_workspace_ingot(
        &self,
        workspace: &str,
        name: &str,
    ) -> Result<WorkspaceIngotRecord> {
        let row = sqlx::query(
            "SELECT workspace, name, version, status, blob_hash, body, updated_at
             FROM workspace_ingots WHERE workspace = ? AND name = ?",
        )
        .bind(workspace)
        .bind(name)
        .fetch_one(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(row_to_ws_ingot(&row))
    }

    async fn list_workspace_ingots(&self, workspace: &str) -> Result<Vec<WorkspaceIngotRecord>> {
        let rows = sqlx::query(
            "SELECT workspace, name, version, status, blob_hash, body, updated_at
             FROM workspace_ingots WHERE workspace = ?",
        )
        .bind(workspace)
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(rows.iter().map(row_to_ws_ingot).collect())
    }

    async fn delete_workspace_ingot(&self, workspace: &str, name: &str) -> Result<()> {
        sqlx::query("DELETE FROM workspace_ingots WHERE workspace = ? AND name = ?")
            .bind(workspace)
            .bind(name)
            .execute(&self.pool)
            .await
            .map_err(db_err)?;
        Ok(())
    }

    async fn save_workspace_workflow(&self, rec: WorkspaceWorkflowRecord) -> Result<()> {
        let body = serde_json::to_string(&rec.body).unwrap_or_else(|_| "{}".into());
        sqlx::query(
            "INSERT OR REPLACE INTO workspace_workflows (workspace, name, version, hash, body, created_at)
             VALUES (?, ?, ?, ?, ?, ?)",
        )
        .bind(&rec.workspace)
        .bind(&rec.name)
        .bind(rec.version)
        .bind(&rec.hash)
        .bind(&body)
        .bind(fmt_ts(rec.created_at))
        .execute(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(())
    }

    async fn load_workspace_workflow(
        &self,
        workspace: &str,
        name: &str,
    ) -> Result<WorkspaceWorkflowRecord> {
        let row = sqlx::query(
            "SELECT workspace, name, version, hash, body, created_at
             FROM workspace_workflows WHERE workspace = ? AND name = ?",
        )
        .bind(workspace)
        .bind(name)
        .fetch_one(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(row_to_ws_workflow(&row))
    }

    async fn list_workspace_workflows(
        &self,
        workspace: &str,
    ) -> Result<Vec<WorkspaceWorkflowRecord>> {
        let rows = sqlx::query(
            "SELECT workspace, name, version, hash, body, created_at
             FROM workspace_workflows WHERE workspace = ?",
        )
        .bind(workspace)
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(rows.iter().map(row_to_ws_workflow).collect())
    }

    async fn delete_workspace_workflow(&self, workspace: &str, name: &str) -> Result<()> {
        sqlx::query("DELETE FROM workspace_workflows WHERE workspace = ? AND name = ?")
            .bind(workspace)
            .bind(name)
            .execute(&self.pool)
            .await
            .map_err(db_err)?;
        Ok(())
    }

    async fn save_workspace_schedule(&self, rec: WorkspaceScheduleRecord) -> Result<()> {
        let body = serde_json::to_string(&rec.body).unwrap_or_else(|_| "{}".into());
        sqlx::query(
            "INSERT OR REPLACE INTO workspace_schedules (workspace, name, version, body, updated_at)
             VALUES (?, ?, ?, ?, ?)",
        )
        .bind(&rec.workspace)
        .bind(&rec.name)
        .bind(rec.version)
        .bind(&body)
        .bind(fmt_ts(rec.updated_at))
        .execute(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(())
    }

    async fn load_workspace_schedule(
        &self,
        workspace: &str,
        name: &str,
    ) -> Result<WorkspaceScheduleRecord> {
        let row = sqlx::query(
            "SELECT workspace, name, version, body, updated_at
             FROM workspace_schedules WHERE workspace = ? AND name = ?",
        )
        .bind(workspace)
        .bind(name)
        .fetch_one(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(row_to_ws_schedule(&row))
    }

    async fn list_workspace_schedules(
        &self,
        workspace: &str,
    ) -> Result<Vec<WorkspaceScheduleRecord>> {
        let rows = sqlx::query(
            "SELECT workspace, name, version, body, updated_at
             FROM workspace_schedules WHERE workspace = ?",
        )
        .bind(workspace)
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(rows.iter().map(row_to_ws_schedule).collect())
    }

    async fn delete_workspace_schedule(&self, workspace: &str, name: &str) -> Result<()> {
        sqlx::query("DELETE FROM workspace_schedules WHERE workspace = ? AND name = ?")
            .bind(workspace)
            .bind(name)
            .execute(&self.pool)
            .await
            .map_err(db_err)?;
        Ok(())
    }

    async fn publish_workflow(
        &self,
        req: PublishRequest,
        manifest: PublishManifest,
    ) -> Result<PublishRecord> {
        let mut tx = self
            .pool
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(db_err)?;
        let active_ver: i32 =
            sqlx::query_scalar("SELECT version FROM workflow_heads WHERE name = ?")
                .bind(&req.workflow_name)
                .fetch_optional(&mut *tx)
                .await
                .map_err(db_err)?
                .unwrap_or(0);
        if req.expect_target_version >= 0 && active_ver != req.expect_target_version {
            return Err(FoundryError::Conflict(
                "version conflict: prod is ahead of expected target".into(),
            ));
        }
        let hist_max: Option<i32> =
            sqlx::query_scalar("SELECT MAX(version) FROM workflow_defs WHERE name = ?")
                .bind(&req.workflow_name)
                .fetch_one(&mut *tx)
                .await
                .map_err(db_err)?;
        let target_version = active_ver.max(hist_max.unwrap_or(0)) + 1;
        let now = Utc::now();
        let now_str = fmt_ts(now);

        // Pre-validate per-ingot active existence expectations atomically under
        // BEGIN IMMEDIATE so concurrent publishes cannot slip an unauthorized
        // ingot creation/deletion between authorization and commit.
        for (ing_name, expected_exists) in &req.expected_ingot_existence {
            let status: Option<String> =
                sqlx::query_scalar("SELECT status FROM ingots WHERE name = ?")
                    .bind(ing_name)
                    .fetch_optional(&mut *tx)
                    .await
                    .map_err(db_err)?;
            let actual_exists = status.as_deref().map(|s| s != "deleted").unwrap_or(false);
            if actual_exists != *expected_exists {
                return Err(FoundryError::Conflict(format!(
                    "ingot {ing_name:?} existence changed concurrently (expected active={expected_exists}, actual={actual_exists})"
                )));
            }
        }

        // Pre-validate per-schedule existence expectations atomically under
        // BEGIN IMMEDIATE before any writes.
        for (sched_id, expected_exists) in &req.expected_schedule_existence {
            let exists: Option<i32> = sqlx::query_scalar("SELECT 1 FROM schedules WHERE id = ?")
                .bind(sched_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(db_err)?;
            let actual_exists = exists.is_some();
            if actual_exists != *expected_exists {
                return Err(FoundryError::Conflict(format!(
                    "schedule {sched_id:?} existence changed concurrently (expected exists={expected_exists}, actual={actual_exists})"
                )));
            }
        }

        // Pre-validate schedule uniqueness, name uniqueness, and ownership before any writes.
        let prepared_schedules = manifest.prepare_unique_schedules(&req.actor, now)?;
        let manifest_ids: std::collections::HashSet<&str> =
            prepared_schedules.iter().map(|s| s.id.as_str()).collect();
        let mut seen_names = std::collections::HashSet::new();
        for sched in &prepared_schedules {
            if !seen_names.insert(sched.name.clone()) {
                return Err(FoundryError::Conflict(format!(
                    "duplicate schedule name {:?} in publish manifest",
                    sched.name
                )));
            }
            let existing_ws: Option<String> =
                sqlx::query_scalar("SELECT workspace FROM schedules WHERE id = ?")
                    .bind(&sched.id)
                    .fetch_optional(&mut *tx)
                    .await
                    .map_err(db_err)?;
            if let Some(owner_ws) = existing_ws
                && owner_ws != sched.workspace
            {
                return Err(FoundryError::Conflict(format!(
                    "schedule {:?} is owned by a different workspace ({owner_ws:?})",
                    sched.id
                )));
            }
            let name_holders: Vec<String> =
                sqlx::query_scalar("SELECT id FROM schedules WHERE name = ?")
                    .bind(&sched.name)
                    .fetch_all(&mut *tx)
                    .await
                    .map_err(db_err)?;
            if name_holders
                .iter()
                .any(|holder_id| !manifest_ids.contains(holder_id.as_str()))
            {
                return Err(FoundryError::Conflict(format!(
                    "schedule {:?} already exists",
                    sched.name
                )));
            }
        }

        for ing in &manifest.ingots {
            let body = serde_json::to_string(&ing.body).unwrap_or_else(|_| "{}".into());
            sqlx::query(
                "INSERT INTO ingots (name, version, status, blob_hash, body, updated_at)
                 VALUES (?, 1, 'active', ?, ?, ?)
                 ON CONFLICT(name) DO UPDATE SET
                   version = CASE WHEN ingots.status = 'deleted' THEN 1 ELSE ingots.version + 1 END,
                   status = 'active',
                   blob_hash = excluded.blob_hash,
                   body = excluded.body,
                   updated_at = excluded.updated_at",
            )
            .bind(&ing.name)
            .bind(&ing.blob_hash)
            .bind(&body)
            .bind(&now_str)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        }

        for sched in &prepared_schedules {
            let input = serde_json::to_string(&sched.input).unwrap_or_else(|_| "null".into());
            let retry = sched
                .retry_policy
                .as_ref()
                .and_then(|v| serde_json::to_string(v).ok());
            match req.expected_schedule_existence.get(&sched.id) {
                Some(false) => {
                    sqlx::query(
                        "INSERT INTO schedules (id, name, ingot, cron, input, owner, enabled, timezone, retry_policy, next_run_at, created_at, updated_at, workspace)
                         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    )
                    .bind(&sched.id)
                    .bind(&sched.name)
                    .bind(&sched.ingot)
                    .bind(&sched.cron)
                    .bind(&input)
                    .bind(&sched.owner)
                    .bind(if sched.enabled { 1 } else { 0 })
                    .bind(&sched.timezone)
                    .bind(retry)
                    .bind(fmt_ts(sched.next_run_at))
                    .bind(fmt_ts(sched.created_at))
                    .bind(&now_str)
                    .bind(&sched.workspace)
                    .execute(&mut *tx)
                    .await
                    .map_err(|e| {
                        if e.to_string().contains("UNIQUE") {
                            FoundryError::Conflict(format!(
                                "schedule {:?} was created concurrently",
                                sched.id
                            ))
                        } else {
                            db_err(e)
                        }
                    })?;
                }
                Some(true) => {
                    let res = sqlx::query(
                        "UPDATE schedules
                         SET name = ?, ingot = ?, cron = ?, input = ?, owner = ?, enabled = ?,
                             timezone = ?, retry_policy = ?, next_run_at = ?, updated_at = ?
                         WHERE id = ? AND workspace = ?",
                    )
                    .bind(&sched.name)
                    .bind(&sched.ingot)
                    .bind(&sched.cron)
                    .bind(&input)
                    .bind(&sched.owner)
                    .bind(if sched.enabled { 1 } else { 0 })
                    .bind(&sched.timezone)
                    .bind(retry)
                    .bind(fmt_ts(sched.next_run_at))
                    .bind(&now_str)
                    .bind(&sched.id)
                    .bind(&sched.workspace)
                    .execute(&mut *tx)
                    .await
                    .map_err(db_err)?;
                    if res.rows_affected() == 0 {
                        return Err(FoundryError::Conflict(format!(
                            "schedule {:?} changed concurrently or belongs to a different workspace",
                            sched.id
                        )));
                    }
                }
                None => {
                    sqlx::query(
                        "INSERT OR REPLACE INTO schedules (id, name, ingot, cron, input, owner, enabled, timezone, retry_policy, next_run_at, created_at, updated_at, workspace)
                         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    )
                    .bind(&sched.id)
                    .bind(&sched.name)
                    .bind(&sched.ingot)
                    .bind(&sched.cron)
                    .bind(&input)
                    .bind(&sched.owner)
                    .bind(if sched.enabled { 1 } else { 0 })
                    .bind(&sched.timezone)
                    .bind(retry)
                    .bind(fmt_ts(sched.next_run_at))
                    .bind(fmt_ts(sched.created_at))
                    .bind(&now_str)
                    .bind(&sched.workspace)
                    .execute(&mut *tx)
                    .await
                    .map_err(db_err)?;
                }
            }
        }

        let wf_body =
            serde_json::to_string(&manifest.workflow.body).unwrap_or_else(|_| "{}".into());
        let wf_hash = def_record_hash(&req.workflow_name, target_version, wf_body.as_bytes());
        sqlx::query("DELETE FROM deleted_workflow_defs WHERE name = ?")
            .bind(&req.workflow_name)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        sqlx::query(
            "INSERT OR REPLACE INTO workflow_defs (hash, name, version, body, created_at)
             VALUES (?, ?, ?, ?, ?)",
        )
        .bind(&wf_hash)
        .bind(&req.workflow_name)
        .bind(target_version)
        .bind(&wf_body)
        .bind(&now_str)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        sqlx::query(
            "INSERT OR REPLACE INTO workflow_heads (name, def_hash, version) VALUES (?, ?, ?)",
        )
        .bind(&req.workflow_name)
        .bind(&wf_hash)
        .bind(target_version)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;

        let rec = PublishRecord {
            id: format!("pub-{}", &Uuid::new_v4().simple().to_string()[..16]),
            workspace: req.workspace,
            workflow_name: req.workflow_name,
            target_stage: "prod".into(),
            actor: req.actor,
            bundle_hash: manifest.bundle_hash.clone(),
            manifest: serde_json::to_value(&manifest).unwrap_or(serde_json::Value::Null),
            created_at: now,
            target_version,
            kind: "publish".into(),
        };
        let mf_str = serde_json::to_string(&rec.manifest).unwrap_or_else(|_| "null".into());
        sqlx::query(
            "INSERT INTO publishes (id, workspace, workflow_name, target_stage, actor, bundle_hash, manifest, created_at, target_version, kind)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(&rec.id)
        .bind(&rec.workspace)
        .bind(&rec.workflow_name)
        .bind(&rec.target_stage)
        .bind(&rec.actor)
        .bind(&rec.bundle_hash)
        .bind(&mf_str)
        .bind(&now_str)
        .bind(rec.target_version)
        .bind(&rec.kind)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;

        // Atomically insert creator ownership grants alongside published resources.
        for g in req.creator_grants {
            insert_grant_sqlite_tx(&mut tx, g).await?;
        }

        tx.commit().await.map_err(db_err)?;
        Ok(rec)
    }

    async fn rollback_workflow(&self, req: RollbackRequest) -> Result<PublishRecord> {
        let mut tx = self
            .pool
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(db_err)?;
        if let Some(exp) = req.expect_current_version {
            let active_ver: i32 =
                sqlx::query_scalar("SELECT version FROM workflow_heads WHERE name = ?")
                    .bind(&req.workflow_name)
                    .fetch_optional(&mut *tx)
                    .await
                    .map_err(db_err)?
                    .unwrap_or(0);
            if active_ver != exp {
                return Err(FoundryError::Conflict(format!(
                    "rollback version conflict for {:?}: expected current version {exp}, found {active_ver}",
                    req.workflow_name
                )));
            }
        }
        let row = sqlx::query(
            "SELECT id, workspace, workflow_name, target_stage, actor, bundle_hash, manifest, created_at, target_version, kind
             FROM publishes WHERE workflow_name = ? AND target_version = ? LIMIT 1",
        )
        .bind(&req.workflow_name)
        .bind(req.to_version)
        .fetch_one(&mut *tx)
        .await
        .map_err(db_err)?;
        let target = row_to_publish(&row);
        let mf: PublishManifest = serde_json::from_value(target.manifest.clone()).map_err(|e| {
            FoundryError::Storage(format!(
                "corrupt publish manifest for {:?} v{}: {e}",
                req.workflow_name, req.to_version
            ))
        })?;
        let cur: Option<i32> =
            sqlx::query_scalar("SELECT MAX(version) FROM workflow_defs WHERE name = ?")
                .bind(&req.workflow_name)
                .fetch_one(&mut *tx)
                .await
                .map_err(db_err)?;
        let next_ver = cur.unwrap_or(0) + 1;
        let now = Utc::now();
        let now_str = fmt_ts(now);

        // Pre-validate per-schedule existence expectations before mutating ingots/workflow/schedules.
        for (sched_id, expected_exists) in &req.expected_schedule_existence {
            let exists: Option<i32> = sqlx::query_scalar("SELECT 1 FROM schedules WHERE id = ?")
                .bind(sched_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(db_err)?;
            let actual_exists = exists.is_some();
            if actual_exists != *expected_exists {
                return Err(FoundryError::Conflict(format!(
                    "schedule {sched_id:?} existence changed concurrently (expected exists={expected_exists}, actual={actual_exists})"
                )));
            }
        }

        // Pre-validate schedule uniqueness, name uniqueness, and ownership before mutating ingots/workflow/schedules.
        let prepared_schedules = mf.prepare_unique_schedules(&req.actor, now)?;
        let manifest_ids: std::collections::HashSet<&str> =
            prepared_schedules.iter().map(|s| s.id.as_str()).collect();
        let mut seen_names = std::collections::HashSet::new();
        for sched in &prepared_schedules {
            if !seen_names.insert(sched.name.clone()) {
                return Err(FoundryError::Conflict(format!(
                    "duplicate schedule name {:?} in rollback manifest",
                    sched.name
                )));
            }
            let existing_ws: Option<String> =
                sqlx::query_scalar("SELECT workspace FROM schedules WHERE id = ?")
                    .bind(&sched.id)
                    .fetch_optional(&mut *tx)
                    .await
                    .map_err(db_err)?;
            if let Some(owner_ws) = existing_ws
                && owner_ws != sched.workspace
            {
                return Err(FoundryError::Conflict(format!(
                    "schedule {:?} is owned by a different workspace ({owner_ws:?})",
                    sched.id
                )));
            }
            let name_holders: Vec<String> =
                sqlx::query_scalar("SELECT id FROM schedules WHERE name = ?")
                    .bind(&sched.name)
                    .fetch_all(&mut *tx)
                    .await
                    .map_err(db_err)?;
            if name_holders
                .iter()
                .any(|holder_id| !manifest_ids.contains(holder_id.as_str()))
            {
                return Err(FoundryError::Conflict(format!(
                    "schedule {:?} already exists",
                    sched.name
                )));
            }
        }

        for ing in &mf.ingots {
            let body = serde_json::to_string(&ing.body).unwrap_or_else(|_| "{}".into());
            sqlx::query(
                "INSERT INTO ingots (name, version, status, blob_hash, body, updated_at)
                 VALUES (?, 1, 'active', ?, ?, ?)
                 ON CONFLICT(name) DO UPDATE SET
                   version = CASE WHEN ingots.status = 'deleted' THEN 1 ELSE ingots.version + 1 END,
                   status = 'active',
                   blob_hash = excluded.blob_hash,
                   body = excluded.body,
                   updated_at = excluded.updated_at",
            )
            .bind(&ing.name)
            .bind(&ing.blob_hash)
            .bind(&body)
            .bind(&now_str)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        }

        for sched in &prepared_schedules {
            let input = serde_json::to_string(&sched.input).unwrap_or_else(|_| "null".into());
            let retry = sched
                .retry_policy
                .as_ref()
                .and_then(|v| serde_json::to_string(v).ok());
            match req.expected_schedule_existence.get(&sched.id) {
                Some(false) => {
                    sqlx::query(
                        "INSERT INTO schedules (id, name, ingot, cron, input, owner, enabled, timezone, retry_policy, next_run_at, created_at, updated_at, workspace)
                         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    )
                    .bind(&sched.id)
                    .bind(&sched.name)
                    .bind(&sched.ingot)
                    .bind(&sched.cron)
                    .bind(&input)
                    .bind(&sched.owner)
                    .bind(if sched.enabled { 1 } else { 0 })
                    .bind(&sched.timezone)
                    .bind(retry)
                    .bind(fmt_ts(sched.next_run_at))
                    .bind(fmt_ts(sched.created_at))
                    .bind(&now_str)
                    .bind(&sched.workspace)
                    .execute(&mut *tx)
                    .await
                    .map_err(|e| {
                        if e.to_string().contains("UNIQUE") {
                            FoundryError::Conflict(format!(
                                "schedule {:?} was created concurrently",
                                sched.id
                            ))
                        } else {
                            db_err(e)
                        }
                    })?;
                }
                Some(true) => {
                    let res = sqlx::query(
                        "UPDATE schedules
                         SET name = ?, ingot = ?, cron = ?, input = ?, owner = ?, enabled = ?,
                             timezone = ?, retry_policy = ?, next_run_at = ?, updated_at = ?
                         WHERE id = ? AND workspace = ?",
                    )
                    .bind(&sched.name)
                    .bind(&sched.ingot)
                    .bind(&sched.cron)
                    .bind(&input)
                    .bind(&sched.owner)
                    .bind(if sched.enabled { 1 } else { 0 })
                    .bind(&sched.timezone)
                    .bind(retry)
                    .bind(fmt_ts(sched.next_run_at))
                    .bind(&now_str)
                    .bind(&sched.id)
                    .bind(&sched.workspace)
                    .execute(&mut *tx)
                    .await
                    .map_err(db_err)?;
                    if res.rows_affected() == 0 {
                        return Err(FoundryError::Conflict(format!(
                            "schedule {:?} changed concurrently or belongs to a different workspace",
                            sched.id
                        )));
                    }
                }
                None => {
                    sqlx::query(
                        "INSERT OR REPLACE INTO schedules (id, name, ingot, cron, input, owner, enabled, timezone, retry_policy, next_run_at, created_at, updated_at, workspace)
                         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    )
                    .bind(&sched.id)
                    .bind(&sched.name)
                    .bind(&sched.ingot)
                    .bind(&sched.cron)
                    .bind(&input)
                    .bind(&sched.owner)
                    .bind(if sched.enabled { 1 } else { 0 })
                    .bind(&sched.timezone)
                    .bind(retry)
                    .bind(fmt_ts(sched.next_run_at))
                    .bind(fmt_ts(sched.created_at))
                    .bind(&now_str)
                    .bind(&sched.workspace)
                    .execute(&mut *tx)
                    .await
                    .map_err(db_err)?;
                }
            }
        }

        let wf_body = serde_json::to_string(&mf.workflow.body).unwrap_or_else(|_| "{}".into());
        let wf_hash = def_record_hash(&req.workflow_name, next_ver, wf_body.as_bytes());
        sqlx::query("DELETE FROM deleted_workflow_defs WHERE name = ?")
            .bind(&req.workflow_name)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        sqlx::query(
            "INSERT OR REPLACE INTO workflow_defs (hash, name, version, body, created_at) VALUES (?, ?, ?, ?, ?)",
        )
        .bind(&wf_hash)
        .bind(&req.workflow_name)
        .bind(next_ver)
        .bind(&wf_body)
        .bind(&now_str)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        sqlx::query(
            "INSERT OR REPLACE INTO workflow_heads (name, def_hash, version) VALUES (?, ?, ?)",
        )
        .bind(&req.workflow_name)
        .bind(&wf_hash)
        .bind(next_ver)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;

        let rec = PublishRecord {
            id: format!("pub-{}", &Uuid::new_v4().simple().to_string()[..16]),
            workspace: target.workspace,
            workflow_name: req.workflow_name,
            target_stage: "prod".into(),
            actor: req.actor,
            bundle_hash: target.bundle_hash,
            manifest: target.manifest,
            created_at: now,
            target_version: next_ver,
            kind: "rollback".into(),
        };
        let mf_str = serde_json::to_string(&rec.manifest).unwrap_or_else(|_| "null".into());
        sqlx::query(
            "INSERT INTO publishes (id, workspace, workflow_name, target_stage, actor, bundle_hash, manifest, created_at, target_version, kind)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(&rec.id)
        .bind(&rec.workspace)
        .bind(&rec.workflow_name)
        .bind(&rec.target_stage)
        .bind(&rec.actor)
        .bind(&rec.bundle_hash)
        .bind(&mf_str)
        .bind(&now_str)
        .bind(rec.target_version)
        .bind(&rec.kind)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        for g in req.creator_grants {
            insert_grant_sqlite_tx(&mut tx, g).await?;
        }
        tx.commit().await.map_err(db_err)?;
        Ok(rec)
    }

    async fn list_publishes(&self, workflow: &str) -> Result<Vec<PublishRecord>> {
        let rows = if workflow.is_empty() {
            sqlx::query(
                "SELECT id, workspace, workflow_name, target_stage, actor, bundle_hash, manifest, created_at, target_version, kind
                 FROM publishes ORDER BY created_at ASC",
            )
            .fetch_all(&self.pool)
            .await
            .map_err(db_err)?
        } else {
            sqlx::query(
                "SELECT id, workspace, workflow_name, target_stage, actor, bundle_hash, manifest, created_at, target_version, kind
                 FROM publishes WHERE workflow_name = ? ORDER BY created_at ASC",
            )
            .bind(workflow)
            .fetch_all(&self.pool)
            .await
            .map_err(db_err)?
        };
        Ok(rows.iter().map(row_to_publish).collect())
    }

    async fn claim_pending_run(&self, run_id: &str, pod_id: &str, ttl: Duration) -> Result<bool> {
        let until = fmt_ts(
            Utc::now() + chrono::Duration::from_std(ttl).unwrap_or(chrono::Duration::seconds(30)),
        );
        let res = sqlx::query(
            "UPDATE runs SET status = 'running', owner_pod = ?, lease_until = ?
             WHERE id = ? AND status = 'pending'",
        )
        .bind(pod_id)
        .bind(&until)
        .bind(run_id)
        .execute(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(res.rows_affected() == 1)
    }

    async fn claim_run_lease(&self, run_id: &str, pod_id: &str, ttl: Duration) -> Result<bool> {
        let mut tx = self
            .pool
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(db_err)?;
        let now = fmt_ts(Utc::now());
        let until = fmt_ts(
            Utc::now() + chrono::Duration::from_std(ttl).unwrap_or(chrono::Duration::seconds(30)),
        );
        // Reject ANY unexpired lease (including same-pod) so two drivers on one
        // pod cannot concurrently hold ownership of the same run.
        let res = sqlx::query(
            "UPDATE runs SET owner_pod = ?, lease_until = ?
             WHERE id = ? AND (owner_pod = '' OR lease_until IS NULL OR lease_until <= ?)",
        )
        .bind(pod_id)
        .bind(&until)
        .bind(run_id)
        .bind(&now)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        tx.commit().await.map_err(db_err)?;
        Ok(res.rows_affected() == 1)
    }

    async fn renew_run_lease(&self, run_id: &str, pod_id: &str, ttl: Duration) -> Result<bool> {
        let mut tx = self
            .pool
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(db_err)?;
        let now_dt = Utc::now();
        let now = fmt_ts(now_dt);
        let until = fmt_ts(
            now_dt + chrono::Duration::from_std(ttl).unwrap_or(chrono::Duration::seconds(30)),
        );
        let res = sqlx::query(
            "UPDATE runs SET lease_until = ? WHERE id = ? AND owner_pod = ? AND (lease_until IS NULL OR lease_until > ?)",
        )
        .bind(&until)
        .bind(run_id)
        .bind(pod_id)
        .bind(&now)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        tx.commit().await.map_err(db_err)?;
        Ok(res.rows_affected() == 1)
    }

    async fn release_run_lease(&self, run_id: &str, pod_id: &str) -> Result<()> {
        sqlx::query(
            "UPDATE runs
             SET owner_pod = '', lease_until = NULL,
                 status = CASE WHEN status = 'running' THEN 'pending' ELSE status END
             WHERE id = ? AND owner_pod = ?",
        )
        .bind(run_id)
        .bind(pod_id)
        .execute(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(())
    }

    async fn release_all_run_leases(&self, pod_id: &str) -> Result<()> {
        let prefix = format!("{pod_id}:");
        sqlx::query(
            "UPDATE runs
             SET owner_pod = '', lease_until = NULL,
                 status = CASE WHEN status = 'running' THEN 'pending' ELSE status END
             WHERE owner_pod = ? OR substr(owner_pod, 1, length(?)) = ?",
        )
        .bind(pod_id)
        .bind(&prefix)
        .bind(&prefix)
        .execute(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(())
    }

    async fn list_claimable_runs(&self) -> Result<Vec<String>> {
        let now = fmt_ts(Utc::now());
        let rows = sqlx::query(
            "SELECT id FROM runs WHERE status = 'pending' OR (status = 'running' AND (lease_until IS NULL OR lease_until <= ?))",
        )
        .bind(&now)
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(rows.into_iter().map(|r| r.get("id")).collect())
    }

    async fn reap_expired_runs(&self) -> Result<usize> {
        let now = fmt_ts(Utc::now());
        let res = sqlx::query(
            "UPDATE runs SET status = 'pending', owner_pod = '', lease_until = NULL
             WHERE status = 'running' AND lease_until IS NOT NULL AND lease_until <= ?",
        )
        .bind(&now)
        .execute(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(res.rows_affected() as usize)
    }

    async fn request_pause(&self, run_id: &str) -> Result<()> {
        sqlx::query("UPDATE runs SET pause_requested = 1 WHERE id = ?")
            .bind(run_id)
            .execute(&self.pool)
            .await
            .map_err(db_err)?;
        Ok(())
    }

    async fn request_cancel(&self, run_id: &str) -> Result<()> {
        sqlx::query("UPDATE runs SET cancel_requested = 1 WHERE id = ?")
            .bind(run_id)
            .execute(&self.pool)
            .await
            .map_err(db_err)?;
        Ok(())
    }

    async fn clear_steering(&self, run_id: &str) -> Result<()> {
        sqlx::query("UPDATE runs SET pause_requested = 0 WHERE id = ?")
            .bind(run_id)
            .execute(&self.pool)
            .await
            .map_err(db_err)?;
        Ok(())
    }

    async fn get_steering(&self, run_id: &str) -> Result<SteeringFlags> {
        let row = sqlx::query("SELECT pause_requested, cancel_requested FROM runs WHERE id = ?")
            .bind(run_id)
            .fetch_optional(&self.pool)
            .await
            .map_err(db_err)?;
        Ok(match row {
            Some(r) => SteeringFlags {
                pause_requested: r.get::<i32, _>("pause_requested") != 0,
                cancel_requested: r.get::<i32, _>("cancel_requested") != 0,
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
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(&req.id)
        .bind(&req.ingot)
        .bind(&req.input)
        .bind(&req.schedule_id)
        .bind(fmt_ts(req.enqueued_at))
        .bind(fmt_ts(req.not_before))
        .bind(req.attempts)
        .bind(req.max_attempts)
        .bind(req.backoff_ms)
        .bind(&req.owner_pod)
        .bind(req.owner_lease_to.map(fmt_ts))
        .bind(&req.claim_token)
        .execute(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(())
    }

    async fn claim_invocation(
        &self,
        pod_id: &str,
        ttl: Duration,
    ) -> Result<Option<InvocationRequest>> {
        let mut tx = self
            .pool
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(db_err)?;
        let now_dt = Utc::now();
        let now = fmt_ts(now_dt);

        // Transition exhausted requests (expired lease or unclaimed with attempts >= max_attempts)
        // into terminal failed schedule history so they cannot loop forever.
        let exhausted = sqlx::query(
            "SELECT id, schedule_id, attempts, max_attempts
             FROM invocation_requests
             WHERE max_attempts > 0 AND attempts >= max_attempts
               AND (owner_pod = '' OR owner_lease_to IS NULL OR owner_lease_to <= ?)",
        )
        .bind(&now)
        .fetch_all(&mut *tx)
        .await
        .map_err(db_err)?;
        for ex in exhausted {
            let ex_id: String = ex.get("id");
            let sched_id: String = ex.get("schedule_id");
            let max_att: i32 = ex.get("max_attempts");
            sqlx::query("DELETE FROM invocation_requests WHERE id = ?")
                .bind(&ex_id)
                .execute(&mut *tx)
                .await
                .map_err(db_err)?;
            if !sched_id.is_empty() {
                sqlx::query(
                    "INSERT INTO schedule_runs (id, schedule_id, status, started_at, duration_ms, output, error)
                     VALUES (?, ?, 'failed', ?, 0, NULL, ?)",
                )
                .bind(format!("srun-{}", &Uuid::new_v4().simple().to_string()[..12]))
                .bind(&sched_id)
                .bind(&now)
                .bind(format!("max_attempts ({max_att}) exhausted"))
                .execute(&mut *tx)
                .await
                .map_err(db_err)?;
            }
        }

        let row = sqlx::query(
            "SELECT id, ingot, input, schedule_id, enqueued_at, not_before, attempts, max_attempts, backoff_ms, owner_pod, owner_lease_to
             FROM invocation_requests
             WHERE not_before <= ?
               AND (max_attempts <= 0 OR attempts < max_attempts)
               AND (owner_pod = '' OR owner_lease_to IS NULL OR owner_lease_to <= ?)
             ORDER BY enqueued_at ASC LIMIT 1",
        )
        .bind(&now)
        .bind(&now)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;
        let Some(r) = row else {
            tx.commit().await.map_err(db_err)?;
            return Ok(None);
        };
        let id: String = r.get("id");
        let until =
            now_dt + chrono::Duration::from_std(ttl).unwrap_or(chrono::Duration::seconds(30));
        let attempts: i32 = r.get::<i32, _>("attempts") + 1;
        let token = format!("clm-{}", &Uuid::new_v4().simple().to_string()[..16]);
        sqlx::query(
            "UPDATE invocation_requests SET owner_pod = ?, owner_lease_to = ?, attempts = ?, claim_token = ? WHERE id = ?",
        )
        .bind(pod_id)
        .bind(fmt_ts(until))
        .bind(attempts)
        .bind(&token)
        .bind(&id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        tx.commit().await.map_err(db_err)?;
        Ok(Some(InvocationRequest {
            id,
            ingot: r.get("ingot"),
            input: r.get("input"),
            schedule_id: r.get("schedule_id"),
            enqueued_at: parse_ts(&r.get::<String, _>("enqueued_at")),
            not_before: parse_ts(&r.get::<String, _>("not_before")),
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
        let mut tx = self
            .pool
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(db_err)?;
        let now_dt = Utc::now();
        let now = fmt_ts(now_dt);
        let until = fmt_ts(
            now_dt + chrono::Duration::from_std(ttl).unwrap_or(chrono::Duration::seconds(30)),
        );
        let res = sqlx::query(
            "UPDATE invocation_requests SET owner_lease_to = ?
             WHERE id = ? AND owner_pod = ? AND claim_token = ? AND owner_lease_to IS NOT NULL AND owner_lease_to > ?",
        )
        .bind(&until)
        .bind(request_id)
        .bind(pod_id)
        .bind(claim_token)
        .bind(&now)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        tx.commit().await.map_err(db_err)?;
        Ok(res.rows_affected() == 1)
    }

    async fn complete_invocation(&self, res: InvocationResult, claim_token: &str) -> Result<bool> {
        let mut tx = self
            .pool
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(db_err)?;
        let del = sqlx::query("DELETE FROM invocation_requests WHERE id = ? AND claim_token = ?")
            .bind(&res.request_id)
            .bind(claim_token)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        if del.rows_affected() == 0 {
            return Ok(false);
        }
        if !res.schedule_id.is_empty() {
            let output = res
                .output
                .as_ref()
                .and_then(|v| serde_json::to_string(v).ok());
            sqlx::query(
                "INSERT INTO schedule_runs (id, schedule_id, status, started_at, duration_ms, output, error)
                 VALUES (?, ?, ?, ?, ?, ?, ?)",
            )
            .bind(format!("srun-{}", &Uuid::new_v4().simple().to_string()[..12]))
            .bind(&res.schedule_id)
            .bind(&res.status)
            .bind(fmt_ts(res.started_at))
            .bind(res.duration_ms)
            .bind(output)
            .bind(&res.error)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        }
        tx.commit().await.map_err(db_err)?;
        Ok(true)
    }

    async fn fail_invocation(
        &self,
        request_id: &str,
        claim_token: &str,
        _err_msg: &str,
        retry_after: Duration,
    ) -> Result<bool> {
        let nb = fmt_ts(
            Utc::now()
                + chrono::Duration::from_std(retry_after).unwrap_or(chrono::Duration::seconds(2)),
        );
        let res = sqlx::query(
            "UPDATE invocation_requests
             SET owner_pod = '', owner_lease_to = NULL, claim_token = '', not_before = ?
             WHERE id = ? AND claim_token = ?",
        )
        .bind(&nb)
        .bind(request_id)
        .bind(claim_token)
        .execute(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(res.rows_affected() == 1)
    }

    async fn dispatch_schedule_occurrence(
        &self,
        schedule_id: &str,
        expected_next_run: DateTime<Utc>,
        new_next_run: DateTime<Utc>,
        req: Option<InvocationRequest>,
    ) -> Result<bool> {
        let mut tx = self
            .pool
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(db_err)?;
        let res = sqlx::query(
            "UPDATE schedules SET next_run_at = ?, updated_at = ?
             WHERE id = ? AND enabled = 1 AND next_run_at = ?",
        )
        .bind(fmt_ts(new_next_run))
        .bind(fmt_ts(Utc::now()))
        .bind(schedule_id)
        .bind(fmt_ts(expected_next_run))
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        if res.rows_affected() != 1 {
            return Ok(false);
        }
        if let Some(mut req) = req {
            if req.id.is_empty() {
                req.id = format!("inv-{}", &Uuid::new_v4().simple().to_string()[..16]);
            }
            sqlx::query(
                "INSERT INTO invocation_requests (id, ingot, input, schedule_id, enqueued_at, not_before, attempts, max_attempts, backoff_ms, owner_pod, owner_lease_to, claim_token)
                 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            )
            .bind(&req.id)
            .bind(&req.ingot)
            .bind(&req.input)
            .bind(&req.schedule_id)
            .bind(fmt_ts(req.enqueued_at))
            .bind(fmt_ts(req.not_before))
            .bind(req.attempts)
            .bind(req.max_attempts)
            .bind(req.backoff_ms)
            .bind(&req.owner_pod)
            .bind(req.owner_lease_to.map(fmt_ts))
            .bind(&req.claim_token)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        }
        tx.commit().await.map_err(db_err)?;
        Ok(true)
    }

    async fn save_schedule(&self, s: ScheduleRecord) -> Result<()> {
        let input = serde_json::to_string(&s.input).unwrap_or_else(|_| "null".into());
        let retry = s
            .retry_policy
            .as_ref()
            .and_then(|v| serde_json::to_string(v).ok());
        sqlx::query(
            "INSERT OR REPLACE INTO schedules (id, name, ingot, cron, input, owner, enabled, timezone, retry_policy, next_run_at, created_at, updated_at, workspace)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(&s.id)
        .bind(&s.name)
        .bind(&s.ingot)
        .bind(&s.cron)
        .bind(&input)
        .bind(&s.owner)
        .bind(if s.enabled { 1 } else { 0 })
        .bind(&s.timezone)
        .bind(retry)
        .bind(fmt_ts(s.next_run_at))
        .bind(fmt_ts(s.created_at))
        .bind(fmt_ts(s.updated_at))
        .bind(&s.workspace)
        .execute(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(())
    }

    async fn create_schedule_atomic(
        &self,
        s: ScheduleRecord,
        owner_grant: Option<Grant>,
    ) -> Result<ScheduleRecord> {
        let mut tx = self
            .pool
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(db_err)?;
        let dup: Option<String> =
            sqlx::query_scalar("SELECT id FROM schedules WHERE name = ? LIMIT 1")
                .bind(&s.name)
                .fetch_optional(&mut *tx)
                .await
                .map_err(db_err)?;
        if dup.is_some() {
            return Err(FoundryError::Conflict(format!(
                "schedule {:?} already exists",
                s.name
            )));
        }
        let input = serde_json::to_string(&s.input).unwrap_or_else(|_| "null".into());
        let retry = s
            .retry_policy
            .as_ref()
            .and_then(|v| serde_json::to_string(v).ok());
        sqlx::query(
            "INSERT INTO schedules (id, name, ingot, cron, input, owner, enabled, timezone, retry_policy, next_run_at, created_at, updated_at, workspace)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(&s.id)
        .bind(&s.name)
        .bind(&s.ingot)
        .bind(&s.cron)
        .bind(&input)
        .bind(&s.owner)
        .bind(if s.enabled { 1 } else { 0 })
        .bind(&s.timezone)
        .bind(retry)
        .bind(fmt_ts(s.next_run_at))
        .bind(fmt_ts(s.created_at))
        .bind(fmt_ts(s.updated_at))
        .bind(&s.workspace)
        .execute(&mut *tx)
        .await
        .map_err(|e| {
            if e.to_string().contains("UNIQUE") {
                FoundryError::Conflict(format!("schedule {:?} already exists", s.name))
            } else {
                db_err(e)
            }
        })?;
        if let Some(g) = owner_grant {
            insert_grant_sqlite_tx(&mut tx, g).await?;
        }
        tx.commit().await.map_err(db_err)?;
        Ok(s)
    }

    async fn update_schedule_if_exists(
        &self,
        id: &str,
        patch: SchedulePatch,
    ) -> Result<ScheduleRecord> {
        let mut tx = self
            .pool
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(db_err)?;
        let existing_row = sqlx::query(
            "SELECT id, name, ingot, cron, input, owner, enabled, timezone, retry_policy, next_run_at, created_at, updated_at, workspace
             FROM schedules WHERE id = ?",
        )
        .bind(id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;
        let Some(row) = existing_row else {
            return Err(FoundryError::NotFound(format!("schedule {id:?} not found")));
        };
        let mut s = row_to_schedule(&row);
        if let Some((cron, next_run_at)) = patch.cron {
            s.cron = cron;
            s.next_run_at = next_run_at;
        }
        if let Some(input) = patch.input {
            s.input = input;
        }
        if let Some(enabled) = patch.enabled {
            s.enabled = enabled;
        }
        s.updated_at = patch.updated_at;
        let input = serde_json::to_string(&s.input).unwrap_or_else(|_| "null".into());
        sqlx::query(
            "UPDATE schedules
             SET cron = ?, input = ?, enabled = ?, next_run_at = ?, updated_at = ?
             WHERE id = ?",
        )
        .bind(&s.cron)
        .bind(&input)
        .bind(if s.enabled { 1 } else { 0 })
        .bind(fmt_ts(s.next_run_at))
        .bind(fmt_ts(s.updated_at))
        .bind(&s.id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        tx.commit().await.map_err(db_err)?;
        Ok(s)
    }

    async fn load_schedule(&self, id: &str) -> Result<ScheduleRecord> {
        let row = sqlx::query(
            "SELECT id, name, ingot, cron, input, owner, enabled, timezone, retry_policy, next_run_at, created_at, updated_at, workspace
             FROM schedules WHERE id = ?",
        )
        .bind(id)
        .fetch_one(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(row_to_schedule(&row))
    }

    async fn list_schedules(&self) -> Result<Vec<ScheduleRecord>> {
        let rows = sqlx::query(
            "SELECT id, name, ingot, cron, input, owner, enabled, timezone, retry_policy, next_run_at, created_at, updated_at, workspace
             FROM schedules",
        )
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(rows.iter().map(row_to_schedule).collect())
    }

    async fn delete_schedule(&self, id: &str) -> Result<()> {
        let mut tx = self.pool.begin().await.map_err(db_err)?;
        sqlx::query("DELETE FROM schedules WHERE id = ?")
            .bind(id)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        sqlx::query("DELETE FROM schedule_runs WHERE schedule_id = ?")
            .bind(id)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        tx.commit().await.map_err(db_err)?;
        Ok(())
    }

    async fn update_schedule_next_run(&self, id: &str, next_run_at: DateTime<Utc>) -> Result<()> {
        sqlx::query("UPDATE schedules SET next_run_at = ?, updated_at = ? WHERE id = ?")
            .bind(fmt_ts(next_run_at))
            .bind(fmt_ts(Utc::now()))
            .bind(id)
            .execute(&self.pool)
            .await
            .map_err(db_err)?;
        Ok(())
    }

    async fn append_schedule_run(&self, run: ScheduleRunRecord) -> Result<()> {
        let output = run
            .output
            .as_ref()
            .and_then(|v| serde_json::to_string(v).ok());
        sqlx::query(
            "INSERT INTO schedule_runs (id, schedule_id, status, started_at, duration_ms, output, error)
             VALUES (?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(&run.id)
        .bind(&run.schedule_id)
        .bind(&run.status)
        .bind(fmt_ts(run.started_at))
        .bind(run.duration_ms)
        .bind(output)
        .bind(&run.error)
        .execute(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(())
    }

    async fn list_schedule_runs(
        &self,
        schedule_id: &str,
        limit: usize,
    ) -> Result<Vec<ScheduleRunRecord>> {
        let rows = sqlx::query(
            "SELECT id, schedule_id, status, started_at, duration_ms, output, error
             FROM schedule_runs WHERE schedule_id = ? ORDER BY started_at DESC LIMIT ?",
        )
        .bind(schedule_id)
        .bind(limit as i64)
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;
        let mut out: Vec<ScheduleRunRecord> = rows
            .into_iter()
            .map(|r| {
                let out_s: Option<String> = r.get("output");
                ScheduleRunRecord {
                    id: r.get("id"),
                    schedule_id: r.get("schedule_id"),
                    status: r.get("status"),
                    started_at: parse_ts(&r.get::<String, _>("started_at")),
                    duration_ms: r.get("duration_ms"),
                    output: out_s.and_then(|s| serde_json::from_str(&s).ok()),
                    error: r.get("error"),
                }
            })
            .collect();
        out.reverse();
        Ok(out)
    }

    async fn put_catalog_item(&self, kind: &str, id: &str, body: serde_json::Value) -> Result<()> {
        let body_str = serde_json::to_string(&body).unwrap_or_else(|_| "null".into());
        sqlx::query(
            "INSERT OR REPLACE INTO catalog_items (kind, id, body, updated_at) VALUES (?, ?, ?, ?)",
        )
        .bind(kind)
        .bind(id)
        .bind(&body_str)
        .bind(fmt_ts(Utc::now()))
        .execute(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(())
    }

    async fn get_catalog_item(&self, kind: &str, id: &str) -> Result<serde_json::Value> {
        let row = sqlx::query("SELECT body FROM catalog_items WHERE kind = ? AND id = ?")
            .bind(kind)
            .bind(id)
            .fetch_one(&self.pool)
            .await
            .map_err(db_err)?;
        let body: String = row.get("body");
        serde_json::from_str(&body)
            .map_err(|e| FoundryError::Storage(format!("corrupt catalog item: {e}")))
    }

    async fn list_catalog_items(&self, kind: &str) -> Result<Vec<serde_json::Value>> {
        let rows = sqlx::query("SELECT body FROM catalog_items WHERE kind = ?")
            .bind(kind)
            .fetch_all(&self.pool)
            .await
            .map_err(db_err)?;
        rows.into_iter()
            .map(|r| {
                let body: String = r.get("body");
                serde_json::from_str(&body)
                    .map_err(|e| FoundryError::Storage(format!("corrupt catalog item: {e}")))
            })
            .collect()
    }

    async fn list_catalog_items_by_field(
        &self,
        kind: &str,
        field: &str,
        value: &str,
    ) -> Result<Vec<serde_json::Value>> {
        crate::traits::validate_catalog_field(field)?;
        let json_path = format!("$.{field}");
        let rows = sqlx::query(
            "SELECT body FROM catalog_items WHERE kind = ? AND json_type(body, ?) = 'text' AND json_extract(body, ?) = ?",
        )
        .bind(kind)
        .bind(&json_path)
        .bind(&json_path)
        .bind(value)
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;
        rows.into_iter()
            .map(|r| {
                let body: String = r.get("body");
                serde_json::from_str(&body)
                    .map_err(|e| FoundryError::Storage(format!("corrupt catalog item: {e}")))
            })
            .collect()
    }

    async fn publish_ingot_change(&self, change: IngotChange) -> Result<()> {
        let _ = self.changes_tx.send(change);
        Ok(())
    }

    fn subscribe_ingot_changes(&self) -> broadcast::Receiver<IngotChange> {
        self.changes_tx.subscribe()
    }
}

async fn insert_grant_sqlite_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    mut grant: Grant,
) -> Result<Grant> {
    if let Some(existing) = sqlx::query(
        "SELECT id, resource_type, stage, resource_name, grantee_type, grantee_id, role, granted_by, granted_at, derived_from
         FROM grants
         WHERE resource_type = ? AND stage = ? AND resource_name = ?
           AND grantee_type = ? AND grantee_id = ? AND role = ? AND derived_from = ?
         LIMIT 1",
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
    .map_err(db_err)?
    {
        return row_to_grant(&existing);
    }
    if grant.id.is_empty() {
        grant.id = format!("grt-{}", &Uuid::new_v4().simple().to_string()[..16]);
    }
    sqlx::query(
        "INSERT INTO grants (id, resource_type, stage, resource_name, grantee_type, grantee_id, role, granted_by, granted_at, derived_from)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
    )
    .bind(&grant.id)
    .bind(grant.resource_type.as_str())
    .bind(grant.stage.as_str())
    .bind(&grant.resource_name)
    .bind(grant.grantee_type.as_str())
    .bind(&grant.grantee_id)
    .bind(grant.role.as_str())
    .bind(&grant.granted_by)
    .bind(fmt_ts(grant.granted_at))
    .bind(&grant.derived_from)
    .execute(&mut **tx)
    .await
    .map_err(|e| {
        if e.to_string().contains("UNIQUE") {
            FoundryError::Conflict(format!("grant id {:?} already exists", grant.id))
        } else {
            db_err(e)
        }
    })?;
    Ok(grant)
}

fn row_to_run(r: &sqlx::sqlite::SqliteRow) -> Result<RunRecord> {
    let comp: Option<String> = r.get("completed_at");
    let completed_at = match comp {
        Some(s) => Some(parse_ts_strict("runs.completed_at", &s)?),
        None => None,
    };
    let started_at = parse_ts_strict("runs.started_at", &r.get::<String, _>("started_at"))?;
    let inp: String = r.get("input");
    Ok(RunRecord {
        id: r.get("id"),
        workflow_name: r.get("workflow_name"),
        workflow_version: r.get("workflow_version"),
        status: r.get("status"),
        started_at,
        completed_at,
        input: serde_json::from_str(&inp).unwrap_or(serde_json::Value::Null),
        forked_from: r.get("forked_from"),
        started_by: r.get("started_by"),
        error: r.get("error"),
    })
}

fn row_to_ingot(r: &sqlx::sqlite::SqliteRow) -> IngotRecord {
    let body: String = r.get("body");
    IngotRecord {
        name: r.get("name"),
        version: r.get("version"),
        status: r.get("status"),
        blob_hash: r.get("blob_hash"),
        body: serde_json::from_str(&body).unwrap_or(serde_json::Value::Null),
        updated_at: parse_ts(&r.get::<String, _>("updated_at")),
    }
}

fn row_to_grant(r: &sqlx::sqlite::SqliteRow) -> Result<Grant> {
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
        granted_at: parse_ts(&r.get::<String, _>("granted_at")),
        derived_from: r.get("derived_from"),
    })
}

fn row_to_group(r: &sqlx::sqlite::SqliteRow) -> Group {
    Group {
        id: r.get("id"),
        name: r.get("name"),
        description: r.get("description"),
        created_by: r.get("created_by"),
        created_at: parse_ts(&r.get::<String, _>("created_at")),
    }
}

fn row_to_workspace(r: &sqlx::sqlite::SqliteRow) -> StagingWorkspace {
    let pol: String = r.get("policy");
    let del: Option<String> = r.get("deleted_at");
    StagingWorkspace {
        id: r.get("id"),
        display: r.get("display"),
        owner: r.get("owner"),
        created_at: parse_ts(&r.get::<String, _>("created_at")),
        policy: serde_json::from_str(&pol).unwrap_or_default(),
        deleted_at: del.map(|s| parse_ts(&s)),
    }
}

fn row_to_ws_ingot(r: &sqlx::sqlite::SqliteRow) -> WorkspaceIngotRecord {
    let body: String = r.get("body");
    WorkspaceIngotRecord {
        workspace: r.get("workspace"),
        name: r.get("name"),
        version: r.get("version"),
        status: r.get("status"),
        blob_hash: r.get("blob_hash"),
        body: serde_json::from_str(&body).unwrap_or(serde_json::Value::Null),
        updated_at: parse_ts(&r.get::<String, _>("updated_at")),
    }
}

fn row_to_ws_workflow(r: &sqlx::sqlite::SqliteRow) -> WorkspaceWorkflowRecord {
    let body: String = r.get("body");
    WorkspaceWorkflowRecord {
        workspace: r.get("workspace"),
        name: r.get("name"),
        version: r.get("version"),
        hash: r.get("hash"),
        body: serde_json::from_str(&body).unwrap_or(serde_json::Value::Null),
        created_at: parse_ts(&r.get::<String, _>("created_at")),
    }
}

fn row_to_ws_schedule(r: &sqlx::sqlite::SqliteRow) -> WorkspaceScheduleRecord {
    let body: String = r.get("body");
    WorkspaceScheduleRecord {
        workspace: r.get("workspace"),
        name: r.get("name"),
        version: r.get("version"),
        body: serde_json::from_str(&body).unwrap_or(serde_json::Value::Null),
        updated_at: parse_ts(&r.get::<String, _>("updated_at")),
    }
}

fn row_to_publish(r: &sqlx::sqlite::SqliteRow) -> PublishRecord {
    let mf: String = r.get("manifest");
    PublishRecord {
        id: r.get("id"),
        workspace: r.get("workspace"),
        workflow_name: r.get("workflow_name"),
        target_stage: r.get("target_stage"),
        actor: r.get("actor"),
        bundle_hash: r.get("bundle_hash"),
        manifest: serde_json::from_str(&mf).unwrap_or(serde_json::Value::Null),
        created_at: parse_ts(&r.get::<String, _>("created_at")),
        target_version: r.get("target_version"),
        kind: r.get("kind"),
    }
}

fn row_to_schedule(r: &sqlx::sqlite::SqliteRow) -> ScheduleRecord {
    let inp: String = r.get("input");
    let rp: Option<String> = r.get("retry_policy");
    ScheduleRecord {
        id: r.get("id"),
        name: r.get("name"),
        ingot: r.get("ingot"),
        cron: r.get("cron"),
        input: serde_json::from_str(&inp).unwrap_or(serde_json::Value::Null),
        owner: r.get("owner"),
        enabled: r.get::<i32, _>("enabled") != 0,
        timezone: r.get("timezone"),
        retry_policy: rp.and_then(|s| serde_json::from_str(&s).ok()),
        next_run_at: parse_ts(&r.get::<String, _>("next_run_at")),
        created_at: parse_ts(&r.get::<String, _>("created_at")),
        updated_at: parse_ts(&r.get::<String, _>("updated_at")),
        workspace: r.get("workspace"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn sqlite_roundtrip() {
        let store = SqliteStore::open(":memory:").await.unwrap();
        store.ping().await.unwrap();
        let h = store.save_blob(b"hello-wasm").await.unwrap();
        assert_eq!(store.load_blob(&h).await.unwrap(), b"hello-wasm");

        let run = RunRecord {
            id: "run-1".into(),
            workflow_name: "wf".into(),
            workflow_version: 1,
            status: "pending".into(),
            started_at: Utc::now(),
            completed_at: None,
            input: serde_json::json!({"x":1}),
            forked_from: String::new(),
            started_by: "alice".into(),
            error: String::new(),
        };
        store.save_run(run.clone()).await.unwrap();
        assert!(
            store
                .claim_pending_run("run-1", "pod-a", Duration::from_secs(30))
                .await
                .unwrap()
        );
        assert!(
            !store
                .claim_pending_run("run-1", "pod-b", Duration::from_secs(30))
                .await
                .unwrap()
        );

        let snap = Snapshot {
            schema_version: SCHEMA_VERSION,
            snapshot_id: String::new(),
            snapshot_seq: 1,
            run: store.load_run("run-1").await.unwrap(),
            workflow_def_hash: "abc".into(),
            context: serde_json::json!({}),
            node_results: vec![],
            frontier: Frontier::default(),
            snapshotted_at: Utc::now(),
        };
        let sid = store.append_snapshot(snap).await.unwrap();
        assert_eq!(
            store.latest_snapshot("run-1").await.unwrap().snapshot_id,
            sid
        );
    }
}

/// Backend-specific divergence tests: these behaviors differ between
/// SqliteStore and MemoryStore, so they are deliberately NOT in the
/// shared store contract.
#[cfg(test)]
mod divergence_tests {
    use super::*;

    fn ts() -> DateTime<Utc> {
        chrono::DateTime::parse_from_rfc3339("2026-01-01T00:00:00Z")
            .unwrap()
            .with_timezone(&Utc)
    }

    fn run(id: &str, status: &str, completed_at: Option<DateTime<Utc>>) -> RunRecord {
        RunRecord {
            id: id.into(),
            workflow_name: "wf".into(),
            workflow_version: 1,
            status: status.into(),
            started_at: ts(),
            completed_at,
            input: serde_json::json!({}),
            forked_from: String::new(),
            started_by: "t".into(),
            error: String::new(),
        }
    }

    fn invocation(id: &str, input: &[u8]) -> InvocationRequest {
        InvocationRequest {
            id: id.into(),
            ingot: "ing".into(),
            input: input.to_vec(),
            schedule_id: "sched".into(),
            enqueued_at: ts(),
            not_before: ts(),
            attempts: 0,
            max_attempts: 3,
            backoff_ms: 0,
            owner_pod: String::new(),
            owner_lease_to: None,
            claim_token: String::new(),
        }
    }

    fn schedule(id: &str) -> ScheduleRecord {
        ScheduleRecord {
            id: id.into(),
            name: id.into(),
            ingot: "ing".into(),
            cron: "* * * * *".into(),
            input: serde_json::json!({}),
            owner: "t".into(),
            enabled: true,
            timezone: "UTC".into(),
            retry_policy: None,
            next_run_at: ts(),
            created_at: ts(),
            updated_at: ts(),
            workspace: String::new(),
        }
    }

    async fn store() -> SqliteStore {
        SqliteStore::open(":memory:").await.unwrap()
    }

    #[tokio::test]
    async fn missing_workspace_record_deletes_ok() {
        // DIVERGENCE: MemoryStore returns NotFound for these deletes.
        let s = store().await;
        s.delete_workspace_ingot("ws", "x").await.unwrap();
        s.delete_workspace_workflow("ws", "x").await.unwrap();
        s.delete_workspace_schedule("ws", "x").await.unwrap();
    }

    #[tokio::test]
    async fn claim_run_lease_missing_run_false() {
        // DIVERGENCE: MemoryStore grants a lease for a missing run.
        let s = store().await;
        assert!(
            !s.claim_run_lease("missing", "pod-a", Duration::from_secs(30))
                .await
                .unwrap()
        );
    }

    #[tokio::test]
    async fn steering_for_missing_run_is_noop() {
        // DIVERGENCE: MemoryStore records steering even without a run row.
        let s = store().await;
        s.request_pause("missing").await.unwrap();
        s.request_cancel("missing").await.unwrap();
        let st = s.get_steering("missing").await.unwrap();
        assert!(!st.pause_requested && !st.cancel_requested);
    }

    #[tokio::test]
    async fn duplicate_invocation_enqueue_err() {
        // DIVERGENCE: MemoryStore overwrites the queued invocation.
        let s = store().await;
        s.enqueue_invocation(invocation("dup", b"one"))
            .await
            .unwrap();
        assert!(
            s.enqueue_invocation(invocation("dup", b"two"))
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn dispatch_duplicate_invocation_id_err_no_advance() {
        // DIVERGENCE: MemoryStore returns Ok(false); here the insert
        // conflict errors and the tx rollbacks the schedule advance.
        let s = store().await;
        s.save_schedule(schedule("sched")).await.unwrap();
        s.enqueue_invocation(invocation("dup", b"one"))
            .await
            .unwrap();
        assert!(
            s.dispatch_schedule_occurrence(
                "sched",
                ts(),
                ts() + chrono::Duration::days(1),
                Some(invocation("dup", b"two")),
            )
            .await
            .is_err()
        );
        assert_eq!(s.load_schedule("sched").await.unwrap().next_run_at, ts());
    }

    #[tokio::test]
    async fn append_schedule_run_duplicate_id_err() {
        // DIVERGENCE: MemoryStore accepts the duplicate.
        let s = store().await;
        let rec = ScheduleRunRecord {
            id: "sr".into(),
            schedule_id: "sched".into(),
            status: "success".into(),
            started_at: ts(),
            duration_ms: 1,
            output: None,
            error: String::new(),
        };
        s.append_schedule_run(rec.clone()).await.unwrap();
        assert!(s.append_schedule_run(rec).await.is_err());
    }

    #[tokio::test]
    async fn gc_count_includes_orphan_snapshots_of_collected_runs() {
        // DIVERGENCE: MemoryStore counts only the run (1), not orphans.
        let s = store().await;
        let r = run("old", "failed", Some(ts()));
        s.save_run(r.clone()).await.unwrap();
        s.append_snapshot(Snapshot {
            schema_version: SCHEMA_VERSION,
            snapshot_id: String::new(),
            snapshot_seq: 1,
            run: r,
            workflow_def_hash: "h".into(),
            context: serde_json::json!({}),
            node_results: vec![],
            frontier: Frontier::default(),
            snapshotted_at: ts(),
        })
        .await
        .unwrap();
        let removed = s
            .gc(RetentionPolicy {
                intermediate_snapshot_ttl: chrono::Duration::days(7),
                run_ttl: chrono::Duration::days(30),
                now: ts() + chrono::Duration::days(31),
            })
            .await
            .unwrap();
        assert_eq!(removed, 2);
        assert!(s.load_run("old").await.is_err());
    }
}
