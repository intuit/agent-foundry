use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use foundry_core::Result;
use tokio::sync::broadcast;

use crate::types::*;

/// Unified persistence trait implemented by `MemoryStore`, `SqliteStore`, and `PostgresStore`.
#[async_trait]
pub trait FullStore: Send + Sync {
    // --- Health ---
    async fn ping(&self) -> Result<()> {
        Ok(())
    }

    // --- Workflow definitions & WASM blobs ---
    async fn save_def(&self, def: WorkflowDefRecord) -> Result<String>;
    /// Persists `def` only if the current active version for `def.name` equals
    /// `expected_version` (`None` requires the workflow not to exist; `Some(v)`
    /// requires the current latest version to equal `v`). Returns `Conflict` otherwise.
    async fn save_def_if_version(
        &self,
        def: WorkflowDefRecord,
        expected_version: Option<i32>,
    ) -> Result<String>;
    async fn load_def(&self, hash: &str) -> Result<WorkflowDefRecord>;
    /// Loads the currently active workflow definition by workflow name.
    async fn load_def_by_name(&self, name: &str) -> Result<WorkflowDefRecord>;
    async fn load_all_defs(&self) -> Result<Vec<WorkflowDefRecord>>;
    async fn delete_def(&self, name: &str) -> Result<()>;
    /// Atomically deletes the active workflow definition only if its active
    /// version equals `expected_version`. Returns `true` if deleted.
    async fn delete_def_if_version(&self, name: &str, expected_version: i32) -> Result<bool>;

    async fn save_blob(&self, bytes: &[u8]) -> Result<String>;
    async fn load_blob(&self, hash: &str) -> Result<Vec<u8>>;

    // --- Runs & Snapshots ---
    async fn save_run(&self, run: RunRecord) -> Result<()>;
    async fn enqueue_run_with_snapshot(&self, run: RunRecord, snap: Snapshot) -> Result<()>;
    async fn save_run_if_owned(&self, run: RunRecord, owner_pod: &str) -> Result<bool>;
    async fn load_run(&self, run_id: &str) -> Result<RunRecord>;
    /// Atomically reads a run record together with its latest snapshot (if any)
    /// from one consistent store view.
    async fn get_run_with_latest_snapshot(
        &self,
        run_id: &str,
    ) -> Result<(RunRecord, Option<Snapshot>)>;
    /// Atomically transitions a run to `cancelled` only if its current status is
    /// in `allowed_statuses`. Returns `Ok(Some(updated))` if transitioned, or
    /// `Ok(None)` if the run's status changed concurrently.
    async fn cancel_run_if_status(
        &self,
        run_id: &str,
        allowed_statuses: &[&str],
        error: &str,
    ) -> Result<Option<RunRecord>>;
    async fn list_runs_by_status(&self, status: &str) -> Result<Vec<RunRecord>>;
    async fn list_runs_by_workflow(&self, workflow_name: &str) -> Result<Vec<RunRecord>>;

    async fn append_snapshot(&self, snap: Snapshot) -> Result<String>;
    async fn append_snapshot_if_owned(
        &self,
        snap: Snapshot,
        owner_pod: &str,
    ) -> Result<Option<String>>;
    async fn latest_snapshot(&self, run_id: &str) -> Result<Snapshot>;
    async fn list_snapshots(&self, run_id: &str) -> Result<Vec<SnapshotMeta>>;
    async fn load_snapshot(&self, snapshot_id: &str) -> Result<Snapshot>;

    // --- Ingots ---
    async fn save_ingot(&self, rec: IngotRecord) -> Result<()>;
    /// Atomically inserts a new active ingot only if no active (non-deleted) ingot
    /// with `rec.name` already exists. Returns `Conflict` otherwise.
    async fn create_ingot_if_absent(&self, rec: IngotRecord) -> Result<()>;
    async fn load_ingot(&self, name: &str) -> Result<IngotRecord>;
    async fn list_ingots(&self) -> Result<Vec<IngotRecord>>;
    async fn delete_ingot(&self, name: &str) -> Result<()>;
    /// Atomically soft-deletes an active ingot only if its current version
    /// equals `expected_version`. Returns `true` if deleted.
    async fn delete_ingot_if_version(&self, name: &str, expected_version: i32) -> Result<bool>;
    /// Atomically restores an active ingot to `prev` only if its current durable
    /// version equals `expected_current_version`. Returns `true` if restored.
    async fn restore_ingot_if_version(
        &self,
        prev: IngotRecord,
        expected_current_version: i32,
    ) -> Result<bool>;

    // --- Retention GC ---
    async fn gc(&self, policy: RetentionPolicy) -> Result<usize>;

    // --- Grants & Groups ---
    async fn create_grant(&self, grant: Grant) -> Result<Grant>;
    /// Atomically persists a parent grant and all derived grants (setting each
    /// derived grant's `derived_from` to the parent's ID) in one transaction.
    async fn create_grants_atomic(
        &self,
        parent: Grant,
        derived: Vec<Grant>,
    ) -> Result<(Grant, Vec<Grant>)>;
    async fn revoke_grant(&self, id: &str, actor: &str) -> Result<()>;
    /// Deletes all grants for a resource (e.g. before recreating a previously
    /// deleted ingot name so stale grants cannot authorize the new resource).
    async fn delete_grants_for_resource(
        &self,
        rt: ResourceType,
        stage: Stage,
        name: &str,
    ) -> Result<usize>;
    async fn get_grant(&self, id: &str) -> Result<Grant>;
    async fn list_grants_for_resource(
        &self,
        rt: ResourceType,
        stage: Stage,
        name: &str,
    ) -> Result<Vec<Grant>>;
    async fn list_grants_for_subject(&self, subject: &str, groups: &[String])
    -> Result<Vec<Grant>>;
    async fn effective_roles(
        &self,
        subject: &str,
        groups: &[String],
        rt: ResourceType,
        stage: Stage,
        name: &str,
    ) -> Result<Vec<AclRole>>;
    async fn list_derived_grants(&self, parent_id: &str) -> Result<Vec<Grant>>;
    async fn append_grant_audit(&self, audit: GrantAudit) -> Result<()>;

    async fn create_group(&self, group: Group) -> Result<Group>;
    async fn get_group(&self, id: &str) -> Result<Group>;
    async fn delete_group(&self, id: &str) -> Result<()>;
    async fn list_groups(&self) -> Result<Vec<Group>>;
    async fn list_groups_for_subject(&self, subject: &str) -> Result<Vec<Group>>;
    async fn add_group_member(&self, member: GroupMember) -> Result<()>;
    async fn remove_group_member(&self, group_id: &str, subject: &str) -> Result<()>;
    async fn list_group_members(&self, group_id: &str) -> Result<Vec<GroupMember>>;

    // --- Workspaces & Staging ---
    async fn save_workspace(&self, ws: StagingWorkspace) -> Result<()>;
    async fn load_workspace(&self, id: &str) -> Result<StagingWorkspace>;
    async fn list_workspaces(&self) -> Result<Vec<StagingWorkspace>>;
    async fn delete_workspace(&self, id: &str) -> Result<()>;

    async fn save_stage_policy(&self, policy: StagePolicy) -> Result<()>;
    async fn load_stage_policy(&self, stage: &str) -> Result<StagePolicy>;

    async fn save_workspace_ingot(&self, rec: WorkspaceIngotRecord) -> Result<()>;
    async fn load_workspace_ingot(
        &self,
        workspace: &str,
        name: &str,
    ) -> Result<WorkspaceIngotRecord>;
    async fn list_workspace_ingots(&self, workspace: &str) -> Result<Vec<WorkspaceIngotRecord>>;
    async fn delete_workspace_ingot(&self, workspace: &str, name: &str) -> Result<()>;

    async fn save_workspace_workflow(&self, rec: WorkspaceWorkflowRecord) -> Result<()>;
    async fn load_workspace_workflow(
        &self,
        workspace: &str,
        name: &str,
    ) -> Result<WorkspaceWorkflowRecord>;
    async fn list_workspace_workflows(
        &self,
        workspace: &str,
    ) -> Result<Vec<WorkspaceWorkflowRecord>>;
    async fn delete_workspace_workflow(&self, workspace: &str, name: &str) -> Result<()>;

    async fn save_workspace_schedule(&self, rec: WorkspaceScheduleRecord) -> Result<()>;
    async fn load_workspace_schedule(
        &self,
        workspace: &str,
        name: &str,
    ) -> Result<WorkspaceScheduleRecord>;
    async fn list_workspace_schedules(
        &self,
        workspace: &str,
    ) -> Result<Vec<WorkspaceScheduleRecord>>;
    async fn delete_workspace_schedule(&self, workspace: &str, name: &str) -> Result<()>;

    async fn publish_workflow(
        &self,
        req: PublishRequest,
        manifest: PublishManifest,
    ) -> Result<PublishRecord>;
    async fn rollback_workflow(&self, req: RollbackRequest) -> Result<PublishRecord>;
    async fn list_publishes(&self, workflow: &str) -> Result<Vec<PublishRecord>>;

    // --- Distributed Run Leases & Steering ---
    async fn claim_pending_run(&self, run_id: &str, pod_id: &str, ttl: Duration) -> Result<bool>;
    async fn claim_run_lease(&self, run_id: &str, pod_id: &str, ttl: Duration) -> Result<bool>;
    async fn renew_run_lease(&self, run_id: &str, pod_id: &str, ttl: Duration) -> Result<bool>;
    async fn release_run_lease(&self, run_id: &str, pod_id: &str) -> Result<()>;
    async fn release_all_run_leases(&self, pod_id: &str) -> Result<()>;
    async fn list_claimable_runs(&self) -> Result<Vec<String>>;
    async fn reap_expired_runs(&self) -> Result<usize>;

    async fn request_pause(&self, run_id: &str) -> Result<()>;
    async fn request_cancel(&self, run_id: &str) -> Result<()>;
    /// Clears `pause_requested` for `run_id` while preserving any
    /// `cancel_requested` flag so a concurrent cancel during resume is never lost.
    async fn clear_steering(&self, run_id: &str) -> Result<()>;
    async fn get_steering(&self, run_id: &str) -> Result<SteeringFlags>;

    // --- Invocation Queue & Schedules ---
    async fn enqueue_invocation(&self, req: InvocationRequest) -> Result<()>;
    async fn claim_invocation(
        &self,
        pod_id: &str,
        ttl: Duration,
    ) -> Result<Option<InvocationRequest>>;
    async fn renew_invocation(
        &self,
        request_id: &str,
        pod_id: &str,
        claim_token: &str,
        ttl: Duration,
    ) -> Result<bool>;
    async fn complete_invocation(&self, res: InvocationResult, claim_token: &str) -> Result<bool>;
    async fn fail_invocation(
        &self,
        request_id: &str,
        claim_token: &str,
        err_msg: &str,
        retry_after: Duration,
    ) -> Result<bool>;

    async fn save_schedule(&self, s: ScheduleRecord) -> Result<()>;
    /// Atomically creates a schedule enforcing name uniqueness AND persists its
    /// optional Owner grant in the same transaction.
    async fn create_schedule_atomic(
        &self,
        s: ScheduleRecord,
        owner_grant: Option<Grant>,
    ) -> Result<ScheduleRecord>;
    /// Atomically applies only the fields present in `patch` to an existing
    /// schedule row (returning `NotFound` if concurrently deleted), so
    /// input-only updates never overwrite a `cron` expression updated elsewhere.
    async fn update_schedule_if_exists(
        &self,
        id: &str,
        patch: SchedulePatch,
    ) -> Result<ScheduleRecord>;
    async fn load_schedule(&self, id: &str) -> Result<ScheduleRecord>;
    async fn list_schedules(&self) -> Result<Vec<ScheduleRecord>>;
    async fn delete_schedule(&self, id: &str) -> Result<()>;
    async fn update_schedule_next_run(&self, id: &str, next_run_at: DateTime<Utc>) -> Result<()>;
    async fn dispatch_schedule_occurrence(
        &self,
        schedule_id: &str,
        expected_due_at: DateTime<Utc>,
        next_run_at: DateTime<Utc>,
        req: Option<InvocationRequest>,
    ) -> Result<bool>;
    async fn append_schedule_run(&self, run: ScheduleRunRecord) -> Result<()>;
    async fn list_schedule_runs(
        &self,
        schedule_id: &str,
        limit: usize,
    ) -> Result<Vec<ScheduleRunRecord>>;

    // --- Shared Versioned Catalog (/v1/foundry/*) ---
    async fn put_catalog_item(&self, kind: &str, id: &str, body: serde_json::Value) -> Result<()>;
    async fn get_catalog_item(&self, kind: &str, id: &str) -> Result<serde_json::Value>;
    async fn list_catalog_items(&self, kind: &str) -> Result<Vec<serde_json::Value>>;
    /// Lists catalog items in `kind` whose top-level JSON string property
    /// `field` equals `value`. `field` must be a non-empty ASCII identifier
    /// (`[A-Za-z0-9_]+`) enforced uniformly across all store backends.
    async fn list_catalog_items_by_field(
        &self,
        kind: &str,
        field: &str,
        value: &str,
    ) -> Result<Vec<serde_json::Value>>;

    // --- Ingot Change Feed ---
    async fn publish_ingot_change(&self, change: IngotChange) -> Result<()>;
    fn subscribe_ingot_changes(&self) -> broadcast::Receiver<IngotChange>;
}

/// Validates the shared top-level JSON field-name contract for
/// `FullStore::list_catalog_items_by_field` across all backends.
pub fn validate_catalog_field(field: &str) -> Result<()> {
    if field.is_empty() || !field.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
        return Err(foundry_core::FoundryError::BadRequest(format!(
            "invalid catalog filter field {field:?}"
        )));
    }
    Ok(())
}
