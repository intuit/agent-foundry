use chrono::{DateTime, Utc};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value;

pub const SCHEMA_VERSION: i32 = 1;
pub const SESSIONS_GROUP_ID: &str = "@sessions";

/// Deserializes an optional JSON field so that a missing field stays `None`
/// while an explicit JSON `null` becomes `Some(Value::Null)`.
pub fn deserialize_explicit_null<'de, D>(
    deserializer: D,
) -> std::result::Result<Option<Value>, D::Error>
where
    D: Deserializer<'de>,
{
    Value::deserialize(deserializer).map(Some)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Snapshot {
    pub schema_version: i32,
    pub snapshot_id: String,
    pub snapshot_seq: i64,
    pub run: RunRecord,
    pub workflow_def_hash: String,
    pub context: Value,
    pub node_results: Vec<NodeResultRecord>,
    pub frontier: Frontier,
    pub snapshotted_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SnapshotMeta {
    pub snapshot_id: String,
    pub snapshot_seq: i64,
    pub size_bytes: i64,
    pub snapshotted_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunRecord {
    pub id: String,
    pub workflow_name: String,
    pub workflow_version: i32,
    pub status: String, // pending | running | paused | completed | failed | cancelled
    pub started_at: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completed_at: Option<DateTime<Utc>>,
    pub input: Value,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub forked_from: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub started_by: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub error: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeResultRecord {
    pub name: String,
    pub status: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completed_at: Option<DateTime<Utc>>,
    pub duration_ms: i64,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_explicit_null"
    )]
    pub output: Option<Value>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub error: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub error_code: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub module_hash: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub idempotency_key: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub inbound_edges_fired: Vec<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Frontier {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub ready: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub pending: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub running: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub edges_fired: Vec<EdgeFiredEntry>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EdgeFiredEntry {
    pub from: String,
    pub to: String,
    pub fired_at: DateTime<Utc>,
    pub condition_met: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkflowDefRecord {
    pub hash: String,
    pub name: String,
    pub version: i32,
    pub body: Value,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IngotRecord {
    pub name: String,
    pub version: i32,
    pub status: String,
    pub blob_hash: String,
    pub body: Value,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct RetentionPolicy {
    pub intermediate_snapshot_ttl: chrono::Duration,
    pub run_ttl: chrono::Duration,
    pub now: DateTime<Utc>,
}

impl Default for RetentionPolicy {
    fn default() -> Self {
        Self {
            intermediate_snapshot_ttl: chrono::Duration::days(7),
            run_ttl: chrono::Duration::days(30),
            now: Utc::now(),
        }
    }
}

// --- Grants / ACL ---

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ResourceType {
    Ingot,
    Workflow,
    Schedule,
    Workspace,
    StagePolicy,
}

impl ResourceType {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Ingot => "ingot",
            Self::Workflow => "workflow",
            Self::Schedule => "schedule",
            Self::Workspace => "workspace",
            Self::StagePolicy => "stage_policy",
        }
    }

    pub fn from_str_opt(s: &str) -> Option<Self> {
        match s {
            "ingot" => Some(Self::Ingot),
            "workflow" => Some(Self::Workflow),
            "schedule" => Some(Self::Schedule),
            "workspace" => Some(Self::Workspace),
            "stage_policy" => Some(Self::StagePolicy),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Stage {
    Prod,
    Draft,
}

impl Stage {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Prod => "prod",
            Self::Draft => "draft",
        }
    }

    pub fn from_str_opt(s: &str) -> Option<Self> {
        match s {
            "prod" => Some(Self::Prod),
            "draft" => Some(Self::Draft),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum GranteeType {
    User,
    Group,
}

impl GranteeType {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::User => "user",
            Self::Group => "group",
        }
    }

    pub fn from_str_opt(s: &str) -> Option<Self> {
        match s {
            "user" => Some(Self::User),
            "group" => Some(Self::Group),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum AclRole {
    Viewer = 0,
    Invoker = 1,
    Editor = 2,
    Owner = 3,
}

impl AclRole {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Viewer => "viewer",
            Self::Invoker => "invoker",
            Self::Editor => "editor",
            Self::Owner => "owner",
        }
    }

    pub fn from_str_opt(s: &str) -> Option<Self> {
        match s {
            "viewer" => Some(Self::Viewer),
            "invoker" => Some(Self::Invoker),
            "editor" => Some(Self::Editor),
            "owner" => Some(Self::Owner),
            _ => None,
        }
    }

    pub fn at_least(self, want: Self) -> bool {
        self >= want
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Grant {
    pub id: String,
    pub resource_type: ResourceType,
    pub stage: Stage,
    pub resource_name: String,
    pub grantee_type: GranteeType,
    pub grantee_id: String,
    pub role: AclRole,
    pub granted_by: String,
    pub granted_at: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub derived_from: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Group {
    pub id: String,
    pub name: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub description: String,
    pub created_by: String,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GroupMember {
    pub group_id: String,
    pub subject: String,
    pub added_by: String,
    pub added_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GrantAudit {
    pub id: String,
    pub action: String, // grant | revoke
    pub grant_id: String,
    pub actor: String,
    pub occurred_at: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub detail_json: String,
}

// --- Workspaces & Staging ---

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct WorkspacePolicy {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub draft_allowed_hosts: Vec<String>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub draft_kv_namespace: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub sandbox_url: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StagingWorkspace {
    pub id: String,
    pub display: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub owner: String,
    pub created_at: DateTime<Utc>,
    #[serde(default)]
    pub policy: WorkspacePolicy,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deleted_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StagePolicy {
    pub stage: String,
    #[serde(default)]
    pub allowed_hosts: Vec<String>,
    #[serde(default)]
    pub kv_namespace: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub secrets_provider: String,
    #[serde(default)]
    pub enable_cron: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkspaceIngotRecord {
    pub workspace: String,
    pub name: String,
    pub version: i32,
    pub status: String,
    pub blob_hash: String,
    pub body: Value,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkspaceWorkflowRecord {
    pub workspace: String,
    pub name: String,
    pub version: i32,
    pub hash: String,
    pub body: Value,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkspaceScheduleRecord {
    pub workspace: String,
    pub name: String,
    pub version: i32,
    pub body: Value,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PublishManifest {
    pub workspace: String,
    #[serde(rename = "workflow")]
    pub workflow_name: String,
    pub workflow_version: i32,
    #[serde(rename = "workflow_body")]
    pub workflow: WorkspaceWorkflowRecord,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub ingots: Vec<WorkspaceIngotRecord>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub schedules: Vec<WorkspaceScheduleRecord>,
    pub current_prod_version: i32,
    pub bundle_hash: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PublishRecord {
    pub id: String,
    pub workspace: String,
    #[serde(rename = "workflow")]
    pub workflow_name: String,
    pub target_stage: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub actor: String,
    pub bundle_hash: String,
    pub manifest: Value,
    pub created_at: DateTime<Utc>,
    pub target_version: i32,
    pub kind: String, // "publish" | "rollback"
}

#[derive(Debug, Clone)]
pub struct PublishRequest {
    pub workspace: String,
    pub workflow_name: String,
    pub actor: String,
    pub expect_target_version: i32,
    /// Optional per-ingot active-existence expectations verified atomically
    /// inside the publish transaction (name -> expected active existence).
    pub expected_ingot_existence: std::collections::HashMap<String, bool>,
    /// Optional per-schedule existence expectations verified atomically inside
    /// the publish transaction (schedule_id -> expected existence).
    pub expected_schedule_existence: std::collections::HashMap<String, bool>,
    /// Creator ownership grants to insert atomically inside the publish
    /// transaction alongside the committed production resources.
    pub creator_grants: Vec<Grant>,
}

#[derive(Debug, Clone)]
pub struct RollbackRequest {
    pub workflow_name: String,
    pub to_version: i32,
    pub actor: String,
    /// Optional compare-and-set guard: when `Some(v)`, rollback succeeds only
    /// if the active production version is currently `v` (returning `Conflict`
    /// otherwise so compensation never undoes a newer concurrent publish).
    pub expect_current_version: Option<i32>,
    /// Optional per-schedule existence expectations verified atomically inside
    /// the rollback transaction (schedule_id -> expected existence).
    pub expected_schedule_existence: std::collections::HashMap<String, bool>,
    /// Creator ownership grants to insert atomically inside the rollback
    /// transaction for schedules recreated by rollback.
    pub creator_grants: Vec<Grant>,
}

// --- Leases, Steering, Queues, Schedules, Change Feed ---

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SteeringFlags {
    pub pause_requested: bool,
    pub cancel_requested: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InvocationRequest {
    pub id: String,
    pub ingot: String,
    pub input: Vec<u8>,
    pub schedule_id: String,
    pub enqueued_at: DateTime<Utc>,
    pub not_before: DateTime<Utc>,
    pub attempts: i32,
    pub max_attempts: i32,
    #[serde(default)]
    pub backoff_ms: i64,
    pub owner_pod: String,
    pub owner_lease_to: Option<DateTime<Utc>>,
    #[serde(default)]
    pub claim_token: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InvocationResult {
    pub request_id: String,
    pub schedule_id: String,
    pub status: String, // "success" | "failed"
    pub started_at: DateTime<Utc>,
    pub duration_ms: i64,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_explicit_null"
    )]
    pub output: Option<Value>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub error: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScheduleRecord {
    pub id: String,
    pub name: String,
    pub ingot: String,
    pub cron: String,
    pub input: Value,
    pub owner: String,
    pub enabled: bool,
    pub timezone: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_policy: Option<Value>,
    pub next_run_at: DateTime<Utc>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    /// Owning workspace when published via staging, or empty for standalone prod schedules.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub workspace: String,
}

/// Computes a content-and-identity hash for a workflow definition so two
/// workflows with identical JSON bodies cannot collide on `def_hash`.
pub fn def_record_hash(name: &str, version: i32, raw_body: &[u8]) -> String {
    let mut buf = Vec::with_capacity(name.len() + 16 + raw_body.len());
    buf.extend_from_slice(name.as_bytes());
    buf.push(0);
    buf.extend_from_slice(version.to_string().as_bytes());
    buf.push(0);
    buf.extend_from_slice(raw_body);
    use sha2::{Digest, Sha256};
    let mut hasher = Sha256::new();
    hasher.update(&buf);
    hex::encode(hasher.finalize())
}

impl PublishManifest {
    /// Converts all staged schedules in the manifest into production
    /// `ScheduleRecord`s, rejecting duplicate resolved schedule IDs before
    /// any store writes occur.
    pub fn prepare_unique_schedules(
        &self,
        default_owner: &str,
        now: DateTime<Utc>,
    ) -> foundry_core::Result<Vec<ScheduleRecord>> {
        let mut seen = std::collections::HashSet::with_capacity(self.schedules.len());
        let mut out = Vec::with_capacity(self.schedules.len());
        for sched in &self.schedules {
            let rec = workspace_schedule_to_record(sched, default_owner, now);
            if !seen.insert(rec.id.clone()) {
                return Err(foundry_core::FoundryError::Conflict(format!(
                    "duplicate schedule id {:?} in publish manifest",
                    rec.id
                )));
            }
            out.push(rec);
        }
        Ok(out)
    }
}

/// Partial atomic patch for an existing schedule so input-only or enabled-only
/// updates never overwrite a `cron` expression concurrently changed by another instance.
#[derive(Debug, Clone)]
pub struct SchedulePatch {
    pub cron: Option<(String, DateTime<Utc>)>,
    pub input: Option<Value>,
    pub enabled: Option<bool>,
    pub updated_at: DateTime<Utc>,
}

/// Converts a staged `WorkspaceScheduleRecord` body into a production `ScheduleRecord`.
pub fn workspace_schedule_to_record(
    ws: &WorkspaceScheduleRecord,
    default_owner: &str,
    now: DateTime<Utc>,
) -> ScheduleRecord {
    let b = &ws.body;
    let id = b
        .get("id")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
        .map(String::from)
        .unwrap_or_else(|| ws.name.clone());
    let name = b
        .get("name")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
        .map(String::from)
        .unwrap_or_else(|| ws.name.clone());
    let ingot = b
        .get("ingot")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();
    let cron = b
        .get("cron")
        .and_then(|v| v.as_str())
        .unwrap_or("* * * * *")
        .to_string();
    let input = b.get("input").cloned().unwrap_or(Value::Null);
    let owner = b
        .get("owner")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
        .unwrap_or(default_owner)
        .to_string();
    let enabled = b.get("enabled").and_then(|v| v.as_bool()).unwrap_or(true);
    let timezone = b
        .get("timezone")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
        .unwrap_or("UTC")
        .to_string();
    let retry_policy = b.get("retry_policy").cloned().filter(|v| !v.is_null());
    let next_run_at = b
        .get("next_run_at")
        .and_then(|v| v.as_str())
        .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
        .map(|d| d.with_timezone(&Utc))
        .unwrap_or(now);
    ScheduleRecord {
        id,
        name,
        ingot,
        cron,
        input,
        owner,
        enabled,
        timezone,
        retry_policy,
        next_run_at,
        created_at: ws.updated_at,
        updated_at: now,
        workspace: ws.workspace.clone(),
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScheduleRunRecord {
    pub id: String,
    pub schedule_id: String,
    pub status: String,
    pub started_at: DateTime<Utc>,
    pub duration_ms: i64,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_explicit_null"
    )]
    pub output: Option<Value>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub error: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IngotChange {
    pub name: String,
    pub op: String, // "create" | "update" | "delete"
    pub at: DateTime<Utc>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn enum_string_roundtrips_and_unknowns() {
        for (v, s) in [
            (ResourceType::Ingot, "ingot"),
            (ResourceType::Workflow, "workflow"),
            (ResourceType::Schedule, "schedule"),
            (ResourceType::Workspace, "workspace"),
            (ResourceType::StagePolicy, "stage_policy"),
        ] {
            assert_eq!(v.as_str(), s);
            assert_eq!(ResourceType::from_str_opt(s), Some(v));
            assert_eq!(
                serde_json::to_value(v).unwrap(),
                json!(s),
                "serde form must match as_str for {s}"
            );
        }
        assert_eq!(ResourceType::from_str_opt("nope"), None);

        for (v, s) in [(Stage::Prod, "prod"), (Stage::Draft, "draft")] {
            assert_eq!(v.as_str(), s);
            assert_eq!(Stage::from_str_opt(s), Some(v));
        }
        assert_eq!(Stage::from_str_opt("staging"), None);

        for (v, s) in [(GranteeType::User, "user"), (GranteeType::Group, "group")] {
            assert_eq!(v.as_str(), s);
            assert_eq!(GranteeType::from_str_opt(s), Some(v));
        }
        assert_eq!(GranteeType::from_str_opt("team"), None);

        for (v, s) in [
            (AclRole::Viewer, "viewer"),
            (AclRole::Invoker, "invoker"),
            (AclRole::Editor, "editor"),
            (AclRole::Owner, "owner"),
        ] {
            assert_eq!(v.as_str(), s);
            assert_eq!(AclRole::from_str_opt(s), Some(v));
        }
        assert_eq!(AclRole::from_str_opt("admin"), None);
    }

    #[test]
    fn acl_role_ordering_and_at_least() {
        assert!(AclRole::Viewer < AclRole::Invoker);
        assert!(AclRole::Invoker < AclRole::Editor);
        assert!(AclRole::Editor < AclRole::Owner);
        assert!(AclRole::Owner.at_least(AclRole::Editor));
        assert!(AclRole::Editor.at_least(AclRole::Editor));
        assert!(!AclRole::Viewer.at_least(AclRole::Invoker));
    }

    #[test]
    fn def_record_hash_is_deterministic_and_identity_sensitive() {
        let a = def_record_hash("wf", 1, b"{}");
        assert_eq!(a, def_record_hash("wf", 1, b"{}"));
        assert_eq!(a.len(), 64);
        assert_ne!(a, def_record_hash("wf", 2, b"{}"));
        assert_ne!(a, def_record_hash("other", 1, b"{}"));
        assert_ne!(a, def_record_hash("wf", 1, b"{ }"));
        // Name/version boundaries cannot be smuggled across the NUL separators.
        assert_ne!(
            def_record_hash("wf1", 2, b""),
            def_record_hash("wf", 12, b"")
        );
    }

    #[test]
    fn retention_policy_default_window() {
        let p = RetentionPolicy::default();
        assert_eq!(p.intermediate_snapshot_ttl, chrono::Duration::days(7));
        assert_eq!(p.run_ttl, chrono::Duration::days(30));
    }

    #[test]
    fn explicit_null_distinct_from_missing() {
        let missing: NodeResultRecord =
            serde_json::from_value(json!({"name":"n","status":"ok","duration_ms":1})).unwrap();
        assert_eq!(missing.output, None);
        let explicit: NodeResultRecord =
            serde_json::from_value(json!({"name":"n","status":"ok","duration_ms":1,"output":null}))
                .unwrap();
        assert_eq!(explicit.output, Some(Value::Null));
        let valued: NodeResultRecord = serde_json::from_value(
            json!({"name":"n","status":"ok","duration_ms":1,"output":{"x":1}}),
        )
        .unwrap();
        assert_eq!(valued.output, Some(json!({"x": 1})));

        let result_missing: InvocationResult = serde_json::from_value(json!({
            "request_id":"r","schedule_id":"s","status":"success",
            "started_at":"2026-01-01T00:00:00Z","duration_ms":1
        }))
        .unwrap();
        assert_eq!(result_missing.output, None);
        let run_missing: ScheduleRunRecord = serde_json::from_value(json!({
            "id":"r","schedule_id":"s","status":"success",
            "started_at":"2026-01-01T00:00:00Z","duration_ms":1
        }))
        .unwrap();
        assert_eq!(run_missing.output, None);
    }

    fn ws_schedule(body: Value) -> WorkspaceScheduleRecord {
        WorkspaceScheduleRecord {
            workspace: "ws-1".into(),
            name: "nightly".into(),
            version: 3,
            body,
            updated_at: Utc::now(),
        }
    }

    #[test]
    fn workspace_schedule_defaults_and_overrides() {
        let now = Utc::now();
        let bare = workspace_schedule_to_record(&ws_schedule(json!({})), "owner-1", now);
        assert_eq!(bare.id, "nightly");
        assert_eq!(bare.name, "nightly");
        assert_eq!(bare.ingot, "");
        assert_eq!(bare.cron, "* * * * *");
        assert_eq!(bare.input, Value::Null);
        assert_eq!(bare.owner, "owner-1");
        assert!(bare.enabled);
        assert_eq!(bare.timezone, "UTC");
        assert_eq!(bare.retry_policy, None);
        assert_eq!(bare.next_run_at, now);
        assert_eq!(bare.workspace, "ws-1");

        let full = workspace_schedule_to_record(
            &ws_schedule(json!({
                "id": "sched-9", "name": "renamed", "ingot": "echo",
                "cron": "0 2 * * *", "input": {"a": 1}, "owner": "bob",
                "enabled": false, "timezone": "Europe/London",
                "retry_policy": {"max_attempts": 3},
                "next_run_at": "not-a-date"
            })),
            "owner-1",
            now,
        );
        assert_eq!(full.id, "sched-9");
        assert_eq!(full.name, "renamed");
        assert_eq!(full.owner, "bob");
        assert!(!full.enabled);
        assert_eq!(full.timezone, "Europe/London");
        assert_eq!(full.retry_policy, Some(json!({"max_attempts": 3})));
        assert_eq!(
            full.next_run_at, now,
            "unparseable next_run_at falls back to now"
        );

        let dated = workspace_schedule_to_record(
            &ws_schedule(json!({"next_run_at": "2026-06-01T12:00:00Z", "retry_policy": null})),
            "o",
            now,
        );
        assert_eq!(dated.next_run_at.timestamp(), 1780315200);
        assert_eq!(dated.retry_policy, None);
        // Empty-string ids/names fall back to the record name.
        let blank =
            workspace_schedule_to_record(&ws_schedule(json!({"id": "", "name": ""})), "o", now);
        assert_eq!(blank.id, "nightly");
        assert_eq!(blank.name, "nightly");
    }

    #[test]
    fn prepare_unique_schedules_rejects_duplicate_ids() {
        let manifest = PublishManifest {
            workspace: "ws-1".into(),
            workflow_name: "wf".into(),
            workflow_version: 1,
            workflow: WorkspaceWorkflowRecord {
                workspace: "ws-1".into(),
                name: "wf".into(),
                version: 1,
                hash: "h".into(),
                body: json!({}),
                created_at: Utc::now(),
            },
            ingots: vec![],
            schedules: vec![
                ws_schedule(json!({"id": "dup"})),
                ws_schedule(json!({"id": "dup"})),
            ],
            current_prod_version: 0,
            bundle_hash: "b".into(),
        };
        assert!(matches!(
            manifest.prepare_unique_schedules("o", Utc::now()),
            Err(foundry_core::FoundryError::Conflict(_))
        ));
        let mut ok = manifest.clone();
        ok.schedules[1].body = json!({"id": "other"});
        let prepared = ok.prepare_unique_schedules("o", Utc::now()).unwrap();
        assert_eq!(prepared.len(), 2);
        assert_eq!(prepared[1].id, "other");
    }
}
