use std::collections::{HashMap, HashSet};
use std::sync::RwLock;
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use foundry_core::registry::sha256_hex;
use foundry_core::{FoundryError, Result};
use tokio::sync::broadcast;
use uuid::Uuid;

use crate::traits::FullStore;
use crate::types::*;

#[derive(Default)]
struct State {
    defs: HashMap<String, WorkflowDefRecord>,
    latest_def_by_name: HashMap<String, String>,
    blobs: HashMap<String, Vec<u8>>,
    runs: HashMap<String, RunRecord>,
    run_leases: HashMap<String, (String, DateTime<Utc>)>,
    run_steering: HashMap<String, SteeringFlags>,
    snapshots: HashMap<String, Snapshot>,
    run_snapshots: HashMap<String, Vec<String>>,
    ingots: HashMap<String, IngotRecord>,
    grants: HashMap<String, Grant>,
    groups: HashMap<String, Group>,
    group_members: HashMap<String, Vec<GroupMember>>,
    grant_audits: Vec<GrantAudit>,
    workspaces: HashMap<String, StagingWorkspace>,
    stage_policies: HashMap<String, StagePolicy>,
    ws_ingots: HashMap<(String, String), WorkspaceIngotRecord>,
    ws_workflows: HashMap<(String, String), WorkspaceWorkflowRecord>,
    ws_schedules: HashMap<(String, String), WorkspaceScheduleRecord>,
    publishes: Vec<PublishRecord>,
    max_publish_version: HashMap<String, i32>,
    invocations: HashMap<String, InvocationRequest>,
    schedules: HashMap<String, ScheduleRecord>,
    schedule_runs: HashMap<String, Vec<ScheduleRunRecord>>,
    catalog: HashMap<(String, String), serde_json::Value>,
}

fn push_schedule_run_capped(
    map: &mut HashMap<String, Vec<ScheduleRunRecord>>,
    run: ScheduleRunRecord,
) {
    let list = map.entry(run.schedule_id.clone()).or_default();
    list.push(run);
    // Keep newest runs first by `started_at` (matching SQL `ORDER BY started_at DESC`),
    // retaining at most 100 entries.
    list.sort_by_key(|run| std::cmp::Reverse(run.started_at));
    if list.len() > 100 {
        list.truncate(100);
    }
}

fn grants_same_tuple(a: &Grant, b: &Grant) -> bool {
    a.resource_type == b.resource_type
        && a.stage == b.stage
        && a.resource_name == b.resource_name
        && a.grantee_type == b.grantee_type
        && a.grantee_id == b.grantee_id
        && a.role == b.role
        && a.derived_from == b.derived_from
}

fn insert_grant_in_state(s: &mut State, mut grant: Grant) -> Result<Grant> {
    if let Some(existing) = s.grants.values().find(|g| grants_same_tuple(g, &grant)) {
        return Ok(existing.clone());
    }
    if grant.id.is_empty() {
        grant.id = format!("grt-{}", &Uuid::new_v4().simple().to_string()[..16]);
    }
    if s.grants.contains_key(&grant.id) {
        return Err(FoundryError::Conflict(format!(
            "grant id {:?} already exists",
            grant.id
        )));
    }
    s.grants.insert(grant.id.clone(), grant.clone());
    Ok(grant)
}

/// Complete in-memory implementation of `FullStore`.
pub struct MemoryStore {
    state: RwLock<State>,
    changes_tx: broadcast::Sender<IngotChange>,
}

impl Default for MemoryStore {
    fn default() -> Self {
        Self::new()
    }
}

impl MemoryStore {
    pub fn new() -> Self {
        let (changes_tx, _) = broadcast::channel(256);
        Self {
            state: RwLock::new(State::default()),
            changes_tx,
        }
    }
}

#[async_trait]
impl FullStore for MemoryStore {
    async fn save_def(&self, mut def: WorkflowDefRecord) -> Result<String> {
        let raw = serde_json::to_vec(&def.body)
            .map_err(|e| FoundryError::Storage(format!("marshal def: {e}")))?;
        let hash = def_record_hash(&def.name, def.version, &raw);
        def.hash = hash.clone();
        let mut s = self.state.write().unwrap();
        s.latest_def_by_name.insert(def.name.clone(), hash.clone());
        let max_v = s.max_publish_version.entry(def.name.clone()).or_insert(0);
        if def.version > *max_v {
            *max_v = def.version;
        }
        s.defs.insert(hash.clone(), def);
        Ok(hash)
    }

    async fn save_def_if_version(
        &self,
        mut def: WorkflowDefRecord,
        expected_version: Option<i32>,
    ) -> Result<String> {
        let raw = serde_json::to_vec(&def.body)
            .map_err(|e| FoundryError::Storage(format!("marshal def: {e}")))?;
        let hash = def_record_hash(&def.name, def.version, &raw);
        def.hash = hash.clone();
        let mut s = self.state.write().unwrap();
        let current = s
            .latest_def_by_name
            .get(&def.name)
            .and_then(|h| s.defs.get(h))
            .map(|d| d.version);
        if current != expected_version {
            return Err(FoundryError::Conflict(format!(
                "workflow {:?} version conflict: expected {:?}, stored {:?}",
                def.name, expected_version, current
            )));
        }
        s.latest_def_by_name.insert(def.name.clone(), hash.clone());
        let max_v = s.max_publish_version.entry(def.name.clone()).or_insert(0);
        if def.version > *max_v {
            *max_v = def.version;
        }
        s.defs.insert(hash.clone(), def);
        Ok(hash)
    }

    async fn load_def(&self, hash: &str) -> Result<WorkflowDefRecord> {
        let s = self.state.read().unwrap();
        s.defs
            .get(hash)
            .cloned()
            .ok_or_else(|| FoundryError::NotFound(format!("workflow def {hash:?} not found")))
    }

    async fn load_def_by_name(&self, name: &str) -> Result<WorkflowDefRecord> {
        let s = self.state.read().unwrap();
        let hash = s
            .latest_def_by_name
            .get(name)
            .ok_or_else(|| FoundryError::NotFound(format!("workflow {name:?} not found")))?;
        s.defs
            .get(hash)
            .cloned()
            .ok_or_else(|| FoundryError::NotFound(format!("workflow {name:?} not found")))
    }

    async fn load_all_defs(&self) -> Result<Vec<WorkflowDefRecord>> {
        let s = self.state.read().unwrap();
        let mut out = Vec::new();
        for hash in s.latest_def_by_name.values() {
            if let Some(d) = s.defs.get(hash) {
                out.push(d.clone());
            }
        }
        Ok(out)
    }

    async fn delete_def(&self, name: &str) -> Result<()> {
        let mut s = self.state.write().unwrap();
        // Record historical max version before hiding from active defs so
        // subsequent publishes advance past prior versions and rollback still works.
        if let Some(h) = s.latest_def_by_name.remove(name)
            && let Some(d) = s.defs.get(&h)
        {
            let v = d.version;
            let entry = s.max_publish_version.entry(name.to_string()).or_insert(0);
            if v > *entry {
                *entry = v;
            }
        }
        Ok(())
    }

    async fn delete_def_if_version(&self, name: &str, expected_version: i32) -> Result<bool> {
        let mut s = self.state.write().unwrap();
        let active_ver = s
            .latest_def_by_name
            .get(name)
            .and_then(|h| s.defs.get(h))
            .map(|d| d.version);
        if active_ver != Some(expected_version) {
            return Ok(false);
        }
        if let Some(h) = s.latest_def_by_name.remove(name)
            && let Some(d) = s.defs.get(&h)
        {
            let v = d.version;
            let entry = s.max_publish_version.entry(name.to_string()).or_insert(0);
            if v > *entry {
                *entry = v;
            }
        }
        Ok(true)
    }

    async fn save_blob(&self, bytes: &[u8]) -> Result<String> {
        let hash = sha256_hex(bytes);
        let mut s = self.state.write().unwrap();
        s.blobs
            .entry(hash.clone())
            .or_insert_with(|| bytes.to_vec());
        Ok(hash)
    }

    async fn load_blob(&self, hash: &str) -> Result<Vec<u8>> {
        let s = self.state.read().unwrap();
        s.blobs
            .get(hash)
            .cloned()
            .ok_or_else(|| FoundryError::NotFound(format!("blob {hash:?} not found")))
    }

    async fn save_run(&self, run: RunRecord) -> Result<()> {
        let mut s = self.state.write().unwrap();
        s.runs.insert(run.id.clone(), run);
        Ok(())
    }

    async fn enqueue_run_with_snapshot(&self, run: RunRecord, mut snap: Snapshot) -> Result<()> {
        if snap.snapshot_id.is_empty() {
            snap.snapshot_id = format!("snap-{}", &Uuid::new_v4().simple().to_string()[..16]);
        }
        let mut s = self.state.write().unwrap();
        if s.runs.contains_key(&run.id) {
            return Err(FoundryError::Conflict(format!(
                "run {:?} already exists",
                run.id
            )));
        }
        if s.snapshots.contains_key(&snap.snapshot_id) {
            return Err(FoundryError::Conflict("snapshot id conflict".into()));
        }
        let run_id = run.id.clone();
        let snap_id = snap.snapshot_id.clone();
        s.runs.insert(run_id.clone(), run);
        s.snapshots.insert(snap_id.clone(), snap);
        s.run_snapshots.entry(run_id).or_default().push(snap_id);
        Ok(())
    }

    async fn save_run_if_owned(&self, run: RunRecord, owner_pod: &str) -> Result<bool> {
        let mut s = self.state.write().unwrap();
        let now = Utc::now();
        let owned = s
            .run_leases
            .get(&run.id)
            .map(|(o, until)| o == owner_pod && *until > now)
            .unwrap_or(false);
        if !owned {
            return Ok(false);
        }
        s.runs.insert(run.id.clone(), run);
        Ok(true)
    }

    async fn load_run(&self, run_id: &str) -> Result<RunRecord> {
        let s = self.state.read().unwrap();
        s.runs
            .get(run_id)
            .cloned()
            .ok_or_else(|| FoundryError::NotFound(format!("run {run_id:?} not found")))
    }

    async fn get_run_with_latest_snapshot(
        &self,
        run_id: &str,
    ) -> Result<(RunRecord, Option<Snapshot>)> {
        let s = self.state.read().unwrap();
        let run = s
            .runs
            .get(run_id)
            .cloned()
            .ok_or_else(|| FoundryError::NotFound(format!("run {run_id:?} not found")))?;
        let snap = s
            .run_snapshots
            .get(run_id)
            .and_then(|ids| {
                ids.iter()
                    .filter_map(|id| s.snapshots.get(id))
                    .max_by_key(|snap| snap.snapshot_seq)
            })
            .cloned();
        Ok((run, snap))
    }

    async fn cancel_run_if_status(
        &self,
        run_id: &str,
        allowed_statuses: &[&str],
        error: &str,
    ) -> Result<Option<RunRecord>> {
        let mut s = self.state.write().unwrap();
        let now = Utc::now();
        // Reject direct cancellation while an active lease (e.g., an in-progress
        // `resume_run`) owns this run so cancel and resume are mutually exclusive.
        if let Some((_, until)) = s.run_leases.get(run_id)
            && *until > now
        {
            return Ok(None);
        }
        let Some(run) = s.runs.get_mut(run_id) else {
            return Err(FoundryError::NotFound(format!("run {run_id:?} not found")));
        };
        if !allowed_statuses.contains(&run.status.as_str()) {
            return Ok(None);
        }
        run.status = "cancelled".into();
        run.completed_at = Some(now);
        if !error.is_empty() {
            run.error = error.to_string();
        }
        Ok(Some(run.clone()))
    }

    async fn list_runs_by_status(&self, status: &str) -> Result<Vec<RunRecord>> {
        let s = self.state.read().unwrap();
        let mut out: Vec<RunRecord> = s
            .runs
            .values()
            .filter(|r| r.status == status)
            .cloned()
            .collect();
        out.sort_by_key(|r| r.started_at);
        Ok(out)
    }

    async fn list_runs_by_workflow(&self, workflow_name: &str) -> Result<Vec<RunRecord>> {
        let s = self.state.read().unwrap();
        let mut out: Vec<RunRecord> = s
            .runs
            .values()
            .filter(|r| r.workflow_name == workflow_name)
            .cloned()
            .collect();
        out.sort_by_key(|r| r.started_at);
        Ok(out)
    }

    async fn append_snapshot(&self, mut snap: Snapshot) -> Result<String> {
        if snap.snapshot_id.is_empty() {
            snap.snapshot_id = format!("snap-{}", &Uuid::new_v4().simple().to_string()[..16]);
        }
        let mut s = self.state.write().unwrap();
        if s.snapshots.contains_key(&snap.snapshot_id) {
            return Err(FoundryError::Conflict("snapshot id conflict".into()));
        }
        let run_id = snap.run.id.clone();
        let seq = snap.snapshot_seq;
        if let Some(ids) = s.run_snapshots.get(&run_id) {
            for id in ids {
                if let Some(existing) = s.snapshots.get(id)
                    && existing.snapshot_seq == seq
                {
                    return Err(FoundryError::Conflict("snapshot sequence conflict".into()));
                }
            }
        }
        let id = snap.snapshot_id.clone();
        s.snapshots.insert(id.clone(), snap);
        s.run_snapshots.entry(run_id).or_default().push(id.clone());
        Ok(id)
    }

    async fn append_snapshot_if_owned(
        &self,
        mut snap: Snapshot,
        owner_pod: &str,
    ) -> Result<Option<String>> {
        if snap.snapshot_id.is_empty() {
            snap.snapshot_id = format!("snap-{}", &Uuid::new_v4().simple().to_string()[..16]);
        }
        let mut s = self.state.write().unwrap();
        let now = Utc::now();
        let run_id = snap.run.id.clone();
        let owned = s
            .run_leases
            .get(&run_id)
            .map(|(o, until)| o == owner_pod && *until > now)
            .unwrap_or(false);
        if !owned {
            return Ok(None);
        }
        if s.snapshots.contains_key(&snap.snapshot_id) {
            return Err(FoundryError::Conflict("snapshot id conflict".into()));
        }
        let seq = snap.snapshot_seq;
        if let Some(ids) = s.run_snapshots.get(&run_id) {
            for id in ids {
                if let Some(existing) = s.snapshots.get(id)
                    && existing.snapshot_seq == seq
                {
                    return Err(FoundryError::Conflict("snapshot sequence conflict".into()));
                }
            }
        }
        let id = snap.snapshot_id.clone();
        s.snapshots.insert(id.clone(), snap);
        s.run_snapshots.entry(run_id).or_default().push(id.clone());
        Ok(Some(id))
    }

    async fn latest_snapshot(&self, run_id: &str) -> Result<Snapshot> {
        let s = self.state.read().unwrap();
        let ids = s
            .run_snapshots
            .get(run_id)
            .ok_or_else(|| FoundryError::NotFound(format!("no snapshots for run {run_id:?}")))?;
        ids.iter()
            .filter_map(|id| s.snapshots.get(id))
            .max_by_key(|sn| sn.snapshot_seq)
            .cloned()
            .ok_or_else(|| FoundryError::NotFound(format!("no snapshots for run {run_id:?}")))
    }

    async fn list_snapshots(&self, run_id: &str) -> Result<Vec<SnapshotMeta>> {
        let s = self.state.read().unwrap();
        let Some(ids) = s.run_snapshots.get(run_id) else {
            return Ok(Vec::new());
        };
        let mut out: Vec<SnapshotMeta> = ids
            .iter()
            .filter_map(|id| s.snapshots.get(id))
            .map(|sn| SnapshotMeta {
                snapshot_id: sn.snapshot_id.clone(),
                snapshot_seq: sn.snapshot_seq,
                size_bytes: serde_json::to_vec(sn).map(|v| v.len() as i64).unwrap_or(0),
                snapshotted_at: sn.snapshotted_at,
            })
            .collect();
        out.sort_by_key(|m| m.snapshot_seq);
        Ok(out)
    }

    async fn load_snapshot(&self, snapshot_id: &str) -> Result<Snapshot> {
        let s = self.state.read().unwrap();
        s.snapshots
            .get(snapshot_id)
            .cloned()
            .ok_or_else(|| FoundryError::NotFound(format!("snapshot {snapshot_id:?} not found")))
    }

    async fn save_ingot(&self, rec: IngotRecord) -> Result<()> {
        let mut s = self.state.write().unwrap();
        s.ingots.insert(rec.name.clone(), rec);
        Ok(())
    }

    async fn create_ingot_if_absent(&self, rec: IngotRecord) -> Result<()> {
        let mut s = self.state.write().unwrap();
        if let Some(existing) = s.ingots.get(&rec.name)
            && existing.status != "deleted"
        {
            return Err(FoundryError::Conflict(format!(
                "ingot {:?} already exists",
                rec.name
            )));
        }
        s.ingots.insert(rec.name.clone(), rec);
        Ok(())
    }

    async fn load_ingot(&self, name: &str) -> Result<IngotRecord> {
        let s = self.state.read().unwrap();
        s.ingots
            .get(name)
            .cloned()
            .ok_or_else(|| FoundryError::NotFound(format!("ingot {name:?} not found")))
    }

    async fn list_ingots(&self) -> Result<Vec<IngotRecord>> {
        let s = self.state.read().unwrap();
        Ok(s.ingots
            .values()
            .filter(|i| i.status != "deleted")
            .cloned()
            .collect())
    }

    async fn delete_ingot(&self, name: &str) -> Result<()> {
        let mut s = self.state.write().unwrap();
        if let Some(rec) = s.ingots.get_mut(name) {
            rec.status = "deleted".to_string();
            rec.updated_at = Utc::now();
        }
        Ok(())
    }

    async fn delete_ingot_if_version(&self, name: &str, expected_version: i32) -> Result<bool> {
        let mut s = self.state.write().unwrap();
        if let Some(rec) = s.ingots.get_mut(name)
            && rec.status != "deleted"
            && rec.version == expected_version
        {
            rec.status = "deleted".to_string();
            rec.updated_at = Utc::now();
            return Ok(true);
        }
        Ok(false)
    }

    async fn restore_ingot_if_version(
        &self,
        prev: IngotRecord,
        expected_current_version: i32,
    ) -> Result<bool> {
        let mut s = self.state.write().unwrap();
        if let Some(cur) = s.ingots.get(&prev.name)
            && cur.status != "deleted"
            && cur.version == expected_current_version
        {
            s.ingots.insert(prev.name.clone(), prev);
            return Ok(true);
        }
        Ok(false)
    }

    async fn gc(&self, policy: RetentionPolicy) -> Result<usize> {
        let mut s = self.state.write().unwrap();
        let mut removed = 0usize;
        let snap_cutoff = policy.now - policy.intermediate_snapshot_ttl;
        let run_cutoff = policy.now - policy.run_ttl;

        let run_ids: Vec<String> = s.run_snapshots.keys().cloned().collect();
        for run_id in run_ids {
            let max_seq = s
                .run_snapshots
                .get(&run_id)
                .and_then(|ids| {
                    ids.iter()
                        .filter_map(|id| s.snapshots.get(id))
                        .map(|sn| sn.snapshot_seq)
                        .max()
                })
                .unwrap_or(0);
            let to_drop: HashSet<String> = s
                .run_snapshots
                .get(&run_id)
                .map(|ids| {
                    ids.iter()
                        .filter(|id| {
                            s.snapshots
                                .get(*id)
                                .map(|sn| {
                                    sn.snapshot_seq < max_seq && sn.snapshotted_at < snap_cutoff
                                })
                                .unwrap_or(false)
                        })
                        .cloned()
                        .collect()
                })
                .unwrap_or_default();
            for id in &to_drop {
                s.snapshots.remove(id);
                removed += 1;
            }
            if let Some(ids) = s.run_snapshots.get_mut(&run_id) {
                ids.retain(|id| !to_drop.contains(id));
            }
        }

        let old_runs: Vec<String> = s
            .runs
            .iter()
            .filter(|(_, r)| {
                matches!(r.status.as_str(), "failed" | "cancelled")
                    && r.completed_at.map(|c| c < run_cutoff).unwrap_or(false)
            })
            .map(|(k, _)| k.clone())
            .collect();
        for rid in old_runs {
            s.runs.remove(&rid);
            if let Some(ids) = s.run_snapshots.remove(&rid) {
                for id in ids {
                    s.snapshots.remove(&id);
                }
            }
            removed += 1;
        }
        Ok(removed)
    }

    async fn create_grant(&self, grant: Grant) -> Result<Grant> {
        let mut s = self.state.write().unwrap();
        insert_grant_in_state(&mut s, grant)
    }

    async fn create_grants_atomic(
        &self,
        parent: Grant,
        derived: Vec<Grant>,
    ) -> Result<(Grant, Vec<Grant>)> {
        let mut s = self.state.write().unwrap();
        // Stage and validate the entire grant bundle before mutating `s.grants`
        // so any conflicting ID aborts atomically with zero partial commits.
        let mut staged: HashMap<String, Grant> = HashMap::new();
        let mut resolve_one = |mut grant: Grant| -> Result<Grant> {
            if let Some(existing) = s
                .grants
                .values()
                .chain(staged.values())
                .find(|g| grants_same_tuple(g, &grant))
            {
                return Ok(existing.clone());
            }
            if grant.id.is_empty() {
                grant.id = format!("grt-{}", &Uuid::new_v4().simple().to_string()[..16]);
            }
            if s.grants.contains_key(&grant.id) || staged.contains_key(&grant.id) {
                return Err(FoundryError::Conflict(format!(
                    "grant id {:?} already exists",
                    grant.id
                )));
            }
            staged.insert(grant.id.clone(), grant.clone());
            Ok(grant)
        };

        let p = resolve_one(parent)?;
        let mut out = Vec::with_capacity(derived.len());
        for mut dg in derived {
            dg.derived_from = p.id.clone();
            out.push(resolve_one(dg)?);
        }
        for (id, g) in staged {
            s.grants.insert(id, g);
        }
        Ok((p, out))
    }

    async fn delete_grants_for_resource(
        &self,
        rt: ResourceType,
        stage: Stage,
        name: &str,
    ) -> Result<usize> {
        let mut s = self.state.write().unwrap();
        let before = s.grants.len();
        s.grants
            .retain(|_, g| !(g.resource_type == rt && g.stage == stage && g.resource_name == name));
        Ok(before - s.grants.len())
    }

    async fn revoke_grant(&self, id: &str, actor: &str) -> Result<()> {
        let mut s = self.state.write().unwrap();
        if s.grants.remove(id).is_none() {
            return Err(FoundryError::NotFound(format!("grant {id:?} not found")));
        }
        // Cascade revoke derived grants
        let derived: Vec<String> = s
            .grants
            .values()
            .filter(|g| g.derived_from == id)
            .map(|g| g.id.clone())
            .collect();
        for did in derived {
            s.grants.remove(&did);
        }
        s.grant_audits.push(GrantAudit {
            id: format!("aud-{}", &Uuid::new_v4().simple().to_string()[..12]),
            action: "revoke".into(),
            grant_id: id.to_string(),
            actor: actor.to_string(),
            occurred_at: Utc::now(),
            detail_json: String::new(),
        });
        Ok(())
    }

    async fn get_grant(&self, id: &str) -> Result<Grant> {
        let s = self.state.read().unwrap();
        s.grants
            .get(id)
            .cloned()
            .ok_or_else(|| FoundryError::NotFound(format!("grant {id:?} not found")))
    }

    async fn list_grants_for_resource(
        &self,
        rt: ResourceType,
        stage: Stage,
        name: &str,
    ) -> Result<Vec<Grant>> {
        let s = self.state.read().unwrap();
        Ok(s.grants
            .values()
            .filter(|g| g.resource_type == rt && g.stage == stage && g.resource_name == name)
            .cloned()
            .collect())
    }

    async fn list_grants_for_subject(
        &self,
        subject: &str,
        groups: &[String],
    ) -> Result<Vec<Grant>> {
        let s = self.state.read().unwrap();
        let group_set: HashSet<&str> = groups.iter().map(|g| g.as_str()).collect();
        Ok(s.grants
            .values()
            .filter(|g| match g.grantee_type {
                GranteeType::User => g.grantee_id == subject,
                GranteeType::Group => group_set.contains(g.grantee_id.as_str()),
            })
            .cloned()
            .collect())
    }

    async fn effective_roles(
        &self,
        subject: &str,
        groups: &[String],
        rt: ResourceType,
        stage: Stage,
        name: &str,
    ) -> Result<Vec<AclRole>> {
        let s = self.state.read().unwrap();
        let group_set: HashSet<&str> = groups.iter().map(|g| g.as_str()).collect();
        let mut roles = HashSet::new();
        for g in s.grants.values() {
            if g.resource_type == rt && g.stage == stage && g.resource_name == name {
                let matches = match g.grantee_type {
                    GranteeType::User => g.grantee_id == subject,
                    GranteeType::Group => group_set.contains(g.grantee_id.as_str()),
                };
                if matches {
                    roles.insert(g.role);
                }
            }
        }
        let mut out: Vec<AclRole> = roles.into_iter().collect();
        out.sort();
        Ok(out)
    }

    async fn list_derived_grants(&self, parent_id: &str) -> Result<Vec<Grant>> {
        let s = self.state.read().unwrap();
        Ok(s.grants
            .values()
            .filter(|g| g.derived_from == parent_id)
            .cloned()
            .collect())
    }

    async fn append_grant_audit(&self, audit: GrantAudit) -> Result<()> {
        let mut s = self.state.write().unwrap();
        s.grant_audits.push(audit);
        Ok(())
    }

    async fn create_group(&self, mut group: Group) -> Result<Group> {
        let mut s = self.state.write().unwrap();
        if group.id.is_empty() {
            group.id = format!("grp-{}", &Uuid::new_v4().simple().to_string()[..12]);
        }
        if group.id == SESSIONS_GROUP_ID {
            return Err(FoundryError::BadRequest(format!(
                "group id {SESSIONS_GROUP_ID:?} is reserved"
            )));
        }
        if s.groups.contains_key(&group.id) {
            return Err(FoundryError::Conflict(format!(
                "group {:?} already exists",
                group.id
            )));
        }
        s.groups.insert(group.id.clone(), group.clone());
        Ok(group)
    }

    async fn get_group(&self, id: &str) -> Result<Group> {
        let s = self.state.read().unwrap();
        s.groups
            .get(id)
            .cloned()
            .ok_or_else(|| FoundryError::NotFound(format!("group {id:?} not found")))
    }

    async fn delete_group(&self, id: &str) -> Result<()> {
        let mut s = self.state.write().unwrap();
        if s.groups.remove(id).is_none() {
            return Err(FoundryError::NotFound(format!("group {id:?} not found")));
        }
        s.group_members.remove(id);
        s.grants
            .retain(|_, g| !(g.grantee_type == GranteeType::Group && g.grantee_id == id));
        Ok(())
    }

    async fn list_groups(&self) -> Result<Vec<Group>> {
        let s = self.state.read().unwrap();
        Ok(s.groups.values().cloned().collect())
    }

    async fn list_groups_for_subject(&self, subject: &str) -> Result<Vec<Group>> {
        let s = self.state.read().unwrap();
        let mut out = Vec::new();
        for (gid, members) in &s.group_members {
            if members.iter().any(|m| m.subject == subject)
                && let Some(g) = s.groups.get(gid)
            {
                out.push(g.clone());
            }
        }
        Ok(out)
    }

    async fn add_group_member(&self, member: GroupMember) -> Result<()> {
        let mut s = self.state.write().unwrap();
        if !s.groups.contains_key(&member.group_id) {
            return Err(FoundryError::NotFound(format!(
                "group {:?} not found",
                member.group_id
            )));
        }
        let list = s.group_members.entry(member.group_id.clone()).or_default();
        if !list.iter().any(|m| m.subject == member.subject) {
            list.push(member);
        }
        Ok(())
    }

    async fn remove_group_member(&self, group_id: &str, subject: &str) -> Result<()> {
        let mut s = self.state.write().unwrap();
        if let Some(list) = s.group_members.get_mut(group_id) {
            list.retain(|m| m.subject != subject);
        }
        Ok(())
    }

    async fn list_group_members(&self, group_id: &str) -> Result<Vec<GroupMember>> {
        let s = self.state.read().unwrap();
        if !s.groups.contains_key(group_id) {
            return Err(FoundryError::NotFound(format!(
                "group {group_id:?} not found"
            )));
        }
        Ok(s.group_members.get(group_id).cloned().unwrap_or_default())
    }

    async fn save_workspace(&self, ws: StagingWorkspace) -> Result<()> {
        let mut s = self.state.write().unwrap();
        s.workspaces.insert(ws.id.clone(), ws);
        Ok(())
    }

    async fn load_workspace(&self, id: &str) -> Result<StagingWorkspace> {
        let s = self.state.read().unwrap();
        s.workspaces
            .get(id)
            .filter(|w| w.deleted_at.is_none())
            .cloned()
            .ok_or_else(|| FoundryError::NotFound(format!("workspace {id:?} not found")))
    }

    async fn list_workspaces(&self) -> Result<Vec<StagingWorkspace>> {
        let s = self.state.read().unwrap();
        Ok(s.workspaces
            .values()
            .filter(|w| w.deleted_at.is_none())
            .cloned()
            .collect())
    }

    async fn delete_workspace(&self, id: &str) -> Result<()> {
        let mut s = self.state.write().unwrap();
        let ws = s
            .workspaces
            .get_mut(id)
            .ok_or_else(|| FoundryError::NotFound(format!("workspace {id:?} not found")))?;
        ws.deleted_at = Some(Utc::now());
        Ok(())
    }

    async fn save_stage_policy(&self, policy: StagePolicy) -> Result<()> {
        let mut s = self.state.write().unwrap();
        s.stage_policies.insert(policy.stage.clone(), policy);
        Ok(())
    }

    async fn load_stage_policy(&self, stage: &str) -> Result<StagePolicy> {
        let s = self.state.read().unwrap();
        s.stage_policies
            .get(stage)
            .cloned()
            .ok_or_else(|| FoundryError::NotFound(format!("stage policy {stage:?} not found")))
    }

    async fn save_workspace_ingot(&self, rec: WorkspaceIngotRecord) -> Result<()> {
        let mut s = self.state.write().unwrap();
        s.ws_ingots
            .insert((rec.workspace.clone(), rec.name.clone()), rec);
        Ok(())
    }

    async fn load_workspace_ingot(
        &self,
        workspace: &str,
        name: &str,
    ) -> Result<WorkspaceIngotRecord> {
        let s = self.state.read().unwrap();
        s.ws_ingots
            .get(&(workspace.to_string(), name.to_string()))
            .cloned()
            .ok_or_else(|| {
                FoundryError::NotFound(format!("draft ingot {workspace}/{name} not found"))
            })
    }

    async fn list_workspace_ingots(&self, workspace: &str) -> Result<Vec<WorkspaceIngotRecord>> {
        let s = self.state.read().unwrap();
        Ok(s.ws_ingots
            .values()
            .filter(|r| r.workspace == workspace)
            .cloned()
            .collect())
    }

    async fn delete_workspace_ingot(&self, workspace: &str, name: &str) -> Result<()> {
        let mut s = self.state.write().unwrap();
        s.ws_ingots
            .remove(&(workspace.to_string(), name.to_string()))
            .map(|_| ())
            .ok_or_else(|| {
                FoundryError::NotFound(format!("draft ingot {workspace}/{name} not found"))
            })
    }

    async fn save_workspace_workflow(&self, rec: WorkspaceWorkflowRecord) -> Result<()> {
        let mut s = self.state.write().unwrap();
        s.ws_workflows
            .insert((rec.workspace.clone(), rec.name.clone()), rec);
        Ok(())
    }

    async fn load_workspace_workflow(
        &self,
        workspace: &str,
        name: &str,
    ) -> Result<WorkspaceWorkflowRecord> {
        let s = self.state.read().unwrap();
        s.ws_workflows
            .get(&(workspace.to_string(), name.to_string()))
            .cloned()
            .ok_or_else(|| {
                FoundryError::NotFound(format!("draft workflow {workspace}/{name} not found"))
            })
    }

    async fn list_workspace_workflows(
        &self,
        workspace: &str,
    ) -> Result<Vec<WorkspaceWorkflowRecord>> {
        let s = self.state.read().unwrap();
        Ok(s.ws_workflows
            .values()
            .filter(|r| r.workspace == workspace)
            .cloned()
            .collect())
    }

    async fn delete_workspace_workflow(&self, workspace: &str, name: &str) -> Result<()> {
        let mut s = self.state.write().unwrap();
        s.ws_workflows
            .remove(&(workspace.to_string(), name.to_string()))
            .map(|_| ())
            .ok_or_else(|| {
                FoundryError::NotFound(format!("draft workflow {workspace}/{name} not found"))
            })
    }

    async fn save_workspace_schedule(&self, rec: WorkspaceScheduleRecord) -> Result<()> {
        let mut s = self.state.write().unwrap();
        s.ws_schedules
            .insert((rec.workspace.clone(), rec.name.clone()), rec);
        Ok(())
    }

    async fn load_workspace_schedule(
        &self,
        workspace: &str,
        name: &str,
    ) -> Result<WorkspaceScheduleRecord> {
        let s = self.state.read().unwrap();
        s.ws_schedules
            .get(&(workspace.to_string(), name.to_string()))
            .cloned()
            .ok_or_else(|| {
                FoundryError::NotFound(format!("draft schedule {workspace}/{name} not found"))
            })
    }

    async fn list_workspace_schedules(
        &self,
        workspace: &str,
    ) -> Result<Vec<WorkspaceScheduleRecord>> {
        let s = self.state.read().unwrap();
        Ok(s.ws_schedules
            .values()
            .filter(|r| r.workspace == workspace)
            .cloned()
            .collect())
    }

    async fn delete_workspace_schedule(&self, workspace: &str, name: &str) -> Result<()> {
        let mut s = self.state.write().unwrap();
        s.ws_schedules
            .remove(&(workspace.to_string(), name.to_string()))
            .map(|_| ())
            .ok_or_else(|| {
                FoundryError::NotFound(format!("draft schedule {workspace}/{name} not found"))
            })
    }

    async fn publish_workflow(
        &self,
        req: PublishRequest,
        manifest: PublishManifest,
    ) -> Result<PublishRecord> {
        let mut s = self.state.write().unwrap();
        let active_ver = s
            .latest_def_by_name
            .get(&req.workflow_name)
            .and_then(|h| s.defs.get(h))
            .map(|d| d.version)
            .unwrap_or(0);
        let hist_ver = s
            .max_publish_version
            .get(&req.workflow_name)
            .copied()
            .unwrap_or(0);
        // Compare expected target against the active prod version (matching `preview_publish`,
        // which reports 0 when the workflow was deleted), while advancing the new version
        // past any historical maximum.
        if req.expect_target_version >= 0 && active_ver != req.expect_target_version {
            return Err(FoundryError::Conflict(
                "version conflict: prod is ahead of expected target".into(),
            ));
        }

        // Pre-validate per-ingot existence expectations atomically under the
        // write lock so a concurrent publish cannot slip an unauthorized ingot
        // creation/deletion between authorization and commit.
        for (ing_name, expected_exists) in &req.expected_ingot_existence {
            let actual_exists = s
                .ingots
                .get(ing_name)
                .map(|r| r.status != "deleted")
                .unwrap_or(false);
            if actual_exists != *expected_exists {
                return Err(FoundryError::Conflict(format!(
                    "ingot {ing_name:?} existence changed concurrently (expected active={expected_exists}, actual={actual_exists})"
                )));
            }
        }

        // Pre-validate per-schedule existence expectations atomically under
        // the write lock so a concurrent creation/deletion cannot slip past
        // authorization between lookup and commit.
        for (sched_id, expected_exists) in &req.expected_schedule_existence {
            let actual_exists = s.schedules.contains_key(sched_id);
            if actual_exists != *expected_exists {
                return Err(FoundryError::Conflict(format!(
                    "schedule {sched_id:?} existence changed concurrently (expected exists={expected_exists}, actual={actual_exists})"
                )));
            }
        }

        // Pre-validate schedule uniqueness, name uniqueness, and ownership so
        // publishing cannot silently drop duplicates, collide on schedule name,
        // or overwrite another workspace's schedule.
        let now = Utc::now();
        let prepared_schedules = manifest.prepare_unique_schedules(&req.actor, now)?;
        let manifest_ids: std::collections::HashSet<&str> =
            prepared_schedules.iter().map(|s| s.id.as_str()).collect();
        let mut seen_names = std::collections::HashSet::new();
        for srec in &prepared_schedules {
            if !seen_names.insert(srec.name.clone()) {
                return Err(FoundryError::Conflict(format!(
                    "duplicate schedule name {:?} in publish manifest",
                    srec.name
                )));
            }
            if let Some(existing) = s.schedules.get(&srec.id)
                && existing.workspace != srec.workspace
            {
                return Err(FoundryError::Conflict(format!(
                    "schedule {:?} is owned by a different workspace ({:?})",
                    srec.id, existing.workspace
                )));
            }
            if s.schedules
                .values()
                .any(|other| other.name == srec.name && !manifest_ids.contains(other.id.as_str()))
            {
                return Err(FoundryError::Conflict(format!(
                    "schedule {:?} already exists",
                    srec.name
                )));
            }
        }

        let target_version = active_ver.max(hist_ver) + 1;

        for ing in &manifest.ingots {
            let next_v = s
                .ingots
                .get(&ing.name)
                .filter(|e| e.status != "deleted")
                .map(|e| e.version + 1)
                .unwrap_or(1);
            s.ingots.insert(
                ing.name.clone(),
                IngotRecord {
                    name: ing.name.clone(),
                    version: next_v,
                    status: "active".into(),
                    blob_hash: ing.blob_hash.clone(),
                    body: ing.body.clone(),
                    updated_at: now,
                },
            );
        }

        let raw_wf = serde_json::to_vec(&manifest.workflow.body).unwrap_or_default();
        let wf_hash = def_record_hash(&req.workflow_name, target_version, &raw_wf);
        s.defs.insert(
            wf_hash.clone(),
            WorkflowDefRecord {
                hash: wf_hash.clone(),
                name: req.workflow_name.clone(),
                version: target_version,
                body: manifest.workflow.body.clone(),
                created_at: now,
            },
        );
        s.latest_def_by_name
            .insert(req.workflow_name.clone(), wf_hash);
        s.max_publish_version
            .insert(req.workflow_name.clone(), target_version);

        for srec in prepared_schedules {
            s.schedules.insert(srec.id.clone(), srec);
        }

        // Atomically persist creator ownership grants for newly published resources.
        for mut g in req.creator_grants {
            if g.id.is_empty() {
                g.id = format!("grt-{}", &Uuid::new_v4().simple().to_string()[..16]);
            }
            let dup = s.grants.values().any(|e| {
                e.resource_type == g.resource_type
                    && e.stage == g.stage
                    && e.resource_name == g.resource_name
                    && e.grantee_type == g.grantee_type
                    && e.grantee_id == g.grantee_id
                    && e.role == g.role
                    && e.derived_from == g.derived_from
            });
            if !dup {
                s.grants.insert(g.id.clone(), g);
            }
        }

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
        s.publishes.push(rec.clone());
        Ok(rec)
    }

    async fn rollback_workflow(&self, req: RollbackRequest) -> Result<PublishRecord> {
        let mut s = self.state.write().unwrap();
        let target_pub = s
            .publishes
            .iter()
            .find(|p| p.workflow_name == req.workflow_name && p.target_version == req.to_version)
            .cloned()
            .ok_or_else(|| {
                FoundryError::NotFound(format!(
                    "publish version {} for workflow {:?} not found",
                    req.to_version, req.workflow_name
                ))
            })?;
        let manifest: PublishManifest = serde_json::from_value(target_pub.manifest.clone())
            .map_err(|e| FoundryError::Storage(format!("corrupt rollback manifest: {e}")))?;

        let now = Utc::now();
        // Pre-validate per-schedule existence expectations BEFORE mutating state.
        for (sched_id, expected_exists) in &req.expected_schedule_existence {
            let actual_exists = s.schedules.contains_key(sched_id);
            if actual_exists != *expected_exists {
                return Err(FoundryError::Conflict(format!(
                    "schedule {sched_id:?} existence changed concurrently (expected exists={expected_exists}, actual={actual_exists})"
                )));
            }
        }
        // Prepare and validate all restored schedules BEFORE changing version,
        // ingots, or definitions so an ownership conflict leaves state untouched.
        let prepared_schedules = manifest.prepare_unique_schedules(&req.actor, now)?;
        let manifest_ids: std::collections::HashSet<&str> =
            prepared_schedules.iter().map(|s| s.id.as_str()).collect();
        let mut seen_names = std::collections::HashSet::new();
        for srec in &prepared_schedules {
            if !seen_names.insert(srec.name.clone()) {
                return Err(FoundryError::Conflict(format!(
                    "duplicate schedule name {:?} in rollback manifest",
                    srec.name
                )));
            }
            if let Some(existing) = s.schedules.get(&srec.id)
                && existing.workspace != srec.workspace
            {
                return Err(FoundryError::Conflict(format!(
                    "schedule {:?} is owned by a different workspace ({:?})",
                    srec.id, existing.workspace
                )));
            }
            if s.schedules
                .values()
                .any(|other| other.name == srec.name && !manifest_ids.contains(other.id.as_str()))
            {
                return Err(FoundryError::Conflict(format!(
                    "schedule {:?} already exists",
                    srec.name
                )));
            }
        }

        let active_ver = s
            .latest_def_by_name
            .get(&req.workflow_name)
            .and_then(|h| s.defs.get(h))
            .map(|d| d.version)
            .unwrap_or(0);
        if let Some(exp) = req.expect_current_version
            && active_ver != exp
        {
            return Err(FoundryError::Conflict(format!(
                "rollback version conflict for {:?}: expected current version {exp}, found {active_ver}",
                req.workflow_name
            )));
        }
        let hist_ver = s
            .max_publish_version
            .get(&req.workflow_name)
            .copied()
            .unwrap_or(0);
        let next_ver = active_ver.max(hist_ver) + 1;
        s.max_publish_version
            .insert(req.workflow_name.clone(), next_ver);

        for ing in &manifest.ingots {
            let next_v = s
                .ingots
                .get(&ing.name)
                .filter(|e| e.status != "deleted")
                .map(|e| e.version + 1)
                .unwrap_or(1);
            s.ingots.insert(
                ing.name.clone(),
                IngotRecord {
                    name: ing.name.clone(),
                    version: next_v,
                    status: "active".into(),
                    blob_hash: ing.blob_hash.clone(),
                    body: ing.body.clone(),
                    updated_at: now,
                },
            );
        }
        for srec in prepared_schedules {
            s.schedules.insert(srec.id.clone(), srec);
        }

        for mut g in req.creator_grants {
            if g.id.is_empty() {
                g.id = format!("grt-{}", &Uuid::new_v4().simple().to_string()[..16]);
            }
            let dup = s.grants.values().any(|e| {
                e.resource_type == g.resource_type
                    && e.stage == g.stage
                    && e.resource_name == g.resource_name
                    && e.grantee_type == g.grantee_type
                    && e.grantee_id == g.grantee_id
                    && e.role == g.role
                    && e.derived_from == g.derived_from
            });
            if !dup {
                s.grants.insert(g.id.clone(), g);
            }
        }

        let raw_wf = serde_json::to_vec(&manifest.workflow.body).unwrap_or_default();
        let wf_hash = def_record_hash(&req.workflow_name, next_ver, &raw_wf);
        s.defs.insert(
            wf_hash.clone(),
            WorkflowDefRecord {
                hash: wf_hash.clone(),
                name: req.workflow_name.clone(),
                version: next_ver,
                body: manifest.workflow.body.clone(),
                created_at: now,
            },
        );
        s.latest_def_by_name
            .insert(req.workflow_name.clone(), wf_hash);

        let rec = PublishRecord {
            id: format!("pub-{}", &Uuid::new_v4().simple().to_string()[..16]),
            workspace: target_pub.workspace,
            workflow_name: req.workflow_name,
            target_stage: "prod".into(),
            actor: req.actor,
            bundle_hash: target_pub.bundle_hash,
            manifest: target_pub.manifest,
            created_at: now,
            target_version: next_ver,
            kind: "rollback".into(),
        };
        s.publishes.push(rec.clone());
        Ok(rec)
    }

    async fn list_publishes(&self, workflow: &str) -> Result<Vec<PublishRecord>> {
        let s = self.state.read().unwrap();
        Ok(s.publishes
            .iter()
            .filter(|p| workflow.is_empty() || p.workflow_name == workflow)
            .cloned()
            .collect())
    }

    async fn claim_pending_run(&self, run_id: &str, pod_id: &str, ttl: Duration) -> Result<bool> {
        let mut s = self.state.write().unwrap();
        let Some(run) = s.runs.get_mut(run_id) else {
            return Ok(false);
        };
        if run.status != "pending" {
            return Ok(false);
        }
        run.status = "running".into();
        let until =
            Utc::now() + chrono::Duration::from_std(ttl).unwrap_or(chrono::Duration::seconds(30));
        s.run_leases
            .insert(run_id.to_string(), (pod_id.to_string(), until));
        Ok(true)
    }

    async fn claim_run_lease(&self, run_id: &str, pod_id: &str, ttl: Duration) -> Result<bool> {
        let mut s = self.state.write().unwrap();
        let now = Utc::now();
        // Reject ANY unexpired lease (including same-pod) so two drivers on the
        // same pod can never concurrently hold a lease on the same run.
        if let Some((_, until)) = s.run_leases.get(run_id)
            && *until > now
        {
            return Ok(false);
        }
        let until = now + chrono::Duration::from_std(ttl).unwrap_or(chrono::Duration::seconds(30));
        s.run_leases
            .insert(run_id.to_string(), (pod_id.to_string(), until));
        Ok(true)
    }

    async fn renew_run_lease(&self, run_id: &str, pod_id: &str, ttl: Duration) -> Result<bool> {
        let mut s = self.state.write().unwrap();
        let now = Utc::now();
        let Some((owner, until)) = s.run_leases.get_mut(run_id) else {
            return Ok(false);
        };
        if owner != pod_id || *until <= now {
            return Ok(false);
        }
        *until = now + chrono::Duration::from_std(ttl).unwrap_or(chrono::Duration::seconds(30));
        Ok(true)
    }

    async fn release_run_lease(&self, run_id: &str, pod_id: &str) -> Result<()> {
        let mut s = self.state.write().unwrap();
        if s.run_leases
            .get(run_id)
            .map(|(o, _)| o == pod_id)
            .unwrap_or(false)
        {
            s.run_leases.remove(run_id);
            if let Some(run) = s.runs.get_mut(run_id)
                && run.status == "running"
            {
                run.status = "pending".into();
            }
        }
        Ok(())
    }

    async fn release_all_run_leases(&self, pod_id: &str) -> Result<()> {
        let mut s = self.state.write().unwrap();
        let prefix = format!("{pod_id}:");
        let released: Vec<String> = s
            .run_leases
            .iter()
            .filter(|(_, (o, _))| o == pod_id || o.starts_with(&prefix))
            .map(|(k, _)| k.clone())
            .collect();
        for rid in released {
            s.run_leases.remove(&rid);
            if let Some(run) = s.runs.get_mut(&rid)
                && run.status == "running"
            {
                run.status = "pending".into();
            }
        }
        Ok(())
    }

    async fn list_claimable_runs(&self) -> Result<Vec<String>> {
        let s = self.state.read().unwrap();
        let now = Utc::now();
        Ok(s.runs
            .values()
            .filter(|r| {
                r.status == "pending"
                    || (r.status == "running"
                        && s.run_leases
                            .get(&r.id)
                            .map(|(_, until)| *until <= now)
                            .unwrap_or(true))
            })
            .map(|r| r.id.clone())
            .collect())
    }

    async fn reap_expired_runs(&self) -> Result<usize> {
        let mut s = self.state.write().unwrap();
        let now = Utc::now();
        let expired: Vec<String> = s
            .run_leases
            .iter()
            .filter(|(rid, (_, until))| {
                *until <= now
                    && s.runs
                        .get(*rid)
                        .map(|r| r.status == "running")
                        .unwrap_or(false)
            })
            .map(|(rid, _)| rid.clone())
            .collect();
        for rid in &expired {
            s.run_leases.remove(rid);
            if let Some(run) = s.runs.get_mut(rid) {
                run.status = "pending".into();
            }
        }
        Ok(expired.len())
    }

    async fn request_pause(&self, run_id: &str) -> Result<()> {
        let mut s = self.state.write().unwrap();
        s.run_steering
            .entry(run_id.to_string())
            .or_default()
            .pause_requested = true;
        Ok(())
    }

    async fn request_cancel(&self, run_id: &str) -> Result<()> {
        let mut s = self.state.write().unwrap();
        s.run_steering
            .entry(run_id.to_string())
            .or_default()
            .cancel_requested = true;
        Ok(())
    }

    async fn clear_steering(&self, run_id: &str) -> Result<()> {
        let mut s = self.state.write().unwrap();
        if let Some(flags) = s.run_steering.get_mut(run_id) {
            flags.pause_requested = false;
            if !flags.cancel_requested {
                s.run_steering.remove(run_id);
            }
        }
        Ok(())
    }

    async fn get_steering(&self, run_id: &str) -> Result<SteeringFlags> {
        let s = self.state.read().unwrap();
        Ok(s.run_steering.get(run_id).cloned().unwrap_or_default())
    }

    async fn enqueue_invocation(&self, mut req: InvocationRequest) -> Result<()> {
        if req.id.is_empty() {
            req.id = format!("inv-{}", &Uuid::new_v4().simple().to_string()[..16]);
        }
        let mut s = self.state.write().unwrap();
        s.invocations.insert(req.id.clone(), req);
        Ok(())
    }

    async fn claim_invocation(
        &self,
        pod_id: &str,
        ttl: Duration,
    ) -> Result<Option<InvocationRequest>> {
        let mut s = self.state.write().unwrap();
        let now = Utc::now();
        // First transition any expired requests that exhausted max_attempts to terminal failed history.
        let exhausted: Vec<String> = s
            .invocations
            .values()
            .filter(|r| {
                r.not_before <= now
                    && (r.owner_pod.is_empty()
                        || r.owner_lease_to.map(|t| t <= now).unwrap_or(true))
                    && r.max_attempts > 0
                    && r.attempts >= r.max_attempts
            })
            .map(|r| r.id.clone())
            .collect();
        for id in exhausted {
            if let Some(req) = s.invocations.remove(&id)
                && !req.schedule_id.is_empty()
            {
                push_schedule_run_capped(
                    &mut s.schedule_runs,
                    ScheduleRunRecord {
                        id: format!("srun-{}", &Uuid::new_v4().simple().to_string()[..12]),
                        schedule_id: req.schedule_id,
                        status: "failed".into(),
                        started_at: now,
                        duration_ms: 0,
                        output: None,
                        error: "max_attempts exceeded".into(),
                    },
                );
            }
        }

        let candidate_id = s
            .invocations
            .values()
            .filter(|r| {
                r.not_before <= now
                    && (r.owner_pod.is_empty()
                        || r.owner_lease_to.map(|t| t <= now).unwrap_or(true))
            })
            .min_by_key(|r| r.enqueued_at)
            .map(|r| r.id.clone());
        let Some(id) = candidate_id else {
            return Ok(None);
        };
        let req = s.invocations.get_mut(&id).unwrap();
        req.owner_pod = pod_id.to_string();
        req.attempts += 1;
        req.claim_token = Uuid::new_v4().simple().to_string();
        req.owner_lease_to =
            Some(now + chrono::Duration::from_std(ttl).unwrap_or(chrono::Duration::seconds(30)));
        Ok(Some(req.clone()))
    }

    async fn renew_invocation(
        &self,
        request_id: &str,
        pod_id: &str,
        claim_token: &str,
        ttl: Duration,
    ) -> Result<bool> {
        let mut s = self.state.write().unwrap();
        let now = Utc::now();
        let Some(req) = s.invocations.get_mut(request_id) else {
            return Ok(false);
        };
        if req.owner_pod != pod_id
            || req.claim_token != claim_token
            || req.owner_lease_to.map(|t| t <= now).unwrap_or(true)
        {
            return Ok(false);
        }
        req.owner_lease_to =
            Some(now + chrono::Duration::from_std(ttl).unwrap_or(chrono::Duration::seconds(30)));
        Ok(true)
    }

    async fn complete_invocation(&self, res: InvocationResult, claim_token: &str) -> Result<bool> {
        let mut s = self.state.write().unwrap();
        let matches = s
            .invocations
            .get(&res.request_id)
            .map(|r| r.claim_token == claim_token)
            .unwrap_or(false);
        if !matches {
            return Ok(false);
        }
        s.invocations.remove(&res.request_id);
        if !res.schedule_id.is_empty() {
            push_schedule_run_capped(
                &mut s.schedule_runs,
                ScheduleRunRecord {
                    id: format!("srun-{}", &Uuid::new_v4().simple().to_string()[..12]),
                    schedule_id: res.schedule_id,
                    status: res.status,
                    started_at: res.started_at,
                    duration_ms: res.duration_ms,
                    output: res.output,
                    error: res.error,
                },
            );
        }
        Ok(true)
    }

    async fn fail_invocation(
        &self,
        request_id: &str,
        claim_token: &str,
        _err_msg: &str,
        retry_after: Duration,
    ) -> Result<bool> {
        let mut s = self.state.write().unwrap();
        let Some(req) = s.invocations.get_mut(request_id) else {
            return Ok(false);
        };
        if req.claim_token != claim_token {
            return Ok(false);
        }
        req.owner_pod.clear();
        req.owner_lease_to = None;
        req.claim_token.clear();
        req.not_before = Utc::now()
            + chrono::Duration::from_std(retry_after).unwrap_or(chrono::Duration::seconds(2));
        Ok(true)
    }

    async fn save_schedule(&self, sched: ScheduleRecord) -> Result<()> {
        let mut s = self.state.write().unwrap();
        s.schedules.insert(sched.id.clone(), sched);
        Ok(())
    }

    async fn create_schedule_atomic(
        &self,
        sched: ScheduleRecord,
        owner_grant: Option<Grant>,
    ) -> Result<ScheduleRecord> {
        let mut s = self.state.write().unwrap();
        if s.schedules.contains_key(&sched.id) || s.schedules.values().any(|e| e.name == sched.name)
        {
            return Err(FoundryError::Conflict(format!(
                "schedule {:?} ({:?}) already exists",
                sched.name, sched.id
            )));
        }
        if let Some(ref g) = owner_grant
            && !g.id.is_empty()
            && s.grants.contains_key(&g.id)
            && !s.grants.values().any(|e| grants_same_tuple(e, g))
        {
            return Err(FoundryError::Conflict(format!(
                "grant id {:?} already exists",
                g.id
            )));
        }
        s.schedules.insert(sched.id.clone(), sched.clone());
        if let Some(g) = owner_grant {
            let _ = insert_grant_in_state(&mut s, g)?;
        }
        Ok(sched)
    }

    async fn update_schedule_if_exists(
        &self,
        id: &str,
        patch: SchedulePatch,
    ) -> Result<ScheduleRecord> {
        let mut s = self.state.write().unwrap();
        let Some(existing) = s.schedules.get_mut(id) else {
            return Err(FoundryError::NotFound(format!("schedule {id:?} not found")));
        };
        if let Some((cron, next_run_at)) = patch.cron {
            existing.cron = cron;
            existing.next_run_at = next_run_at;
        }
        if let Some(input) = patch.input {
            existing.input = input;
        }
        if let Some(enabled) = patch.enabled {
            existing.enabled = enabled;
        }
        existing.updated_at = patch.updated_at;
        Ok(existing.clone())
    }

    async fn load_schedule(&self, id: &str) -> Result<ScheduleRecord> {
        let s = self.state.read().unwrap();
        s.schedules
            .get(id)
            .cloned()
            .ok_or_else(|| FoundryError::NotFound(format!("schedule {id:?} not found")))
    }

    async fn list_schedules(&self) -> Result<Vec<ScheduleRecord>> {
        let s = self.state.read().unwrap();
        Ok(s.schedules.values().cloned().collect())
    }

    async fn delete_schedule(&self, id: &str) -> Result<()> {
        let mut s = self.state.write().unwrap();
        s.schedules.remove(id);
        s.schedule_runs.remove(id);
        Ok(())
    }

    async fn update_schedule_next_run(&self, id: &str, next_run_at: DateTime<Utc>) -> Result<()> {
        let mut s = self.state.write().unwrap();
        if let Some(sc) = s.schedules.get_mut(id) {
            sc.next_run_at = next_run_at;
            sc.updated_at = Utc::now();
        }
        Ok(())
    }

    async fn dispatch_schedule_occurrence(
        &self,
        schedule_id: &str,
        expected_due_at: DateTime<Utc>,
        next_run_at: DateTime<Utc>,
        req: Option<InvocationRequest>,
    ) -> Result<bool> {
        let mut s = self.state.write().unwrap();
        // Check duplicate invocation request ID BEFORE advancing schedule due time.
        let mut prepared_req = req;
        if let Some(ref mut r) = prepared_req {
            if r.id.is_empty() {
                r.id = format!("inv-{}", &Uuid::new_v4().simple().to_string()[..16]);
            }
            if s.invocations.contains_key(&r.id) {
                return Ok(false);
            }
        }
        let Some(sc) = s.schedules.get_mut(schedule_id) else {
            return Ok(false);
        };
        if !sc.enabled || sc.next_run_at != expected_due_at {
            return Ok(false);
        }
        sc.next_run_at = next_run_at;
        sc.updated_at = Utc::now();
        if let Some(r) = prepared_req {
            s.invocations.insert(r.id.clone(), r);
        }
        Ok(true)
    }

    async fn append_schedule_run(&self, run: ScheduleRunRecord) -> Result<()> {
        let mut s = self.state.write().unwrap();
        push_schedule_run_capped(&mut s.schedule_runs, run);
        Ok(())
    }

    async fn list_schedule_runs(
        &self,
        schedule_id: &str,
        limit: usize,
    ) -> Result<Vec<ScheduleRunRecord>> {
        let s = self.state.read().unwrap();
        let Some(list) = s.schedule_runs.get(schedule_id) else {
            return Ok(Vec::new());
        };
        let mut selected: Vec<ScheduleRunRecord> = list.iter().take(limit).cloned().collect();
        // Storage keeps newest-first for O(1) truncation; reverse the selected
        // window to return chronological (oldest-to-newest) order matching SQL backends.
        selected.reverse();
        Ok(selected)
    }

    async fn put_catalog_item(&self, kind: &str, id: &str, body: serde_json::Value) -> Result<()> {
        let mut s = self.state.write().unwrap();
        s.catalog.insert((kind.to_string(), id.to_string()), body);
        Ok(())
    }

    async fn get_catalog_item(&self, kind: &str, id: &str) -> Result<serde_json::Value> {
        let s = self.state.read().unwrap();
        s.catalog
            .get(&(kind.to_string(), id.to_string()))
            .cloned()
            .ok_or_else(|| FoundryError::NotFound(format!("{kind} {id:?} not found")))
    }

    async fn list_catalog_items(&self, kind: &str) -> Result<Vec<serde_json::Value>> {
        let s = self.state.read().unwrap();
        Ok(s.catalog
            .iter()
            .filter(|((k, _), _)| k == kind)
            .map(|(_, v)| v.clone())
            .collect())
    }

    async fn list_catalog_items_by_field(
        &self,
        kind: &str,
        field: &str,
        value: &str,
    ) -> Result<Vec<serde_json::Value>> {
        crate::traits::validate_catalog_field(field)?;
        let s = self.state.read().unwrap();
        Ok(s.catalog
            .iter()
            .filter(|((k, _), v)| k == kind && v.get(field).and_then(|x| x.as_str()) == Some(value))
            .map(|(_, v)| v.clone())
            .collect())
    }

    async fn publish_ingot_change(&self, change: IngotChange) -> Result<()> {
        let _ = self.changes_tx.send(change);
        Ok(())
    }

    fn subscribe_ingot_changes(&self) -> broadcast::Receiver<IngotChange> {
        self.changes_tx.subscribe()
    }
}

/// Backend-specific divergence tests: these behaviors differ between
/// MemoryStore and the SQL backends, so they are deliberately NOT in the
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

    #[tokio::test]
    async fn missing_workspace_record_deletes_err() {
        // DIVERGENCE: SQL backends return Ok for these deletes.
        let s = MemoryStore::new();
        assert!(s.delete_workspace_ingot("ws", "x").await.is_err());
        assert!(s.delete_workspace_workflow("ws", "x").await.is_err());
        assert!(s.delete_workspace_schedule("ws", "x").await.is_err());
    }

    #[tokio::test]
    async fn claim_run_lease_missing_run_true() {
        // DIVERGENCE: SQL backends return false (no runs row to update).
        let s = MemoryStore::new();
        assert!(
            s.claim_run_lease("missing", "pod-a", Duration::from_secs(30))
                .await
                .unwrap()
        );
        assert!(
            s.renew_run_lease("missing", "pod-a", Duration::from_secs(30))
                .await
                .unwrap()
        );
        assert!(
            !s.claim_run_lease("missing", "pod-b", Duration::from_secs(30))
                .await
                .unwrap()
        );
    }

    #[tokio::test]
    async fn steering_for_missing_run_is_recorded() {
        // DIVERGENCE: SQL backends UPDATE runs, so steering for a missing
        // run is a no-op and get_steering returns defaults.
        let s = MemoryStore::new();
        s.request_pause("missing").await.unwrap();
        let st = s.get_steering("missing").await.unwrap();
        assert!(st.pause_requested && !st.cancel_requested);
        s.request_cancel("missing").await.unwrap();
        s.clear_steering("missing").await.unwrap();
        let st = s.get_steering("missing").await.unwrap();
        assert!(!st.pause_requested && st.cancel_requested);
    }

    #[tokio::test]
    async fn duplicate_invocation_enqueue_overwrites() {
        // DIVERGENCE: SQL backends fail with a uniqueness error.
        let s = MemoryStore::new();
        s.enqueue_invocation(invocation("dup", b"one"))
            .await
            .unwrap();
        s.enqueue_invocation(invocation("dup", b"two"))
            .await
            .unwrap();
        let claimed = s
            .claim_invocation("pod-a", Duration::from_secs(30))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(claimed.input, b"two");
    }

    #[tokio::test]
    async fn dispatch_duplicate_invocation_id_ok_false_no_advance() {
        // DIVERGENCE: SQL backends return Err (insert conflict) instead.
        let s = MemoryStore::new();
        s.save_schedule(schedule("sched")).await.unwrap();
        s.enqueue_invocation(invocation("dup", b"one"))
            .await
            .unwrap();
        let dispatched = s
            .dispatch_schedule_occurrence(
                "sched",
                ts(),
                ts() + chrono::Duration::days(1),
                Some(invocation("dup", b"two")),
            )
            .await
            .unwrap();
        assert!(!dispatched);
        assert_eq!(s.load_schedule("sched").await.unwrap().next_run_at, ts());
    }

    #[tokio::test]
    async fn append_schedule_run_duplicate_id_accepted() {
        // DIVERGENCE: SQL backends fail on the schedule_runs PK.
        let s = MemoryStore::new();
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
        s.append_schedule_run(rec).await.unwrap();
        assert_eq!(s.list_schedule_runs("sched", 10).await.unwrap().len(), 2);
    }

    #[tokio::test]
    async fn gc_count_excludes_orphan_snapshots_of_collected_runs() {
        // DIVERGENCE: SQL backends count orphan snapshots in the total.
        let s = MemoryStore::new();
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
        assert_eq!(removed, 1);
        assert!(s.load_run("old").await.is_err());
    }
}
