use std::collections::{HashMap, HashSet};
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use chrono::Utc;
use foundry_auth::{Action, Authorizer, Identity, ResourceRef};
use foundry_core::registry::{IngotRegistry, sha256_hex};
use foundry_core::{FoundryError, Result};
use foundry_engine::{Engine, ExecuteOptions};
use foundry_snapshot::{
    EdgeFiredEntry, Frontier, FullStore, NodeResultRecord, ResourceType, RunRecord, SCHEMA_VERSION,
    Snapshot, SnapshotMeta, WorkflowDefRecord,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::{Mutex, OwnedSemaphorePermit, Semaphore, watch};
use tokio::task::JoinSet;
use uuid::Uuid;

use crate::condition::{evaluate_condition, resolve_jsonpath};
use crate::metrics;
use crate::model::{Node, StepResult, Workflow, WorkflowRun};
use crate::resolver::ModuleResolver;

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ForkOptions {
    #[serde(default)]
    pub from_snapshot: Option<String>,
    #[serde(default)]
    pub node_overrides: HashMap<String, Value>,
    #[serde(default)]
    pub input: Option<Value>,
}

#[derive(Debug, Clone)]
struct RunMeta {
    started_at: chrono::DateTime<Utc>,
    started_by: String,
    forked_from: String,
    allow_deleted_ingots: bool,
}

struct LiveRunControl {
    cancel_requested: bool,
    pause_requested: bool,
}

/// Durable DAG Workflow Engine.
pub struct WorkflowEngine {
    engine: Arc<Engine>,
    #[allow(dead_code)]
    registry: Arc<IngotRegistry>,
    resolver: Arc<ModuleResolver>,
    store: Option<Arc<dyn FullStore>>,
    authorizer: RwLock<Option<Arc<Authorizer>>>,
    workflows: RwLock<HashMap<String, Workflow>>,
    def_write_lock: Mutex<()>,
    runs: RwLock<HashMap<String, WorkflowRun>>,
    controls: RwLock<HashMap<String, LiveRunControl>>,
    driver_shutdown_tx: watch::Sender<bool>,
    driver_shutdown_rx: watch::Receiver<bool>,
    active_drivers: Mutex<JoinSet<()>>,
    active_renewers: Mutex<JoinSet<()>>,
    pod_id: String,
    lease_ttl: Duration,
}

impl WorkflowEngine {
    pub fn new(
        engine: Arc<Engine>,
        registry: Arc<IngotRegistry>,
        store: Option<Arc<dyn FullStore>>,
        pod_id: String,
    ) -> Arc<Self> {
        let resolver = Arc::new(ModuleResolver::new(registry.clone(), store.clone()));
        let (driver_shutdown_tx, driver_shutdown_rx) = watch::channel(false);
        Arc::new(Self {
            engine,
            registry,
            resolver,
            store,
            authorizer: RwLock::new(None),
            workflows: RwLock::new(HashMap::new()),
            def_write_lock: Mutex::new(()),
            runs: RwLock::new(HashMap::new()),
            controls: RwLock::new(HashMap::new()),
            driver_shutdown_tx,
            driver_shutdown_rx,
            active_drivers: Mutex::new(JoinSet::new()),
            active_renewers: Mutex::new(JoinSet::new()),
            pod_id,
            lease_ttl: Duration::from_secs(30),
        })
    }

    /// Generates a unique per-claim lease holder token bound to this pod so a
    /// stale driver whose lease expired cannot overwrite state or release a
    /// replacement lease acquired by another driver on the same pod.
    fn new_lease_holder(&self) -> String {
        format!(
            "{}:{}",
            self.pod_id,
            &Uuid::new_v4().simple().to_string()[..12]
        )
    }

    /// Configures an ACL authorizer so runtime ingot execution verifies
    /// `Action::Invoke` for the run caller on every referenced ingot.
    pub fn set_authorizer(&self, authz: Arc<Authorizer>) {
        *self.authorizer.write().unwrap() = Some(authz);
    }

    async fn spawn_driver_task<F>(&self, fut: F)
    where
        F: std::future::Future<Output = ()> + Send + 'static,
    {
        let mut set = self.active_drivers.lock().await;
        while set.try_join_next().is_some() {}
        set.spawn(fut);
    }

    async fn spawn_renewer_task<F>(&self, fut: F)
    where
        F: std::future::Future<Output = ()> + Send + 'static,
    {
        let mut set = self.active_renewers.lock().await;
        while set.try_join_next().is_some() {}
        set.spawn(fut);
    }

    pub fn store(&self) -> Option<Arc<dyn FullStore>> {
        self.store.clone()
    }

    // --- Workflow Definition CRUD ---

    pub async fn register(&self, mut wf: Workflow) -> Result<Workflow> {
        wf.normalize_and_validate()?;
        let _def_guard = self.def_write_lock.lock().await;
        if self.workflows.read().unwrap().contains_key(&wf.name) {
            return Err(FoundryError::Conflict(format!(
                "workflow {:?} already exists",
                wf.name
            )));
        }
        let now = Utc::now();
        wf.version = 1;
        wf.created_at = now;
        wf.updated_at = now;
        // Require an absent version in storage before updating the local cache
        // so concurrent creates on separate replicas cannot both publish v1.
        self.persist_def_if_version(&wf, None).await?;
        self.workflows
            .write()
            .unwrap()
            .insert(wf.name.clone(), wf.clone());
        Ok(wf)
    }

    pub async fn update(&self, name: &str, mut wf: Workflow) -> Result<Workflow> {
        wf.name = name.to_string();
        wf.normalize_and_validate()?;
        let _def_guard = self.def_write_lock.lock().await;
        let existing = self
            .workflows
            .read()
            .unwrap()
            .get(name)
            .cloned()
            .ok_or_else(|| FoundryError::NotFound(format!("workflow {name:?} not found")))?;
        let now = Utc::now();
        wf.version = existing.version + 1;
        wf.created_at = existing.created_at;
        wf.updated_at = now;
        // Persist before publishing to in-memory map, enforcing optimistic
        // concurrency on `existing.version` across replicas.
        self.persist_def_if_version(&wf, Some(existing.version))
            .await?;
        self.workflows
            .write()
            .unwrap()
            .insert(name.to_string(), wf.clone());
        Ok(wf)
    }

    /// Updates the in-memory workflow definition cache without re-persisting
    /// to the durable store (used after staging publish/rollback has already
    /// committed the definition durably).
    pub async fn sync_live_def(&self, mut wf: Workflow) -> Result<Workflow> {
        wf.normalize_and_validate()?;
        let _def_guard = self.def_write_lock.lock().await;
        let now = Utc::now();
        if wf.created_at.timestamp() == 0 {
            wf.created_at = now;
        }
        wf.updated_at = now;
        self.workflows
            .write()
            .unwrap()
            .insert(wf.name.clone(), wf.clone());
        Ok(wf)
    }

    pub fn get(&self, name: &str) -> Result<Workflow> {
        let guard = self.workflows.read().unwrap();
        guard
            .get(name)
            .cloned()
            .ok_or_else(|| FoundryError::NotFound(format!("workflow {name:?} not found")))
    }

    pub fn list(&self) -> Vec<Workflow> {
        let guard = self.workflows.read().unwrap();
        let mut out: Vec<Workflow> = guard.values().cloned().collect();
        out.sort_by(|a, b| a.name.cmp(&b.name));
        out
    }

    pub async fn delete(&self, name: &str) -> Result<()> {
        let _def_guard = self.def_write_lock.lock().await;
        if !self.workflows.read().unwrap().contains_key(name) {
            return Err(FoundryError::NotFound(format!(
                "workflow {name:?} not found"
            )));
        }
        if let Some(store) = &self.store {
            store.delete_def(name).await?;
        }
        self.workflows.write().unwrap().remove(name);
        Ok(())
    }

    async fn persist_def_if_version(
        &self,
        wf: &Workflow,
        expected_version: Option<i32>,
    ) -> Result<String> {
        let body = serde_json::to_value(wf).map_err(|e| FoundryError::Storage(e.to_string()))?;
        let hash = sha256_hex(&serde_json::to_vec(&body).unwrap_or_default());
        if let Some(store) = &self.store {
            store
                .save_def_if_version(
                    WorkflowDefRecord {
                        hash: hash.clone(),
                        name: wf.name.clone(),
                        version: wf.version,
                        body,
                        created_at: wf.updated_at,
                    },
                    expected_version,
                )
                .await?;
        }
        Ok(hash)
    }

    async fn ensure_def_persisted(&self, wf: &Workflow) -> Result<String> {
        let body = serde_json::to_value(wf).map_err(|e| FoundryError::Storage(e.to_string()))?;
        let hash = sha256_hex(&serde_json::to_vec(&body).unwrap_or_default());
        if let Some(store) = &self.store {
            match store.load_def(&hash).await {
                Ok(_) => {}
                Err(FoundryError::NotFound(_)) => {
                    store
                        .save_def(WorkflowDefRecord {
                            hash: hash.clone(),
                            name: wf.name.clone(),
                            version: wf.version,
                            body,
                            created_at: wf.updated_at,
                        })
                        .await?;
                }
                Err(e) => return Err(e),
            }
        }
        Ok(hash)
    }

    /// Restores workflow definitions from the snapshot store on startup.
    pub async fn hydrate_defs(&self) -> Result<usize> {
        let Some(store) = &self.store else {
            return Ok(0);
        };
        let defs = store.load_all_defs().await?;
        let mut count = 0;
        let mut guard = self.workflows.write().unwrap();
        for rec in defs {
            match serde_json::from_value::<Workflow>(rec.body) {
                Ok(mut wf) => {
                    if let Err(e) = wf.normalize_and_validate() {
                        tracing::warn!(
                            workflow = %rec.name,
                            version = rec.version,
                            error = %e,
                            "skipping invalid workflow definition during hydration"
                        );
                        continue;
                    }
                    wf.version = rec.version;
                    guard.insert(wf.name.clone(), wf);
                    count += 1;
                }
                Err(e) => {
                    tracing::warn!(
                        workflow = %rec.name,
                        version = rec.version,
                        error = %e,
                        "skipping undecodable workflow definition during hydration"
                    );
                }
            }
        }
        Ok(count)
    }

    // --- Run Queries ---

    pub async fn get_run(&self, run_id: &str) -> Result<WorkflowRun> {
        if let Some(store) = &self.store {
            match store.get_run_with_latest_snapshot(run_id).await {
                Ok((rec, snap)) => {
                    return Ok(merge_record_and_snapshot(&rec, snap.as_ref()));
                }
                Err(FoundryError::NotFound(_)) => {}
                Err(e) => return Err(e),
            }
        }
        if let Some(r) = self.runs.read().unwrap().get(run_id).cloned() {
            return Ok(r);
        }
        Err(FoundryError::NotFound(format!("run {run_id:?} not found")))
    }

    pub async fn list_runs(&self, workflow_name: &str) -> Result<Vec<WorkflowRun>> {
        let mut by_id: HashMap<String, WorkflowRun> = HashMap::new();
        for r in self.runs.read().unwrap().values() {
            if r.workflow == workflow_name {
                by_id.insert(r.id.clone(), r.clone());
            }
        }
        if let Some(store) = &self.store {
            let recs = store.list_runs_by_workflow(workflow_name).await?;
            for rec in recs {
                let (consistent_rec, snap) = match store.get_run_with_latest_snapshot(&rec.id).await
                {
                    Ok(pair) => pair,
                    Err(FoundryError::NotFound(_)) => continue,
                    Err(e) => return Err(e),
                };
                let r = merge_record_and_snapshot(&consistent_rec, snap.as_ref());
                by_id.insert(r.id.clone(), r);
            }
        }
        let mut out: Vec<WorkflowRun> = by_id.into_values().collect();
        out.sort_by_key(|r| r.started_at);
        Ok(out)
    }

    pub async fn list_snapshots(&self, run_id: &str) -> Result<Vec<SnapshotMeta>> {
        let Some(store) = &self.store else {
            return Ok(Vec::new());
        };
        store.list_snapshots(run_id).await
    }

    pub async fn load_snapshot(&self, snapshot_id: &str) -> Result<Snapshot> {
        let Some(store) = &self.store else {
            return Err(FoundryError::NotFound(
                "snapshot store not configured".into(),
            ));
        };
        store.load_snapshot(snapshot_id).await
    }

    // --- Run Lifecycle: Start / Enqueue / Pause / Resume / Cancel / Fork ---

    /// Reconciles the local workflow definition cache after a durable publish or
    /// rollback commit without ever activating a deleted head, downgrading live
    /// state, or mutating durable storage on transient read errors.
    ///
    /// Serializes with `register`, `update`, `delete`, and `resolve_active_workflow`
    /// under `def_write_lock`.
    pub async fn reconcile_live_def(
        &self,
        name: &str,
        committed_version: i32,
        mut prepared: Workflow,
    ) {
        let _def_guard = self.def_write_lock.lock().await;
        let now = Utc::now();
        let Some(store) = &self.store else {
            prepared.version = committed_version;
            if prepared.created_at.timestamp() == 0 {
                prepared.created_at = now;
            }
            prepared.updated_at = now;
            self.workflows
                .write()
                .unwrap()
                .insert(name.to_string(), prepared);
            return;
        };

        match store.load_def_by_name(name).await {
            Ok(cur_def) if cur_def.version == committed_version => {
                prepared.version = cur_def.version;
                if prepared.created_at.timestamp() == 0 {
                    prepared.created_at = now;
                }
                prepared.updated_at = now;
                self.workflows
                    .write()
                    .unwrap()
                    .insert(name.to_string(), prepared);
            }
            Ok(cur_def) if cur_def.version > committed_version => {
                tracing::info!(
                    workflow = %name,
                    committed_version,
                    durable_version = cur_def.version,
                    "skipping stale local activation; refreshing cache to newer durable workflow version"
                );
                match serde_json::from_value::<Workflow>(cur_def.body) {
                    Ok(mut newer) => {
                        newer.name = cur_def.name;
                        newer.version = cur_def.version;
                        if newer.normalize_and_validate().is_ok() {
                            if newer.created_at.timestamp() == 0 {
                                newer.created_at = cur_def.created_at;
                            }
                            newer.updated_at = now;
                            self.workflows
                                .write()
                                .unwrap()
                                .insert(name.to_string(), newer);
                        }
                    }
                    Err(e) => {
                        tracing::warn!(
                            workflow = %name,
                            durable_version = cur_def.version,
                            error = %e,
                            "failed to parse newer durable workflow definition while reconciling cache"
                        );
                    }
                }
            }
            Ok(cur_def) => {
                tracing::warn!(
                    workflow = %name,
                    committed_version,
                    durable_version = cur_def.version,
                    "skipping local workflow activation; durable head version does not match commit"
                );
            }
            Err(FoundryError::NotFound(_)) => {
                tracing::info!(
                    workflow = %name,
                    committed_version,
                    "skipping local workflow activation; production head was deleted after commit"
                );
                self.workflows.write().unwrap().remove(name);
            }
            Err(e) => {
                tracing::warn!(
                    workflow = %name,
                    committed_version,
                    error = %e,
                    "skipping local workflow activation due to durable store read error; durable commit preserved"
                );
            }
        }
    }

    /// Resolves the authoritative active workflow definition for starting a new
    /// run: prefers the durable store's active head when configured (converging
    /// any stale local cache across replicas), serialized with local definition
    /// writes under `def_write_lock`.
    async fn resolve_active_workflow(&self, workflow_name: &str) -> Result<Workflow> {
        if let Some(store) = &self.store {
            let _def_guard = self.def_write_lock.lock().await;
            return match store.load_def_by_name(workflow_name).await {
                Ok(rec) => {
                    let mut wf: Workflow = serde_json::from_value(rec.body).map_err(|e| {
                        FoundryError::Storage(format!("corrupt workflow definition: {e}"))
                    })?;
                    wf.name = rec.name;
                    wf.version = rec.version;
                    wf.normalize_and_validate()?;
                    self.workflows
                        .write()
                        .unwrap()
                        .insert(wf.name.clone(), wf.clone());
                    Ok(wf)
                }
                Err(FoundryError::NotFound(_)) => {
                    self.workflows.write().unwrap().remove(workflow_name);
                    Err(FoundryError::NotFound(format!(
                        "workflow {workflow_name:?} not found"
                    )))
                }
                Err(e) => Err(e),
            };
        }
        self.get(workflow_name)
    }

    /// Starts a workflow run asynchronously in-process (single-binary `--role=all` mode).
    pub async fn start_run(
        self: &Arc<Self>,
        workflow_name: &str,
        input: Value,
        started_by: String,
    ) -> Result<WorkflowRun> {
        let wf = self.resolve_active_workflow(workflow_name).await?;
        let run_id = format!("run-{}", &Uuid::new_v4().simple().to_string()[..12]);
        let now = Utc::now();
        let def_hash = self.ensure_def_persisted(&wf).await?;

        let initial_ctx = json!({ "input": input, "steps": {} });
        let run_rec = RunRecord {
            id: run_id.clone(),
            workflow_name: wf.name.clone(),
            workflow_version: wf.version,
            status: "running".into(),
            started_at: now,
            completed_at: None,
            input: input.clone(),
            forked_from: String::new(),
            started_by: started_by.clone(),
            error: String::new(),
        };

        // Persist initial run + snapshot atomically before exposing in memory
        // or spawning the driver.
        let mut lease_pod = None;
        if let Some(store) = &self.store {
            store
                .enqueue_run_with_snapshot(
                    run_rec.clone(),
                    Snapshot {
                        schema_version: SCHEMA_VERSION,
                        snapshot_id: String::new(),
                        snapshot_seq: 1,
                        run: run_rec,
                        workflow_def_hash: def_hash.clone(),
                        context: initial_ctx.clone(),
                        node_results: Vec::new(),
                        frontier: Frontier {
                            pending: wf.nodes.iter().map(|n| n.name.clone()).collect(),
                            ..Default::default()
                        },
                        snapshotted_at: now,
                    },
                )
                .await?;
            let holder = self.new_lease_holder();
            match store
                .claim_run_lease(&run_id, &holder, self.lease_ttl)
                .await
            {
                Ok(true) => {
                    lease_pod = Some(holder);
                }
                Ok(false) => {
                    let _ = store
                        .cancel_run_if_status(
                            &run_id,
                            &["running", "pending"],
                            "failed to claim initial run lease",
                        )
                        .await;
                    return Err(FoundryError::Conflict(format!(
                        "failed to claim lease for newly started run {run_id:?}"
                    )));
                }
                Err(e) => {
                    let _ = store
                        .cancel_run_if_status(
                            &run_id,
                            &["running", "pending"],
                            "failed to claim initial run lease",
                        )
                        .await;
                    return Err(e);
                }
            }
        }

        let run = WorkflowRun {
            id: run_id.clone(),
            workflow: wf.name.clone(),
            status: "running".into(),
            input: input.clone(),
            started_at: now,
            completed_at: None,
            duration_ms: 0,
            steps: Vec::new(),
            error: String::new(),
            started_by: started_by.clone(),
        };
        self.runs
            .write()
            .unwrap()
            .insert(run_id.clone(), run.clone());
        self.controls.write().unwrap().insert(
            run_id.clone(),
            LiveRunControl {
                cancel_requested: false,
                pause_requested: false,
            },
        );

        let meta = RunMeta {
            started_at: now,
            started_by,
            forked_from: String::new(),
            allow_deleted_ingots: false,
        };
        let this = Arc::clone(self);
        self.spawn_driver_task(async move {
            this.drive_run(
                wf,
                def_hash,
                run_id,
                meta,
                initial_ctx,
                HashMap::new(),
                HashMap::new(),
                1,
                lease_pod,
            )
            .await;
        })
        .await;

        Ok(run)
    }

    /// Enqueues a pending workflow run for runner pods (distributed `--role=api` mode).
    pub async fn enqueue_run(
        &self,
        workflow_name: &str,
        input: Value,
        started_by: String,
    ) -> Result<WorkflowRun> {
        let wf = self.resolve_active_workflow(workflow_name).await?;
        let store = self.store.as_ref().ok_or_else(|| {
            FoundryError::Unavailable("distributed enqueue requires a store".into())
        })?;
        let run_id = format!("run-{}", &Uuid::new_v4().simple().to_string()[..12]);
        let now = Utc::now();
        let def_hash = self.ensure_def_persisted(&wf).await?;

        let run_rec = RunRecord {
            id: run_id.clone(),
            workflow_name: wf.name.clone(),
            workflow_version: wf.version,
            status: "pending".into(),
            started_at: now,
            completed_at: None,
            input: input.clone(),
            forked_from: String::new(),
            started_by: started_by.clone(),
            error: String::new(),
        };
        let initial_ctx = json!({ "input": input, "steps": {} });
        // Atomically persist pending run + initial snapshot so dispatchers cannot
        // claim the run before its initial snapshot exists.
        store
            .enqueue_run_with_snapshot(
                run_rec.clone(),
                Snapshot {
                    schema_version: SCHEMA_VERSION,
                    snapshot_id: String::new(),
                    snapshot_seq: 1,
                    run: run_rec,
                    workflow_def_hash: def_hash,
                    context: initial_ctx,
                    node_results: Vec::new(),
                    frontier: Frontier {
                        pending: wf.nodes.iter().map(|n| n.name.clone()).collect(),
                        ..Default::default()
                    },
                    snapshotted_at: now,
                },
            )
            .await?;
        metrics::inc_enqueued();

        Ok(WorkflowRun {
            id: run_id,
            workflow: wf.name,
            status: "pending".into(),
            input,
            started_at: now,
            completed_at: None,
            duration_ms: 0,
            steps: Vec::new(),
            error: String::new(),
            started_by,
        })
    }

    pub async fn cancel_run(&self, run_id: &str) -> Result<WorkflowRun> {
        if let Some(store) = &self.store {
            // Atomically transition pending/paused runs to cancelled without
            // racing a concurrent resume; if the run is already running, fall
            // through to the running-run cancellation path.
            if let Some(rec) = store
                .cancel_run_if_status(run_id, &["pending", "paused"], "run cancelled")
                .await?
            {
                let snap = store.latest_snapshot(run_id).await.ok();
                let run = merge_record_and_snapshot(&rec, snap.as_ref());
                self.runs
                    .write()
                    .unwrap()
                    .insert(run.id.clone(), run.clone());
                return Ok(run);
            }
            let has_local = if let Some(ctrl) = self.controls.write().unwrap().get_mut(run_id) {
                ctrl.cancel_requested = true;
                true
            } else {
                false
            };
            let res = store.request_cancel(run_id).await;
            if !has_local {
                res?;
            }
            return self.get_run(run_id).await;
        }

        if let Some(ctrl) = self.controls.write().unwrap().get_mut(run_id) {
            ctrl.cancel_requested = true;
        }
        let mut runs = self.runs.write().unwrap();
        let run = runs
            .get_mut(run_id)
            .ok_or_else(|| FoundryError::NotFound(format!("run {run_id:?} not found")))?;
        if matches!(run.status.as_str(), "pending" | "paused") {
            run.status = "cancelled".into();
            run.completed_at = Some(Utc::now());
            run.error = "run cancelled".into();
        }
        Ok(run.clone())
    }

    pub async fn pause_run(&self, run_id: &str) -> Result<WorkflowRun> {
        let has_local = if let Some(ctrl) = self.controls.write().unwrap().get_mut(run_id) {
            ctrl.pause_requested = true;
            true
        } else {
            false
        };
        if let Some(store) = &self.store {
            let res = store.request_pause(run_id).await;
            if !has_local {
                res?;
            }
        }
        self.get_run(run_id).await
    }

    pub async fn resume_run(self: &Arc<Self>, run_id: &str) -> Result<WorkflowRun> {
        let store = self
            .store
            .as_ref()
            .ok_or_else(|| FoundryError::Unavailable("resume requires a snapshot store".into()))?;
        if self.controls.read().unwrap().contains_key(run_id) {
            return Err(FoundryError::Conflict(format!(
                "run {run_id:?} is already active on this pod"
            )));
        }
        let durable = store.load_run(run_id).await?;
        if durable.status != "paused" && durable.status != "running" {
            return Err(FoundryError::Conflict(format!(
                "run {run_id:?} is {:?}, cannot resume",
                durable.status
            )));
        }
        // Acquire exclusive ownership via atomic per-claim lease before clearing
        // steering or spawning a driver.
        let holder = self.new_lease_holder();
        let claimed = store
            .claim_run_lease(run_id, &holder, self.lease_ttl)
            .await?;
        if !claimed {
            return Err(FoundryError::Conflict(format!(
                "run {run_id:?} is currently owned by another active driver"
            )));
        }

        let snap = match store.latest_snapshot(run_id).await {
            Ok(s) => s,
            Err(e) => {
                let _ = store.release_run_lease(run_id, &holder).await;
                return Err(e);
            }
        };
        let wf = match self.resolve_workflow_for_snapshot(&snap).await {
            Ok(w) => w,
            Err(e) => {
                let _ = store.release_run_lease(run_id, &holder).await;
                return Err(e);
            }
        };
        // Preserve any cancel_requested steering flag that arrived concurrently
        // during resume: check before proceeding, and only clear `pause_requested`
        // (never wiping `cancel_requested`).
        let existing_flags = match store.get_steering(run_id).await {
            Ok(f) => f,
            Err(e) => {
                let _ = store.release_run_lease(run_id, &holder).await;
                return Err(e);
            }
        };
        if existing_flags.cancel_requested {
            let mut cancelled = durable.clone();
            cancelled.status = "cancelled".into();
            cancelled.completed_at = Some(Utc::now());
            cancelled.error = "run cancelled".into();
            let _ = store.save_run_if_owned(cancelled, &holder).await;
            let _ = store.release_run_lease(run_id, &holder).await;
            return Err(FoundryError::Conflict(format!(
                "run {run_id:?} was cancelled during resume"
            )));
        }
        if let Err(e) = store.clear_steering(run_id).await {
            let _ = store.release_run_lease(run_id, &holder).await;
            return Err(e);
        }
        let mut run_rec = durable.clone();
        run_rec.status = "running".into();
        let saved = match store.save_run_if_owned(run_rec.clone(), &holder).await {
            Ok(b) => b,
            Err(e) => {
                let _ = store.release_run_lease(run_id, &holder).await;
                return Err(e);
            }
        };
        if !saved {
            let _ = store.release_run_lease(run_id, &holder).await;
            return Err(FoundryError::Conflict(format!(
                "lost ownership of run {run_id:?} during resume"
            )));
        }

        self.controls.write().unwrap().insert(
            run_id.to_string(),
            LiveRunControl {
                cancel_requested: false,
                pause_requested: false,
            },
        );
        let running_view = merge_record_and_snapshot(&run_rec, Some(&snap));
        self.runs
            .write()
            .unwrap()
            .insert(run_id.to_string(), running_view.clone());

        let (completed, edges_fired) = state_from_snapshot(&snap);
        let meta = RunMeta {
            started_at: durable.started_at,
            started_by: durable.started_by,
            forked_from: durable.forked_from,
            allow_deleted_ingots: true,
        };
        let this = Arc::clone(self);
        let rid = run_id.to_string();
        let def_hash = snap.workflow_def_hash.clone();
        let ctx = snap.context.clone();
        let seq = snap.snapshot_seq;
        self.spawn_driver_task(async move {
            this.drive_run(
                wf,
                def_hash,
                rid,
                meta,
                ctx,
                completed,
                edges_fired,
                seq,
                Some(holder),
            )
            .await;
        })
        .await;
        Ok(running_view)
    }

    pub async fn fork_run(
        self: &Arc<Self>,
        source_run_id: &str,
        opts: ForkOptions,
        started_by: String,
    ) -> Result<WorkflowRun> {
        let store = self
            .store
            .as_ref()
            .ok_or_else(|| FoundryError::Unavailable("fork requires a snapshot store".into()))?;
        let source_snap = match &opts.from_snapshot {
            Some(sid) if !sid.is_empty() => {
                let snap = store.load_snapshot(sid).await?;
                if snap.run.id != source_run_id {
                    return Err(FoundryError::NotFound(format!(
                        "snapshot {sid:?} does not belong to run {source_run_id:?}"
                    )));
                }
                snap
            }
            _ => store.latest_snapshot(source_run_id).await?,
        };
        let wf = self.resolve_workflow_for_snapshot(&source_snap).await?;
        let new_id = format!("run-{}", &Uuid::new_v4().simple().to_string()[..12]);
        let now = Utc::now();

        let (mut completed, mut edges_fired) = state_from_snapshot(&source_snap);
        let mut ctx = source_snap.context.clone();
        if let Some(new_in) = opts.input
            && let Some(obj) = ctx.as_object_mut()
        {
            obj.insert("input".into(), new_in);
        }

        // Apply node_overrides: inject overridden outputs as completed nodes and invalidate downstream nodes.
        if !opts.node_overrides.is_empty() {
            let mut downstream = HashSet::new();
            let mut queue: Vec<String> = opts.node_overrides.keys().cloned().collect();
            while let Some(u) = queue.pop() {
                for e in &wf.edges {
                    if e.from == u && downstream.insert(e.to.clone()) {
                        queue.push(e.to.clone());
                    }
                }
            }
            for d in &downstream {
                completed.remove(d);
                edges_fired.retain(|(_, to), _| to != d);
                if let Some(steps_obj) = ctx.get_mut("steps").and_then(|v| v.as_object_mut()) {
                    steps_obj.remove(d);
                }
            }
            for (node_name, val) in opts.node_overrides {
                completed.insert(
                    node_name.clone(),
                    StepResult {
                        name: node_name.clone(),
                        status: "completed".into(),
                        duration_ms: 0,
                        output: Some(val.clone()),
                        error: String::new(),
                        error_code: String::new(),
                        started_at: Some(now),
                        completed_at: Some(now),
                        module_hash: "override".into(),
                        inbound_edges_fired: Vec::new(),
                    },
                );
                if let Some(steps_obj) = ctx.get_mut("steps").and_then(|v| v.as_object_mut()) {
                    steps_obj.insert(node_name, json!({ "output": val }));
                }
            }
        }

        let input_val = ctx.get("input").cloned().unwrap_or(Value::Null);
        let run_rec = RunRecord {
            id: new_id.clone(),
            workflow_name: wf.name.clone(),
            workflow_version: wf.version,
            status: "running".into(),
            started_at: now,
            completed_at: None,
            input: input_val.clone(),
            forked_from: source_run_id.to_string(),
            started_by: started_by.clone(),
            error: String::new(),
        };
        let pending: Vec<String> = wf
            .nodes
            .iter()
            .filter(|n| !completed.contains_key(&n.name))
            .map(|n| n.name.clone())
            .collect();
        let ef: Vec<EdgeFiredEntry> = edges_fired
            .iter()
            .map(|((from, to), met)| EdgeFiredEntry {
                from: from.clone(),
                to: to.clone(),
                fired_at: now,
                condition_met: *met,
            })
            .collect();
        store
            .enqueue_run_with_snapshot(
                run_rec.clone(),
                Snapshot {
                    schema_version: SCHEMA_VERSION,
                    snapshot_id: String::new(),
                    snapshot_seq: 1,
                    run: run_rec,
                    workflow_def_hash: source_snap.workflow_def_hash.clone(),
                    context: ctx.clone(),
                    node_results: completed.values().map(step_to_record).collect(),
                    frontier: Frontier {
                        pending,
                        edges_fired: ef,
                        ..Default::default()
                    },
                    snapshotted_at: now,
                },
            )
            .await?;
        let holder = self.new_lease_holder();
        let lease_pod = match store
            .claim_run_lease(&new_id, &holder, self.lease_ttl)
            .await
        {
            Ok(true) => Some(holder),
            Ok(false) => {
                let _ = store
                    .cancel_run_if_status(
                        &new_id,
                        &["running", "pending"],
                        "failed to claim initial lease for forked run",
                    )
                    .await;
                return Err(FoundryError::Conflict(format!(
                    "failed to claim lease for forked run {new_id:?}"
                )));
            }
            Err(e) => {
                let _ = store
                    .cancel_run_if_status(
                        &new_id,
                        &["running", "pending"],
                        "failed to claim initial lease for forked run",
                    )
                    .await;
                return Err(e);
            }
        };

        let run = WorkflowRun {
            id: new_id.clone(),
            workflow: wf.name.clone(),
            status: "running".into(),
            input: input_val,
            started_at: now,
            completed_at: None,
            duration_ms: 0,
            steps: completed.values().cloned().collect(),
            error: String::new(),
            started_by: started_by.clone(),
        };
        self.runs
            .write()
            .unwrap()
            .insert(new_id.clone(), run.clone());
        self.controls.write().unwrap().insert(
            new_id.clone(),
            LiveRunControl {
                cancel_requested: false,
                pause_requested: false,
            },
        );

        let meta = RunMeta {
            started_at: now,
            started_by,
            forked_from: source_run_id.to_string(),
            allow_deleted_ingots: true,
        };
        let this = Arc::clone(self);
        let def_hash = source_snap.workflow_def_hash;
        self.spawn_driver_task(async move {
            this.drive_run(
                wf,
                def_hash,
                new_id,
                meta,
                ctx,
                completed,
                edges_fired,
                1,
                lease_pod,
            )
            .await;
        })
        .await;
        Ok(run)
    }

    /// Hydrates and resumes all in-flight `running` runs on startup (single-binary crash recovery).
    pub async fn hydrate_running_runs(self: &Arc<Self>) -> Result<usize> {
        let Some(store) = &self.store else {
            return Ok(0);
        };
        let running = store.list_runs_by_status("running").await?;
        let mut count = 0;
        for rec in running {
            let holder = self.new_lease_holder();
            let claimed = store
                .claim_run_lease(&rec.id, &holder, self.lease_ttl)
                .await
                .unwrap_or(false);
            if !claimed {
                continue;
            }
            match store.latest_snapshot(&rec.id).await {
                Ok(snap) => {
                    // Reconcile runs whose terminal snapshot committed before a
                    // crash prevented updating the run record status.
                    if matches!(
                        snap.run.status.as_str(),
                        "completed" | "failed" | "cancelled"
                    ) {
                        let _ = store.save_run_if_owned(snap.run.clone(), &holder).await;
                        let _ = store.release_run_lease(&rec.id, &holder).await;
                        continue;
                    }
                    match self.resolve_workflow_for_snapshot(&snap).await {
                        Ok(wf) => {
                            let (completed, edges_fired) = state_from_snapshot(&snap);
                            self.controls.write().unwrap().insert(
                                rec.id.clone(),
                                LiveRunControl {
                                    cancel_requested: false,
                                    pause_requested: false,
                                },
                            );
                            let meta = RunMeta {
                                started_at: rec.started_at,
                                started_by: rec.started_by.clone(),
                                forked_from: rec.forked_from.clone(),
                                allow_deleted_ingots: true,
                            };
                            let this = Arc::clone(self);
                            let rid = rec.id.clone();
                            let def_hash = snap.workflow_def_hash.clone();
                            let ctx = snap.context.clone();
                            let seq = snap.snapshot_seq;
                            self.spawn_driver_task(async move {
                                this.drive_run(
                                    wf,
                                    def_hash,
                                    rid,
                                    meta,
                                    ctx,
                                    completed,
                                    edges_fired,
                                    seq,
                                    Some(holder),
                                )
                                .await;
                            })
                            .await;
                            count += 1;
                        }
                        Err(e) => {
                            tracing::error!(run_id = %rec.id, error = %e, "unrecoverable workflow def during startup recovery");
                            let _ = store.release_run_lease(&rec.id, &holder).await;
                        }
                    }
                }
                Err(e) => {
                    tracing::error!(run_id = %rec.id, error = %e, "missing snapshot during startup recovery");
                    let _ = store.release_run_lease(&rec.id, &holder).await;
                }
            }
        }
        Ok(count)
    }

    /// Starts the distributed runner dispatcher loop (claims `pending` runs via CAS).
    pub fn start_run_dispatcher(
        self: &Arc<Self>,
        mut shutdown: watch::Receiver<bool>,
    ) -> tokio::task::JoinHandle<()> {
        let this = Arc::clone(self);
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_millis(250));
            loop {
                if *shutdown.borrow() {
                    break;
                }
                tokio::select! {
                    biased;
                    res = shutdown.changed() => {
                        if res.is_err() || *shutdown.borrow() {
                            break;
                        }
                    }
                    _ = interval.tick() => {
                        if *shutdown.borrow() {
                            break;
                        }
                        this.dispatch_once().await;
                    }
                }
            }
        })
    }

    async fn dispatch_once(self: &Arc<Self>) {
        let Some(store) = &self.store else {
            return;
        };
        let Ok(pending) = store.list_runs_by_status("pending").await else {
            return;
        };
        for mut rec in pending {
            let holder = self.new_lease_holder();
            let claimed = store
                .claim_pending_run(&rec.id, &holder, self.lease_ttl)
                .await
                .unwrap_or(false);
            if !claimed {
                continue;
            }
            let lat = (Utc::now() - rec.started_at).num_milliseconds() as f64 / 1000.0;
            metrics::record_claimed(lat);

            let snap = match store.latest_snapshot(&rec.id).await {
                Ok(s) => s,
                Err(e @ FoundryError::NotFound(_)) | Err(e @ FoundryError::BadRequest(_)) => {
                    tracing::error!(run_id = %rec.id, error = %e, "claimed run missing recoverable snapshot; failing run");
                    rec.status = "failed".into();
                    rec.completed_at = Some(Utc::now());
                    rec.error = format!("unrecoverable run state: {e}");
                    let _ = store.save_run_if_owned(rec.clone(), &holder).await;
                    let _ = store.release_run_lease(&rec.id, &holder).await;
                    continue;
                }
                Err(e) => {
                    tracing::warn!(run_id = %rec.id, error = %e, "transient error loading snapshot after claim; releasing lease");
                    let _ = store.release_run_lease(&rec.id, &holder).await;
                    continue;
                }
            };
            // Reconcile runs whose terminal snapshot committed before a prior
            // crash/outage prevented updating the run record status.
            if matches!(
                snap.run.status.as_str(),
                "completed" | "failed" | "cancelled"
            ) {
                let _ = store.save_run_if_owned(snap.run.clone(), &holder).await;
                let _ = store.release_run_lease(&rec.id, &holder).await;
                continue;
            }
            let wf = match self.resolve_workflow_for_snapshot(&snap).await {
                Ok(w) => w,
                Err(e @ FoundryError::NotFound(_))
                | Err(e @ FoundryError::BadRequest(_))
                | Err(e @ FoundryError::Conflict(_)) => {
                    tracing::error!(run_id = %rec.id, error = %e, "claimed run workflow definition unrecoverable; failing run");
                    rec.status = "failed".into();
                    rec.completed_at = Some(Utc::now());
                    rec.error = format!("unrecoverable workflow definition: {e}");
                    let _ = store.save_run_if_owned(rec.clone(), &holder).await;
                    let _ = store.release_run_lease(&rec.id, &holder).await;
                    continue;
                }
                Err(e) => {
                    tracing::warn!(run_id = %rec.id, error = %e, "transient error resolving workflow def; releasing lease");
                    let _ = store.release_run_lease(&rec.id, &holder).await;
                    continue;
                }
            };

            let (completed, edges_fired) = state_from_snapshot(&snap);
            self.controls.write().unwrap().insert(
                rec.id.clone(),
                LiveRunControl {
                    cancel_requested: false,
                    pause_requested: false,
                },
            );
            let meta = RunMeta {
                started_at: rec.started_at,
                started_by: rec.started_by.clone(),
                forked_from: rec.forked_from.clone(),
                allow_deleted_ingots: snap.snapshot_seq > 1,
            };
            let this = Arc::clone(self);
            let rid = rec.id.clone();
            let def_hash = snap.workflow_def_hash.clone();
            let ctx = snap.context.clone();
            let seq = snap.snapshot_seq;
            self.spawn_driver_task(async move {
                this.drive_run(
                    wf,
                    def_hash,
                    rid,
                    meta,
                    ctx,
                    completed,
                    edges_fired,
                    seq,
                    Some(holder),
                )
                .await;
            })
            .await;
        }
    }

    /// Starts the expired-lease reaper loop for distributed runners.
    pub fn start_reaper(
        self: &Arc<Self>,
        mut shutdown: watch::Receiver<bool>,
    ) -> tokio::task::JoinHandle<()> {
        let this = Arc::clone(self);
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(5));
            loop {
                if *shutdown.borrow() {
                    break;
                }
                tokio::select! {
                    biased;
                    res = shutdown.changed() => {
                        if res.is_err() || *shutdown.borrow() {
                            break;
                        }
                    }
                    _ = interval.tick() => {
                        if *shutdown.borrow() {
                            break;
                        }
                        if let Some(store) = &this.store
                            && let Ok(n) = store.reap_expired_runs().await
                            && n > 0
                        {
                            metrics::inc_reaper_unclaims(n as u64);
                        }
                    }
                }
            }
        })
    }

    /// Stops all local workflow drivers and lease renewers and waits for them
    /// (including their node/fan-out tasks) to unwind before releasing pod
    /// leases so no in-flight driver or renewer can race a peer reclaiming a run.
    pub async fn shutdown_and_release_leases(&self) {
        let _ = self.driver_shutdown_tx.send(true);
        let mut set = self.active_drivers.lock().await;
        let drain = async { while set.join_next().await.is_some() {} };
        if tokio::time::timeout(Duration::from_secs(10), drain)
            .await
            .is_err()
        {
            set.abort_all();
            while set.join_next().await.is_some() {}
        }
        drop(set);

        // Also wait for all lease renewers (which observe `driver_shutdown_rx`)
        // to stop before releasing leases so a detached renewer cannot extend a
        // lease while shutdown is releasing it.
        let mut rset = self.active_renewers.lock().await;
        let rdrain = async { while rset.join_next().await.is_some() {} };
        if tokio::time::timeout(Duration::from_secs(5), rdrain)
            .await
            .is_err()
        {
            rset.abort_all();
            while rset.join_next().await.is_some() {}
        }
        drop(rset);

        if let Some(store) = &self.store {
            let _ = store.release_all_run_leases(&self.pod_id).await;
        }
    }

    async fn resolve_workflow_for_snapshot(&self, snap: &Snapshot) -> Result<Workflow> {
        if let Some(store) = &self.store {
            match store.load_def(&snap.workflow_def_hash).await {
                Ok(def) => {
                    let mut wf: Workflow = serde_json::from_value(def.body)
                        .map_err(|e| FoundryError::Storage(format!("corrupt workflow def: {e}")))?;
                    wf.normalize_and_validate()?;
                    return Ok(wf);
                }
                Err(FoundryError::NotFound(_)) => {}
                Err(e) => return Err(e),
            }
        }
        // Fallback only if the in-memory definition matches the exact recorded hash.
        let wf = self.get(&snap.run.workflow_name)?;
        let body = serde_json::to_value(&wf).map_err(|e| FoundryError::Storage(e.to_string()))?;
        let raw = serde_json::to_vec(&body).unwrap_or_default();
        let hash = foundry_snapshot::def_record_hash(&wf.name, wf.version, &raw);
        let legacy_hash = sha256_hex(&raw);
        if !snap.workflow_def_hash.is_empty()
            && hash != snap.workflow_def_hash
            && legacy_hash != snap.workflow_def_hash
        {
            return Err(FoundryError::Conflict(format!(
                "workflow {:?} definition hash mismatch: snapshot requires {}, current is {}",
                snap.run.workflow_name, snap.workflow_def_hash, hash
            )));
        }
        Ok(wf)
    }

    // --- Core Topological DAG Execution Loop ---

    #[allow(clippy::too_many_arguments)]
    async fn drive_run(
        self: Arc<Self>,
        wf: Workflow,
        def_hash: String,
        run_id: String,
        meta: RunMeta,
        mut ctx: Value,
        mut completed: HashMap<String, StepResult>,
        mut edges_fired: HashMap<(String, String), bool>,
        mut seq: i64,
        lease_pod: Option<String>,
    ) {
        metrics::inc_in_flight();
        let started_wall = Instant::now();
        let deadline = Duration::from_millis(wf.timeout_ms.max(1000) as u64);

        // Optional lease renewer task tracked in `active_renewers` and wired to
        // BOTH `lease_stop` AND `driver_shutdown_rx` so forced driver abort
        // cannot leave a detached renewer running.
        let lease_stop = Arc::new(tokio::sync::Notify::new());
        let lease_lost = Arc::new(std::sync::atomic::AtomicBool::new(false));
        if let (Some(pod), Some(store)) = (lease_pod.clone(), self.store.clone()) {
            let stop = lease_stop.clone();
            let lost = lease_lost.clone();
            let rid = run_id.clone();
            let ttl = self.lease_ttl;
            let mut drv_shutdown = self.driver_shutdown_rx.clone();
            self.spawn_renewer_task(async move {
                let mut tick = tokio::time::interval(ttl / 3);
                loop {
                    if *drv_shutdown.borrow() {
                        break;
                    }
                    tokio::select! {
                        biased;
                        _ = stop.notified() => break,
                        res = drv_shutdown.changed() => {
                            if res.is_err() || *drv_shutdown.borrow() {
                                break;
                            }
                        }
                        _ = tick.tick() => {
                            match store.renew_run_lease(&rid, &pod, ttl).await {
                                Ok(true) => {}
                                _ => {
                                    lost.store(true, std::sync::atomic::Ordering::SeqCst);
                                    metrics::inc_lease_lost();
                                    break;
                                }
                            }
                        }
                    }
                }
            })
            .await;
        }

        let node_map: HashMap<String, Node> = wf
            .nodes
            .iter()
            .map(|n| (n.name.clone(), n.clone()))
            .collect();
        let mut inbound: HashMap<String, Vec<crate::model::Edge>> = HashMap::new();
        for n in &wf.nodes {
            inbound.insert(n.name.clone(), Vec::new());
        }
        for e in &wf.edges {
            inbound.entry(e.to.clone()).or_default().push(e.clone());
        }

        let sem = Arc::new(Semaphore::new(wf.max_concurrency.max(1)));
        let mut final_status = "completed".to_string();
        // Restore any step-level error from recovered failed steps before the
        // ready-node scan so a resumed/recovered failed run preserves its reason.
        let mut final_error = completed
            .values()
            .find(|s| s.status == "failed" && !s.error.is_empty())
            .map(|s| s.error.clone())
            .unwrap_or_default();
        let mut lost_ownership = false;

        'outer: loop {
            if *self.driver_shutdown_rx.borrow()
                || lease_lost.load(std::sync::atomic::Ordering::SeqCst)
            {
                lost_ownership = true;
                break 'outer;
            }
            let remaining_budget = deadline.saturating_sub(started_wall.elapsed());
            if remaining_budget.is_zero() {
                final_status = "cancelled".into();
                final_error = format!("workflow timed out after {}ms", wf.timeout_ms);
                break 'outer;
            }

            // Check in-memory + distributed steering flags (bounded by workflow deadline).
            let (mut pause_req, mut cancel_req) = self
                .controls
                .read()
                .unwrap()
                .get(&run_id)
                .map(|c| (c.pause_requested, c.cancel_requested))
                .unwrap_or((false, false));
            if let Some(store) = &self.store {
                match tokio::time::timeout(remaining_budget, store.get_steering(&run_id)).await {
                    Ok(Ok(flags)) => {
                        pause_req |= flags.pause_requested;
                        cancel_req |= flags.cancel_requested;
                    }
                    Ok(Err(_)) => {}
                    Err(_) => {
                        final_status = "cancelled".into();
                        final_error = format!("workflow timed out after {}ms", wf.timeout_ms);
                        break 'outer;
                    }
                }
            }
            if cancel_req {
                final_status = "cancelled".into();
                final_error = "run cancelled".into();
                break 'outer;
            }
            if pause_req {
                final_status = "paused".into();
                break 'outer;
            }

            // Determine ready, skippable, or condition-errored nodes for this wave.
            let mut ready_nodes = Vec::new();
            let mut skipped_any = false;
            let mut cond_failed = false;
            for node in &wf.nodes {
                if completed.contains_key(&node.name) {
                    continue;
                }
                let in_edges = &inbound[&node.name];
                if !in_edges.iter().all(|e| completed.contains_key(&e.from)) {
                    continue;
                }
                // Evaluate inbound edges' `when:` clauses strictly (surface errors).
                let mut edge_eval_err: Option<String> = None;
                for e in in_edges {
                    let key = (e.from.clone(), e.to.clone());
                    if let std::collections::hash_map::Entry::Vacant(slot) = edges_fired.entry(key)
                    {
                        let src_ok = completed
                            .get(&e.from)
                            .map(|r| r.status != "skipped")
                            .unwrap_or(false);
                        if !src_ok {
                            slot.insert(false);
                        } else {
                            match evaluate_condition(&e.when, &ctx) {
                                Ok(v) => {
                                    slot.insert(v);
                                }
                                Err(err) => {
                                    edge_eval_err = Some(format!(
                                        "edge {} -> {} condition error: {err}",
                                        e.from, e.to
                                    ));
                                    break;
                                }
                            }
                        }
                    }
                }
                if let Some(err_msg) = edge_eval_err {
                    let now = Utc::now();
                    completed.insert(
                        node.name.clone(),
                        StepResult {
                            name: node.name.clone(),
                            status: "failed".into(),
                            duration_ms: 0,
                            output: None,
                            error: err_msg.clone(),
                            error_code: "condition_error".into(),
                            started_at: Some(now),
                            completed_at: Some(now),
                            module_hash: String::new(),
                            inbound_edges_fired: Vec::new(),
                        },
                    );
                    if final_error.is_empty() {
                        final_error = err_msg;
                    }
                    cond_failed = true;
                    continue;
                }

                // Evaluate node trigger rule.
                let (should_run, fired_from) =
                    evaluate_trigger(node, in_edges, &completed, &edges_fired);
                if !should_run {
                    completed.insert(
                        node.name.clone(),
                        StepResult {
                            name: node.name.clone(),
                            status: "skipped".into(),
                            duration_ms: 0,
                            output: None,
                            error: String::new(),
                            error_code: String::new(),
                            started_at: None,
                            completed_at: None,
                            module_hash: String::new(),
                            inbound_edges_fired: fired_from,
                        },
                    );
                    skipped_any = true;
                    continue;
                }

                // A malformed node condition must fail the step instead of silently skipping it.
                if !node.condition.is_empty() {
                    match evaluate_condition(&node.condition, &ctx) {
                        Ok(true) => {}
                        Ok(false) => {
                            completed.insert(
                                node.name.clone(),
                                StepResult {
                                    name: node.name.clone(),
                                    status: "skipped".into(),
                                    duration_ms: 0,
                                    output: None,
                                    error: String::new(),
                                    error_code: String::new(),
                                    started_at: None,
                                    completed_at: None,
                                    module_hash: String::new(),
                                    inbound_edges_fired: fired_from,
                                },
                            );
                            skipped_any = true;
                            continue;
                        }
                        Err(err) => {
                            let now = Utc::now();
                            let err_msg = format!("node {} condition error: {err}", node.name);
                            completed.insert(
                                node.name.clone(),
                                StepResult {
                                    name: node.name.clone(),
                                    status: "failed".into(),
                                    duration_ms: 0,
                                    output: None,
                                    error: err_msg.clone(),
                                    error_code: "condition_error".into(),
                                    started_at: Some(now),
                                    completed_at: Some(now),
                                    module_hash: String::new(),
                                    inbound_edges_fired: fired_from,
                                },
                            );
                            if final_error.is_empty() {
                                final_error = err_msg;
                            }
                            cond_failed = true;
                            continue;
                        }
                    }
                }

                ready_nodes.push((node.clone(), fired_from));
            }

            if cond_failed && wf.on_failure == "stop" {
                final_status = "failed".into();
                break 'outer;
            }

            if ready_nodes.is_empty() {
                if skipped_any || cond_failed {
                    continue;
                }
                break 'outer;
            }

            // Interleave wave admission with completion checkpointing AND enforce
            // the workflow deadline, steering flags, on_failure=="stop", and lease
            // ownership during both admission and active waits.
            let mut pending_iter = ready_nodes.into_iter().peekable();
            let mut join_set: JoinSet<(String, StepResult)> = JoinSet::new();
            let mut in_flight_nodes: HashMap<tokio::task::Id, String> = HashMap::new();
            // Include failures recovered from a prior checkpoint so `on_failure == "stop"`
            // never admits new nodes after recovery from an already-failed step.
            let prior_failed = completed.values().any(|s| s.status == "failed");
            let mut wave_failed = cond_failed || prior_failed;
            let mut timed_out = false;
            let mut stop_admitting = wave_failed && wf.on_failure == "stop";

            while (!stop_admitting && pending_iter.peek().is_some()) || !join_set.is_empty() {
                if *self.driver_shutdown_rx.borrow()
                    || lease_lost.load(std::sync::atomic::Ordering::SeqCst)
                {
                    lost_ownership = true;
                    join_set.abort_all();
                    while join_set.join_next().await.is_some() {}
                    break 'outer;
                }
                let remaining = deadline.saturating_sub(started_wall.elapsed());
                if remaining.is_zero() {
                    timed_out = true;
                    join_set.abort_all();
                    while join_set.join_next().await.is_some() {}
                    break;
                }

                // Recheck steering before admitting any additional node in this wave.
                if !stop_admitting && pending_iter.peek().is_some() {
                    let (mut p_req, mut c_req) = self
                        .controls
                        .read()
                        .unwrap()
                        .get(&run_id)
                        .map(|c| (c.pause_requested, c.cancel_requested))
                        .unwrap_or((false, false));
                    if let Some(store) = &self.store {
                        let rem = deadline.saturating_sub(started_wall.elapsed());
                        if rem.is_zero() {
                            timed_out = true;
                            join_set.abort_all();
                            while join_set.join_next().await.is_some() {}
                            break;
                        }
                        match tokio::time::timeout(rem, store.get_steering(&run_id)).await {
                            Ok(Ok(flags)) => {
                                p_req |= flags.pause_requested;
                                c_req |= flags.cancel_requested;
                            }
                            Ok(Err(_)) => {}
                            Err(_) => {
                                timed_out = true;
                                join_set.abort_all();
                                while join_set.join_next().await.is_some() {}
                                break;
                            }
                        }
                    }
                    if c_req || p_req {
                        stop_admitting = true;
                    }
                }

                let can_admit = !stop_admitting && pending_iter.peek().is_some();

                if can_admit && !join_set.is_empty() {
                    tokio::select! {
                        biased;
                        joined = tokio::time::timeout(remaining, join_set.join_next_with_id()) => {
                            match joined {
                                Ok(Some(res)) => {
                                    let (node_name, step_res) = unpack_joined(res, &mut in_flight_nodes);
                                    if step_res.status == "failed" {
                                        wave_failed = true;
                                        if final_error.is_empty() {
                                            final_error = step_res.error.clone();
                                        }
                                        if wf.on_failure == "stop" {
                                            stop_admitting = true;
                                        }
                                    }
                                    if let Some(out) = &step_res.output
                                        && let Some(steps_obj) = ctx.get_mut("steps").and_then(|v| v.as_object_mut())
                                    {
                                        steps_obj.insert(node_name.clone(), json!({ "output": out }));
                                    }
                                    completed.insert(node_name, step_res);
                                    seq += 1;
                                    match self.persist_progress(
                                        &wf,
                                        &def_hash,
                                        &run_id,
                                        &meta,
                                        "running",
                                        &ctx,
                                        &completed,
                                        &edges_fired,
                                        seq,
                                        &node_map,
                                        "",
                                        lease_pod.as_deref(),
                                    ).await {
                                        Ok(true) => {}
                                        _ => {
                                            lost_ownership = true;
                                            join_set.abort_all();
                                            while join_set.join_next().await.is_some() {}
                                            break 'outer;
                                        }
                                    }
                                }
                                Ok(None) => {}
                                Err(_) => {
                                    timed_out = true;
                                    join_set.abort_all();
                                    while join_set.join_next().await.is_some() {}
                                    break;
                                }
                            }
                        }
                        perm_res = tokio::time::timeout(remaining, sem.clone().acquire_owned()) => {
                            match perm_res {
                                Ok(Ok(permit)) => {
                                    // Re-verify lease, shutdown, deadline, failure stop, and steering
                                    // after acquiring the permit so no ingot call starts after any stop signal.
                                    let mut p_req = false;
                                    let mut c_req = false;
                                    if let Some(c) = self.controls.read().unwrap().get(&run_id) {
                                        p_req = c.pause_requested;
                                        c_req = c.cancel_requested;
                                    }
                                    if let Some(store) = &self.store {
                                        let rem = deadline.saturating_sub(started_wall.elapsed());
                                        if rem.is_zero() {
                                            drop(permit);
                                            timed_out = true;
                                            join_set.abort_all();
                                            while join_set.join_next().await.is_some() {}
                                            break;
                                        }
                                        match tokio::time::timeout(rem, store.get_steering(&run_id)).await {
                                            Ok(Ok(flags)) => {
                                                p_req |= flags.pause_requested;
                                                c_req |= flags.cancel_requested;
                                            }
                                            Ok(Err(_)) => {}
                                            Err(_) => {
                                                drop(permit);
                                                timed_out = true;
                                                join_set.abort_all();
                                                while join_set.join_next().await.is_some() {}
                                                break;
                                            }
                                        }
                                    }
                                    if *self.driver_shutdown_rx.borrow()
                                        || lease_lost.load(std::sync::atomic::Ordering::SeqCst)
                                    {
                                        drop(permit);
                                        lost_ownership = true;
                                        join_set.abort_all();
                                        while join_set.join_next().await.is_some() {}
                                        break 'outer;
                                    }
                                    if deadline.saturating_sub(started_wall.elapsed()).is_zero() {
                                        drop(permit);
                                        timed_out = true;
                                        join_set.abort_all();
                                        while join_set.join_next().await.is_some() {}
                                        break;
                                    }
                                    if c_req || p_req || (wave_failed && wf.on_failure == "stop") {
                                        drop(permit);
                                        stop_admitting = true;
                                    } else if let Some((node, fired_from)) = pending_iter.next() {
                                        let this = Arc::clone(&self);
                                        let run_id_cl = run_id.clone();
                                        let wf_scope = wf.name.clone();
                                        let shared_sem = Arc::clone(&sem);
                                        let ctx_snapshot = ctx.clone();
                                        let nname = node.name.clone();
                                        let allow_del = meta.allow_deleted_ingots;
                                        let caller = meta.started_by.clone();
                                        let handle = join_set.spawn(async move {
                                            let res = this
                                                .execute_node(
                                                    &wf_scope,
                                                    &run_id_cl,
                                                    &node,
                                                    &ctx_snapshot,
                                                    fired_from,
                                                    shared_sem,
                                                    permit,
                                                    allow_del,
                                                    &caller,
                                                )
                                                .await;
                                            (node.name, res)
                                        });
                                        in_flight_nodes.insert(handle.id(), nname);
                                    }
                                }
                                _ => {
                                    timed_out = true;
                                    join_set.abort_all();
                                    while join_set.join_next().await.is_some() {}
                                    break;
                                }
                            }
                        }
                    }
                } else if can_admit {
                    match tokio::time::timeout(remaining, sem.clone().acquire_owned()).await {
                        Ok(Ok(permit)) => {
                            let mut p_req = false;
                            let mut c_req = false;
                            if let Some(c) = self.controls.read().unwrap().get(&run_id) {
                                p_req = c.pause_requested;
                                c_req = c.cancel_requested;
                            }
                            if let Some(store) = &self.store {
                                let rem = deadline.saturating_sub(started_wall.elapsed());
                                if rem.is_zero() {
                                    drop(permit);
                                    timed_out = true;
                                    join_set.abort_all();
                                    while join_set.join_next().await.is_some() {}
                                    break;
                                }
                                match tokio::time::timeout(rem, store.get_steering(&run_id)).await {
                                    Ok(Ok(flags)) => {
                                        p_req |= flags.pause_requested;
                                        c_req |= flags.cancel_requested;
                                    }
                                    Ok(Err(_)) => {}
                                    Err(_) => {
                                        drop(permit);
                                        timed_out = true;
                                        join_set.abort_all();
                                        while join_set.join_next().await.is_some() {}
                                        break;
                                    }
                                }
                            }
                            if *self.driver_shutdown_rx.borrow()
                                || lease_lost.load(std::sync::atomic::Ordering::SeqCst)
                            {
                                drop(permit);
                                lost_ownership = true;
                                join_set.abort_all();
                                while join_set.join_next().await.is_some() {}
                                break 'outer;
                            }
                            if deadline.saturating_sub(started_wall.elapsed()).is_zero() {
                                drop(permit);
                                timed_out = true;
                                join_set.abort_all();
                                while join_set.join_next().await.is_some() {}
                                break;
                            }
                            if c_req || p_req || (wave_failed && wf.on_failure == "stop") {
                                drop(permit);
                                stop_admitting = true;
                            } else if let Some((node, fired_from)) = pending_iter.next() {
                                let this = Arc::clone(&self);
                                let run_id_cl = run_id.clone();
                                let wf_scope = wf.name.clone();
                                let shared_sem = Arc::clone(&sem);
                                let ctx_snapshot = ctx.clone();
                                let nname = node.name.clone();
                                let allow_del = meta.allow_deleted_ingots;
                                let caller = meta.started_by.clone();
                                let handle = join_set.spawn(async move {
                                    let res = this
                                        .execute_node(
                                            &wf_scope,
                                            &run_id_cl,
                                            &node,
                                            &ctx_snapshot,
                                            fired_from,
                                            shared_sem,
                                            permit,
                                            allow_del,
                                            &caller,
                                        )
                                        .await;
                                    (node.name, res)
                                });
                                in_flight_nodes.insert(handle.id(), nname);
                            }
                        }
                        _ => {
                            timed_out = true;
                            join_set.abort_all();
                            while join_set.join_next().await.is_some() {}
                            break;
                        }
                    }
                } else {
                    match tokio::time::timeout(remaining, join_set.join_next_with_id()).await {
                        Ok(Some(res)) => {
                            let (node_name, step_res) = unpack_joined(res, &mut in_flight_nodes);
                            if step_res.status == "failed" {
                                wave_failed = true;
                                if final_error.is_empty() {
                                    final_error = step_res.error.clone();
                                }
                                if wf.on_failure == "stop" {
                                    stop_admitting = true;
                                }
                            }
                            if let Some(out) = &step_res.output
                                && let Some(steps_obj) =
                                    ctx.get_mut("steps").and_then(|v| v.as_object_mut())
                            {
                                steps_obj.insert(node_name.clone(), json!({ "output": out }));
                            }
                            completed.insert(node_name, step_res);
                            seq += 1;
                            match self
                                .persist_progress(
                                    &wf,
                                    &def_hash,
                                    &run_id,
                                    &meta,
                                    "running",
                                    &ctx,
                                    &completed,
                                    &edges_fired,
                                    seq,
                                    &node_map,
                                    "",
                                    lease_pod.as_deref(),
                                )
                                .await
                            {
                                Ok(true) => {}
                                _ => {
                                    lost_ownership = true;
                                    join_set.abort_all();
                                    while join_set.join_next().await.is_some() {}
                                    break 'outer;
                                }
                            }
                        }
                        Ok(None) => break,
                        Err(_) => {
                            timed_out = true;
                            join_set.abort_all();
                            while join_set.join_next().await.is_some() {}
                            break;
                        }
                    }
                }
            }

            if timed_out {
                final_status = "cancelled".into();
                final_error = format!("workflow timed out after {}ms", wf.timeout_ms);
                break 'outer;
            }
            if wave_failed && wf.on_failure == "stop" {
                final_status = "failed".into();
                break 'outer;
            }
        }

        if lost_ownership {
            // Lost lease or durable checkpoint failed: stop immediately without
            // clobbering state owned by another driver.
            lease_stop.notify_waiters();
            self.controls.write().unwrap().remove(&run_id);
            metrics::dec_in_flight();
            return;
        }

        if final_status == "completed"
            && completed.values().any(|s| s.status == "failed")
            && wf.on_failure == "stop"
        {
            final_status = "failed".into();
        }

        seq += 1;
        let _ = self
            .persist_progress(
                &wf,
                &def_hash,
                &run_id,
                &meta,
                &final_status,
                &ctx,
                &completed,
                &edges_fired,
                seq,
                &node_map,
                &final_error,
                lease_pod.as_deref(),
            )
            .await;

        lease_stop.notify_waiters();
        if let (Some(pod), Some(store)) = (lease_pod, &self.store) {
            let _ = store.release_run_lease(&run_id, &pod).await;
        }
        self.controls.write().unwrap().remove(&run_id);
        metrics::dec_in_flight();
    }

    #[allow(clippy::too_many_arguments)]
    async fn execute_node(
        &self,
        workflow_scope: &str,
        run_id: &str,
        node: &Node,
        ctx: &Value,
        fired_from: Vec<String>,
        shared_sem: Arc<Semaphore>,
        node_permit: OwnedSemaphorePermit,
        allow_deleted: bool,
        started_by: &str,
    ) -> StepResult {
        let started_at = Utc::now();
        let t0 = Instant::now();

        // Enforce runtime `Action::Invoke` ACL for every referenced ingot (both
        // registry and snapshot-store fallback) when an authorizer is configured.
        if let Some(ref ing_ref) = node.ingot {
            let authz_opt = self.authorizer.read().unwrap().clone();
            if let Some(authz) = authz_opt
                && !started_by.is_empty()
            {
                let id = Identity::user(started_by);
                if let Err(e) = authz
                    .check(
                        &id,
                        &ResourceRef::prod(ResourceType::Ingot, &ing_ref.name),
                        Action::Invoke,
                    )
                    .await
                {
                    return StepResult {
                        name: node.name.clone(),
                        status: "failed".into(),
                        duration_ms: t0.elapsed().as_millis() as i64,
                        output: None,
                        error: format!("unauthorized ingot {:?}: {e}", ing_ref.name),
                        error_code: "forbidden".into(),
                        started_at: Some(started_at),
                        completed_at: Some(Utc::now()),
                        module_hash: String::new(),
                        inbound_edges_fired: fired_from,
                    };
                }
            }
        }

        let (resolved, err_code) = match self
            .resolver
            .resolve(workflow_scope, node, allow_deleted)
            .await
        {
            Ok(v) => v,
            Err(e) => {
                return StepResult {
                    name: node.name.clone(),
                    status: "failed".into(),
                    duration_ms: t0.elapsed().as_millis() as i64,
                    output: None,
                    error: e.to_string(),
                    error_code: String::new(),
                    started_at: Some(started_at),
                    completed_at: Some(Utc::now()),
                    module_hash: String::new(),
                    inbound_edges_fired: fired_from,
                };
            }
        };
        if let Some(code) = err_code {
            return StepResult {
                name: node.name.clone(),
                status: "failed".into(),
                duration_ms: t0.elapsed().as_millis() as i64,
                output: None,
                error: format!("module SHA-256 mismatch (got {})", resolved.hash),
                error_code: code,
                started_at: Some(started_at),
                completed_at: Some(Utc::now()),
                module_hash: resolved.hash,
                inbound_edges_fired: fired_from,
            };
        }

        // Compute node input: static `input`, `input_from` JSONPath, or workflow `$.input`.
        let node_input = if let Some(ref static_in) = node.input {
            static_in.clone()
        } else if !node.input_from.is_empty() {
            resolve_jsonpath(&node.input_from, ctx)
                .cloned()
                .unwrap_or(Value::Null)
        } else {
            ctx.get("input").cloned().unwrap_or(Value::Null)
        };

        let idem = if node.idempotency_key.is_empty() {
            None
        } else {
            Some(node.idempotency_key.replace("${run.id}", run_id))
        };

        // Concurrent array fan-out sharing the workflow-wide `max_concurrency`
        // semaphore (dropping the parent node permit before acquiring child permits)
        // and interleaving admission with completion to abort promptly on first error.
        if node.parallel
            && let Some(arr) = node_input.as_array()
        {
            drop(node_permit);
            let shared_ingot = Arc::new(resolved.ingot);
            let shared_hash: Arc<str> = Arc::from(resolved.hash.as_str());
            let mut pending = arr.iter().enumerate().peekable();
            let mut set: JoinSet<(usize, Result<Value>)> = JoinSet::new();
            let mut slots: Vec<Option<Value>> = vec![None; arr.len()];
            let mut first_err: Option<String> = None;

            while first_err.is_none() && (pending.peek().is_some() || !set.is_empty()) {
                if pending.peek().is_some() && !set.is_empty() {
                    tokio::select! {
                        biased;
                        joined = set.join_next() => {
                            match joined {
                                Some(Ok((idx, Ok(val)))) => slots[idx] = Some(val),
                                Some(Ok((_, Err(e)))) => {
                                    first_err = Some(e.to_string());
                                    set.abort_all();
                                }
                                Some(Err(e)) => {
                                    first_err = Some(format!("fan-out task panicked: {e}"));
                                    set.abort_all();
                                }
                                None => {}
                            }
                        }
                        perm = shared_sem.clone().acquire_owned() => {
                            let Ok(permit) = perm else { break; };
                            if let Some((idx, item)) = pending.next() {
                                let eng = Arc::clone(&self.engine);
                                let hash = Arc::clone(&shared_hash);
                                let ing = Arc::clone(&shared_ingot);
                                let bytes = serde_json::to_vec(item).unwrap_or_default();
                                let item_idem = idem.as_ref().map(|k| format!("{k}.{idx}"));
                                set.spawn(async move {
                                    let _permit = permit;
                                    let opts = ExecuteOptions {
                                        idempotency_key: item_idem,
                                        ..Default::default()
                                    };
                                    let res = eng
                                        .execute_resolved(&hash, &ing, &bytes, opts)
                                        .await
                                        .map(|out| {
                                            serde_json::from_slice(&out).unwrap_or_else(|_| {
                                                Value::String(String::from_utf8_lossy(&out).into())
                                            })
                                        });
                                    (idx, res)
                                });
                            }
                        }
                    }
                } else if pending.peek().is_some() {
                    let Ok(permit) = shared_sem.clone().acquire_owned().await else {
                        break;
                    };
                    if let Some((idx, item)) = pending.next() {
                        let eng = Arc::clone(&self.engine);
                        let hash = Arc::clone(&shared_hash);
                        let ing = Arc::clone(&shared_ingot);
                        let bytes = serde_json::to_vec(item).unwrap_or_default();
                        let item_idem = idem.as_ref().map(|k| format!("{k}.{idx}"));
                        set.spawn(async move {
                            let _permit = permit;
                            let opts = ExecuteOptions {
                                idempotency_key: item_idem,
                                ..Default::default()
                            };
                            let res =
                                eng.execute_resolved(&hash, &ing, &bytes, opts)
                                    .await
                                    .map(|out| {
                                        serde_json::from_slice(&out).unwrap_or_else(|_| {
                                            Value::String(String::from_utf8_lossy(&out).into())
                                        })
                                    });
                            (idx, res)
                        });
                    }
                } else {
                    match set.join_next().await {
                        Some(Ok((idx, Ok(val)))) => slots[idx] = Some(val),
                        Some(Ok((_, Err(e)))) => {
                            first_err = Some(e.to_string());
                            set.abort_all();
                        }
                        Some(Err(e)) => {
                            first_err = Some(format!("fan-out task panicked: {e}"));
                            set.abort_all();
                        }
                        None => break,
                    }
                }
            }
            if let Some(err) = first_err {
                set.abort_all();
                while set.join_next().await.is_some() {}
                return StepResult {
                    name: node.name.clone(),
                    status: "failed".into(),
                    duration_ms: t0.elapsed().as_millis() as i64,
                    output: None,
                    error: err,
                    error_code: String::new(),
                    started_at: Some(started_at),
                    completed_at: Some(Utc::now()),
                    module_hash: resolved.hash,
                    inbound_edges_fired: fired_from,
                };
            }
            let results: Vec<Value> = slots
                .into_iter()
                .map(|o| o.unwrap_or(Value::Null))
                .collect();
            return StepResult {
                name: node.name.clone(),
                status: "completed".into(),
                duration_ms: t0.elapsed().as_millis() as i64,
                output: Some(Value::Array(results)),
                error: String::new(),
                error_code: String::new(),
                started_at: Some(started_at),
                completed_at: Some(Utc::now()),
                module_hash: resolved.hash,
                inbound_edges_fired: fired_from,
            };
        }

        let _permit = node_permit;

        let input_bytes = serde_json::to_vec(&node_input).unwrap_or_default();
        let opts = ExecuteOptions {
            idempotency_key: idem,
            ..Default::default()
        };
        match self
            .engine
            .execute_resolved(&resolved.hash, &resolved.ingot, &input_bytes, opts)
            .await
        {
            Ok(out) => {
                let val: Value = serde_json::from_slice(&out)
                    .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&out).into()));
                StepResult {
                    name: node.name.clone(),
                    status: "completed".into(),
                    duration_ms: t0.elapsed().as_millis() as i64,
                    output: Some(val),
                    error: String::new(),
                    error_code: String::new(),
                    started_at: Some(started_at),
                    completed_at: Some(Utc::now()),
                    module_hash: resolved.hash,
                    inbound_edges_fired: fired_from,
                }
            }
            Err(e) => StepResult {
                name: node.name.clone(),
                status: "failed".into(),
                duration_ms: t0.elapsed().as_millis() as i64,
                output: None,
                error: e.to_string(),
                error_code: String::new(),
                started_at: Some(started_at),
                completed_at: Some(Utc::now()),
                module_hash: resolved.hash,
                inbound_edges_fired: fired_from,
            },
        }
    }

    /// Persists progress durably (snapshot before run record) using lease-fenced
    /// store writes when owned by a pod. Returns `Ok(true)` if persisted and
    /// ownership is still held, `Ok(false)` if ownership was lost, or `Err` if
    /// durable writes failed after bounded retries.
    #[allow(clippy::too_many_arguments)]
    async fn persist_progress(
        &self,
        wf: &Workflow,
        def_hash: &str,
        run_id: &str,
        meta: &RunMeta,
        status: &str,
        ctx: &Value,
        completed: &HashMap<String, StepResult>,
        edges_fired: &HashMap<(String, String), bool>,
        seq: i64,
        _node_map: &HashMap<String, Node>,
        error: &str,
        lease_pod: Option<&str>,
    ) -> Result<bool> {
        let now = Utc::now();
        let is_terminal = matches!(status, "completed" | "failed" | "cancelled");
        let completed_at = if is_terminal { Some(now) } else { None };
        let ordered_steps: Vec<StepResult> = wf
            .nodes
            .iter()
            .filter_map(|n| completed.get(&n.name).cloned())
            .collect();
        let input = ctx.get("input").cloned().unwrap_or(Value::Null);

        if let Some(store) = &self.store {
            let run_rec = RunRecord {
                id: run_id.to_string(),
                workflow_name: wf.name.clone(),
                workflow_version: wf.version,
                status: status.to_string(),
                started_at: meta.started_at,
                completed_at,
                input: input.clone(),
                forked_from: meta.forked_from.clone(),
                started_by: meta.started_by.clone(),
                error: error.to_string(),
            };
            let pending: Vec<String> = wf
                .nodes
                .iter()
                .filter(|n| !completed.contains_key(&n.name))
                .map(|n| n.name.clone())
                .collect();
            let ef: Vec<EdgeFiredEntry> = edges_fired
                .iter()
                .map(|((from, to), met)| EdgeFiredEntry {
                    from: from.clone(),
                    to: to.clone(),
                    fired_at: now,
                    condition_met: *met,
                })
                .collect();
            let snap = Snapshot {
                schema_version: SCHEMA_VERSION,
                snapshot_id: String::new(),
                snapshot_seq: seq,
                run: run_rec.clone(),
                workflow_def_hash: def_hash.to_string(),
                context: ctx.clone(),
                node_results: ordered_steps.iter().map(step_to_record).collect(),
                frontier: Frontier {
                    pending,
                    edges_fired: ef,
                    ..Default::default()
                },
                snapshotted_at: now,
            };

            // Append the snapshot once (with bounded transient retries), then
            // retry only the run-record save so retries never re-append the same seq.
            let mut snap_saved = false;
            let mut last_err = None;
            for attempt in 0..3 {
                let snap_res = match lease_pod {
                    Some(pod) => store
                        .append_snapshot_if_owned(snap.clone(), pod)
                        .await
                        .map(|o| o.is_some()),
                    None => store.append_snapshot(snap.clone()).await.map(|_| true),
                };
                match snap_res {
                    Ok(false) => {
                        metrics::inc_lease_lost();
                        return Ok(false);
                    }
                    Ok(true) => {
                        snap_saved = true;
                        break;
                    }
                    Err(e) => {
                        last_err = Some(e);
                        if attempt < 2 {
                            tokio::time::sleep(Duration::from_millis(50 * (attempt + 1))).await;
                        }
                    }
                }
            }
            if !snap_saved {
                let err = last_err.unwrap_or_else(|| {
                    FoundryError::Storage("failed to persist workflow snapshot".into())
                });
                tracing::error!(run_id = %run_id, seq, error = %err, "snapshot persistence failed");
                return Err(err);
            }

            let mut persisted = false;
            for attempt in 0..3 {
                let run_res = match lease_pod {
                    Some(pod) => store.save_run_if_owned(run_rec.clone(), pod).await,
                    None => store.save_run(run_rec.clone()).await.map(|_| true),
                };
                match run_res {
                    Ok(false) => {
                        metrics::inc_lease_lost();
                        return Ok(false);
                    }
                    Ok(true) => {
                        persisted = true;
                        break;
                    }
                    Err(e) => {
                        last_err = Some(e);
                        if attempt < 2 {
                            tokio::time::sleep(Duration::from_millis(50 * (attempt + 1))).await;
                        }
                    }
                }
            }
            if !persisted {
                let err = last_err.unwrap_or_else(|| {
                    FoundryError::Storage("failed to persist workflow run record".into())
                });
                tracing::error!(run_id = %run_id, seq, error = %err, "run-record persistence failed");
                return Err(err);
            }
        }

        // Update local cache only after durable write succeeds.
        {
            let mut guard = self.runs.write().unwrap();
            let entry = guard
                .entry(run_id.to_string())
                .or_insert_with(|| WorkflowRun {
                    id: run_id.to_string(),
                    workflow: wf.name.clone(),
                    status: status.to_string(),
                    input,
                    started_at: meta.started_at,
                    completed_at,
                    duration_ms: 0,
                    steps: Vec::new(),
                    error: String::new(),
                    started_by: meta.started_by.clone(),
                });
            entry.status = status.to_string();
            entry.steps = ordered_steps;
            entry.completed_at = completed_at;
            entry.duration_ms = (now - meta.started_at).num_milliseconds().max(0);
            if !error.is_empty() {
                entry.error = error.to_string();
            }
        }
        Ok(true)
    }
}

fn unpack_joined(
    joined: std::result::Result<(tokio::task::Id, (String, StepResult)), tokio::task::JoinError>,
    in_flight: &mut HashMap<tokio::task::Id, String>,
) -> (String, StepResult) {
    match joined {
        Ok((id, (name, res))) => {
            in_flight.remove(&id);
            (name, res)
        }
        Err(err) => {
            let node_name = in_flight
                .remove(&err.id())
                .unwrap_or_else(|| format!("unknown-task-{}", err.id()));
            let now = Utc::now();
            let step = StepResult {
                name: node_name.clone(),
                status: "failed".into(),
                duration_ms: 0,
                output: None,
                error: format!("node task failed: {err}"),
                error_code: "task_panic".into(),
                started_at: Some(now),
                completed_at: Some(now),
                module_hash: String::new(),
                inbound_edges_fired: Vec::new(),
            };
            (node_name, step)
        }
    }
}

fn evaluate_trigger(
    node: &Node,
    in_edges: &[crate::model::Edge],
    completed: &HashMap<String, StepResult>,
    edges_fired: &HashMap<(String, String), bool>,
) -> (bool, Vec<String>) {
    if in_edges.is_empty() {
        return (true, Vec::new());
    }
    let fired_from: Vec<String> = in_edges
        .iter()
        .filter(|e| {
            *edges_fired
                .get(&(e.from.clone(), e.to.clone()))
                .unwrap_or(&false)
        })
        .map(|e| e.from.clone())
        .collect();
    if fired_from.is_empty() && node.trigger != "all_done" && node.trigger != "any_failure" {
        return (false, fired_from);
    }
    let statuses: Vec<&str> = in_edges
        .iter()
        .filter_map(|e| completed.get(&e.from).map(|r| r.status.as_str()))
        .collect();
    let ok = match node.trigger.as_str() {
        "any_success" => in_edges.iter().any(|e| {
            *edges_fired
                .get(&(e.from.clone(), e.to.clone()))
                .unwrap_or(&false)
                && completed
                    .get(&e.from)
                    .map(|r| r.status == "completed")
                    .unwrap_or(false)
        }),
        "all_done" => !statuses.is_empty(),
        "none_failed" => !statuses.contains(&"failed") && !fired_from.is_empty(),
        "any_failure" => statuses.contains(&"failed"),
        _ => {
            // default: all_success
            fired_from.len() == in_edges.len()
                && in_edges.iter().all(|e| {
                    completed
                        .get(&e.from)
                        .map(|r| r.status == "completed")
                        .unwrap_or(false)
                })
        }
    };
    (ok, fired_from)
}

fn step_to_record(s: &StepResult) -> NodeResultRecord {
    NodeResultRecord {
        name: s.name.clone(),
        status: s.status.clone(),
        started_at: s.started_at,
        completed_at: s.completed_at,
        duration_ms: s.duration_ms,
        output: s.output.clone(),
        error: s.error.clone(),
        error_code: s.error_code.clone(),
        module_hash: s.module_hash.clone(),
        idempotency_key: String::new(),
        inbound_edges_fired: s.inbound_edges_fired.clone(),
    }
}

fn record_to_step(r: &NodeResultRecord) -> StepResult {
    StepResult {
        name: r.name.clone(),
        status: r.status.clone(),
        duration_ms: r.duration_ms,
        output: r.output.clone(),
        error: r.error.clone(),
        error_code: r.error_code.clone(),
        started_at: r.started_at,
        completed_at: r.completed_at,
        module_hash: r.module_hash.clone(),
        inbound_edges_fired: r.inbound_edges_fired.clone(),
    }
}

fn merge_record_and_snapshot(rec: &RunRecord, snap: Option<&Snapshot>) -> WorkflowRun {
    // If the terminal snapshot committed before the run record update (e.g.
    // after a crash), prefer the snapshot's terminal status/timestamps/error.
    let rec_is_terminal = matches!(rec.status.as_str(), "completed" | "failed" | "cancelled");
    let snap_terminal = snap.filter(|s| {
        !rec_is_terminal && matches!(s.run.status.as_str(), "completed" | "failed" | "cancelled")
    });
    let status = snap_terminal
        .map(|s| s.run.status.clone())
        .unwrap_or_else(|| rec.status.clone());
    let completed_at = snap_terminal
        .and_then(|s| s.run.completed_at)
        .or(rec.completed_at);
    let dur = completed_at
        .map(|c| (c - rec.started_at).num_milliseconds().max(0))
        .unwrap_or(0);
    let steps = snap
        .map(|s| s.node_results.iter().map(record_to_step).collect())
        .unwrap_or_default();
    let error = if let Some(st) = snap_terminal {
        if !st.run.error.is_empty() {
            st.run.error.clone()
        } else {
            rec.error.clone()
        }
    } else if !rec.error.is_empty() {
        rec.error.clone()
    } else {
        snap.map(|s| s.run.error.clone()).unwrap_or_default()
    };
    WorkflowRun {
        id: rec.id.clone(),
        workflow: rec.workflow_name.clone(),
        status,
        input: rec.input.clone(),
        started_at: rec.started_at,
        completed_at,
        duration_ms: dur,
        steps,
        error,
        started_by: rec.started_by.clone(),
    }
}

fn state_from_snapshot(
    snap: &Snapshot,
) -> (HashMap<String, StepResult>, HashMap<(String, String), bool>) {
    let completed = snap
        .node_results
        .iter()
        .map(|r| (r.name.clone(), record_to_step(r)))
        .collect();
    let edges = snap
        .frontier
        .edges_fired
        .iter()
        .map(|e| ((e.from.clone(), e.to.clone()), e.condition_met))
        .collect();
    (completed, edges)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{Edge, IngotRef};
    use foundry_core::registry::{Ingot, ResourceLimits};
    use foundry_snapshot::MemoryStore;

    const ECHO_WAT: &str = r#"
    (module
      (memory (export "memory") 1)
      (global $bump (mut i32) (i32.const 1024))
      (func (export "alloc") (param $len i32) (result i32)
        (local $ptr i32)
        (local.set $ptr (global.get $bump))
        (global.set $bump (i32.add (local.get $ptr) (local.get $len)))
        (local.get $ptr))
      (func (export "handle") (param $ptr i32) (param $len i32) (result i64)
        (i64.or
          (i64.shl (i64.extend_i32_u (local.get $ptr)) (i64.const 32))
          (i64.extend_i32_u (local.get $len))))
    )
    "#;

    #[tokio::test]
    async fn dag_conditional_branching_and_fork() {
        let eng = Arc::new(Engine::new().unwrap());
        let reg = Arc::new(IngotRegistry::new());
        let wasm = wat::parse_str(ECHO_WAT).unwrap();
        reg.register(Ingot {
            name: "echo".into(),
            version: 1,
            language: "wat".into(),
            owner: "test".into(),
            status: "active".into(),
            created_at: Utc::now(),
            updated_at: Utc::now(),
            resource_limits: ResourceLimits::default(),
            wasm_bytes: wasm,
        })
        .unwrap();

        let store: Arc<dyn FullStore> = Arc::new(MemoryStore::new());
        let wfe = WorkflowEngine::new(eng, reg, Some(store), "pod-1".into());

        let wf = Workflow {
            name: "branch".into(),
            version: 0,
            owner: "test".into(),
            steps: vec![],
            nodes: vec![
                Node {
                    name: "a".into(),
                    ingot: Some(IngotRef {
                        name: "echo".into(),
                        version: 0,
                    }),
                    wasm_url: String::new(),
                    wasm_sha256: String::new(),
                    wasm_inline: String::new(),
                    input: None,
                    input_from: String::new(),
                    condition: String::new(),
                    parallel: false,
                    trigger: String::new(),
                    idempotency_key: "${run.id}.a".into(),
                },
                Node {
                    name: "yes_branch".into(),
                    ingot: Some(IngotRef {
                        name: "echo".into(),
                        version: 0,
                    }),
                    wasm_url: String::new(),
                    wasm_sha256: String::new(),
                    wasm_inline: String::new(),
                    input: Some(json!({"took":"yes"})),
                    input_from: String::new(),
                    condition: String::new(),
                    parallel: false,
                    trigger: String::new(),
                    idempotency_key: String::new(),
                },
                Node {
                    name: "no_branch".into(),
                    ingot: Some(IngotRef {
                        name: "echo".into(),
                        version: 0,
                    }),
                    wasm_url: String::new(),
                    wasm_sha256: String::new(),
                    wasm_inline: String::new(),
                    input: Some(json!({"took":"no"})),
                    input_from: String::new(),
                    condition: String::new(),
                    parallel: false,
                    trigger: String::new(),
                    idempotency_key: String::new(),
                },
            ],
            edges: vec![
                Edge {
                    from: "a".into(),
                    to: "yes_branch".into(),
                    when: "$.steps.a.output.ok == true".into(),
                },
                Edge {
                    from: "a".into(),
                    to: "no_branch".into(),
                    when: "$.steps.a.output.ok == false".into(),
                },
            ],
            on_failure: "stop".into(),
            timeout_ms: 10_000,
            max_concurrency: 4,
            created_at: Utc::now(),
            updated_at: Utc::now(),
        };

        wfe.register(wf).await.unwrap();
        let run = wfe
            .start_run("branch", json!({"ok": true}), "alice".into())
            .await
            .unwrap();

        // Wait for completion
        let mut final_run = run.clone();
        for _ in 0..50 {
            final_run = wfe.get_run(&run.id).await.unwrap();
            if final_run.status != "running" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(final_run.status, "completed");
        let yes = final_run
            .steps
            .iter()
            .find(|s| s.name == "yes_branch")
            .unwrap();
        let no = final_run
            .steps
            .iter()
            .find(|s| s.name == "no_branch")
            .unwrap();
        assert_eq!(yes.status, "completed");
        assert_eq!(no.status, "skipped");

        // Fork with node_override on `a` to flip branch!
        let mut overrides = HashMap::new();
        overrides.insert("a".into(), json!({"ok": false}));
        let forked = wfe
            .fork_run(
                &run.id,
                ForkOptions {
                    from_snapshot: None,
                    node_overrides: overrides,
                    input: None,
                },
                "alice".into(),
            )
            .await
            .unwrap();
        let mut forked_final = forked.clone();
        for _ in 0..50 {
            forked_final = wfe.get_run(&forked.id).await.unwrap();
            if forked_final.status != "running" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(forked_final.status, "completed");
        let no2 = forked_final
            .steps
            .iter()
            .find(|s| s.name == "no_branch")
            .unwrap();
        assert_eq!(no2.status, "completed");
    }

    const SPIN_WAT: &str = r#"
    (module
      (memory (export "memory") 1)
      (func (export "alloc") (param i32) (result i32) (i32.const 0))
      (func (export "handle") (param i32) (param i32) (result i64)
        (loop $l (br $l)) (i64.const 0)))
    "#;

    fn test_ingot(name: &str, wasm: Vec<u8>, timeout_ms: u32) -> Ingot {
        Ingot {
            name: name.into(),
            version: 1,
            language: "wat".into(),
            owner: "test".into(),
            status: "active".into(),
            created_at: Utc::now(),
            updated_at: Utc::now(),
            resource_limits: ResourceLimits {
                timeout_ms,
                ..ResourceLimits::default()
            },
            wasm_bytes: wasm,
        }
    }

    fn setup() -> (Arc<WorkflowEngine>, Arc<dyn FullStore>) {
        setup_with_store(true)
    }

    fn setup_with_store(with_store: bool) -> (Arc<WorkflowEngine>, Arc<dyn FullStore>) {
        let eng = Arc::new(Engine::new().unwrap());
        let reg = Arc::new(IngotRegistry::new());
        let wasm = wat::parse_str(ECHO_WAT).unwrap();
        reg.register(test_ingot("echo", wasm.clone(), 5000))
            .unwrap();
        reg.register(test_ingot("garbage", b"not wasm".to_vec(), 5000))
            .unwrap();
        let spin = wat::parse_str(SPIN_WAT).unwrap();
        reg.register(test_ingot("spin800", spin.clone(), 800))
            .unwrap();
        reg.register(test_ingot("spin10s", spin, 10_000)).unwrap();
        let store: Arc<dyn FullStore> = Arc::new(MemoryStore::new());
        let wfe = WorkflowEngine::new(
            eng,
            reg,
            if with_store {
                Some(store.clone())
            } else {
                None
            },
            "pod-1".into(),
        );
        (wfe, store)
    }

    fn node(name: &str, ingot: &str) -> Node {
        Node {
            name: name.into(),
            ingot: Some(IngotRef {
                name: ingot.into(),
                version: 0,
            }),
            wasm_url: String::new(),
            wasm_sha256: String::new(),
            wasm_inline: String::new(),
            input: None,
            input_from: String::new(),
            condition: String::new(),
            parallel: false,
            trigger: String::new(),
            idempotency_key: String::new(),
        }
    }

    fn edge(from: &str, to: &str) -> Edge {
        Edge {
            from: from.into(),
            to: to.into(),
            when: String::new(),
        }
    }

    fn wf(name: &str, nodes: Vec<Node>, edges: Vec<Edge>, on_failure: &str) -> Workflow {
        Workflow {
            name: name.into(),
            version: 0,
            owner: "test".into(),
            steps: vec![],
            nodes,
            edges,
            on_failure: on_failure.into(),
            timeout_ms: 60_000,
            max_concurrency: 4,
            created_at: Utc::now(),
            updated_at: Utc::now(),
        }
    }

    async fn wait_terminal(wfe: &WorkflowEngine, run_id: &str) -> WorkflowRun {
        for _ in 0..250 {
            let run = wfe.get_run(run_id).await.unwrap();
            if matches!(run.status.as_str(), "completed" | "failed" | "cancelled") {
                return run;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("run {run_id} never reached a terminal state");
    }

    fn step<'a>(run: &'a WorkflowRun, name: &str) -> Option<&'a StepResult> {
        run.steps.iter().find(|s| s.name == name)
    }

    #[tokio::test]
    async fn crud_and_no_store_paths() {
        let (wfe, _store) = setup_with_store(false);
        assert!(wfe.store().is_none());
        assert_eq!(wfe.hydrate_defs().await.unwrap(), 0);
        assert_eq!(wfe.hydrate_running_runs().await.unwrap(), 0);
        assert!(wfe.list_snapshots("any").await.unwrap().is_empty());
        assert!(wfe.load_snapshot("any").await.is_err());
        assert!(
            wfe.enqueue_run("x", json!({}), "alice".into())
                .await
                .is_err()
        );
        assert!(
            wfe.fork_run("x", ForkOptions::default(), "alice".into())
                .await
                .is_err()
        );
        assert!(wfe.resume_run("x").await.is_err());
        assert!(
            wfe.start_run("ghost", json!({}), "alice".into())
                .await
                .is_err()
        );

        let created = wfe
            .register(wf("alpha", vec![node("a", "echo")], vec![], "stop"))
            .await
            .unwrap();
        assert_eq!(created.version, 1);
        assert!(
            wfe.register(wf("alpha", vec![node("a", "echo")], vec![], "stop"))
                .await
                .is_err()
        );
        assert!(
            wfe.register(wf(
                "bad",
                vec![node("a", "echo"), node("a", "echo")],
                vec![],
                "stop"
            ))
            .await
            .is_err()
        );

        wfe.register(wf("zeta", vec![node("a", "echo")], vec![], "stop"))
            .await
            .unwrap();
        wfe.register(wf("mid", vec![node("a", "echo")], vec![], "stop"))
            .await
            .unwrap();
        let names: Vec<String> = wfe.list().iter().map(|w| w.name.clone()).collect();
        assert_eq!(names, vec!["alpha", "mid", "zeta"]);
        assert!(wfe.get("nope").is_err());

        let updated = wfe
            .update(
                "alpha",
                wf(
                    "ignored-name",
                    vec![node("a", "echo"), node("b", "echo")],
                    vec![edge("a", "b")],
                    "stop",
                ),
            )
            .await
            .unwrap();
        assert_eq!(updated.name, "alpha");
        assert_eq!(updated.version, 2);
        assert_eq!(updated.created_at, created.created_at);
        assert!(
            wfe.update("nope", wf("nope", vec![node("a", "echo")], vec![], "stop"))
                .await
                .is_err()
        );

        let synced = wfe
            .sync_live_def(wf("synced", vec![node("a", "echo")], vec![], "continue"))
            .await
            .unwrap();
        assert_eq!(wfe.get(&synced.name).unwrap().name, "synced");

        assert!(wfe.delete("nope").await.is_err());
        wfe.delete("alpha").await.unwrap();
        assert!(wfe.get("alpha").is_err());
        assert!(
            wfe.start_run("alpha", json!({}), "alice".into())
                .await
                .is_err()
        );

        // In-memory run with no store: get_run falls back to local cache,
        // list_snapshots stays empty, cancel of missing run errors locally.
        let run = wfe
            .start_run("zeta", json!({"ok": 1}), "alice".into())
            .await
            .unwrap();
        let done = wait_terminal(&wfe, &run.id).await;
        assert_eq!(done.status, "completed");
        assert!(matches!(
            wfe.cancel_run("run-missing").await,
            Err(foundry_core::FoundryError::NotFound(_))
        ));
    }

    #[tokio::test]
    async fn store_backed_crud_hydrate_and_reconcile() {
        use foundry_snapshot::WorkflowDefRecord;
        let (wfe, store) = setup();
        assert!(wfe.store().is_some());
        wfe.register(wf("main", vec![node("a", "echo")], vec![], "stop"))
            .await
            .unwrap();
        let v2 = wfe
            .update(
                "main",
                wf(
                    "main",
                    vec![node("a", "echo"), node("b", "echo")],
                    vec![edge("a", "b")],
                    "stop",
                ),
            )
            .await
            .unwrap();
        assert_eq!(v2.version, 2);

        // Corrupt + invalid definitions are skipped during hydration.
        let now = Utc::now();
        store
            .save_def(WorkflowDefRecord {
                hash: "badjson".into(),
                name: "badjson".into(),
                version: 1,
                body: json!({"name": 42}),
                created_at: now,
            })
            .await
            .unwrap();
        store
            .save_def(WorkflowDefRecord {
                hash: "emptywf".into(),
                name: "emptywf".into(),
                version: 1,
                body: serde_json::to_value(wf("emptywf", vec![], vec![], "stop")).unwrap(),
                created_at: now,
            })
            .await
            .unwrap();

        // Point wfe2 at the same store by constructing directly.
        let eng = Arc::new(Engine::new().unwrap());
        let reg = Arc::new(IngotRegistry::new());
        let wfe2 = WorkflowEngine::new(eng, reg, Some(store.clone()), "pod-2".into());
        assert_eq!(wfe2.hydrate_defs().await.unwrap(), 1);
        assert_eq!(wfe2.get("main").unwrap().version, 2);
        assert!(wfe2.get("badjson").is_err());
        assert!(wfe2.get("emptywf").is_err());

        // Reconcile at the committed version activates the prepared def.
        let prepared = wf("main", vec![node("x", "echo")], vec![], "stop");
        wfe2.reconcile_live_def("main", 2, prepared).await;
        assert_eq!(wfe2.get("main").unwrap().nodes[0].name, "x");
        // Stale reconcile (committed > durable) leaves cache untouched.
        wfe2.reconcile_live_def(
            "main",
            99,
            wf("main", vec![node("y", "echo")], vec![], "stop"),
        )
        .await;
        assert_eq!(wfe2.get("main").unwrap().nodes[0].name, "x");
        // Deleted durable head removes the cache entry.
        store.delete_def("main").await.unwrap();
        wfe2.reconcile_live_def(
            "main",
            2,
            wf("main", vec![node("z", "echo")], vec![], "stop"),
        )
        .await;
        assert!(wfe2.get("main").is_err());
    }

    #[tokio::test]
    async fn run_failure_modes_and_triggers() {
        let (wfe, _store) = setup();

        // on_failure=stop: downstream never completes after a failed node.
        wfe.register(wf(
            "failstop",
            vec![node("a", "garbage"), node("b", "echo")],
            vec![edge("a", "b")],
            "stop",
        ))
        .await
        .unwrap();
        let run = wfe
            .start_run("failstop", json!({}), "alice".into())
            .await
            .unwrap();
        let done = wait_terminal(&wfe, &run.id).await;
        assert_eq!(done.status, "failed");
        assert_eq!(step(&done, "a").unwrap().status, "failed");
        assert!(step(&done, "b").map(|s| s.status.as_str()) != Some("completed"));

        // on_failure=continue + any_failure trigger runs the recovery node.
        let mut b = node("b", "echo");
        b.trigger = "any_failure".into();
        wfe.register(wf(
            "recover",
            vec![node("a", "garbage"), b],
            vec![edge("a", "b")],
            "continue",
        ))
        .await
        .unwrap();
        let run = wfe
            .start_run("recover", json!({}), "alice".into())
            .await
            .unwrap();
        let done = wait_terminal(&wfe, &run.id).await;
        assert_eq!(done.status, "completed");
        assert_eq!(step(&done, "a").unwrap().status, "failed");
        assert_eq!(step(&done, "b").unwrap().status, "completed");

        // Missing ingot fails the node and (stop) the run.
        wfe.register(wf("ghostwf", vec![node("a", "ghost")], vec![], "stop"))
            .await
            .unwrap();
        let run = wfe
            .start_run("ghostwf", json!({}), "alice".into())
            .await
            .unwrap();
        let done = wait_terminal(&wfe, &run.id).await;
        assert_eq!(done.status, "failed");
        let a = step(&done, "a").unwrap();
        assert_eq!(a.status, "failed");
        assert!(!a.error.is_empty());

        // all_done fires downstream even when the parent failed.
        let mut b = node("b", "echo");
        b.trigger = "all_done".into();
        wfe.register(wf(
            "alldone",
            vec![node("a", "garbage"), b],
            vec![edge("a", "b")],
            "continue",
        ))
        .await
        .unwrap();
        let run = wfe
            .start_run("alldone", json!({"v": 1}), "alice".into())
            .await
            .unwrap();
        let done = wait_terminal(&wfe, &run.id).await;
        assert_eq!(step(&done, "b").unwrap().status, "completed");

        // none_failed skips downstream of a failed parent.
        let mut b = node("b", "echo");
        b.trigger = "none_failed".into();
        wfe.register(wf(
            "nonefailed",
            vec![node("a", "garbage"), b],
            vec![edge("a", "b")],
            "continue",
        ))
        .await
        .unwrap();
        let run = wfe
            .start_run("nonefailed", json!({}), "alice".into())
            .await
            .unwrap();
        let done = wait_terminal(&wfe, &run.id).await;
        assert_eq!(step(&done, "b").unwrap().status, "skipped");

        // any_success: one fired+completed parent is enough despite a failed sibling.
        let mut c = node("c", "echo");
        c.trigger = "any_success".into();
        wfe.register(wf(
            "anysuccess",
            vec![node("a", "echo"), node("b", "garbage"), c],
            vec![
                Edge {
                    from: "a".into(),
                    to: "c".into(),
                    when: "$.steps.a.output.ok == true".into(),
                },
                edge("b", "c"),
            ],
            "continue",
        ))
        .await
        .unwrap();
        let run = wfe
            .start_run("anysuccess", json!({"ok": true}), "alice".into())
            .await
            .unwrap();
        let done = wait_terminal(&wfe, &run.id).await;
        assert_eq!(
            step(&done, "c").unwrap().status,
            "completed",
            "steps: {:?}",
            done.steps
        );

        // Node-level condition false skips the node.
        let mut b = node("b", "echo");
        b.condition = "$.input.go == true".into();
        wfe.register(wf(
            "condskip",
            vec![node("a", "echo"), b],
            vec![edge("a", "b")],
            "stop",
        ))
        .await
        .unwrap();
        let run = wfe
            .start_run("condskip", json!({"go": false}), "alice".into())
            .await
            .unwrap();
        let done = wait_terminal(&wfe, &run.id).await;
        assert_eq!(done.status, "completed");
        assert_eq!(step(&done, "b").unwrap().status, "skipped");
    }

    #[tokio::test]
    async fn input_from_parallel_and_inline_resolution() {
        use base64::Engine as _;
        let (wfe, _store) = setup();

        // input_from chains the upstream output; missing path yields null input.
        let mut b = node("b", "echo");
        b.input_from = "$.steps.a.output".into();
        let mut c = node("c", "echo");
        c.input_from = "$.steps.missing.output".into();
        wfe.register(wf(
            "chain",
            vec![node("a", "echo"), b, c],
            vec![edge("a", "b"), edge("a", "c")],
            "stop",
        ))
        .await
        .unwrap();
        let run = wfe
            .start_run("chain", json!({"v": 5}), "alice".into())
            .await
            .unwrap();
        let done = wait_terminal(&wfe, &run.id).await;
        assert_eq!(done.status, "completed");
        assert_eq!(step(&done, "b").unwrap().output, Some(json!({"v": 5})));
        assert_eq!(step(&done, "c").unwrap().output, Some(Value::Null));

        // Parallel fan-out over an array input.
        let mut p = node("p", "echo");
        p.parallel = true;
        p.input = Some(json!([1, 2, 3]));
        wfe.register(wf("fanout", vec![p], vec![], "stop"))
            .await
            .unwrap();
        let run = wfe
            .start_run("fanout", json!({}), "alice".into())
            .await
            .unwrap();
        let done = wait_terminal(&wfe, &run.id).await;
        assert_eq!(step(&done, "p").unwrap().output, Some(json!([1, 2, 3])));

        // Parallel fan-out failure fails the node.
        let mut p = node("p", "garbage");
        p.parallel = true;
        p.input = Some(json!([1]));
        wfe.register(wf("fanfail", vec![p], vec![], "stop"))
            .await
            .unwrap();
        let run = wfe
            .start_run("fanfail", json!({}), "alice".into())
            .await
            .unwrap();
        let done = wait_terminal(&wfe, &run.id).await;
        assert_eq!(done.status, "failed");
        assert_eq!(step(&done, "p").unwrap().status, "failed");

        // Inline base64 module executes (SHA verification applies only to the
        // URL branch); bad base64 fails the node.
        let inline_b64 =
            base64::engine::general_purpose::STANDARD.encode(wat::parse_str(ECHO_WAT).unwrap());
        let mut inl = node("a", "unused");
        inl.ingot = None;
        inl.wasm_inline = inline_b64.clone();
        inl.input = Some(json!({"i": 1}));
        wfe.register(wf("inlineok", vec![inl], vec![], "stop"))
            .await
            .unwrap();
        let run = wfe
            .start_run("inlineok", json!({}), "alice".into())
            .await
            .unwrap();
        let done = wait_terminal(&wfe, &run.id).await;
        assert_eq!(step(&done, "a").unwrap().output, Some(json!({"i": 1})));

        let mut bad = node("a", "unused");
        bad.ingot = None;
        bad.wasm_inline = inline_b64;
        bad.wasm_sha256 = "00".repeat(32);
        bad.input = Some(json!({"i": 1}));
        wfe.register(wf("inlinesha", vec![bad], vec![], "stop"))
            .await
            .unwrap();
        let run = wfe
            .start_run("inlinesha", json!({}), "alice".into())
            .await
            .unwrap();
        let done = wait_terminal(&wfe, &run.id).await;
        let a = step(&done, "a").unwrap();
        assert_eq!(a.status, "completed");
        assert_eq!(a.output, Some(json!({"i": 1})));

        let mut badb64 = node("a", "unused");
        badb64.ingot = None;
        badb64.wasm_inline = "!!!not-base64!!!".into();
        wfe.register(wf("inlineb64", vec![badb64], vec![], "stop"))
            .await
            .unwrap();
        let run = wfe
            .start_run("inlineb64", json!({}), "alice".into())
            .await
            .unwrap();
        let done = wait_terminal(&wfe, &run.id).await;
        assert_eq!(step(&done, "a").unwrap().status, "failed");

        // wasm_url fetch failure fails the node.
        let mut url = node("a", "unused");
        url.ingot = None;
        url.wasm_url = "http://127.0.0.1:1/mod.wasm".into();
        url.wasm_sha256 = "ab".repeat(32);
        wfe.register(wf("urlfail", vec![url], vec![], "stop"))
            .await
            .unwrap();
        let run = wfe
            .start_run("urlfail", json!({}), "alice".into())
            .await
            .unwrap();
        let done = wait_terminal(&wfe, &run.id).await;
        assert_eq!(step(&done, "a").unwrap().status, "failed");
    }

    #[tokio::test]
    async fn authorizer_denial_fails_node_forbidden() {
        use foundry_auth::Authorizer;
        use foundry_snapshot::{AclRole, Grant, GranteeType, ResourceType, Stage};
        let (wfe, store) = setup();
        // Grant alice only Viewer (insufficient for Invoke) on echo.
        store
            .create_grant(Grant {
                id: String::new(),
                resource_type: ResourceType::Ingot,
                stage: Stage::Prod,
                resource_name: "echo".into(),
                grantee_type: GranteeType::User,
                grantee_id: "alice".into(),
                role: AclRole::Viewer,
                granted_by: "test".into(),
                granted_at: Utc::now(),
                derived_from: String::new(),
            })
            .await
            .unwrap();
        wfe.set_authorizer(Arc::new(Authorizer::new(store.clone())));
        wfe.register(wf("aclwf", vec![node("a", "echo")], vec![], "stop"))
            .await
            .unwrap();
        let run = wfe
            .start_run("aclwf", json!({}), "alice".into())
            .await
            .unwrap();
        let done = wait_terminal(&wfe, &run.id).await;
        let a = step(&done, "a").unwrap();
        assert_eq!(a.status, "failed");
        assert_eq!(a.error_code, "forbidden");
    }

    #[tokio::test]
    async fn pause_then_resume_completes_run() {
        let (wfe, _store) = setup();
        let mut definition = wf(
            "pausable",
            vec![node("a", "spin800"), node("b", "echo")],
            vec![],
            "continue",
        );
        definition.max_concurrency = 1;
        wfe.register(definition).await.unwrap();
        let run = wfe
            .start_run("pausable", json!({"x": 1}), "alice".into())
            .await
            .unwrap();
        wfe.pause_run(&run.id).await.unwrap();

        let mut paused_status = String::new();
        for _ in 0..250 {
            let cur = wfe.get_run(&run.id).await.unwrap();
            paused_status = cur.status.clone();
            if paused_status == "paused" {
                assert!(step(&cur, "b").map(|s| s.status.as_str()) != Some("completed"));
                break;
            }
            if matches!(paused_status.as_str(), "completed" | "failed" | "cancelled") {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(paused_status, "paused");

        let resumed = wfe.resume_run(&run.id).await.unwrap();
        assert_eq!(resumed.status, "running");
        let done = wait_terminal(&wfe, &run.id).await;
        assert_eq!(done.status, "completed", "steps: {:?}", done.steps);
        assert_eq!(step(&done, "b").unwrap().status, "completed");

        // Resuming a terminal or missing run conflicts / not-found.
        assert!(wfe.resume_run(&run.id).await.is_err());
        assert!(matches!(
            wfe.resume_run("run-missing").await,
            Err(foundry_core::FoundryError::NotFound(_))
        ));
        assert!(wfe.pause_run("run-missing").await.is_err());
    }

    #[tokio::test]
    async fn cancel_pending_and_workflow_timeout() {
        let (wfe, _store) = setup();
        wfe.register(wf("cancelwf", vec![node("a", "echo")], vec![], "stop"))
            .await
            .unwrap();
        let pending = wfe
            .enqueue_run("cancelwf", json!({}), "alice".into())
            .await
            .unwrap();
        assert_eq!(pending.status, "pending");
        let cancelled = wfe.cancel_run(&pending.id).await.unwrap();
        assert_eq!(cancelled.status, "cancelled");
        assert_eq!(wfe.get_run(&pending.id).await.unwrap().status, "cancelled");
        assert!(wfe.cancel_run("run-missing").await.is_err());

        // Workflow deadline (min 1000ms) cancels a spinning node.
        let mut slow = wf("slowwf", vec![node("a", "spin10s")], vec![], "continue");
        slow.timeout_ms = 1000;
        wfe.register(slow).await.unwrap();
        let run = wfe
            .start_run("slowwf", json!({}), "alice".into())
            .await
            .unwrap();
        let done = wait_terminal(&wfe, &run.id).await;
        assert_eq!(done.status, "cancelled", "steps: {:?}", done.steps);
        assert!(done.error.contains("timed out"), "error: {}", done.error);
    }

    #[tokio::test]
    async fn dispatcher_claims_enqueued_run_and_reaper_ticks() {
        let (wfe, store) = setup();
        wfe.register(wf("dispwf", vec![node("a", "echo")], vec![], "stop"))
            .await
            .unwrap();
        let enqueued = wfe
            .enqueue_run("dispwf", json!({"d": 1}), "alice".into())
            .await
            .unwrap();

        let (tx, rx) = tokio::sync::watch::channel(false);
        let dispatcher = wfe.start_run_dispatcher(rx);
        let done = wait_terminal(&wfe, &enqueued.id).await;
        assert_eq!(done.status, "completed");
        assert_eq!(step(&done, "a").unwrap().output, Some(json!({"d": 1})));
        drop(tx);
        tokio::time::timeout(Duration::from_secs(5), dispatcher)
            .await
            .expect("dispatcher should stop")
            .unwrap();

        // Reaper loop starts and stops cleanly (5s tick; just exercise lifecycle).
        let (rtx, rrx) = tokio::sync::watch::channel(true);
        let reaper = wfe.start_reaper(rrx);
        tokio::time::timeout(Duration::from_secs(5), reaper)
            .await
            .expect("reaper should exit on shutdown=true")
            .unwrap();
        drop(rtx);
        let _ = store;
    }

    #[tokio::test]
    async fn fork_from_snapshot_with_input_override() {
        let (wfe, _store) = setup();
        wfe.register(wf(
            "forkbase",
            vec![node("a", "echo"), node("b", "echo")],
            vec![edge("a", "b")],
            "stop",
        ))
        .await
        .unwrap();
        let run = wfe
            .start_run("forkbase", json!({"v": 1}), "alice".into())
            .await
            .unwrap();
        let done = wait_terminal(&wfe, &run.id).await;
        assert_eq!(done.status, "completed");
        let snaps = wfe.list_snapshots(&run.id).await.unwrap();
        assert!(snaps.len() >= 2);
        let first_snap = snaps[0].snapshot_id.clone();

        let forked = wfe
            .fork_run(
                &run.id,
                ForkOptions {
                    from_snapshot: Some(first_snap.clone()),
                    node_overrides: HashMap::new(),
                    input: Some(json!({"z": 9})),
                },
                "alice".into(),
            )
            .await
            .unwrap();
        let fork_done = wait_terminal(&wfe, &forked.id).await;
        assert_eq!(fork_done.status, "completed");
        assert_eq!(step(&fork_done, "b").unwrap().output, Some(json!({"z": 9})));
        assert_eq!(fork_done.input, json!({"z": 9}));

        // Snapshot of another run cannot seed this fork; missing run errors.
        let other = wfe
            .start_run("forkbase", json!({}), "alice".into())
            .await
            .unwrap();
        let _ = wait_terminal(&wfe, &other.id).await;
        assert!(
            wfe.fork_run(
                &run.id,
                ForkOptions {
                    from_snapshot: Some(first_snap),
                    node_overrides: HashMap::new(),
                    input: None,
                },
                "alice".into(),
            )
            .await
            .is_ok()
        );
        assert!(
            wfe.fork_run("run-missing", ForkOptions::default(), "alice".into())
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn hydrate_running_runs_recovers_and_reconciles() {
        use foundry_core::registry::sha256_hex;
        use foundry_snapshot::{Frontier, RunRecord, SCHEMA_VERSION, Snapshot};
        let (wfe, store) = setup_with_store(true);
        let registered = wfe
            .register(wf("recwf", vec![node("a", "echo")], vec![], "stop"))
            .await
            .unwrap();
        let body = serde_json::to_value(&registered).unwrap();
        let def_hash = sha256_hex(&serde_json::to_vec(&body).unwrap());
        let now = Utc::now();
        let mk_run = |id: &str, status: &str| RunRecord {
            id: id.into(),
            workflow_name: "recwf".into(),
            workflow_version: 1,
            status: status.into(),
            started_at: now,
            completed_at: None,
            input: json!({"r": 1}),
            forked_from: String::new(),
            started_by: "alice".into(),
            error: String::new(),
        };
        let mk_snap = |run: &RunRecord, status: &str, with_step: bool| {
            let mut ctx = json!({"input": {"r": 1}, "steps": {}});
            if with_step {
                ctx["steps"]["a"] = json!({"output": {"r": 1}});
            }
            Snapshot {
                schema_version: SCHEMA_VERSION,
                snapshot_id: String::new(),
                snapshot_seq: 1,
                run: RunRecord {
                    status: status.into(),
                    ..run.clone()
                },
                workflow_def_hash: def_hash.clone(),
                context: ctx,
                node_results: if with_step {
                    vec![foundry_snapshot::NodeResultRecord {
                        name: "a".into(),
                        status: "completed".into(),
                        started_at: None,
                        completed_at: None,
                        duration_ms: 1,
                        output: Some(json!({"r": 1})),
                        error: String::new(),
                        error_code: String::new(),
                        module_hash: String::new(),
                        idempotency_key: String::new(),
                        inbound_edges_fired: vec![],
                    }]
                } else {
                    vec![]
                },
                frontier: Frontier {
                    pending: if with_step { vec![] } else { vec!["a".into()] },
                    ..Frontier::default()
                },
                snapshotted_at: now,
            }
        };

        // Crash-recovery: running record + non-terminal snapshot resumes.
        let rec1 = mk_run("run-recover", "running");
        store.save_run(rec1.clone()).await.unwrap();
        store
            .append_snapshot(mk_snap(&rec1, "running", false))
            .await
            .unwrap();
        // Terminal snapshot committed before crash: record reconciled, not resumed.
        let rec2 = mk_run("run-terminal", "running");
        store.save_run(rec2.clone()).await.unwrap();
        store
            .append_snapshot(mk_snap(&rec2, "completed", true))
            .await
            .unwrap();

        let eng = Arc::new(Engine::new().unwrap());
        let reg = Arc::new(IngotRegistry::new());
        reg.register(test_ingot("echo", wat::parse_str(ECHO_WAT).unwrap(), 5000))
            .unwrap();
        let wfe2 = WorkflowEngine::new(eng, reg, Some(store.clone()), "pod-recover".into());
        assert_eq!(wfe2.hydrate_defs().await.unwrap(), 1);
        let recovered = wfe2.hydrate_running_runs().await.unwrap();
        assert_eq!(recovered, 1);
        let done = wait_terminal(&wfe2, "run-recover").await;
        assert_eq!(done.status, "completed");
        assert_eq!(step(&done, "a").unwrap().output, Some(json!({"r": 1})));
        assert_eq!(
            wfe2.get_run("run-terminal").await.unwrap().status,
            "completed"
        );

        // Clean shutdown drains drivers/renewers without error.
        wfe2.shutdown_and_release_leases().await;
    }
}
