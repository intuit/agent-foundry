use std::collections::HashMap;
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use foundry_core::registry::IngotRegistry;
use foundry_core::{FoundryError, Result};
use foundry_engine::Engine;
use foundry_snapshot::{FullStore, InvocationRequest, ScheduleRecord, ScheduleRunRecord};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::watch;
use uuid::Uuid;

use crate::cron::parse_cron;
use crate::elector::{AlwaysLeader, Elector};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RetryPolicy {
    pub max_attempts: i32,
    pub backoff_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Schedule {
    pub id: String,
    pub name: String,
    pub ingot: String,
    pub cron: String,
    pub input: Value,
    #[serde(default)]
    pub owner: String,
    pub enabled: bool,
    pub timezone: String,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub next_run_at: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_policy: Option<RetryPolicy>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub misfire_policy: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScheduleRun {
    pub id: String,
    pub schedule_id: String,
    pub status: String,
    pub started_at: DateTime<Utc>,
    pub duration_ms: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output: Option<Value>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub error: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct CreateScheduleRequest {
    pub name: String,
    pub ingot: String,
    pub cron: String,
    #[serde(default)]
    pub input: Value,
    #[serde(default)]
    pub owner: String,
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default = "default_utc")]
    pub timezone: String,
    #[serde(default, alias = "retry")]
    pub retry_policy: Option<RetryPolicy>,
}

fn default_true() -> bool {
    true
}
fn default_utc() -> String {
    "UTC".into()
}

fn deserialize_optional_value<'de, D>(
    deserializer: D,
) -> std::result::Result<Option<Value>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Ok(Some(Value::deserialize(deserializer)?))
}

#[derive(Debug, Clone, Deserialize)]
pub struct UpdateScheduleRequest {
    pub cron: Option<String>,
    /// Omitted -> `None` (leave unchanged); explicit `null` -> `Some(Value::Null)`.
    #[serde(default, deserialize_with = "deserialize_optional_value")]
    pub input: Option<Value>,
    pub enabled: Option<bool>,
}

const MAX_RETRY_ATTEMPTS: i32 = 20;
const MAX_RETRY_BACKOFF_MS: u64 = 300_000;
const MAX_DIRECT_CONCURRENCY: usize = 32;

pub struct Scheduler {
    registry: Arc<IngotRegistry>,
    engine: Arc<Engine>,
    store: Option<Arc<dyn FullStore>>,
    elector: Arc<dyn Elector>,
    distributed_queue: bool,
    schedules: RwLock<HashMap<String, Schedule>>,
    runs: RwLock<HashMap<String, Vec<ScheduleRun>>>,
    direct_sem: Arc<tokio::sync::Semaphore>,
}

impl Scheduler {
    pub fn new(
        registry: Arc<IngotRegistry>,
        engine: Arc<Engine>,
        store: Option<Arc<dyn FullStore>>,
        distributed_queue: bool,
    ) -> Arc<Self> {
        Arc::new(Self {
            registry,
            engine,
            store,
            elector: Arc::new(AlwaysLeader),
            distributed_queue,
            schedules: RwLock::new(HashMap::new()),
            runs: RwLock::new(HashMap::new()),
            direct_sem: Arc::new(tokio::sync::Semaphore::new(MAX_DIRECT_CONCURRENCY)),
        })
    }

    pub async fn hydrate(&self) -> Result<usize> {
        let Some(store) = &self.store else {
            return Ok(0);
        };
        let recs = store.list_schedules().await?;
        let mut guard = self.schedules.write().unwrap();
        guard.clear();
        let mut count = 0;
        for r in recs {
            let s = from_record(r);
            guard.insert(s.id.clone(), s);
            count += 1;
        }
        Ok(count)
    }

    pub async fn create(&self, req: CreateScheduleRequest) -> Result<Schedule> {
        self.create_with_owner_grant(req, None).await
    }

    /// Creates a schedule and, when a durable store is configured, atomically
    /// enforces name uniqueness and persists an optional owner grant in one
    /// transaction so failures never leave an unowned runnable schedule.
    pub async fn create_with_owner_grant(
        &self,
        req: CreateScheduleRequest,
        owner_grant: Option<foundry_snapshot::Grant>,
    ) -> Result<Schedule> {
        if req.name.trim().is_empty() || req.ingot.trim().is_empty() {
            return Err(FoundryError::BadRequest(
                "name and ingot are required".into(),
            ));
        }
        if let Some(ref rp) = req.retry_policy {
            if rp.max_attempts < 1 || rp.max_attempts > MAX_RETRY_ATTEMPTS {
                return Err(FoundryError::BadRequest(format!(
                    "retry_policy.max_attempts must be in 1..={MAX_RETRY_ATTEMPTS}"
                )));
            }
            if rp.backoff_ms > MAX_RETRY_BACKOFF_MS {
                return Err(FoundryError::BadRequest(format!(
                    "retry_policy.backoff_ms must be <= {MAX_RETRY_BACKOFF_MS}"
                )));
            }
        }
        let tz = normalize_timezone(&req.timezone)?;
        let _ = self.registry.get(&req.ingot)?;
        let parsed = parse_cron(&req.cron)?;
        let now = Utc::now();
        let next_run_at = parsed.next_after(now)?;

        let sched = Schedule {
            id: format!("sched-{}", &Uuid::new_v4().simple().to_string()[..12]),
            name: req.name,
            ingot: req.ingot,
            cron: req.cron,
            input: req.input,
            owner: req.owner,
            enabled: req.enabled,
            timezone: tz,
            created_at: now,
            updated_at: now,
            next_run_at,
            retry_policy: req.retry_policy,
            misfire_policy: String::new(),
        };

        if let Some(store) = &self.store {
            let grant = owner_grant.map(|mut g| {
                if g.resource_name.is_empty() {
                    g.resource_name = sched.id.clone();
                }
                g
            });
            let saved = store
                .create_schedule_atomic(to_record(&sched), grant)
                .await?;
            let out = from_record(saved);
            self.schedules
                .write()
                .unwrap()
                .insert(out.id.clone(), out.clone());
            return Ok(out);
        }

        if owner_grant.is_some() {
            return Err(FoundryError::Internal(
                "create_with_owner_grant requires a durable store; construct Scheduler with Some(store) or pass owner_grant=None".into(),
            ));
        }

        let mut guard = self.schedules.write().unwrap();
        if guard.values().any(|s| s.name == sched.name) {
            return Err(FoundryError::Conflict(format!(
                "schedule {:?} already exists",
                sched.name
            )));
        }
        guard.insert(sched.id.clone(), sched.clone());
        Ok(sched)
    }

    /// Returns `true` when this scheduler is backed by a durable `FullStore`.
    pub fn has_store(&self) -> bool {
        self.store.is_some()
    }

    pub fn list(&self) -> Vec<Schedule> {
        let guard = self.schedules.read().unwrap();
        let mut out: Vec<Schedule> = guard.values().cloned().collect();
        out.sort_by_key(|a| a.created_at);
        out
    }

    pub fn get(&self, id: &str) -> Result<Schedule> {
        self.schedules
            .read()
            .unwrap()
            .get(id)
            .cloned()
            .ok_or_else(|| FoundryError::NotFound(format!("schedule {id:?} not found")))
    }

    pub async fn recent_runs(&self, id: &str) -> Vec<ScheduleRun> {
        if let Some(store) = &self.store
            && let Ok(recs) = store.list_schedule_runs(id, 100).await
        {
            return recs
                .into_iter()
                .map(|r| ScheduleRun {
                    id: r.id,
                    schedule_id: r.schedule_id,
                    status: r.status,
                    started_at: r.started_at,
                    duration_ms: r.duration_ms,
                    output: r.output,
                    error: r.error,
                })
                .collect();
        }
        self.runs
            .read()
            .unwrap()
            .get(id)
            .cloned()
            .unwrap_or_default()
    }

    pub async fn update(&self, id: &str, req: UpdateScheduleRequest) -> Result<Schedule> {
        let next_for_cron = match &req.cron {
            Some(cron_expr) => {
                let parsed = parse_cron(cron_expr)?;
                Some((cron_expr.clone(), parsed.next_after(Utc::now())?))
            }
            None => None,
        };

        if let Some(store) = &self.store {
            // Apply only the fields explicitly present in `req` atomically in the
            // store so input-only or enabled-only edits can never overwrite a cron
            // expression modified concurrently by another instance.
            let patch = foundry_snapshot::SchedulePatch {
                cron: next_for_cron,
                input: req.input,
                enabled: req.enabled,
                updated_at: Utc::now(),
            };
            let saved = store.update_schedule_if_exists(id, patch).await?;
            let out = from_record(saved);
            self.schedules
                .write()
                .unwrap()
                .insert(id.to_string(), out.clone());
            return Ok(out);
        }

        let mut guard = self.schedules.write().unwrap();
        let entry = guard
            .get_mut(id)
            .ok_or_else(|| FoundryError::NotFound(format!("schedule {id:?} not found")))?;
        if let Some((cron_expr, next_run)) = next_for_cron {
            entry.cron = cron_expr;
            entry.next_run_at = next_run;
        }
        if let Some(inp) = req.input {
            entry.input = inp;
        }
        if let Some(en) = req.enabled {
            entry.enabled = en;
        }
        entry.updated_at = Utc::now();
        Ok(entry.clone())
    }

    pub async fn delete(&self, id: &str) -> Result<()> {
        {
            let guard = self.schedules.read().unwrap();
            if !guard.contains_key(id) {
                return Err(FoundryError::NotFound(format!("schedule {id:?} not found")));
            }
        }
        if let Some(store) = &self.store {
            store.delete_schedule(id).await?;
        }
        self.schedules.write().unwrap().remove(id);
        self.runs.write().unwrap().remove(id);
        Ok(())
    }

    pub async fn trigger(&self, id: &str) -> Result<ScheduleRun> {
        let sched = self.get(id)?;
        let run = self.fire_direct(&sched).await;
        Ok(run)
    }

    pub fn start_loop(
        self: &Arc<Self>,
        mut shutdown: watch::Receiver<bool>,
    ) -> tokio::task::JoinHandle<()> {
        let this = Arc::clone(self);
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(1));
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
                        if this.elector.is_leader() {
                            this.tick().await;
                        }
                    }
                }
            }
        })
    }

    async fn tick(self: &Arc<Self>) {
        // Synchronize from the durable store so schedules created, disabled, or
        // deleted in an API pod reach separate scheduler processes immediately.
        if let Some(store) = &self.store
            && let Ok(recs) = store.list_schedules().await
        {
            let mut guard = self.schedules.write().unwrap();
            guard.clear();
            for r in recs {
                let s = from_record(r);
                guard.insert(s.id.clone(), s);
            }
        }

        let now = Utc::now();
        let candidates: Vec<Schedule> = {
            let guard = self.schedules.read().unwrap();
            guard
                .values()
                .filter(|s| s.enabled && s.next_run_at <= now)
                .cloned()
                .collect()
        };

        for mut sched in candidates {
            let expected_next_run = sched.next_run_at;
            let next_run = match parse_cron(&sched.cron).and_then(|p| p.next_after(now)) {
                Ok(n) => n,
                Err(e) => {
                    tracing::warn!(
                        schedule_id = %sched.id,
                        cron = %sched.cron,
                        error = %e,
                        "disabling schedule whose next occurrence could not be calculated"
                    );
                    sched.enabled = false;
                    sched.updated_at = now;
                    if let Some(store) = &self.store {
                        let _ = store
                            .update_schedule_if_exists(
                                &sched.id,
                                foundry_snapshot::SchedulePatch {
                                    cron: None,
                                    input: None,
                                    enabled: Some(false),
                                    updated_at: now,
                                },
                            )
                            .await;
                    }
                    self.schedules
                        .write()
                        .unwrap()
                        .insert(sched.id.clone(), sched);
                    continue;
                }
            };

            if let Some(store) = &self.store {
                // For direct (non-durable-queue) execution, acquire a concurrency
                // permit before advancing `next_run_at` so saturated direct
                // executors never accumulate unbounded pending tasks.
                let direct_permit = if !self.distributed_queue {
                    match self.direct_sem.clone().try_acquire_owned() {
                        Ok(p) => Some(p),
                        Err(_) => {
                            tracing::warn!(
                                schedule_id = %sched.id,
                                "direct scheduler concurrency saturated; deferring occurrence"
                            );
                            continue;
                        }
                    }
                } else {
                    None
                };

                let inv_req = if self.distributed_queue {
                    let input_bytes = serde_json::to_vec(&sched.input).unwrap_or_default();
                    let max_attempts = sched
                        .retry_policy
                        .as_ref()
                        .map(|r| r.max_attempts.clamp(1, MAX_RETRY_ATTEMPTS))
                        .unwrap_or(1);
                    let backoff_ms = sched
                        .retry_policy
                        .as_ref()
                        .map(|r| {
                            i64::try_from(r.backoff_ms.min(MAX_RETRY_BACKOFF_MS))
                                .unwrap_or(MAX_RETRY_BACKOFF_MS as i64)
                        })
                        .unwrap_or(0);
                    Some(InvocationRequest {
                        id: String::new(),
                        ingot: sched.ingot.clone(),
                        input: input_bytes,
                        schedule_id: sched.id.clone(),
                        enqueued_at: now,
                        not_before: now,
                        attempts: 0,
                        max_attempts,
                        backoff_ms,
                        owner_pod: String::new(),
                        owner_lease_to: None,
                        claim_token: String::new(),
                    })
                } else {
                    None
                };

                // Atomically advance next_run_at (and enqueue the invocation in
                // distributed mode) using CAS on expected_next_run so multiple
                // scheduler-role processes cannot double-dispatch the same occurrence.
                match store
                    .dispatch_schedule_occurrence(&sched.id, expected_next_run, next_run, inv_req)
                    .await
                {
                    Ok(true) => {
                        sched.next_run_at = next_run;
                        sched.updated_at = now;
                        self.schedules
                            .write()
                            .unwrap()
                            .insert(sched.id.clone(), sched.clone());
                        if let Some(permit) = direct_permit {
                            self.spawn_direct_with_permit(sched, permit);
                        }
                    }
                    Ok(false) => {
                        // Already claimed by another scheduler process or disabled.
                    }
                    Err(e) => {
                        tracing::warn!(
                            schedule_id = %sched.id,
                            error = %e,
                            "failed to atomically dispatch schedule occurrence"
                        );
                    }
                }
            } else {
                let Ok(permit) = self.direct_sem.clone().try_acquire_owned() else {
                    tracing::warn!(
                        schedule_id = %sched.id,
                        "direct scheduler concurrency saturated; deferring occurrence"
                    );
                    continue;
                };
                sched.next_run_at = next_run;
                sched.updated_at = now;
                self.schedules
                    .write()
                    .unwrap()
                    .insert(sched.id.clone(), sched.clone());
                self.spawn_direct_with_permit(sched, permit);
            }
        }
    }

    fn spawn_direct_with_permit(
        self: &Arc<Self>,
        sched: Schedule,
        permit: tokio::sync::OwnedSemaphorePermit,
    ) {
        let this = Arc::clone(self);
        tokio::spawn(async move {
            let _permit = permit;
            let _ = this.fire_direct(&sched).await;
        });
    }

    async fn fire_direct(&self, sched: &Schedule) -> ScheduleRun {
        let max_attempts = sched
            .retry_policy
            .as_ref()
            .map(|r| r.max_attempts.max(1))
            .unwrap_or(1);
        let backoff = sched
            .retry_policy
            .as_ref()
            .map(|r| Duration::from_millis(r.backoff_ms))
            .unwrap_or(Duration::from_millis(500));

        let input_bytes = serde_json::to_vec(&sched.input).unwrap_or_default();
        let started_at = Utc::now();
        let t0 = Instant::now();
        let mut last_err = String::new();
        let mut output_val = None;
        let mut ok = false;

        for attempt in 1..=max_attempts {
            match self.registry.get(&sched.ingot) {
                Ok(ingot) => match self.engine.execute(&ingot, &input_bytes).await {
                    Ok(bytes) => {
                        output_val = Some(serde_json::from_slice(&bytes).unwrap_or_else(|_| {
                            Value::String(String::from_utf8_lossy(&bytes).into_owned())
                        }));
                        ok = true;
                        break;
                    }
                    Err(e) => {
                        let non_retryable = matches!(e, FoundryError::QuotaExceeded(_));
                        last_err = e.to_string();
                        if non_retryable {
                            break;
                        }
                    }
                },
                Err(e) => last_err = e.to_string(),
            }
            if attempt < max_attempts {
                tokio::time::sleep(backoff).await;
            }
        }

        let run = ScheduleRun {
            id: format!("srun-{}", &Uuid::new_v4().simple().to_string()[..12]),
            schedule_id: sched.id.clone(),
            status: if ok {
                "success".into()
            } else {
                "failed".into()
            },
            started_at,
            duration_ms: t0.elapsed().as_millis() as i64,
            output: output_val.clone(),
            error: if ok { String::new() } else { last_err },
        };
        {
            let mut guard = self.runs.write().unwrap();
            let list = guard.entry(sched.id.clone()).or_default();
            list.push(run.clone());
            if list.len() > 100 {
                let excess = list.len() - 100;
                list.drain(0..excess);
            }
        }
        if let Some(store) = &self.store {
            let _ = store
                .append_schedule_run(ScheduleRunRecord {
                    id: run.id.clone(),
                    schedule_id: run.schedule_id.clone(),
                    status: run.status.clone(),
                    started_at: run.started_at,
                    duration_ms: run.duration_ms,
                    output: run.output.clone(),
                    error: run.error.clone(),
                })
                .await;
        }
        run
    }
}

fn normalize_timezone(tz: &str) -> Result<String> {
    let trimmed = tz.trim();
    if trimmed.is_empty()
        || trimmed.eq_ignore_ascii_case("UTC")
        || trimmed.eq_ignore_ascii_case("Etc/UTC")
        || trimmed.eq_ignore_ascii_case("Z")
    {
        Ok("UTC".into())
    } else {
        Err(FoundryError::BadRequest(format!(
            "unsupported schedule timezone {trimmed:?}: only UTC is supported"
        )))
    }
}

fn from_record(r: ScheduleRecord) -> Schedule {
    Schedule {
        id: r.id,
        name: r.name,
        ingot: r.ingot,
        cron: r.cron,
        input: r.input,
        owner: r.owner,
        enabled: r.enabled,
        timezone: r.timezone,
        created_at: r.created_at,
        updated_at: r.updated_at,
        next_run_at: r.next_run_at,
        retry_policy: r.retry_policy.and_then(|v| serde_json::from_value(v).ok()),
        misfire_policy: String::new(),
    }
}

fn to_record(s: &Schedule) -> ScheduleRecord {
    ScheduleRecord {
        id: s.id.clone(),
        name: s.name.clone(),
        ingot: s.ingot.clone(),
        cron: s.cron.clone(),
        input: s.input.clone(),
        owner: s.owner.clone(),
        enabled: s.enabled,
        timezone: s.timezone.clone(),
        retry_policy: s
            .retry_policy
            .as_ref()
            .and_then(|r| serde_json::to_value(r).ok()),
        next_run_at: s.next_run_at,
        created_at: s.created_at,
        updated_at: s.updated_at,
        workspace: String::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use foundry_core::registry::{Ingot, ResourceLimits};
    use foundry_snapshot::{MemoryStore, ScheduleRecord};
    use serde_json::json;

    const ECHO_WAT: &str = r#"
    (module
      (memory (export "memory") 1)
      (global $bump (mut i32) (i32.const 1024))
      (func (export "alloc") (param $len i32) (result i32)
        (local $ptr i32) (local.set $ptr (global.get $bump))
        (global.set $bump (i32.add (local.get $ptr) (local.get $len))) (local.get $ptr))
      (func (export "handle") (param $ptr i32) (param $len i32) (result i64)
        (i64.or (i64.shl (i64.extend_i32_u (local.get $ptr)) (i64.const 32))
          (i64.extend_i32_u (local.get $len)))))
    "#;

    fn registry_with_echo() -> Arc<IngotRegistry> {
        let reg = Arc::new(IngotRegistry::new());
        reg.register(Ingot {
            name: "echo".into(),
            version: 0,
            language: "wat".into(),
            owner: String::new(),
            status: String::new(),
            created_at: Utc::now(),
            updated_at: Utc::now(),
            resource_limits: ResourceLimits::default(),
            wasm_bytes: ECHO_WAT.as_bytes().to_vec(),
        })
        .unwrap();
        reg
    }

    fn request(name: &str) -> CreateScheduleRequest {
        serde_json::from_value(json!({
            "name": name, "ingot": "echo", "cron": "*/5 * * * *",
            "input": {"hello": "sched"}
        }))
        .unwrap()
    }

    fn plain_scheduler() -> Arc<Scheduler> {
        Scheduler::new(
            registry_with_echo(),
            Arc::new(Engine::new().unwrap()),
            None,
            false,
        )
    }

    fn store_scheduler(store: Arc<MemoryStore>, distributed: bool) -> Arc<Scheduler> {
        Scheduler::new(
            registry_with_echo(),
            Arc::new(Engine::new().unwrap()),
            Some(store),
            distributed,
        )
    }

    fn record(id: &str, next_run_at: DateTime<Utc>, enabled: bool) -> ScheduleRecord {
        ScheduleRecord {
            id: id.into(),
            name: id.into(),
            ingot: "echo".into(),
            cron: "* * * * *".into(),
            input: json!({"tick": true}),
            owner: String::new(),
            enabled,
            timezone: "UTC".into(),
            retry_policy: None,
            next_run_at,
            created_at: Utc::now(),
            updated_at: Utc::now(),
            workspace: String::new(),
        }
    }

    #[test]
    fn timezone_normalization() {
        assert_eq!(normalize_timezone("UTC").unwrap(), "UTC");
        assert_eq!(normalize_timezone(" utc ").unwrap(), "UTC");
        assert_eq!(normalize_timezone("Etc/UTC").unwrap(), "UTC");
        assert_eq!(normalize_timezone("Z").unwrap(), "UTC");
        assert_eq!(
            normalize_timezone("").unwrap(),
            "UTC",
            "empty defaults to UTC"
        );
        assert!(normalize_timezone("America/New_York").is_err());
    }

    #[test]
    fn update_request_explicit_null_vs_missing_input() {
        let missing: UpdateScheduleRequest = serde_json::from_value(json!({})).unwrap();
        assert_eq!(missing.input, None);
        let explicit: UpdateScheduleRequest =
            serde_json::from_value(json!({"input": null})).unwrap();
        assert_eq!(explicit.input, Some(Value::Null));
    }

    #[tokio::test]
    async fn create_validation_errors() {
        let sched = plain_scheduler();
        for mutate in [
            |r: &mut CreateScheduleRequest| r.name = "  ".into(),
            |r: &mut CreateScheduleRequest| r.ingot = String::new(),
            |r: &mut CreateScheduleRequest| r.timezone = "Europe/Paris".into(),
            |r: &mut CreateScheduleRequest| r.ingot = "ghost".into(),
            |r: &mut CreateScheduleRequest| r.cron = "not cron".into(),
            |r: &mut CreateScheduleRequest| {
                r.retry_policy = Some(RetryPolicy {
                    max_attempts: 0,
                    backoff_ms: 0,
                })
            },
            |r: &mut CreateScheduleRequest| {
                r.retry_policy = Some(RetryPolicy {
                    max_attempts: 21,
                    backoff_ms: 0,
                })
            },
            |r: &mut CreateScheduleRequest| {
                r.retry_policy = Some(RetryPolicy {
                    max_attempts: 1,
                    backoff_ms: 300_001,
                })
            },
        ] {
            let mut req = request("bad");
            mutate(&mut req);
            assert!(sched.create(req).await.is_err());
        }
        assert!(sched.list().is_empty());
        assert!(!sched.has_store());
        assert_eq!(sched.hydrate().await.unwrap(), 0);
    }

    #[tokio::test]
    async fn in_memory_crud_trigger_and_runs() {
        let sched = plain_scheduler();
        let created = sched.create(request("alpha")).await.unwrap();
        assert!(created.id.starts_with("sched-"));
        assert!(created.next_run_at > Utc::now());
        // Duplicate name is a conflict in no-store mode.
        assert!(sched.create(request("alpha")).await.is_err());
        // Owner grants require a durable store.
        assert!(
            sched
                .create_with_owner_grant(
                    request("beta"),
                    Some(foundry_snapshot::Grant {
                        id: String::new(),
                        resource_type: foundry_snapshot::ResourceType::Schedule,
                        stage: foundry_snapshot::Stage::Prod,
                        resource_name: String::new(),
                        grantee_type: foundry_snapshot::GranteeType::User,
                        grantee_id: "alice".into(),
                        role: foundry_snapshot::AclRole::Owner,
                        granted_by: "system".into(),
                        granted_at: Utc::now(),
                        derived_from: String::new(),
                    }),
                )
                .await
                .is_err()
        );

        assert_eq!(sched.get(&created.id).unwrap().name, "alpha");
        assert!(sched.get("nope").is_err());

        // Update cron/input/enabled; missing id errors.
        let updated = sched
            .update(
                &created.id,
                UpdateScheduleRequest {
                    cron: Some("0 0 * * *".into()),
                    input: Some(Value::Null),
                    enabled: Some(false),
                },
            )
            .await
            .unwrap();
        assert_eq!(updated.cron, "0 0 * * *");
        assert_eq!(updated.input, Value::Null);
        assert!(!updated.enabled);
        assert!(
            sched
                .update(
                    "nope",
                    UpdateScheduleRequest {
                        cron: None,
                        input: None,
                        enabled: None
                    },
                )
                .await
                .is_err()
        );
        assert!(
            sched
                .update(
                    &created.id,
                    UpdateScheduleRequest {
                        cron: Some("bogus".into()),
                        input: None,
                        enabled: None,
                    },
                )
                .await
                .is_err()
        );

        // Direct trigger runs the echo ingot and records the run.
        let run = sched.trigger(&created.id).await.unwrap();
        assert_eq!(run.status, "success", "run: {run:?}");
        assert!(sched.trigger("nope").await.is_err());
        let runs = sched.recent_runs(&created.id).await;
        assert_eq!(runs.len(), 1);
        assert_eq!(runs[0].status, "success");

        sched.delete(&created.id).await.unwrap();
        assert!(sched.delete(&created.id).await.is_err());
        assert!(sched.list().is_empty());
        assert!(sched.recent_runs(&created.id).await.is_empty());
    }

    #[tokio::test]
    async fn store_backed_crud_hydrate_and_runs() {
        let store = Arc::new(MemoryStore::new());
        // Pre-seed a record so hydrate picks it up.
        let seeded_next = Utc::now() + chrono::Duration::minutes(5);
        store
            .save_schedule(record("seeded-1", seeded_next, true))
            .await
            .unwrap();
        let sched = store_scheduler(store.clone(), false);
        assert!(sched.has_store());
        assert_eq!(sched.hydrate().await.unwrap(), 1);
        assert_eq!(sched.get("seeded-1").unwrap().ingot, "echo");

        let created = sched.create(request("stored")).await.unwrap();
        assert_eq!(
            store.load_schedule(&created.id).await.unwrap().name,
            "stored"
        );
        let updated = sched
            .update(
                &created.id,
                UpdateScheduleRequest {
                    cron: None,
                    input: Some(json!({"changed": 1})),
                    enabled: None,
                },
            )
            .await
            .unwrap();
        assert_eq!(updated.input, json!({"changed": 1}));
        assert_eq!(
            store.load_schedule(&created.id).await.unwrap().input,
            json!({"changed": 1})
        );

        let run = sched.trigger(&created.id).await.unwrap();
        assert_eq!(run.status, "success");
        assert_eq!(sched.recent_runs(&created.id).await.len(), 1);

        sched.delete(&created.id).await.unwrap();
        assert!(store.load_schedule(&created.id).await.is_err());
    }

    #[tokio::test]
    async fn tick_no_store_fires_due_enabled_schedule_only() {
        let sched = plain_scheduler();
        let due = created_schedule_at(
            &sched,
            "due-one",
            Utc::now() - chrono::Duration::minutes(1),
            true,
        )
        .await;
        let disabled = created_schedule_at(
            &sched,
            "due-disabled",
            Utc::now() - chrono::Duration::minutes(1),
            false,
        )
        .await;
        sched.tick().await;
        // Disabled schedule stays due in the past untouched.
        assert_eq!(
            sched.get(&disabled.id).unwrap().next_run_at,
            disabled.next_run_at
        );
        // Due enabled schedule advances and fires asynchronously.
        let advanced = sched.get(&due.id).unwrap();
        assert!(advanced.next_run_at > due.next_run_at);
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            let runs = sched.recent_runs(&due.id).await;
            if !runs.is_empty() {
                assert_eq!(runs[0].status, "success", "run: {runs:?}");
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "no tick run recorded"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    async fn created_schedule_at(
        sched: &Arc<Scheduler>,
        name: &str,
        next_run_at: DateTime<Utc>,
        enabled: bool,
    ) -> Schedule {
        let mut s = sched.create(request(name)).await.unwrap();
        s.next_run_at = next_run_at;
        s.enabled = enabled;
        sched
            .schedules
            .write()
            .unwrap()
            .insert(s.id.clone(), s.clone());
        s
    }

    #[tokio::test]
    async fn tick_distributed_store_enqueues_once() {
        let store = Arc::new(MemoryStore::new());
        let due_at = Utc::now() - chrono::Duration::seconds(30);
        store
            .save_schedule(record("dist-1", due_at, true))
            .await
            .unwrap();
        let sched = store_scheduler(store.clone(), true);
        sched.hydrate().await.unwrap();

        sched.tick().await;
        let after = store.load_schedule("dist-1").await.unwrap();
        assert!(after.next_run_at > due_at, "CAS advanced next_run_at");
        let claimed = store
            .claim_invocation("pod-a", Duration::from_secs(30))
            .await
            .unwrap()
            .expect("distributed invocation enqueued");
        assert_eq!(claimed.ingot, "echo");
        assert_eq!(claimed.schedule_id, "dist-1");

        // Second tick must not redispatch the same occurrence.
        sched.tick().await;
        assert!(
            store
                .claim_invocation("pod-b", Duration::from_secs(30))
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn record_roundtrip_preserves_retry_policy() {
        let sched = plain_scheduler();
        let mut req = request("retryful");
        req.retry_policy = Some(RetryPolicy {
            max_attempts: 3,
            backoff_ms: 25,
        });
        let created = sched.create(req).await.unwrap();
        let rec = to_record(&created);
        let back = from_record(rec);
        let rp = back.retry_policy.expect("retry policy roundtrips");
        assert_eq!(rp.max_attempts, 3);
        assert_eq!(rp.backoff_ms, 25);
        assert_eq!(back.name, "retryful");
        assert_eq!(back.timezone, "UTC");
    }
}
