use std::sync::Arc;
use std::time::{Duration, Instant};

use chrono::Utc;
use foundry_core::registry::IngotRegistry;
use foundry_engine::Engine;
use foundry_snapshot::{FullStore, InvocationRequest, InvocationResult};
use serde_json::Value;
use tokio::sync::watch;

/// Worker loop that claims `InvocationRequest` rows from the store queue,
/// executes the target Ingot via `foundry-engine`, renews its lease, and
/// completes or fails-with-backoff.
pub struct RunnerWorker {
    store: Arc<dyn FullStore>,
    registry: Arc<IngotRegistry>,
    engine: Arc<Engine>,
    pod_id: String,
    lease_ttl: Duration,
    poll_every: Duration,
}

impl RunnerWorker {
    pub fn new(
        store: Arc<dyn FullStore>,
        registry: Arc<IngotRegistry>,
        engine: Arc<Engine>,
        pod_id: String,
    ) -> Arc<Self> {
        Arc::new(Self {
            store,
            registry,
            engine,
            pod_id,
            lease_ttl: Duration::from_secs(30),
            poll_every: Duration::from_millis(100),
        })
    }

    pub fn start(
        self: &Arc<Self>,
        mut shutdown: watch::Receiver<bool>,
    ) -> tokio::task::JoinHandle<()> {
        let this = Arc::clone(self);
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(this.poll_every);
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
                        this.tick().await;
                    }
                }
            }
        })
    }

    pub async fn tick(&self) {
        let req = match self
            .store
            .claim_invocation(&self.pod_id, self.lease_ttl)
            .await
        {
            Ok(Some(req)) => req,
            Ok(None) => return,
            Err(e) => {
                tracing::warn!(pod = %self.pod_id, error = %e, "claim_invocation failed");
                return;
            }
        };
        self.execute(req).await;
    }

    async fn execute(&self, req: InvocationRequest) {
        let started_at = Utc::now();
        let t0 = Instant::now();

        // Periodically renew the invocation lease while the ingot runs so slow
        // invocations are not reclaimed by another runner mid-execution.
        let (stop_tx, mut stop_rx) = watch::channel(false);
        let (lease_lost_tx, lease_lost_rx) = watch::channel(false);
        let renew_handle = {
            let store = Arc::clone(&self.store);
            let pod_id = self.pod_id.clone();
            let req_id = req.id.clone();
            let claim_token = req.claim_token.clone();
            let ttl = self.lease_ttl;
            let every = (ttl / 3).max(Duration::from_millis(100));
            tokio::spawn(async move {
                let mut tick = tokio::time::interval(every);
                tick.tick().await; // skip immediate first tick
                let mut last_ok = Instant::now();
                loop {
                    tokio::select! {
                        biased;
                        res = stop_rx.changed() => {
                            if res.is_err() || *stop_rx.borrow() {
                                break;
                            }
                        }
                        _ = tick.tick() => {
                            match store.renew_invocation(&req_id, &pod_id, &claim_token, ttl).await {
                                Ok(true) => {
                                    last_ok = Instant::now();
                                }
                                Ok(false) => {
                                    tracing::warn!(request_id = %req_id, "invocation lease lost during execution; cancelling ingot");
                                    let _ = lease_lost_tx.send(true);
                                    break;
                                }
                                Err(e) => {
                                    tracing::warn!(request_id = %req_id, error = %e, "failed to renew invocation lease");
                                    if last_ok.elapsed() + every >= ttl {
                                        tracing::warn!(request_id = %req_id, "invocation lease renewal window exhausted; cancelling ingot");
                                        let _ = lease_lost_tx.send(true);
                                        break;
                                    }
                                }
                            }
                        }
                    }
                }
            })
        };

        let res = match self.registry.get(&req.ingot) {
            Ok(ingot) => {
                self.engine
                    .execute_with_cancel(
                        &ingot,
                        &req.input,
                        foundry_engine::ExecuteOptions::default(),
                        lease_lost_rx.clone(),
                    )
                    .await
            }
            Err(e) => Err(e),
        };
        let _ = stop_tx.send(true);
        let _ = renew_handle.await;

        if *lease_lost_rx.borrow() {
            return;
        }

        let dur_ms = t0.elapsed().as_millis() as i64;
        match res {
            Ok(out) => {
                let output =
                    Some(serde_json::from_slice(&out).unwrap_or_else(|_| {
                        Value::String(String::from_utf8_lossy(&out).into_owned())
                    }));
                let result = InvocationResult {
                    request_id: req.id.clone(),
                    schedule_id: req.schedule_id.clone(),
                    status: "success".into(),
                    started_at,
                    duration_ms: dur_ms,
                    output,
                    error: String::new(),
                };
                self.complete_with_retry(result, &req.claim_token).await;
            }
            Err(e) => {
                let retryable = !matches!(e, foundry_core::FoundryError::QuotaExceeded(_));
                if retryable && req.attempts < req.max_attempts {
                    // Use the exact configured backoff (0 means immediate retry,
                    // matching direct execution in `Scheduler::fire_direct`).
                    let retry_after = Duration::from_millis(req.backoff_ms.max(0) as u64);
                    self.fail_with_retry(&req.id, &req.claim_token, &e.to_string(), retry_after)
                        .await;
                } else {
                    let result = InvocationResult {
                        request_id: req.id.clone(),
                        schedule_id: req.schedule_id.clone(),
                        status: "failed".into(),
                        started_at,
                        duration_ms: dur_ms,
                        output: None,
                        error: e.to_string(),
                    };
                    self.complete_with_retry(result, &req.claim_token).await;
                }
            }
        }
    }

    async fn complete_with_retry(&self, result: InvocationResult, claim_token: &str) {
        let mut delay = Duration::from_millis(50);
        let deadline = Instant::now() + Duration::from_secs(60);
        let mut attempt = 0u32;
        loop {
            attempt += 1;
            match self
                .store
                .complete_invocation(result.clone(), claim_token)
                .await
            {
                Ok(true) => return,
                Ok(false) => {
                    tracing::warn!(
                        request_id = %result.request_id,
                        "complete_invocation rejected: stale claim token"
                    );
                    return;
                }
                Err(e) => {
                    tracing::warn!(
                        request_id = %result.request_id,
                        attempt,
                        error = %e,
                        "complete_invocation transient error"
                    );
                    if Instant::now() >= deadline {
                        tracing::error!(
                            request_id = %result.request_id,
                            status = %result.status,
                            "complete_invocation retries exhausted after 60s"
                        );
                        return;
                    }
                    let _ = self
                        .store
                        .renew_invocation(
                            &result.request_id,
                            &self.pod_id,
                            claim_token,
                            self.lease_ttl,
                        )
                        .await;
                    tokio::time::sleep(delay).await;
                    delay = (delay * 2).min(Duration::from_secs(2));
                }
            }
        }
    }

    async fn fail_with_retry(
        &self,
        request_id: &str,
        claim_token: &str,
        err_msg: &str,
        retry_after: Duration,
    ) {
        let mut delay = Duration::from_millis(50);
        for attempt in 1..=5 {
            match self
                .store
                .fail_invocation(request_id, claim_token, err_msg, retry_after)
                .await
            {
                Ok(true) => return,
                Ok(false) => {
                    tracing::warn!(request_id, "fail_invocation rejected: stale claim token");
                    return;
                }
                Err(e) => {
                    tracing::warn!(
                        request_id,
                        attempt,
                        error = %e,
                        "fail_invocation transient error"
                    );
                    if attempt < 5 {
                        tokio::time::sleep(delay).await;
                        delay *= 2;
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use foundry_core::registry::{Ingot, ResourceLimits};
    use foundry_snapshot::{InvocationRequest, MemoryStore};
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

    fn registry() -> Arc<IngotRegistry> {
        let reg = Arc::new(IngotRegistry::new());
        let mk = |name: &str, wasm: Vec<u8>| Ingot {
            name: name.into(),
            version: 0,
            language: "wat".into(),
            owner: String::new(),
            status: String::new(),
            created_at: Utc::now(),
            updated_at: Utc::now(),
            resource_limits: ResourceLimits::default(),
            wasm_bytes: wasm,
        };
        reg.register(mk("echo", ECHO_WAT.as_bytes().to_vec()))
            .unwrap();
        reg.register(mk("garbage", b"not wasm".to_vec())).unwrap();
        reg
    }

    fn worker(store: Arc<MemoryStore>) -> Arc<RunnerWorker> {
        RunnerWorker::new(
            store,
            registry(),
            Arc::new(Engine::new().unwrap()),
            "pod-test".into(),
        )
    }

    fn invocation(id: &str, ingot: &str, max_attempts: i32) -> InvocationRequest {
        InvocationRequest {
            id: id.into(),
            ingot: ingot.into(),
            input: serde_json::to_vec(&json!({"hello": "runner"})).unwrap(),
            schedule_id: "sched-runner".into(),
            enqueued_at: Utc::now(),
            not_before: Utc::now(),
            attempts: 0,
            max_attempts,
            backoff_ms: 0,
            owner_pod: String::new(),
            owner_lease_to: None,
            claim_token: String::new(),
        }
    }

    #[tokio::test]
    async fn tick_on_empty_queue_is_noop() {
        let store = Arc::new(MemoryStore::new());
        worker(store).tick().await;
    }

    #[tokio::test]
    async fn successful_execution_completes_with_schedule_run() {
        let store = Arc::new(MemoryStore::new());
        let worker = worker(store.clone());
        store
            .enqueue_invocation(invocation("inv-ok", "echo", 1))
            .await
            .unwrap();
        worker.tick().await;
        let runs = store.list_schedule_runs("sched-runner", 10).await.unwrap();
        assert_eq!(runs.len(), 1);
        assert_eq!(runs[0].status, "success", "run: {:?}", runs[0].error);
        assert_eq!(runs[0].output, Some(json!({"hello": "runner"})));
        assert!(
            store
                .claim_invocation("pod-x", Duration::from_secs(30))
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn missing_ingot_retries_then_fails_terminally() {
        let store = Arc::new(MemoryStore::new());
        let worker = worker(store.clone());
        store
            .enqueue_invocation(invocation("inv-missing", "ghost", 2))
            .await
            .unwrap();
        // Attempt 1: retryable failure reschedules with backoff 0.
        worker.tick().await;
        let reclaimed = store
            .claim_invocation("pod-test", Duration::from_millis(1))
            .await
            .unwrap()
            .expect("rescheduled after failure");
        assert_eq!(reclaimed.id, "inv-missing");
        assert_eq!(reclaimed.attempts, 2);
        assert!(
            store
                .list_schedule_runs("sched-runner", 10)
                .await
                .unwrap()
                .is_empty()
        );
        // Attempt 2: attempts exhausted -> terminal failed completion. Let the
        // manual claim's 1ms lease lapse so the worker can claim it again.
        tokio::time::sleep(Duration::from_millis(20)).await;
        worker.tick().await;
        let runs = store.list_schedule_runs("sched-runner", 10).await.unwrap();
        assert_eq!(runs.len(), 1);
        assert_eq!(runs[0].status, "failed");
        assert!(!runs[0].error.is_empty());
    }

    #[tokio::test]
    async fn garbage_wasm_fails_after_single_attempt_cap() {
        let store = Arc::new(MemoryStore::new());
        let worker = worker(store.clone());
        store
            .enqueue_invocation(invocation("inv-garbage", "garbage", 1))
            .await
            .unwrap();
        worker.tick().await;
        let runs = store.list_schedule_runs("sched-runner", 10).await.unwrap();
        assert_eq!(runs.len(), 1);
        assert_eq!(runs[0].status, "failed");
    }

    #[tokio::test]
    async fn start_loop_processes_queue_and_shuts_down() {
        let store = Arc::new(MemoryStore::new());
        let worker = worker(store.clone());
        let (_tx, rx) = watch::channel(false);
        let handle = worker.start(rx);
        store
            .enqueue_invocation(invocation("inv-loop", "echo", 1))
            .await
            .unwrap();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        loop {
            let runs = store.list_schedule_runs("sched-runner", 10).await.unwrap();
            if !runs.is_empty() {
                assert_eq!(runs[0].status, "success", "run: {:?}", runs[0].error);
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "worker loop never ran"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        // Dropping the watch sender closes the channel; the loop exits on Err.
        drop(_tx);
        tokio::time::timeout(Duration::from_secs(5), handle)
            .await
            .expect("worker loop should exit after shutdown channel closes")
            .unwrap();
    }
}
