use std::str::FromStr;
use std::time::Duration;

use chrono::Utc;
use foundry_snapshot::{
    AclRole, Frontier, FullStore, Grant, GrantAudit, GranteeType, Group, GroupMember, IngotRecord,
    InvocationRequest, InvocationResult, MemoryStore, NodeResultRecord, PostgresStore,
    PublishManifest, PublishRequest, ResourceType, RetentionPolicy, RollbackRequest, RunRecord,
    SCHEMA_VERSION, SchedulePatch, ScheduleRecord, ScheduleRunRecord, Snapshot, SqliteStore, Stage,
    StagePolicy, StagingWorkspace, SteeringFlags, WorkflowDefRecord, WorkspaceIngotRecord,
    WorkspacePolicy, WorkspaceScheduleRecord, WorkspaceWorkflowRecord,
};
use serde_json::json;
use sqlx::{
    ConnectOptions, Connection, Executor,
    postgres::{PgConnectOptions, PgConnection},
};
use uuid::Uuid;

async fn contract(store: &dyn FullStore) {
    store.ping().await.unwrap();
    let now = Utc::now();
    let def = WorkflowDefRecord {
        hash: "contract-hash-v1".into(),
        name: "contract-workflow".into(),
        version: 1,
        body: json!({"nodes": ["start", "finish"]}),
        created_at: now,
    };
    let def_hash = store.save_def(def.clone()).await.unwrap();
    assert_eq!(store.load_def(&def_hash).await.unwrap().body, def.body);
    assert_eq!(store.load_def_by_name(&def.name).await.unwrap().version, 1);
    assert_eq!(store.load_all_defs().await.unwrap().len(), 1);
    assert!(
        store
            .save_def_if_version(
                WorkflowDefRecord {
                    hash: "contract-hash-v2".into(),
                    version: 2,
                    created_at: Utc::now(),
                    ..def.clone()
                },
                Some(1),
            )
            .await
            .is_ok()
    );
    assert_eq!(store.load_def_by_name(&def.name).await.unwrap().version, 2);

    let blob = store.save_blob(b"contract-wasm").await.unwrap();
    assert_eq!(store.load_blob(&blob).await.unwrap(), b"contract-wasm");
    store
        .put_catalog_item("contract", "entry", json!({"owner": "test", "n": 1}))
        .await
        .unwrap();
    assert_eq!(
        store
            .list_catalog_items_by_field("contract", "owner", "test")
            .await
            .unwrap(),
        vec![json!({"owner": "test", "n": 1})]
    );
    assert!(
        store
            .list_catalog_items_by_field("contract", "bad.field", "test")
            .await
            .is_err()
    );

    let run = RunRecord {
        id: "contract-run".into(),
        workflow_name: def.name,
        workflow_version: 2,
        status: "pending".into(),
        started_at: now,
        completed_at: None,
        input: json!({"input": 3}),
        forked_from: String::new(),
        started_by: "contract-test".into(),
        error: String::new(),
    };
    let snap = Snapshot {
        schema_version: SCHEMA_VERSION,
        snapshot_id: String::new(),
        snapshot_seq: 1,
        run: run.clone(),
        workflow_def_hash: "contract-hash-v2".into(),
        context: json!({"state": "saved"}),
        node_results: vec![],
        frontier: Frontier {
            ready: vec!["finish".into()],
            ..Frontier::default()
        },
        snapshotted_at: now,
    };
    store
        .enqueue_run_with_snapshot(run.clone(), snap)
        .await
        .unwrap();
    let (loaded_run, loaded_snap) = store.get_run_with_latest_snapshot(&run.id).await.unwrap();
    assert_eq!(loaded_run.input, run.input);
    assert_eq!(loaded_snap.unwrap().context, json!({"state": "saved"}));
    assert_eq!(store.list_snapshots(&run.id).await.unwrap().len(), 1);

    assert!(
        store
            .claim_pending_run(&run.id, "pod-a", Duration::from_secs(30))
            .await
            .unwrap()
    );
    assert!(
        !store
            .claim_pending_run(&run.id, "pod-b", Duration::from_secs(30))
            .await
            .unwrap()
    );
    assert!(
        !store
            .claim_run_lease(&run.id, "pod-b", Duration::from_secs(30))
            .await
            .unwrap()
    );
    assert!(
        store
            .renew_run_lease(&run.id, "pod-a", Duration::from_secs(30))
            .await
            .unwrap()
    );

    store.request_pause(&run.id).await.unwrap();
    store.request_cancel(&run.id).await.unwrap();
    assert!(store.get_steering(&run.id).await.unwrap().pause_requested);
    assert!(store.get_steering(&run.id).await.unwrap().cancel_requested);
    store.clear_steering(&run.id).await.unwrap();
    let steering = store.get_steering(&run.id).await.unwrap();
    assert!(!steering.pause_requested);
    assert!(
        steering.cancel_requested,
        "clearing pause must preserve cancel"
    );
    store.release_run_lease(&run.id, "pod-a").await.unwrap();
    assert!(
        store
            .claim_run_lease(&run.id, "pod-b", Duration::from_secs(30))
            .await
            .unwrap()
    );
}

fn run_record(
    id: &str,
    workflow: &str,
    status: &str,
    started_at: chrono::DateTime<Utc>,
) -> RunRecord {
    RunRecord {
        id: id.into(),
        workflow_name: workflow.into(),
        workflow_version: 1,
        status: status.into(),
        started_at,
        completed_at: None,
        input: json!({}),
        forked_from: String::new(),
        started_by: "contract2".into(),
        error: String::new(),
    }
}

fn grant(id: &str, grantee: &str, role: AclRole) -> Grant {
    Grant {
        id: id.into(),
        resource_type: ResourceType::Ingot,
        stage: Stage::Prod,
        resource_name: "contract2-ingot".into(),
        grantee_type: GranteeType::User,
        grantee_id: grantee.into(),
        role,
        granted_by: "contract2".into(),
        granted_at: Utc::now(),
        derived_from: String::new(),
    }
}

/// Exercises the remaining FullStore surface identically on every backend.
async fn contract_extended(store: &dyn FullStore) {
    let now = Utc::now();

    // --- Runs, snapshots, steering, leases ---
    let run = run_record("c2-run", "contract2-workflow", "running", now);
    store.save_run(run.clone()).await.unwrap();
    assert_eq!(store.load_run("c2-run").await.unwrap().status, "running");
    assert_eq!(store.list_runs_by_status("running").await.unwrap().len(), 1);
    assert_eq!(
        store
            .list_runs_by_workflow("contract2-workflow")
            .await
            .unwrap()
            .len(),
        1
    );
    assert!(store.load_run("c2-missing").await.is_err());
    // Ownership-checked update requires holding the run lease.
    assert!(
        store
            .claim_run_lease("c2-run", "pod-a", Duration::from_secs(30))
            .await
            .unwrap()
    );
    let mut moved = run.clone();
    moved.status = "paused".into();
    assert!(
        !store
            .save_run_if_owned(moved.clone(), "other-pod")
            .await
            .unwrap()
    );
    assert!(
        store
            .save_run_if_owned(moved.clone(), "pod-a")
            .await
            .unwrap()
    );
    assert_eq!(store.load_run("c2-run").await.unwrap().status, "paused");

    let snap = |seq: i64, at| Snapshot {
        schema_version: SCHEMA_VERSION,
        snapshot_id: String::new(),
        snapshot_seq: seq,
        run: run.clone(),
        workflow_def_hash: "h".into(),
        context: json!({"seq": seq}),
        node_results: vec![NodeResultRecord {
            name: "n1".into(),
            status: "completed".into(),
            started_at: None,
            completed_at: None,
            duration_ms: 3,
            output: Some(json!(null)),
            error: String::new(),
            error_code: String::new(),
            module_hash: String::new(),
            idempotency_key: String::new(),
            inbound_edges_fired: vec![],
        }],
        frontier: Frontier::default(),
        snapshotted_at: at,
    };
    let first = store.append_snapshot(snap(1, now)).await.unwrap();
    assert!(!first.is_empty());
    let second = store.append_snapshot(snap(2, now)).await.unwrap();
    assert_ne!(first, second);
    assert_eq!(store.load_snapshot(&second).await.unwrap().snapshot_seq, 2);
    assert_eq!(
        store.latest_snapshot("c2-run").await.unwrap().snapshot_seq,
        2
    );
    assert_eq!(store.list_snapshots("c2-run").await.unwrap().len(), 2);
    assert!(
        !store
            .append_snapshot_if_owned(snap(3, now), "other-pod")
            .await
            .unwrap()
            .is_some()
    );
    assert!(
        store
            .append_snapshot_if_owned(snap(3, now), "pod-a")
            .await
            .unwrap()
            .is_some()
    );
    // CAS cancel only from allowed statuses.
    assert!(
        store
            .cancel_run_if_status("c2-run", &["running"], "nope")
            .await
            .unwrap()
            .is_none()
    );
    // An active lease blocks direct cancellation; release it first.
    assert!(
        store
            .cancel_run_if_status("c2-run", &["paused"], "stop requested")
            .await
            .unwrap()
            .is_none()
    );
    store.release_run_lease("c2-run", "pod-a").await.unwrap();
    let cancelled = store
        .cancel_run_if_status("c2-run", &["paused"], "stop requested")
        .await
        .unwrap()
        .expect("cancel from paused");
    assert_eq!(cancelled.status, "cancelled");
    assert_eq!(cancelled.error, "stop requested");

    // GC drops superseded snapshots and old terminal runs only.
    let gc_now = now + chrono::Duration::days(60);
    let removed = store
        .gc(RetentionPolicy {
            intermediate_snapshot_ttl: chrono::Duration::days(7),
            run_ttl: chrono::Duration::days(30),
            now: gc_now,
        })
        .await
        .unwrap();
    assert!(removed >= 1, "gc removed {removed}");

    // Claimable runs + lease expiry reaping on a fresh pending run.
    let pending = run_record("c2-pending", "contract2-workflow", "pending", now);
    store.save_run(pending).await.unwrap();
    assert!(
        store
            .list_claimable_runs()
            .await
            .unwrap()
            .contains(&"c2-pending".to_string())
    );
    assert!(
        store
            .claim_pending_run("c2-pending", "pod-a", Duration::from_millis(1))
            .await
            .unwrap()
    );
    tokio::time::sleep(Duration::from_millis(20)).await;
    let reaped = store.reap_expired_runs().await.unwrap();
    assert!(reaped >= 1, "reaped {reaped}");
    store.release_all_run_leases("pod-a").await.unwrap();

    // --- Ingots: create-if-absent, versioned delete/restore ---
    let ingot = IngotRecord {
        name: "contract2-ingot".into(),
        version: 1,
        status: "active".into(),
        blob_hash: "blob-1".into(),
        body: json!({"lang": "rust"}),
        updated_at: now,
    };
    store.create_ingot_if_absent(ingot.clone()).await.unwrap();
    assert!(store.create_ingot_if_absent(ingot.clone()).await.is_err());
    assert_eq!(
        store.load_ingot("contract2-ingot").await.unwrap().version,
        1
    );
    assert_eq!(store.list_ingots().await.unwrap().len(), 1);
    let v2 = IngotRecord {
        version: 2,
        blob_hash: "blob-2".into(),
        ..ingot.clone()
    };
    store.save_ingot(v2.clone()).await.unwrap();
    assert!(
        !store
            .delete_ingot_if_version("contract2-ingot", 1)
            .await
            .unwrap()
    );
    // Restore-to-previous only applies while the ingot is still active.
    assert!(
        !store
            .restore_ingot_if_version(ingot.clone(), 99)
            .await
            .unwrap()
    );
    assert!(
        store
            .restore_ingot_if_version(ingot.clone(), 2)
            .await
            .unwrap()
    );
    assert_eq!(
        store.load_ingot("contract2-ingot").await.unwrap().version,
        1
    );
    assert!(
        store
            .delete_ingot_if_version("contract2-ingot", 1)
            .await
            .unwrap()
    );
    assert_eq!(
        store.load_ingot("contract2-ingot").await.unwrap().status,
        "deleted"
    );
    assert!(
        !store
            .restore_ingot_if_version(ingot.clone(), 1)
            .await
            .unwrap()
    );
    store.delete_ingot("contract2-ingot").await.unwrap();
    assert!(
        store
            .load_ingot("contract2-ingot")
            .await
            .unwrap()
            .status
            .contains("deleted")
    );

    // --- Grants, groups, effective roles ---
    store.create_ingot_if_absent(ingot.clone()).await.unwrap();
    let parent = store
        .create_grant(grant("", "alice", AclRole::Editor))
        .await
        .unwrap();
    assert!(!parent.id.is_empty());
    assert_eq!(
        store.get_grant(&parent.id).await.unwrap().grantee_id,
        "alice"
    );
    let view = store
        .create_grant(grant("", "alice", AclRole::Viewer))
        .await
        .unwrap();
    let (atomic_parent, derived) = store
        .create_grants_atomic(
            grant("", "carol", AclRole::Owner),
            vec![grant("", "dave", AclRole::Invoker)],
        )
        .await
        .unwrap();
    assert_eq!(derived.len(), 1);
    assert_eq!(derived[0].derived_from, atomic_parent.id);
    assert_eq!(
        store
            .list_derived_grants(&atomic_parent.id)
            .await
            .unwrap()
            .len(),
        1
    );
    let roles = store
        .effective_roles(
            "alice",
            &[],
            ResourceType::Ingot,
            Stage::Prod,
            "contract2-ingot",
        )
        .await
        .unwrap();
    assert_eq!(roles, vec![AclRole::Viewer, AclRole::Editor]);
    assert_eq!(
        store
            .list_grants_for_subject("alice", &[])
            .await
            .unwrap()
            .len(),
        2
    );
    assert_eq!(
        store
            .list_grants_for_resource(ResourceType::Ingot, Stage::Prod, "contract2-ingot")
            .await
            .unwrap()
            .len(),
        4
    );
    store
        .append_grant_audit(GrantAudit {
            id: "c2-audit".into(),
            action: "grant".into(),
            grant_id: parent.id.clone(),
            actor: "contract2".into(),
            occurred_at: now,
            detail_json: String::new(),
        })
        .await
        .unwrap();
    store.revoke_grant(&parent.id, "contract2").await.unwrap();
    assert!(store.get_grant(&parent.id).await.is_err());
    assert!(store.revoke_grant(&parent.id, "contract2").await.is_err());
    let _ = view;
    assert_eq!(
        store
            .delete_grants_for_resource(ResourceType::Ingot, Stage::Prod, "contract2-ingot")
            .await
            .unwrap(),
        3
    );

    let group = store
        .create_group(Group {
            id: "c2-group".into(),
            name: "devs".into(),
            description: String::new(),
            created_by: "contract2".into(),
            created_at: now,
        })
        .await
        .unwrap();
    assert_eq!(group.name, "devs");
    store
        .add_group_member(GroupMember {
            group_id: "c2-group".into(),
            subject: "erin".into(),
            added_by: "contract2".into(),
            added_at: now,
        })
        .await
        .unwrap();
    assert_eq!(
        store.list_groups_for_subject("erin").await.unwrap().len(),
        1
    );
    assert_eq!(
        store
            .list_group_members("c2-group")
            .await
            .unwrap()
            .first()
            .unwrap()
            .subject,
        "erin"
    );
    assert!(
        store
            .add_group_member(GroupMember {
                group_id: "c2-missing-group".into(),
                subject: "erin".into(),
                added_by: "contract2".into(),
                added_at: now,
            })
            .await
            .is_err()
    );
    store.remove_group_member("c2-group", "erin").await.unwrap();
    assert!(
        store
            .list_group_members("c2-group")
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(store.list_groups().await.unwrap().len(), 1);
    assert_eq!(store.get_group("c2-group").await.unwrap().name, "devs");
    store.delete_group("c2-group").await.unwrap();
    assert!(store.get_group("c2-group").await.is_err());
    assert!(store.delete_group("c2-group").await.is_err());

    // --- Workspaces, stage policies, workspace-scoped records ---
    let ws = StagingWorkspace {
        id: "c2-ws".into(),
        display: "Contract2".into(),
        owner: "owner".into(),
        created_at: now,
        policy: WorkspacePolicy {
            draft_allowed_hosts: vec!["example.test".into()],
            draft_kv_namespace: "draft".into(),
            sandbox_url: String::new(),
        },
        deleted_at: None,
    };
    store.save_workspace(ws.clone()).await.unwrap();
    assert_eq!(
        store.load_workspace("c2-ws").await.unwrap().display,
        "Contract2"
    );
    assert_eq!(store.list_workspaces().await.unwrap().len(), 1);
    store
        .save_stage_policy(StagePolicy {
            stage: "c2stage".into(),
            allowed_hosts: vec!["h.test".into()],
            kv_namespace: "kv".into(),
            secrets_provider: String::new(),
            enable_cron: false,
        })
        .await
        .unwrap();
    assert_eq!(
        store
            .load_stage_policy("c2stage")
            .await
            .unwrap()
            .kv_namespace,
        "kv"
    );
    assert!(store.load_stage_policy("c2-missing-stage").await.is_err());

    let ws_ingot = WorkspaceIngotRecord {
        workspace: "c2-ws".into(),
        name: "contract2-ingot".into(),
        version: 1,
        status: "active".into(),
        blob_hash: "blob-ws".into(),
        body: json!({}),
        updated_at: now,
    };
    store.save_workspace_ingot(ws_ingot.clone()).await.unwrap();
    assert_eq!(
        store
            .load_workspace_ingot("c2-ws", "contract2-ingot")
            .await
            .unwrap()
            .blob_hash,
        "blob-ws"
    );
    assert_eq!(store.list_workspace_ingots("c2-ws").await.unwrap().len(), 1);

    let ws_wf = WorkspaceWorkflowRecord {
        workspace: "c2-ws".into(),
        name: "contract2-workflow".into(),
        version: 1,
        hash: "wf-hash".into(),
        body: json!({"name": "contract2-workflow", "nodes": [{"name": "n1", "ingot": "contract2-ingot"}]}),
        created_at: now,
    };
    store.save_workspace_workflow(ws_wf.clone()).await.unwrap();
    assert_eq!(
        store
            .load_workspace_workflow("c2-ws", "contract2-workflow")
            .await
            .unwrap()
            .version,
        1
    );
    assert_eq!(
        store.list_workspace_workflows("c2-ws").await.unwrap().len(),
        1
    );

    let ws_sched = WorkspaceScheduleRecord {
        workspace: "c2-ws".into(),
        name: "c2-nightly".into(),
        version: 1,
        body: json!({"id": "c2-sched", "ingot": "contract2-ingot", "cron": "0 0 * * *"}),
        updated_at: now,
    };
    store
        .save_workspace_schedule(ws_sched.clone())
        .await
        .unwrap();
    assert_eq!(
        store
            .load_workspace_schedule("c2-ws", "c2-nightly")
            .await
            .unwrap()
            .version,
        1
    );
    assert_eq!(
        store.list_workspace_schedules("c2-ws").await.unwrap().len(),
        1
    );

    // --- Publish + rollback (atomic version guards) ---
    let manifest = PublishManifest {
        workspace: "c2-ws".into(),
        workflow_name: "contract2-workflow".into(),
        workflow_version: 1,
        workflow: ws_wf.clone(),
        ingots: vec![ws_ingot.clone()],
        schedules: vec![ws_sched.clone()],
        current_prod_version: 0,
        bundle_hash: "bundle-1".into(),
    };
    let bad_req = PublishRequest {
        workspace: "c2-ws".into(),
        workflow_name: "contract2-workflow".into(),
        actor: "contract2".into(),
        expect_target_version: 7,
        expected_ingot_existence: Default::default(),
        expected_schedule_existence: Default::default(),
        creator_grants: vec![],
    };
    assert!(
        store
            .publish_workflow(bad_req.clone(), manifest.clone())
            .await
            .is_err()
    );
    let req = PublishRequest {
        expect_target_version: 0,
        // Ingot exists in prod, so expecting absence must conflict atomically.
        expected_ingot_existence: [("contract2-ingot".into(), false)].into(),
        ..bad_req.clone()
    };
    assert!(
        store
            .publish_workflow(req.clone(), manifest.clone())
            .await
            .is_err()
    );
    let req = PublishRequest {
        expected_ingot_existence: Default::default(),
        ..req
    };
    let published = store.publish_workflow(req, manifest.clone()).await.unwrap();
    assert_eq!(published.target_version, 1);
    assert_eq!(published.kind, "publish");
    assert_eq!(
        store
            .load_def_by_name("contract2-workflow")
            .await
            .unwrap()
            .version,
        1
    );
    assert_eq!(
        store.load_schedule("c2-sched").await.unwrap().ingot,
        "contract2-ingot"
    );
    let rolled = store
        .rollback_workflow(RollbackRequest {
            workflow_name: "contract2-workflow".into(),
            to_version: 1,
            actor: "contract2".into(),
            expect_current_version: Some(1),
            expected_schedule_existence: Default::default(),
            creator_grants: vec![],
        })
        .await
        .unwrap();
    assert_eq!(rolled.kind, "rollback");
    assert!(
        store
            .rollback_workflow(RollbackRequest {
                workflow_name: "contract2-workflow".into(),
                to_version: 1,
                actor: "contract2".into(),
                expect_current_version: Some(99),
                expected_schedule_existence: Default::default(),
                creator_grants: vec![],
            })
            .await
            .is_err()
    );
    assert!(
        store
            .list_publishes("contract2-workflow")
            .await
            .unwrap()
            .len()
            >= 2
    );

    // --- Schedules: atomic create, patch, dispatch CAS, runs ---
    let sched = ScheduleRecord {
        id: "c2-sched-2".into(),
        name: "c2-sched-2".into(),
        ingot: "contract2-ingot".into(),
        cron: "*/5 * * * *".into(),
        input: json!({"x": 1}),
        owner: "contract2".into(),
        enabled: true,
        timezone: "UTC".into(),
        retry_policy: None,
        next_run_at: now,
        created_at: now,
        updated_at: now,
        workspace: String::new(),
    };
    store
        .create_schedule_atomic(sched.clone(), Some(grant("", "frank", AclRole::Owner)))
        .await
        .unwrap();
    assert!(
        store
            .create_schedule_atomic(sched.clone(), None)
            .await
            .is_err()
    );
    let patched = store
        .update_schedule_if_exists(
            "c2-sched-2",
            SchedulePatch {
                cron: None,
                input: None,
                enabled: Some(false),
                updated_at: now,
            },
        )
        .await
        .unwrap();
    assert!(!patched.enabled);
    assert_eq!(patched.cron, "*/5 * * * *", "input-only patch keeps cron");
    assert!(
        store
            .update_schedule_if_exists(
                "c2-missing",
                SchedulePatch {
                    cron: None,
                    input: None,
                    enabled: None,
                    updated_at: now,
                },
            )
            .await
            .is_err()
    );
    store
        .update_schedule_next_run("c2-sched-2", now)
        .await
        .unwrap();
    // Disabled schedule does not dispatch; re-enable then CAS succeeds once.
    assert!(
        !store
            .dispatch_schedule_occurrence(
                "c2-sched-2",
                now,
                now + chrono::Duration::minutes(5),
                None
            )
            .await
            .unwrap()
    );
    store
        .update_schedule_if_exists(
            "c2-sched-2",
            SchedulePatch {
                cron: None,
                input: Some(json!({"x": 2})),
                enabled: Some(true),
                updated_at: now,
            },
        )
        .await
        .unwrap();
    let next = now + chrono::Duration::minutes(5);
    assert!(
        store
            .dispatch_schedule_occurrence("c2-sched-2", now, next, None)
            .await
            .unwrap()
    );
    assert!(
        !store
            .dispatch_schedule_occurrence("c2-sched-2", now, next, None)
            .await
            .unwrap()
    );
    assert_eq!(store.list_schedules().await.unwrap().len(), 2);
    store
        .append_schedule_run(ScheduleRunRecord {
            id: "c2-srun".into(),
            schedule_id: "c2-sched-2".into(),
            status: "success".into(),
            started_at: now,
            duration_ms: 5,
            output: Some(json!(null)),
            error: String::new(),
        })
        .await
        .unwrap();
    assert_eq!(
        store
            .list_schedule_runs("c2-sched-2", 10)
            .await
            .unwrap()
            .len(),
        1
    );
    store.delete_schedule("c2-sched-2").await.unwrap();
    assert!(store.load_schedule("c2-sched-2").await.is_err());
    assert!(
        store
            .list_schedule_runs("c2-sched-2", 10)
            .await
            .unwrap()
            .is_empty()
    );

    // --- Invocation queue lifecycle ---
    let inv = InvocationRequest {
        id: "c2-inv".into(),
        ingot: "contract2-ingot".into(),
        input: b"payload".to_vec(),
        schedule_id: "c2-sched".into(),
        enqueued_at: now,
        not_before: now,
        attempts: 0,
        max_attempts: 3,
        backoff_ms: 10,
        owner_pod: String::new(),
        owner_lease_to: None,
        claim_token: String::new(),
    };
    store.enqueue_invocation(inv).await.unwrap();
    let claimed = store
        .claim_invocation("pod-a", Duration::from_secs(30))
        .await
        .unwrap()
        .expect("claim");
    assert_eq!(claimed.id, "c2-inv");
    assert_eq!(claimed.attempts, 1);
    assert!(!claimed.claim_token.is_empty());
    let schedules_before = store
        .list_schedule_runs("c2-sched", 10)
        .await
        .unwrap()
        .len();
    assert!(
        !store
            .renew_invocation("c2-inv", "pod-a", "wrong-token", Duration::from_secs(30))
            .await
            .unwrap()
    );
    assert!(
        store
            .renew_invocation(
                "c2-inv",
                "pod-a",
                &claimed.claim_token,
                Duration::from_secs(30)
            )
            .await
            .unwrap()
    );
    assert!(
        !store
            .fail_invocation("c2-inv", "wrong-token", "boom", Duration::from_millis(1))
            .await
            .unwrap()
    );
    assert!(
        store
            .fail_invocation(
                "c2-inv",
                &claimed.claim_token,
                "boom",
                Duration::from_millis(1)
            )
            .await
            .unwrap()
    );
    // After backoff the invocation is claimable again; then complete it.
    tokio::time::sleep(Duration::from_millis(20)).await;
    let reclaimed = store
        .claim_invocation("pod-b", Duration::from_secs(30))
        .await
        .unwrap()
        .expect("reclaim after fail");
    assert_eq!(reclaimed.id, "c2-inv");
    assert!(
        store
            .complete_invocation(
                InvocationResult {
                    request_id: "c2-inv".into(),
                    schedule_id: "c2-sched".into(),
                    status: "success".into(),
                    started_at: now,
                    duration_ms: 4,
                    output: Some(json!({"ok": true})),
                    error: String::new(),
                },
                &reclaimed.claim_token,
            )
            .await
            .unwrap()
    );
    assert_eq!(
        store
            .list_schedule_runs("c2-sched", 10)
            .await
            .unwrap()
            .len(),
        schedules_before + 1
    );
    assert!(
        store
            .claim_invocation("pod-a", Duration::from_secs(30))
            .await
            .unwrap()
            .is_none()
    );

    // --- Catalog + change feed + steering defaults ---
    store
        .put_catalog_item("c2", "item-1", json!({"owner": "grace", "v": 1}))
        .await
        .unwrap();
    assert_eq!(
        store.get_catalog_item("c2", "item-1").await.unwrap()["owner"],
        "grace"
    );
    assert_eq!(store.list_catalog_items("c2").await.unwrap().len(), 1);
    assert!(store.get_catalog_item("c2", "missing").await.is_err());
    assert!(
        store
            .list_catalog_items_by_field("c2", "bad-field!", "grace")
            .await
            .is_err()
    );
    let mut rx = store.subscribe_ingot_changes();
    store
        .publish_ingot_change(foundry_snapshot::IngotChange {
            name: "contract2-ingot".into(),
            op: "update".into(),
            at: now,
        })
        .await
        .unwrap();
    let change = rx.try_recv().expect("change broadcast");
    assert_eq!(change.op, "update");
    let steering: SteeringFlags = store.get_steering("c2-run").await.unwrap();
    assert!(!steering.pause_requested);
    assert!(!steering.cancel_requested);

    // --- Def deletion paths ---
    assert!(
        !store
            .delete_def_if_version("contract-workflow", 99)
            .await
            .unwrap()
    );
    store.delete_def("contract2-workflow").await.unwrap();
    assert!(store.load_def_by_name("contract2-workflow").await.is_err());

    // --- Workspace record deletes ---
    store
        .delete_workspace_ingot("c2-ws", "contract2-ingot")
        .await
        .unwrap();
    assert!(
        store
            .load_workspace_ingot("c2-ws", "contract2-ingot")
            .await
            .is_err()
    );
    store
        .delete_workspace_workflow("c2-ws", "contract2-workflow")
        .await
        .unwrap();
    store
        .delete_workspace_schedule("c2-ws", "c2-nightly")
        .await
        .unwrap();
    store.delete_workspace("c2-ws").await.unwrap();
    assert!(store.load_workspace("c2-ws").await.is_err());
}

/// Error/edge paths that must hold identically on every backend.
/// Assumes a FRESH, EMPTY store (some backends diverge on missing-record
/// deletes/leases/steering; those are covered in backend-specific unit
/// tests in memory.rs/sqlite.rs, not here).
async fn contract_edges(store: &dyn FullStore) {
    let now = Utc::now();
    let base = chrono::DateTime::parse_from_rfc3339("2026-01-01T00:00:00Z")
        .unwrap()
        .with_timezone(&Utc);
    let day = chrono::Duration::days(1);
    let sec = chrono::Duration::seconds(1);

    // --- Empty store: lists are empty, loads fail, nothing to collect ---
    assert!(store.load_all_defs().await.unwrap().is_empty());
    assert!(store.list_ingots().await.unwrap().is_empty());
    assert!(store.list_schedules().await.unwrap().is_empty());
    assert!(store.list_groups().await.unwrap().is_empty());
    assert!(store.list_workspaces().await.unwrap().is_empty());
    assert!(store.list_claimable_runs().await.unwrap().is_empty());
    assert!(
        store
            .list_runs_by_status("running")
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        store
            .list_runs_by_workflow("edge-wf")
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        store
            .list_snapshots("edge-missing")
            .await
            .unwrap()
            .is_empty()
    );
    assert!(store.latest_snapshot("edge-missing").await.is_err());
    assert!(store.load_snapshot("edge-missing").await.is_err());
    assert!(store.load_def("edge-missing").await.is_err());
    assert!(store.load_def_by_name("edge-missing").await.is_err());
    assert!(store.load_blob("edge-missing").await.is_err());
    assert!(store.load_run("edge-missing").await.is_err());
    assert!(
        store
            .get_run_with_latest_snapshot("edge-missing")
            .await
            .is_err()
    );
    assert!(store.load_ingot("edge-missing").await.is_err());
    assert!(store.load_schedule("edge-missing").await.is_err());
    assert!(store.load_workspace("edge-missing").await.is_err());
    assert!(store.load_stage_policy("edge-missing").await.is_err());
    assert!(
        store
            .load_workspace_ingot("edge-missing", "x")
            .await
            .is_err()
    );
    assert!(
        store
            .load_workspace_workflow("edge-missing", "x")
            .await
            .is_err()
    );
    assert!(
        store
            .load_workspace_schedule("edge-missing", "x")
            .await
            .is_err()
    );
    assert!(
        store
            .list_workspace_ingots("edge-missing")
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        store
            .list_workspace_workflows("edge-missing")
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        store
            .list_workspace_schedules("edge-missing")
            .await
            .unwrap()
            .is_empty()
    );
    assert!(store.get_grant("edge-missing").await.is_err());
    assert!(store.get_group("edge-missing").await.is_err());
    assert!(store.get_catalog_item("edge", "missing").await.is_err());
    assert!(store.list_catalog_items("edge").await.unwrap().is_empty());
    assert!(
        store
            .list_schedule_runs("edge-missing", 10)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        store
            .list_publishes("edge-missing")
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        store
            .list_grants_for_resource(ResourceType::Ingot, Stage::Prod, "edge-missing")
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        store
            .list_grants_for_subject("edge-missing", &[])
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        store
            .effective_roles(
                "edge-missing",
                &[],
                ResourceType::Ingot,
                Stage::Prod,
                "edge-missing"
            )
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        store
            .list_derived_grants("edge-missing")
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        store
            .list_groups_for_subject("edge-missing")
            .await
            .unwrap()
            .is_empty()
    );
    let st = store.get_steering("edge-missing").await.unwrap();
    assert!(!st.pause_requested && !st.cancel_requested);
    assert_eq!(
        store
            .gc(RetentionPolicy {
                intermediate_snapshot_ttl: day * 7,
                run_ttl: day * 30,
                now: base,
            })
            .await
            .unwrap(),
        0
    );
    assert_eq!(store.reap_expired_runs().await.unwrap(), 0);
    assert_eq!(
        store
            .delete_grants_for_resource(ResourceType::Ingot, Stage::Prod, "edge-missing")
            .await
            .unwrap(),
        0
    );
    // Missing-record no-ops / false results shared by all backends.
    assert!(
        !store
            .claim_pending_run("edge-missing", "pod-a", Duration::from_secs(30))
            .await
            .unwrap()
    );
    assert!(
        !store
            .renew_run_lease("edge-missing", "pod-a", Duration::from_secs(30))
            .await
            .unwrap()
    );
    store
        .release_run_lease("edge-missing", "pod-a")
        .await
        .unwrap();
    store.release_all_run_leases("pod-a").await.unwrap();
    assert!(
        !matches!(
            store
                .cancel_run_if_status("edge-missing", &["running"], "x")
                .await,
            Ok(Some(_))
        ),
        "cancel of missing run must not succeed"
    );
    store.delete_def("edge-missing").await.unwrap();
    assert!(
        !store
            .delete_def_if_version("edge-missing", 1)
            .await
            .unwrap()
    );
    store.delete_ingot("edge-missing").await.unwrap();
    assert!(
        !store
            .delete_ingot_if_version("edge-missing", 1)
            .await
            .unwrap()
    );
    assert!(
        !store
            .restore_ingot_if_version(
                IngotRecord {
                    name: "edge-missing".into(),
                    version: 1,
                    status: "active".into(),
                    blob_hash: "b".into(),
                    body: json!({}),
                    updated_at: base,
                },
                1,
            )
            .await
            .unwrap()
    );
    store.delete_schedule("edge-missing").await.unwrap();
    store
        .update_schedule_next_run("edge-missing-sched", base)
        .await
        .unwrap();
    assert!(
        !store
            .dispatch_schedule_occurrence("edge-missing", base, base + day, None)
            .await
            .unwrap()
    );
    assert!(store.revoke_grant("edge-missing", "edge").await.is_err());
    assert!(store.delete_group("edge-missing").await.is_err());
    assert!(store.delete_workspace("edge-missing-ws").await.is_err());
    store
        .remove_group_member("edge-missing", "edge-x")
        .await
        .unwrap();
    assert!(store.list_group_members("edge-missing").await.is_err());
    assert!(
        !store
            .renew_invocation("edge-missing", "pod-a", "tok", Duration::from_secs(30))
            .await
            .unwrap()
    );
    assert!(
        !store
            .fail_invocation("edge-missing", "tok", "boom", Duration::ZERO)
            .await
            .unwrap()
    );
    assert!(
        !store
            .complete_invocation(
                InvocationResult {
                    request_id: "edge-missing".into(),
                    schedule_id: String::new(),
                    status: "success".into(),
                    started_at: base,
                    duration_ms: 1,
                    output: None,
                    error: String::new(),
                },
                "tok",
            )
            .await
            .unwrap()
    );
    assert!(
        store
            .claim_invocation("pod-a", Duration::from_secs(30))
            .await
            .unwrap()
            .is_none()
    );

    // --- GC boundaries: exactly-at-cutoff is retained (strict <) ---
    let mk_run = |id: &str, status: &str, completed: Option<chrono::DateTime<Utc>>| RunRecord {
        id: id.into(),
        workflow_name: "edge-wf".into(),
        workflow_version: 1,
        status: status.into(),
        started_at: base,
        completed_at: completed,
        input: json!({}),
        forked_from: String::new(),
        started_by: "edge".into(),
        error: String::new(),
    };
    let mk_snap = |run: &RunRecord, seq: i64, at: chrono::DateTime<Utc>| Snapshot {
        schema_version: SCHEMA_VERSION,
        snapshot_id: String::new(),
        snapshot_seq: seq,
        run: run.clone(),
        workflow_def_hash: "h".into(),
        context: json!({"seq": seq}),
        node_results: vec![],
        frontier: Frontier::default(),
        snapshotted_at: at,
    };
    let gc_a = mk_run("edge-gc-a", "running", None);
    store.save_run(gc_a.clone()).await.unwrap();
    store
        .append_snapshot(mk_snap(&gc_a, 1, base))
        .await
        .unwrap();
    store
        .append_snapshot(mk_snap(&gc_a, 2, base))
        .await
        .unwrap();
    let gc_b = mk_run("edge-gc-b", "failed", Some(base));
    store.save_run(gc_b.clone()).await.unwrap();
    store
        .append_snapshot(mk_snap(&gc_b, 1, base))
        .await
        .unwrap();
    let gc_c = mk_run("edge-gc-c", "failed", None);
    store.save_run(gc_c).await.unwrap();
    let gc_at = |now, snap_days, run_days| RetentionPolicy {
        intermediate_snapshot_ttl: chrono::Duration::days(snap_days),
        run_ttl: chrono::Duration::days(run_days),
        now,
    };
    // Snapshot cutoff == base exactly: nothing collected.
    assert_eq!(store.gc(gc_at(base + day * 7, 7, 365)).await.unwrap(), 0);
    assert_eq!(store.list_snapshots("edge-gc-a").await.unwrap().len(), 2);
    // One second past: superseded snapshot drops, latest is retained.
    assert!(store.gc(gc_at(base + day * 7 + sec, 7, 365)).await.unwrap() >= 1);
    let left = store.list_snapshots("edge-gc-a").await.unwrap();
    assert_eq!(left.len(), 1);
    assert_eq!(left[0].snapshot_seq, 2);
    // Terminal-run cutoff == completed_at exactly: run retained.
    assert_eq!(store.gc(gc_at(base + day * 30, 7, 30)).await.unwrap(), 0);
    store.load_run("edge-gc-b").await.unwrap();
    // One second past: terminal run (and its snapshots) collected; the
    // non-terminal run and the completed_at=None run survive. (Exact count
    // diverges by backend, so only >= 1 is asserted here.)
    assert!(store.gc(gc_at(base + day * 30 + sec, 7, 30)).await.unwrap() >= 1);
    assert!(store.load_run("edge-gc-b").await.is_err());
    assert!(store.list_snapshots("edge-gc-b").await.unwrap().is_empty());
    store.load_run("edge-gc-a").await.unwrap();
    store.load_run("edge-gc-c").await.unwrap();
    assert_eq!(
        store
            .latest_snapshot("edge-gc-a")
            .await
            .unwrap()
            .snapshot_seq,
        2
    );

    // --- Defs: CAS via save_def_if_version / delete_def_if_version, blobs ---
    let def = |version: i32| WorkflowDefRecord {
        hash: String::new(),
        name: "edge-def".into(),
        version,
        body: json!({"v": version}),
        created_at: base,
    };
    store.save_def_if_version(def(1), None).await.unwrap();
    assert!(store.save_def_if_version(def(2), None).await.is_err());
    assert!(store.save_def_if_version(def(2), Some(99)).await.is_err());
    assert_eq!(store.load_def_by_name("edge-def").await.unwrap().version, 1);
    store.save_def_if_version(def(2), Some(1)).await.unwrap();
    assert_eq!(store.load_def_by_name("edge-def").await.unwrap().version, 2);
    assert!(!store.delete_def_if_version("edge-def", 1).await.unwrap());
    assert!(store.delete_def_if_version("edge-def", 2).await.unwrap());
    assert!(store.load_def_by_name("edge-def").await.is_err());
    // After deletion the workflow no longer exists, so None again succeeds.
    store.save_def_if_version(def(3), None).await.unwrap();
    let empty_hash = store.save_blob(b"").await.unwrap();
    assert!(store.load_blob(&empty_hash).await.unwrap().is_empty());
    let blob_hash = store.save_blob(b"edge-blob").await.unwrap();
    assert_eq!(store.save_blob(b"edge-blob").await.unwrap(), blob_hash);

    // --- Runs/snapshots: duplicate conflicts, owned-append CAS ---
    let run = mk_run("edge-run", "running", None);
    store.save_run(run.clone()).await.unwrap();
    let (r, s) = store
        .get_run_with_latest_snapshot("edge-run")
        .await
        .unwrap();
    assert_eq!(r.id, "edge-run");
    assert!(s.is_none());
    store
        .enqueue_run_with_snapshot(
            mk_run("edge-run2", "pending", None),
            mk_snap(&mk_run("edge-run2", "pending", None), 1, base),
        )
        .await
        .unwrap();
    assert!(
        store
            .enqueue_run_with_snapshot(
                mk_run("edge-run2", "pending", None),
                mk_snap(&mk_run("edge-run2", "pending", None), 9, base),
            )
            .await
            .is_err()
    );
    let first_id = store.append_snapshot(mk_snap(&run, 1, base)).await.unwrap();
    assert!(store.append_snapshot(mk_snap(&run, 1, base)).await.is_err());
    let mut dup_id_snap = mk_snap(&run, 5, base);
    dup_id_snap.snapshot_id = first_id.clone();
    assert!(store.append_snapshot(dup_id_snap).await.is_err());
    assert!(matches!(
        store.cancel_run_if_status("edge-run", &[], "x").await,
        Ok(None)
    ));
    assert!(
        !store
            .save_run_if_owned(mk_run("edge-missing-run", "running", None), "pod-a")
            .await
            .unwrap()
    );

    // --- Run leases: contention, same-pod re-claim, wrong-pod release/renew,
    //     zero-TTL expiry, release-all, claim-pending round trip ---
    assert!(
        store
            .claim_run_lease("edge-run", "pod-a", Duration::from_secs(30))
            .await
            .unwrap()
    );
    assert!(
        !store
            .claim_run_lease("edge-run", "pod-a", Duration::from_secs(30))
            .await
            .unwrap()
    );
    assert!(
        !store
            .claim_run_lease("edge-run", "pod-b", Duration::from_secs(30))
            .await
            .unwrap()
    );
    assert!(
        !store
            .renew_run_lease("edge-run", "pod-b", Duration::from_secs(30))
            .await
            .unwrap()
    );
    assert!(
        store
            .renew_run_lease("edge-run", "pod-a", Duration::from_secs(30))
            .await
            .unwrap()
    );
    store
        .append_snapshot_if_owned(mk_snap(&run, 2, base), "pod-a")
        .await
        .unwrap()
        .unwrap();
    assert!(
        store
            .append_snapshot_if_owned(mk_snap(&run, 2, base), "pod-a")
            .await
            .is_err()
    );
    // Wrong-pod release is a no-op: lease remains held by pod-a.
    store.release_run_lease("edge-run", "pod-b").await.unwrap();
    assert!(
        !store
            .claim_run_lease("edge-run", "pod-b", Duration::from_secs(30))
            .await
            .unwrap()
    );
    store.release_run_lease("edge-run", "pod-a").await.unwrap();
    assert!(
        store
            .claim_run_lease("edge-run", "pod-b", Duration::from_secs(30))
            .await
            .unwrap()
    );
    store.release_all_run_leases("pod-b").await.unwrap();
    // Zero TTL: already expired, so renew fails and another pod can claim.
    assert!(
        store
            .claim_run_lease("edge-run", "pod-x", Duration::ZERO)
            .await
            .unwrap()
    );
    assert!(
        !store
            .renew_run_lease("edge-run", "pod-x", Duration::from_secs(30))
            .await
            .unwrap()
    );
    assert!(
        store
            .claim_run_lease("edge-run", "pod-y", Duration::from_secs(30))
            .await
            .unwrap()
    );
    store.release_run_lease("edge-run", "pod-y").await.unwrap();
    // claim_pending -> running; release returns it to pending.
    store
        .save_run(mk_run("edge-pending", "pending", None))
        .await
        .unwrap();
    assert!(
        store
            .claim_pending_run("edge-pending", "pod-a", Duration::from_secs(30))
            .await
            .unwrap()
    );
    assert_eq!(
        store.load_run("edge-pending").await.unwrap().status,
        "running"
    );
    assert!(
        !store
            .list_claimable_runs()
            .await
            .unwrap()
            .contains(&"edge-pending".to_string()),
        "running run with an active lease is not claimable"
    );
    store
        .release_run_lease("edge-pending", "pod-a")
        .await
        .unwrap();
    assert_eq!(
        store.load_run("edge-pending").await.unwrap().status,
        "pending"
    );
    // Zero-TTL pending claim is immediately reapable back to pending.
    assert!(
        store
            .claim_pending_run("edge-pending", "pod-c", Duration::ZERO)
            .await
            .unwrap()
    );
    assert!(
        !store
            .renew_run_lease("edge-pending", "pod-c", Duration::from_secs(30))
            .await
            .unwrap()
    );
    assert!(store.reap_expired_runs().await.unwrap() >= 1);
    assert_eq!(
        store.load_run("edge-pending").await.unwrap().status,
        "pending"
    );

    // --- Steering on an existing run ---
    store.request_pause("edge-run").await.unwrap();
    let st = store.get_steering("edge-run").await.unwrap();
    assert!(st.pause_requested && !st.cancel_requested);
    store.clear_steering("edge-run").await.unwrap();
    let st = store.get_steering("edge-run").await.unwrap();
    assert!(!st.pause_requested && !st.cancel_requested);
    store.request_cancel("edge-run").await.unwrap();
    store.clear_steering("edge-run").await.unwrap();
    let st = store.get_steering("edge-run").await.unwrap();
    assert!(!st.pause_requested && st.cancel_requested);
    store.request_pause("edge-run").await.unwrap();
    store.clear_steering("edge-run").await.unwrap();
    let st = store.get_steering("edge-run").await.unwrap();
    assert!(!st.pause_requested && st.cancel_requested);

    // --- Ingots: version guards + recreate after delete ---
    let ingot = |version: i32, blob: &str| IngotRecord {
        name: "edge-ingot".into(),
        version,
        status: "active".into(),
        blob_hash: blob.into(),
        body: json!({"v": version}),
        updated_at: base,
    };
    store.create_ingot_if_absent(ingot(1, "b1")).await.unwrap();
    assert!(store.create_ingot_if_absent(ingot(1, "b1")).await.is_err());
    store.save_ingot(ingot(2, "b2")).await.unwrap();
    assert!(
        !store
            .delete_ingot_if_version("edge-ingot", 1)
            .await
            .unwrap()
    );
    assert!(
        !store
            .restore_ingot_if_version(ingot(1, "b1"), 99)
            .await
            .unwrap()
    );
    assert!(
        store
            .restore_ingot_if_version(ingot(1, "b1"), 2)
            .await
            .unwrap()
    );
    assert!(
        store
            .delete_ingot_if_version("edge-ingot", 1)
            .await
            .unwrap()
    );
    assert!(
        !store
            .delete_ingot_if_version("edge-ingot", 1)
            .await
            .unwrap()
    );
    assert!(
        !store
            .restore_ingot_if_version(ingot(1, "b1"), 1)
            .await
            .unwrap()
    );
    store.create_ingot_if_absent(ingot(1, "b1")).await.unwrap();

    // --- Grants: tuple dedup, explicit-id collision, atomic abort ---
    let g1 = store
        .create_grant(grant("", "edge-alice", AclRole::Viewer))
        .await
        .unwrap();
    let g1_again = store
        .create_grant(grant("", "edge-alice", AclRole::Viewer))
        .await
        .unwrap();
    assert_eq!(g1_again.id, g1.id);
    store
        .create_grant(grant("edge-grant-fixed", "edge-bob", AclRole::Editor))
        .await
        .unwrap();
    assert!(
        store
            .create_grant(grant("edge-grant-fixed", "edge-carol", AclRole::Owner))
            .await
            .is_err()
    );
    assert!(
        store
            .create_grants_atomic(
                grant("edge-grant-fixed", "edge-dave", AclRole::Viewer),
                vec![grant("", "edge-erin", AclRole::Invoker)],
            )
            .await
            .is_err()
    );
    assert!(
        store
            .list_grants_for_subject("edge-erin", &[])
            .await
            .unwrap()
            .is_empty(),
        "atomic grant failure must not partially commit derived grants"
    );
    store
        .append_grant_audit(GrantAudit {
            id: "edge-audit-1".into(),
            action: "grant".into(),
            grant_id: g1.id.clone(),
            actor: "edge".into(),
            occurred_at: base,
            detail_json: String::new(),
        })
        .await
        .unwrap();

    // --- Groups: reserved id, duplicate id, duplicate member ---
    let group = |id: &str| Group {
        id: id.into(),
        name: "edge-devs".into(),
        description: String::new(),
        created_by: "edge".into(),
        created_at: base,
    };
    assert!(store.create_group(group("@sessions")).await.is_err());
    store.create_group(group("edge-group")).await.unwrap();
    assert!(store.create_group(group("edge-group")).await.is_err());
    let member = |subject: &str| GroupMember {
        group_id: "edge-group".into(),
        subject: subject.into(),
        added_by: "edge".into(),
        added_at: base,
    };
    store.add_group_member(member("edge-frank")).await.unwrap();
    store.add_group_member(member("edge-frank")).await.unwrap();
    assert_eq!(
        store.list_group_members("edge-group").await.unwrap().len(),
        1
    );
    store
        .remove_group_member("edge-group", "edge-nobody")
        .await
        .unwrap();
    assert_eq!(
        store.list_group_members("edge-group").await.unwrap().len(),
        1
    );

    // --- Workspaces / stage policies / workspace-scoped records ---
    let ws = |display: &str| StagingWorkspace {
        id: "edge-ws".into(),
        display: display.into(),
        owner: "edge".into(),
        created_at: base,
        policy: WorkspacePolicy::default(),
        deleted_at: None,
    };
    store.save_workspace(ws("A")).await.unwrap();
    store.save_workspace(ws("B")).await.unwrap();
    assert_eq!(store.load_workspace("edge-ws").await.unwrap().display, "B");
    store
        .save_stage_policy(StagePolicy {
            stage: "edge-stage".into(),
            allowed_hosts: vec![],
            kv_namespace: "kv1".into(),
            secrets_provider: String::new(),
            enable_cron: true,
        })
        .await
        .unwrap();
    store
        .save_stage_policy(StagePolicy {
            stage: "edge-stage".into(),
            allowed_hosts: vec![],
            kv_namespace: "kv2".into(),
            secrets_provider: String::new(),
            enable_cron: false,
        })
        .await
        .unwrap();
    assert_eq!(
        store
            .load_stage_policy("edge-stage")
            .await
            .unwrap()
            .kv_namespace,
        "kv2"
    );
    let ws_ingot = |version: i32, blob: &str| WorkspaceIngotRecord {
        workspace: "edge-ws".into(),
        name: "edge-ingot".into(),
        version,
        status: "active".into(),
        blob_hash: blob.into(),
        body: json!({}),
        updated_at: base,
    };
    store.save_workspace_ingot(ws_ingot(1, "w1")).await.unwrap();
    store.save_workspace_ingot(ws_ingot(2, "w2")).await.unwrap();
    let loaded = store
        .load_workspace_ingot("edge-ws", "edge-ingot")
        .await
        .unwrap();
    assert_eq!(loaded.version, 2);
    assert_eq!(loaded.blob_hash, "w2");

    // --- Publish/rollback guards ---
    let ws_wf = WorkspaceWorkflowRecord {
        workspace: "edge-ws".into(),
        name: "edge-wf".into(),
        version: 1,
        hash: "wf-hash".into(),
        body: json!({"name": "edge-wf"}),
        created_at: base,
    };
    let ws_sched = WorkspaceScheduleRecord {
        workspace: "edge-ws".into(),
        name: "edge-nightly".into(),
        version: 1,
        body: json!({"id": "edge-pub-sched", "ingot": "edge-pub-ingot", "cron": "0 0 * * *"}),
        updated_at: base,
    };
    let manifest = PublishManifest {
        workspace: "edge-ws".into(),
        workflow_name: "edge-wf".into(),
        workflow_version: 1,
        workflow: ws_wf.clone(),
        ingots: vec![WorkspaceIngotRecord {
            workspace: "edge-ws".into(),
            name: "edge-pub-ingot".into(),
            version: 1,
            status: "active".into(),
            blob_hash: "pb".into(),
            body: json!({}),
            updated_at: base,
        }],
        schedules: vec![ws_sched.clone()],
        current_prod_version: 0,
        bundle_hash: "bundle-edge".into(),
    };
    let pub_req = |expect: i32| PublishRequest {
        workspace: "edge-ws".into(),
        workflow_name: "edge-wf".into(),
        actor: "edge".into(),
        expect_target_version: expect,
        expected_ingot_existence: Default::default(),
        expected_schedule_existence: Default::default(),
        creator_grants: vec![],
    };
    assert!(
        store
            .publish_workflow(pub_req(7), manifest.clone())
            .await
            .is_err()
    );
    let mut r = pub_req(0);
    r.expected_schedule_existence = [("edge-pub-sched".into(), true)].into();
    assert!(store.publish_workflow(r, manifest.clone()).await.is_err());
    let mut r = pub_req(0);
    r.expected_ingot_existence = [("edge-pub-ingot".into(), true)].into();
    assert!(store.publish_workflow(r, manifest.clone()).await.is_err());
    let mut dup_manifest = manifest.clone();
    dup_manifest.schedules = vec![ws_sched.clone(), ws_sched.clone()];
    assert!(
        store
            .publish_workflow(pub_req(0), dup_manifest)
            .await
            .is_err()
    );
    let mut r = pub_req(0);
    r.creator_grants = vec![Grant {
        id: String::new(),
        resource_type: ResourceType::Schedule,
        stage: Stage::Prod,
        resource_name: "edge-pub-sched".into(),
        grantee_type: GranteeType::User,
        grantee_id: "edge-creator".into(),
        role: AclRole::Owner,
        granted_by: "edge".into(),
        granted_at: base,
        derived_from: String::new(),
    }];
    let published = store.publish_workflow(r, manifest.clone()).await.unwrap();
    assert_eq!(published.target_version, 1);
    assert_eq!(
        store
            .list_grants_for_subject("edge-creator", &[])
            .await
            .unwrap()
            .len(),
        1
    );
    assert!(
        store
            .publish_workflow(pub_req(0), manifest.clone())
            .await
            .is_err()
    );
    let rb = |to: i32, expect: Option<i32>| RollbackRequest {
        workflow_name: "edge-wf".into(),
        to_version: to,
        actor: "edge".into(),
        expect_current_version: expect,
        expected_schedule_existence: Default::default(),
        creator_grants: vec![],
    };
    assert!(store.rollback_workflow(rb(99, None)).await.is_err());
    let mut r = rb(1, None);
    r.expected_schedule_existence = [("edge-pub-sched".into(), false)].into();
    assert!(store.rollback_workflow(r).await.is_err());
    let rolled = store.rollback_workflow(rb(1, None)).await.unwrap();
    assert_eq!(rolled.kind, "rollback");
    assert_eq!(rolled.target_version, 2);

    // --- Schedules: atomic name/id uniqueness, cron patch, dispatch+queue ---
    let sched = ScheduleRecord {
        id: "edge-sched".into(),
        name: "edge-sched".into(),
        ingot: "edge-ingot".into(),
        cron: "*/5 * * * *".into(),
        input: json!({"x": 1}),
        owner: "edge".into(),
        enabled: true,
        timezone: "UTC".into(),
        retry_policy: None,
        next_run_at: base,
        created_at: base,
        updated_at: base,
        workspace: String::new(),
    };
    store
        .create_schedule_atomic(sched.clone(), None)
        .await
        .unwrap();
    let mut same_name = sched.clone();
    same_name.id = "edge-sched-other".into();
    assert!(store.create_schedule_atomic(same_name, None).await.is_err());
    let mut same_id = sched.clone();
    same_id.name = "edge-sched-renamed".into();
    assert!(store.create_schedule_atomic(same_id, None).await.is_err());
    let patched = store
        .update_schedule_if_exists(
            "edge-sched",
            SchedulePatch {
                cron: Some(("0 1 * * *".into(), base + day)),
                input: None,
                enabled: None,
                updated_at: base + sec,
            },
        )
        .await
        .unwrap();
    assert_eq!(patched.cron, "0 1 * * *");
    assert_eq!(patched.next_run_at, base + day);
    assert_eq!(patched.input, json!({"x": 1}));
    assert!(patched.enabled);
    // Restore due time, then dispatch wrong-expected (false) and right (true,
    // enqueueing the attached invocation).
    store
        .update_schedule_next_run("edge-sched", base)
        .await
        .unwrap();
    let dispatch_req = InvocationRequest {
        id: "edge-inv-dispatch".into(),
        ingot: "edge-ingot".into(),
        input: b"payload".to_vec(),
        schedule_id: "edge-sched".into(),
        enqueued_at: now,
        not_before: now,
        attempts: 0,
        max_attempts: 3,
        backoff_ms: 10,
        owner_pod: String::new(),
        owner_lease_to: None,
        claim_token: String::new(),
    };
    assert!(
        !store
            .dispatch_schedule_occurrence(
                "edge-sched",
                base + day,
                base + day * 2,
                Some(dispatch_req.clone()),
            )
            .await
            .unwrap()
    );
    assert!(
        store
            .dispatch_schedule_occurrence("edge-sched", base, base + day, Some(dispatch_req),)
            .await
            .unwrap()
    );
    let claimed = store
        .claim_invocation("pod-a", Duration::from_secs(30))
        .await
        .unwrap()
        .expect("dispatch-enqueued invocation is claimable");
    assert_eq!(claimed.id, "edge-inv-dispatch");
    assert!(
        !store
            .renew_invocation(
                "edge-inv-dispatch",
                "pod-b",
                &claimed.claim_token,
                Duration::from_secs(30),
            )
            .await
            .unwrap()
    );
    assert!(
        !store
            .fail_invocation("edge-inv-dispatch", "wrong", "boom", Duration::ZERO)
            .await
            .unwrap()
    );
    // Zero-backoff failure is immediately reclaimable.
    assert!(
        store
            .fail_invocation(
                "edge-inv-dispatch",
                &claimed.claim_token,
                "boom",
                Duration::ZERO,
            )
            .await
            .unwrap()
    );
    let reclaimed = store
        .claim_invocation("pod-b", Duration::from_secs(30))
        .await
        .unwrap()
        .expect("zero-backoff retry is claimable");
    assert_eq!(reclaimed.attempts, 2);
    assert!(
        store
            .complete_invocation(
                InvocationResult {
                    request_id: "edge-inv-dispatch".into(),
                    schedule_id: "edge-sched".into(),
                    status: "success".into(),
                    started_at: now,
                    duration_ms: 1,
                    output: None,
                    error: String::new(),
                },
                &reclaimed.claim_token,
            )
            .await
            .unwrap()
    );
    // Exhausted invocation (attempts >= max, due) lands in failed history.
    store
        .enqueue_invocation(InvocationRequest {
            id: "edge-inv-exhausted".into(),
            ingot: "edge-ingot".into(),
            input: vec![],
            schedule_id: "edge-sched-x".into(),
            enqueued_at: base,
            not_before: base,
            attempts: 1,
            max_attempts: 1,
            backoff_ms: 0,
            owner_pod: String::new(),
            owner_lease_to: None,
            claim_token: String::new(),
        })
        .await
        .unwrap();
    assert!(
        store
            .claim_invocation("pod-a", Duration::from_secs(30))
            .await
            .unwrap()
            .is_none()
    );
    let hist = store.list_schedule_runs("edge-sched-x", 10).await.unwrap();
    assert_eq!(hist.len(), 1);
    assert_eq!(hist[0].status, "failed");
    assert!(hist[0].error.contains("max_attempts"));
    // Future-not_before invocation is not claimable.
    store
        .enqueue_invocation(InvocationRequest {
            id: "edge-inv-future".into(),
            ingot: "edge-ingot".into(),
            input: vec![],
            schedule_id: "edge-sched".into(),
            enqueued_at: now,
            not_before: now + day,
            attempts: 0,
            max_attempts: 3,
            backoff_ms: 0,
            owner_pod: String::new(),
            owner_lease_to: None,
            claim_token: String::new(),
        })
        .await
        .unwrap();
    assert!(
        store
            .claim_invocation("pod-a", Duration::from_secs(30))
            .await
            .unwrap()
            .is_none()
    );

    // --- Schedule runs: newest-window limit, limit 0 ---
    for (i, id) in ["edge-srun1", "edge-srun2", "edge-srun3"]
        .iter()
        .enumerate()
    {
        store
            .append_schedule_run(ScheduleRunRecord {
                id: (*id).into(),
                schedule_id: "edge-sched-runs".into(),
                status: "success".into(),
                started_at: base + chrono::Duration::minutes(i as i64),
                duration_ms: 1,
                output: None,
                error: String::new(),
            })
            .await
            .unwrap();
    }
    let window: Vec<String> = store
        .list_schedule_runs("edge-sched-runs", 2)
        .await
        .unwrap()
        .into_iter()
        .map(|r| r.id)
        .collect();
    assert_eq!(
        window,
        vec!["edge-srun2".to_string(), "edge-srun3".to_string()]
    );
    assert!(
        store
            .list_schedule_runs("edge-sched-runs", 0)
            .await
            .unwrap()
            .is_empty()
    );

    // --- Catalog: overwrite, empty/non-string field filters ---
    store
        .put_catalog_item("edge", "item", json!({"owner": "first", "n": 1}))
        .await
        .unwrap();
    store
        .put_catalog_item("edge", "item", json!({"owner": "second", "n": 1}))
        .await
        .unwrap();
    assert_eq!(
        store.get_catalog_item("edge", "item").await.unwrap()["owner"],
        "second"
    );
    assert_eq!(store.list_catalog_items("edge").await.unwrap().len(), 1);
    assert!(
        store
            .list_catalog_items_by_field("edge", "", "second")
            .await
            .is_err()
    );
    assert!(
        store
            .list_catalog_items_by_field("edge", "n", "1")
            .await
            .unwrap()
            .is_empty(),
        "non-string field values never match a string filter"
    );
    assert!(
        store
            .list_catalog_items_by_field("edge", "owner", "nobody")
            .await
            .unwrap()
            .is_empty()
    );

    // --- Workspace delete (single) hides the workspace ---
    store.delete_workspace("edge-ws").await.unwrap();
    assert!(store.load_workspace("edge-ws").await.is_err());
}

#[tokio::test]
async fn memory_store_contract() {
    let store = MemoryStore::new();
    contract(&store).await;
    contract_extended(&store).await;
}

#[tokio::test]
async fn memory_store_contract_edges() {
    let store = MemoryStore::new();
    contract_edges(&store).await;
}

#[tokio::test]
async fn sqlite_store_contract() {
    let store = SqliteStore::open(":memory:").await.unwrap();
    contract(&store).await;
    contract_extended(&store).await;
}

#[tokio::test]
async fn sqlite_store_contract_edges() {
    let store = SqliteStore::open(":memory:").await.unwrap();
    contract_edges(&store).await;
}

#[tokio::test]
async fn postgres_store_contract_when_opted_in() {
    let Ok(dsn) = std::env::var("FOUNDRY_TEST_POSTGRES") else {
        return;
    };
    let options = PgConnectOptions::from_str(&dsn).unwrap();
    let database = format!("foundry_contract_{}", Uuid::new_v4().simple());
    let admin_dsn = options
        .clone()
        .database("postgres")
        .to_url_lossy()
        .to_string();
    let mut admin = PgConnection::connect(&admin_dsn).await.unwrap();
    admin
        .execute(format!("CREATE DATABASE {database}").as_str())
        .await
        .unwrap();
    admin.close().await.unwrap();

    // contract_edges assumes a fresh empty store, so it gets its own database.
    let edges_database = format!("foundry_edges_{}", Uuid::new_v4().simple());
    let mut admin = PgConnection::connect(&admin_dsn).await.unwrap();
    admin
        .execute(format!("CREATE DATABASE {edges_database}").as_str())
        .await
        .unwrap();
    admin.close().await.unwrap();

    let isolated_dsn = options
        .clone()
        .database(&database)
        .to_url_lossy()
        .to_string();
    let isolated_edges_dsn = options.database(&edges_database).to_url_lossy().to_string();
    let test_result = tokio::spawn(async move {
        let store = PostgresStore::connect(&isolated_dsn).await.unwrap();
        contract(&store).await;
        contract_extended(&store).await;
        drop(store);
        let store = PostgresStore::connect(&isolated_edges_dsn).await.unwrap();
        contract_edges(&store).await;
        drop(store);
    })
    .await;

    let mut admin = PgConnection::connect(&admin_dsn).await.unwrap();
    admin
        .execute(format!("DROP DATABASE {database} WITH (FORCE)").as_str())
        .await
        .unwrap();
    admin
        .execute(format!("DROP DATABASE {edges_database} WITH (FORCE)").as_str())
        .await
        .unwrap();
    admin.close().await.unwrap();
    test_result.unwrap();
}
