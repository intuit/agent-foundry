//! Draft workspaces and promotion of versioned workflow definitions.
//!
//! [`StagingManager`] prepares a manifest of the workflow and its dependencies
//! so a publish can apply the related changes in one storage transaction.

use std::sync::Arc;

use chrono::Utc;
use foundry_core::registry::sha256_hex;
use foundry_core::{FoundryError, Result};
use foundry_snapshot::{
    FullStore, PublishManifest, PublishRecord, PublishRequest, RollbackRequest, StagePolicy,
    StagingWorkspace, WorkspaceIngotRecord, WorkspacePolicy, WorkspaceWorkflowRecord,
};
use foundry_workflow::Workflow;
use uuid::Uuid;

/// Manages authoring workspaces, stage policies, draft artifacts, publish
/// previews, atomic publish to prod, and rollback.
pub struct StagingManager {
    store: Arc<dyn FullStore>,
}

impl StagingManager {
    pub fn new(store: Arc<dyn FullStore>) -> Arc<Self> {
        Arc::new(Self { store })
    }

    pub async fn create_workspace(
        &self,
        display: String,
        owner: String,
        policy: WorkspacePolicy,
    ) -> Result<StagingWorkspace> {
        let ws = StagingWorkspace {
            id: format!("ws-{}", &Uuid::new_v4().simple().to_string()[..16]),
            display,
            owner,
            created_at: Utc::now(),
            policy,
            deleted_at: None,
        };
        self.store.save_workspace(ws.clone()).await?;
        Ok(ws)
    }

    pub async fn get_workspace(&self, id: &str) -> Result<StagingWorkspace> {
        self.store.load_workspace(id).await
    }

    pub async fn list_workspaces(&self) -> Result<Vec<StagingWorkspace>> {
        self.store.list_workspaces().await
    }

    pub async fn update_workspace(
        &self,
        id: &str,
        display: Option<String>,
        policy: Option<WorkspacePolicy>,
    ) -> Result<StagingWorkspace> {
        let mut ws = self.store.load_workspace(id).await?;
        if let Some(d) = display {
            ws.display = d;
        }
        if let Some(p) = policy {
            ws.policy = p;
        }
        self.store.save_workspace(ws.clone()).await?;
        Ok(ws)
    }

    pub async fn delete_workspace(&self, id: &str) -> Result<()> {
        self.store.delete_workspace(id).await
    }

    pub async fn get_stage_policy(&self, stage: &str) -> Result<StagePolicy> {
        match self.store.load_stage_policy(stage).await {
            Ok(p) => Ok(p),
            Err(FoundryError::NotFound(_)) => Ok(StagePolicy {
                stage: stage.to_string(),
                allowed_hosts: Vec::new(),
                kv_namespace: stage.to_string(),
                secrets_provider: String::new(),
                enable_cron: stage == "prod",
            }),
            Err(e) => Err(e),
        }
    }

    pub async fn save_stage_policy(&self, policy: StagePolicy) -> Result<StagePolicy> {
        self.store.save_stage_policy(policy.clone()).await?;
        Ok(policy)
    }

    pub async fn save_draft_ingot(
        &self,
        workspace: &str,
        name: &str,
        wasm_bytes: &[u8],
        body: serde_json::Value,
    ) -> Result<WorkspaceIngotRecord> {
        let _ = self.store.load_workspace(workspace).await?;
        let blob_hash = self.store.save_blob(wasm_bytes).await?;
        let version = match self.store.load_workspace_ingot(workspace, name).await {
            Ok(r) => r.version + 1,
            Err(FoundryError::NotFound(_)) => 1,
            Err(e) => return Err(e),
        };
        let rec = WorkspaceIngotRecord {
            workspace: workspace.to_string(),
            name: name.to_string(),
            version,
            status: "active".into(),
            blob_hash,
            body,
            updated_at: Utc::now(),
        };
        self.store.save_workspace_ingot(rec.clone()).await?;
        Ok(rec)
    }

    pub async fn save_draft_workflow(
        &self,
        workspace: &str,
        mut wf: Workflow,
    ) -> Result<WorkspaceWorkflowRecord> {
        let _ = self.store.load_workspace(workspace).await?;
        wf.normalize_and_validate()?;
        let version = match self
            .store
            .load_workspace_workflow(workspace, &wf.name)
            .await
        {
            Ok(r) => r.version + 1,
            Err(FoundryError::NotFound(_)) => 1,
            Err(e) => return Err(e),
        };
        wf.version = version;
        let body = serde_json::to_value(&wf).map_err(|e| FoundryError::Storage(e.to_string()))?;
        let hash = sha256_hex(&serde_json::to_vec(&body).unwrap_or_default());
        let rec = WorkspaceWorkflowRecord {
            workspace: workspace.to_string(),
            name: wf.name,
            version,
            hash,
            body,
            created_at: Utc::now(),
        };
        self.store.save_workspace_workflow(rec.clone()).await?;
        Ok(rec)
    }

    /// Computes the publish closure (workflow + transitive draft ingots + bundle_hash).
    pub async fn preview_publish(
        &self,
        workspace: &str,
        workflow_name: &str,
    ) -> Result<PublishManifest> {
        let wf_rec = self
            .store
            .load_workspace_workflow(workspace, workflow_name)
            .await?;
        let wf: Workflow = serde_json::from_value(wf_rec.body.clone())
            .map_err(|e| FoundryError::Storage(e.to_string()))?;
        let referenced = wf.referenced_ingots();
        let mut ingots = Vec::new();
        for name in referenced {
            match self.store.load_workspace_ingot(workspace, &name).await {
                Ok(rec) => ingots.push(rec),
                Err(FoundryError::NotFound(_)) => {
                    // Production-only dependency (no draft override in this workspace).
                }
                Err(e) => return Err(e),
            }
        }
        let schedules = self.store.list_workspace_schedules(workspace).await?;

        let current_prod_version = self
            .store
            .load_all_defs()
            .await?
            .into_iter()
            .find(|d| d.name == workflow_name)
            .map(|d| d.version)
            .unwrap_or(0);

        let mut bundle_material = wf_rec.hash.clone();
        for i in &ingots {
            bundle_material.push(':');
            bundle_material.push_str(&i.blob_hash);
        }
        let bundle_hash = sha256_hex(bundle_material.as_bytes());

        Ok(PublishManifest {
            workspace: workspace.to_string(),
            workflow_name: workflow_name.to_string(),
            workflow_version: wf_rec.version,
            workflow: wf_rec,
            ingots,
            schedules,
            current_prod_version,
            bundle_hash,
        })
    }

    pub async fn publish(
        &self,
        workspace: &str,
        workflow_name: &str,
        actor: &str,
        expect_target_version: i32,
    ) -> Result<PublishRecord> {
        let manifest = self.preview_publish(workspace, workflow_name).await?;
        self.publish_manifest(manifest, actor, expect_target_version)
            .await
    }

    /// Publishes an already-authorized immutable `PublishManifest` to prod so
    /// concurrent draft mutations cannot swap the bundle between authorization
    /// and persistence.
    pub async fn publish_manifest(
        &self,
        manifest: PublishManifest,
        actor: &str,
        expect_target_version: i32,
    ) -> Result<PublishRecord> {
        self.publish_manifest_checked(
            manifest,
            actor,
            expect_target_version,
            std::collections::HashMap::new(),
            std::collections::HashMap::new(),
            Vec::new(),
        )
        .await
    }

    /// Publishes an authorized immutable `PublishManifest` with atomic
    /// per-ingot/per-schedule existence guards and creator ownership grants
    /// committed in the same store transaction.
    pub async fn publish_manifest_checked(
        &self,
        manifest: PublishManifest,
        actor: &str,
        expect_target_version: i32,
        expected_ingot_existence: std::collections::HashMap<String, bool>,
        expected_schedule_existence: std::collections::HashMap<String, bool>,
        creator_grants: Vec<foundry_snapshot::Grant>,
    ) -> Result<PublishRecord> {
        let req = PublishRequest {
            workspace: manifest.workspace.clone(),
            workflow_name: manifest.workflow_name.clone(),
            actor: actor.to_string(),
            expect_target_version,
            expected_ingot_existence,
            expected_schedule_existence,
            creator_grants,
        };
        self.store.publish_workflow(req, manifest).await
    }

    pub async fn rollback(
        &self,
        workflow_name: &str,
        to_version: i32,
        actor: &str,
    ) -> Result<PublishRecord> {
        self.store
            .rollback_workflow(RollbackRequest {
                workflow_name: workflow_name.to_string(),
                to_version,
                actor: actor.to_string(),
                expect_current_version: None,
                expected_schedule_existence: std::collections::HashMap::new(),
                creator_grants: Vec::new(),
            })
            .await
    }

    /// Rolls back `workflow_name` to `to_version` only if its active durable
    /// production version still equals `expect_current_version`.
    pub async fn rollback_if_version(
        &self,
        workflow_name: &str,
        to_version: i32,
        actor: &str,
        expect_current_version: i32,
    ) -> Result<PublishRecord> {
        self.rollback_checked(
            workflow_name,
            to_version,
            actor,
            expect_current_version,
            std::collections::HashMap::new(),
            Vec::new(),
        )
        .await
    }

    /// Rolls back `workflow_name` to `to_version` with atomic version,
    /// schedule-existence guards, and creator ownership grants.
    pub async fn rollback_checked(
        &self,
        workflow_name: &str,
        to_version: i32,
        actor: &str,
        expect_current_version: i32,
        expected_schedule_existence: std::collections::HashMap<String, bool>,
        creator_grants: Vec<foundry_snapshot::Grant>,
    ) -> Result<PublishRecord> {
        self.store
            .rollback_workflow(RollbackRequest {
                workflow_name: workflow_name.to_string(),
                to_version,
                actor: actor.to_string(),
                expect_current_version: Some(expect_current_version),
                expected_schedule_existence,
                creator_grants,
            })
            .await
    }

    pub async fn list_publishes(&self, workflow: &str) -> Result<Vec<PublishRecord>> {
        self.store.list_publishes(workflow).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use foundry_snapshot::{
        AclRole, FullStore, Grant, GranteeType, MemoryStore, ResourceType, Stage,
    };
    use serde_json::json;

    async fn manager() -> Arc<StagingManager> {
        let store: Arc<dyn FullStore> = Arc::new(MemoryStore::new());
        StagingManager::new(store)
    }

    fn workflow_json(name: &str, ingot: &str) -> Workflow {
        serde_json::from_value(json!({
            "name": name,
            "nodes": [{"name": "n1", "ingot": ingot}, {"name": "n2", "ingot": "prod-only"}],
            "edges": [{"from": "n1", "to": "n2"}]
        }))
        .unwrap()
    }

    #[tokio::test]
    async fn workspace_and_stage_policy_lifecycle() {
        let mgr = manager().await;
        assert!(mgr.get_workspace("ws-missing").await.is_err());
        let ws = mgr
            .create_workspace("My WS".into(), "alice".into(), WorkspacePolicy::default())
            .await
            .unwrap();
        assert!(ws.id.starts_with("ws-"));
        assert_eq!(ws.display, "My WS");
        assert_eq!(mgr.list_workspaces().await.unwrap().len(), 1);

        let policy = WorkspacePolicy {
            draft_allowed_hosts: vec!["example.test".into()],
            draft_kv_namespace: "draft".into(),
            sandbox_url: "http://sandbox".into(),
        };
        let updated = mgr
            .update_workspace(&ws.id, Some("Renamed".into()), Some(policy.clone()))
            .await
            .unwrap();
        assert_eq!(updated.display, "Renamed");
        assert_eq!(updated.policy.draft_kv_namespace, "draft");
        let untouched = mgr.update_workspace(&ws.id, None, None).await.unwrap();
        assert_eq!(untouched.display, "Renamed");
        assert_eq!(
            untouched.policy.draft_allowed_hosts,
            policy.draft_allowed_hosts
        );
        assert_eq!(untouched.policy.draft_kv_namespace, "draft");
        assert_eq!(untouched.policy.sandbox_url, "http://sandbox");

        // Stage policy defaults: prod enables cron, other stages do not.
        let prod = mgr.get_stage_policy("prod").await.unwrap();
        assert!(prod.enable_cron);
        assert_eq!(prod.kv_namespace, "prod");
        let draft = mgr.get_stage_policy("draft").await.unwrap();
        assert!(!draft.enable_cron);
        let saved = mgr
            .save_stage_policy(StagePolicy {
                stage: "qa".into(),
                allowed_hosts: vec!["qa.test".into()],
                kv_namespace: "qa-kv".into(),
                secrets_provider: "vault".into(),
                enable_cron: true,
            })
            .await
            .unwrap();
        assert_eq!(saved.secrets_provider, "vault");
        assert_eq!(
            mgr.get_stage_policy("qa").await.unwrap().kv_namespace,
            "qa-kv"
        );

        mgr.delete_workspace(&ws.id).await.unwrap();
        assert!(mgr.get_workspace(&ws.id).await.is_err());
    }

    #[tokio::test]
    async fn draft_versions_preview_and_publish_rollback() {
        let mgr = manager().await;
        // Draft writes require an existing workspace.
        assert!(
            mgr.save_draft_ingot("ws-missing", "echo", b"wasm", json!({}))
                .await
                .is_err()
        );
        assert!(
            mgr.save_draft_workflow("ws-missing", workflow_json("wf", "echo"))
                .await
                .is_err()
        );

        let ws = mgr
            .create_workspace("WS".into(), "alice".into(), WorkspacePolicy::default())
            .await
            .unwrap();

        let v1 = mgr
            .save_draft_ingot(&ws.id, "echo", b"wasm-v1", json!({"lang": "rust"}))
            .await
            .unwrap();
        assert_eq!(v1.version, 1);
        let v2 = mgr
            .save_draft_ingot(&ws.id, "echo", b"wasm-v2", json!({}))
            .await
            .unwrap();
        assert_eq!(v2.version, 2);
        assert_ne!(v1.blob_hash, v2.blob_hash);

        // Invalid workflows are rejected before persistence.
        let cyclic: Workflow = serde_json::from_value(json!({
            "name": "bad",
            "nodes": [{"name": "a", "ingot": "echo"}, {"name": "b", "ingot": "echo"}],
            "edges": [{"from": "a", "to": "b"}, {"from": "b", "to": "a"}]
        }))
        .unwrap();
        assert!(mgr.save_draft_workflow(&ws.id, cyclic).await.is_err());

        let wf1 = mgr
            .save_draft_workflow(&ws.id, workflow_json("wf", "echo"))
            .await
            .unwrap();
        assert_eq!(wf1.version, 1);
        assert!(!wf1.hash.is_empty());
        let wf2 = mgr
            .save_draft_workflow(&ws.id, workflow_json("wf", "echo"))
            .await
            .unwrap();
        assert_eq!(wf2.version, 2);

        // Preview: draft ingot included, prod-only dependency tolerated.
        assert!(mgr.preview_publish(&ws.id, "missing").await.is_err());
        let manifest = mgr.preview_publish(&ws.id, "wf").await.unwrap();
        assert_eq!(manifest.workflow_version, 2);
        assert_eq!(manifest.ingots.len(), 1);
        assert_eq!(manifest.ingots[0].name, "echo");
        assert_eq!(manifest.current_prod_version, 0);
        let again = mgr.preview_publish(&ws.id, "wf").await.unwrap();
        assert_eq!(again.bundle_hash, manifest.bundle_hash);

        // Optimistic-concurrency guard and publish.
        assert!(mgr.publish(&ws.id, "wf", "alice", 9).await.is_err());
        let published = mgr.publish(&ws.id, "wf", "alice", 0).await.unwrap();
        assert_eq!(published.target_version, 1);
        assert_eq!(published.kind, "publish");
        let manifest2 = mgr.preview_publish(&ws.id, "wf").await.unwrap();
        assert_eq!(manifest2.current_prod_version, 1);
        let second = mgr.publish(&ws.id, "wf", "alice", 1).await.unwrap();
        assert_eq!(second.target_version, 2);

        // Checked publish commits creator grants in the same transaction.
        let checked_manifest = mgr.preview_publish(&ws.id, "wf").await.unwrap();
        let grant = Grant {
            id: String::new(),
            resource_type: ResourceType::Workflow,
            stage: Stage::Prod,
            resource_name: "wf".into(),
            grantee_type: GranteeType::User,
            grantee_id: "alice".into(),
            role: AclRole::Owner,
            granted_by: "system".into(),
            granted_at: Utc::now(),
            derived_from: String::new(),
        };
        let third = mgr
            .publish_manifest_checked(
                checked_manifest,
                "alice",
                2,
                Default::default(),
                Default::default(),
                vec![grant],
            )
            .await
            .unwrap();
        assert_eq!(third.target_version, 3);

        // Rollback, guarded rollback, and history.
        let rolled = mgr.rollback("wf", 1, "bob").await.unwrap();
        assert_eq!(rolled.kind, "rollback");
        assert!(mgr.rollback_if_version("wf", 2, "bob", 99).await.is_err());
        let guarded = mgr
            .rollback_if_version("wf", 2, "bob", rolled.target_version)
            .await
            .unwrap();
        assert_eq!(guarded.kind, "rollback");
        assert!(mgr.list_publishes("wf").await.unwrap().len() >= 5);
        assert!(mgr.rollback("missing-wf", 1, "bob").await.is_err());
    }
}
