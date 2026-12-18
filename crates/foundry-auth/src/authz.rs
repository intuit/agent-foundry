use std::sync::Arc;

use chrono::Utc;
use foundry_core::{FoundryError, Result};
use foundry_snapshot::{
    AclRole, FullStore, Grant, GranteeType, ResourceType, SESSIONS_GROUP_ID, Stage,
};

use crate::verifier::Identity;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Action {
    View,
    Invoke,
    Edit,
    Delete,
    ManageGrants,
}

impl Action {
    pub fn min_role(self) -> AclRole {
        match self {
            Self::View => AclRole::Viewer,
            Self::Invoke => AclRole::Invoker,
            Self::Edit => AclRole::Editor,
            Self::Delete | Self::ManageGrants => AclRole::Owner,
        }
    }
}

#[derive(Debug, Clone)]
pub struct ResourceRef {
    pub resource_type: ResourceType,
    pub stage: Stage,
    pub workspace: Option<String>,
    pub name: String,
}

impl ResourceRef {
    pub fn prod(resource_type: ResourceType, name: impl Into<String>) -> Self {
        Self {
            resource_type,
            stage: Stage::Prod,
            workspace: None,
            name: name.into(),
        }
    }
}

/// Per-resource ACL gate enforcing `owner > editor > invoker > viewer`,
/// workspace-mediated draft access, and 404-over-403 semantics.
pub struct Authorizer {
    store: Arc<dyn FullStore>,
}

impl Authorizer {
    pub fn new(store: Arc<dyn FullStore>) -> Self {
        Self { store }
    }

    async fn subject_group_ids(&self, id: &Identity) -> Result<Vec<String>> {
        let mut groups: Vec<String> = self
            .store
            .list_groups_for_subject(&id.subject)
            .await?
            .into_iter()
            .map(|g| g.id)
            .collect();
        if id.session.is_some() {
            groups.push(SESSIONS_GROUP_ID.to_string());
        }
        Ok(groups)
    }

    pub async fn check(&self, id: &Identity, r: &ResourceRef, action: Action) -> Result<()> {
        // Only identities synthesized by DisabledVerifier bypass ACL checks.
        if id.is_system {
            return Ok(());
        }
        let want = action.min_role();
        let groups = self.subject_group_ids(id).await?;
        if r.stage == Stage::Draft
            && let Some(ws) = &r.workspace
        {
            let roles = self
                .store
                .effective_roles(
                    &id.subject,
                    &groups,
                    ResourceType::Workspace,
                    Stage::Prod,
                    ws,
                )
                .await?;
            if roles.into_iter().any(|have| have.at_least(want)) {
                return Ok(());
            }
            return Err(FoundryError::Forbidden(format!(
                "forbidden on draft {}/{}",
                ws, r.name
            )));
        }

        let roles = self
            .store
            .effective_roles(&id.subject, &groups, r.resource_type, r.stage, &r.name)
            .await?;
        if roles.iter().any(|have| have.at_least(want)) {
            return Ok(());
        }
        // 404-over-403: hide existence if caller has no viewer role at all.
        if !roles.iter().any(|have| have.at_least(AclRole::Viewer)) {
            return Err(FoundryError::NotFound(format!(
                "{} {:?} not found",
                r.resource_type.as_str(),
                r.name
            )));
        }
        Err(FoundryError::Forbidden(format!(
            "forbidden on {} {:?}",
            r.resource_type.as_str(),
            r.name
        )))
    }

    pub async fn check_publish(
        &self,
        id: &Identity,
        workspace: &str,
        existing_prod: &[ResourceRef],
    ) -> Result<()> {
        self.check(
            id,
            &ResourceRef::prod(ResourceType::Workspace, workspace),
            Action::Edit,
        )
        .await?;
        for res in existing_prod {
            self.check(id, res, Action::Edit).await?;
        }
        Ok(())
    }
}

/// Manages creator-owner grants and capability-bounded delegation (sharing a
/// workflow auto-derives `invoker` on referenced ingots and cascade-revokes).
pub struct Sharer {
    store: Arc<dyn FullStore>,
}

impl Sharer {
    pub fn new(store: Arc<dyn FullStore>) -> Self {
        Self { store }
    }

    pub async fn on_create(&self, actor: &str, r: &ResourceRef) -> Result<Grant> {
        self.store
            .create_grant(Grant {
                id: String::new(),
                resource_type: r.resource_type,
                stage: r.stage,
                resource_name: r.name.clone(),
                grantee_type: GranteeType::User,
                grantee_id: actor.to_string(),
                role: AclRole::Owner,
                granted_by: actor.to_string(),
                granted_at: Utc::now(),
                derived_from: String::new(),
            })
            .await
    }

    pub async fn share_workflow(
        &self,
        actor: &Identity,
        workflow_name: &str,
        grantee_type: GranteeType,
        grantee_id: &str,
        role: AclRole,
        referenced_ingots: &[String],
    ) -> Result<(Grant, Vec<Grant>)> {
        // Verify the actor holds Invoke on every existing referenced ingot before
        // deriving any grants (capability-bounded delegation).
        if role.at_least(AclRole::Invoker) && !actor.is_system {
            let authz = Authorizer::new(self.store.clone());
            for ing in referenced_ingots {
                authz
                    .check(
                        actor,
                        &ResourceRef::prod(ResourceType::Ingot, ing),
                        Action::Invoke,
                    )
                    .await?;
            }
        }

        let now = Utc::now();
        let parent = Grant {
            id: String::new(),
            resource_type: ResourceType::Workflow,
            stage: Stage::Prod,
            resource_name: workflow_name.to_string(),
            grantee_type,
            grantee_id: grantee_id.to_string(),
            role,
            granted_by: actor.subject.clone(),
            granted_at: now,
            derived_from: String::new(),
        };

        let mut derived = Vec::new();
        if role.at_least(AclRole::Invoker) {
            for ing in referenced_ingots {
                derived.push(Grant {
                    id: String::new(),
                    resource_type: ResourceType::Ingot,
                    stage: Stage::Prod,
                    resource_name: ing.clone(),
                    grantee_type,
                    grantee_id: grantee_id.to_string(),
                    role: AclRole::Invoker,
                    granted_by: actor.subject.clone(),
                    granted_at: now,
                    derived_from: String::new(),
                });
            }
        }
        self.store.create_grants_atomic(parent, derived).await
    }

    pub async fn revoke(&self, actor: &str, grant_id: &str) -> Result<()> {
        self.store.revoke_grant(grant_id, actor).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use foundry_snapshot::MemoryStore;

    #[tokio::test]
    async fn capability_bounded_delegation_and_404_over_403() {
        let store: Arc<dyn FullStore> = Arc::new(MemoryStore::new());
        let authz = Authorizer::new(store.clone());
        let sharer = Sharer::new(store.clone());

        let alice = Identity::user("alice");
        let bob = Identity::user("bob");
        let carol = Identity::user("carol");
        let spoofed_local_dev = Identity::user("local-dev");

        sharer
            .on_create("alice", &ResourceRef::prod(ResourceType::Workflow, "etl"))
            .await
            .unwrap();
        sharer
            .on_create("alice", &ResourceRef::prod(ResourceType::Ingot, "extract"))
            .await
            .unwrap();

        // Spoofed "local-dev" from a non-disabled verifier MUST NOT bypass ACL checks.
        let spoof_err = authz
            .check(
                &spoofed_local_dev,
                &ResourceRef::prod(ResourceType::Workflow, "etl"),
                Action::View,
            )
            .await
            .unwrap_err();
        assert!(matches!(spoof_err, FoundryError::NotFound(_)));

        // Carol has no grant -> 404 (not 403)
        let err = authz
            .check(
                &carol,
                &ResourceRef::prod(ResourceType::Workflow, "etl"),
                Action::View,
            )
            .await
            .unwrap_err();
        assert!(matches!(err, FoundryError::NotFound(_)));

        // Alice shares workflow with Bob as invoker -> derives invoker on extract ingot
        let (parent, derived) = sharer
            .share_workflow(
                &alice,
                "etl",
                GranteeType::User,
                "bob",
                AclRole::Invoker,
                &["extract".into()],
            )
            .await
            .unwrap();
        assert_eq!(derived.len(), 1);

        // Bob can invoke extract, cannot edit extract (403)
        assert!(
            authz
                .check(
                    &bob,
                    &ResourceRef::prod(ResourceType::Ingot, "extract"),
                    Action::Invoke
                )
                .await
                .is_ok()
        );
        let edit_err = authz
            .check(
                &bob,
                &ResourceRef::prod(ResourceType::Ingot, "extract"),
                Action::Edit,
            )
            .await
            .unwrap_err();
        assert!(matches!(edit_err, FoundryError::Forbidden(_)));

        // Revoking parent cascades to derived ingot grant
        sharer.revoke("alice", &parent.id).await.unwrap();
        let after = authz
            .check(
                &bob,
                &ResourceRef::prod(ResourceType::Ingot, "extract"),
                Action::Invoke,
            )
            .await
            .unwrap_err();
        assert!(matches!(after, FoundryError::NotFound(_)));
    }
}
